//! Mapped read-side integrity, not origin authentication or dispatch.
use super::*;

/// Passive provenance only: intentionally not a Fence or an Admission.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct ClaimHistory {
    pub(super) attempt: String,
    pub(super) worker: String,
    pub(super) generation: i64,
    pub(super) held: bool,
    pub(super) accepted: bool,
}

pub(in crate::native_task) fn validate_attachment(conn: &Connection) -> Result<()> {
    let deployment = conn
        .query_row(
            "SELECT namespace,incarnation FROM deployment WHERE singleton = 1",
            [],
            |r| {
                Ok(Deployment {
                    namespace: r.get(0)?,
                    incarnation: r.get(1)?,
                })
            },
        )
        .optional()?
        .ok_or(CommandError::Format)?;
    // Examine both sides of the join. External modification may have disabled
    // foreign keys; even an exact DDL catalog must not admit a half-join.
    let allowed_acceptance = cfg!(feature = "sqlite-mapped-result-candidate");
    let bad: bool = conn.query_row(
        "SELECT EXISTS (
            SELECT 1 FROM invocation i WHERE i.run GLOB 'mapped-run-v1:*'
            AND NOT EXISTS (SELECT 1 FROM mapped_admission m
                            WHERE (m.run,m.revision,m.task) = (i.run,i.revision,i.task))
            UNION ALL SELECT 1 FROM attempt a WHERE a.run GLOB 'mapped-run-v1:*'
            AND NOT EXISTS (SELECT 1 FROM mapped_admission m WHERE m.run = a.run)
            UNION ALL SELECT 1 FROM declared_write s WHERE s.run GLOB 'mapped-run-v1:*'
            AND NOT EXISTS (SELECT 1 FROM mapped_admission m
                            WHERE (m.run,m.revision,m.task) = (s.run,s.revision,s.task))
            UNION ALL SELECT 1 FROM write_reservation r WHERE r.run GLOB 'mapped-run-v1:*'
            AND NOT EXISTS (SELECT 1 FROM mapped_admission m WHERE m.run = r.run)
            UNION ALL SELECT 1 FROM accepted a WHERE a.run GLOB 'mapped-run-v1:*'
            AND (NOT ?1 OR NOT EXISTS (SELECT 1 FROM mapped_admission m
                     WHERE (m.run,m.revision,m.task) = (a.run,a.revision,a.task)))
        )",
        [allowed_acceptance],
        |r| r.get(0),
    )?;
    if bad {
        return Err(CommandError::Format);
    }
    let mut stmt = conn.prepare(
        "SELECT run,revision,task,operation,namespace,incarnation,checked_input FROM mapped_admission",
    )?;
    let mut rows = stmt.query([])?;
    let mut mapped = false;
    while let Some(row) = rows.next()? {
        mapped = true;
        let operation =
            StableKey::new(&row.get::<_, String>(3)?).map_err(|_| CommandError::Format)?;
        let exact: Vec<u8> = row.get(6)?;
        // Parsing checks internal consistency only. It does not mint a proof.
        let checked =
            CheckedMappedInput::from_authenticated(&exact).map_err(|_| CommandError::Format)?;
        let invocation = checked.invocation(&deployment, &operation);
        if invocation.id != read_id(row)?
            || row.get::<_, String>(4)? != deployment.namespace
            || row.get::<_, String>(5)? != deployment.incarnation
        {
            return Err(CommandError::Format);
        }
        validate_join(conn, &deployment, &invocation, &checked.writes)?;
    }
    if mapped {
        write_scope::validate_history(conn)?;
    }
    Ok(())
}

pub(super) fn validate_join(
    conn: &Connection,
    deployment: &Deployment,
    invocation: &Invocation,
    writes: &WriteSet,
) -> Result<Option<ClaimHistory>> {
    let id = &invocation.id;
    let stored = read_invocation(conn, id)?.ok_or(CommandError::Format)?;
    if stored.invocation != *invocation
        || stored.all_done
        || writes.namespace().as_str() != deployment.namespace
        || !write_scope::matches_declaration(conn, id, Some(writes))?
    {
        return Err(CommandError::Format);
    }
    let pins: bool = conn.query_row(
        &format!(
            "SELECT ({}) IS TRUE FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
            super::super::claim_row()
        ),
        params![id.run, id.revision, id.task],
        |r| r.get(0),
    )?;
    if !pins {
        return Err(CommandError::Format);
    }
    let mut stmt = conn.prepare(
        "SELECT a.id,a.worker,r.generation,
             (a.epoch = 1 AND (a.revision,a.task,a.deployment) = (?2,?3,?4)
              AND a.state = ?5 AND a.dispatch_gate IS NULL AND a.placement_revision IS NULL
              AND a.named_input IS NULL AND r.epoch = 1 AND r.released = ?6
              AND (r.revision,r.task) = (?2,?3)
              AND EXISTS (SELECT 1 FROM worker w WHERE w.incarnation = a.worker AND w.deployment = ?4)
              AND EXISTS (SELECT 1 FROM deployment_history h
                          WHERE h.incarnation = ?4 AND h.generation_floor < r.generation)
              AND NOT EXISTS (SELECT 1 FROM hold_release h WHERE h.hold_generation = r.generation)
             ) IS TRUE
         FROM invocation i LEFT JOIN attempt a ON a.run = i.run
         LEFT JOIN write_reservation r ON r.run = i.run
         WHERE (i.run,i.revision,i.task) = (?1,?2,?3)",
    )?;
    let held = stored.state == "held";
    let accepted = cfg!(feature = "sqlite-mapped-result-candidate") && stored.state == "accepted";
    let mut rows = stmt.query(params![
        id.run,
        id.revision,
        id.task,
        deployment.incarnation,
        if held {
            "held"
        } else if accepted {
            "accepted"
        } else {
            "dispatch"
        },
        accepted,
    ])?;
    let row = rows.next()?.ok_or(CommandError::Format)?;
    let history = match (
        stored.epoch,
        row.get::<_, Option<String>>(0)?,
        row.get::<_, Option<i64>>(2)?,
    ) {
        (0, None, None) => None,
        (1, Some(attempt), Some(generation)) if valid_key(&attempt) && row.get::<_, bool>(3)? => {
            let worker: String = row.get(1)?;
            if !valid_key(&worker) {
                return Err(CommandError::Format);
            }
            Some(ClaimHistory {
                attempt,
                worker,
                generation,
                held,
                accepted,
            })
        }
        _ => return Err(CommandError::Format),
    };
    if rows.next()?.is_some() {
        return Err(CommandError::Format);
    }
    #[cfg(feature = "sqlite-mapped-result-candidate")]
    if let Some(history) = &history {
        super::result::terminal(conn, deployment, id, history)?;
    } else if conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM accepted WHERE run = ?1)",
        [&id.run],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(CommandError::Format);
    }
    Ok(history)
}
