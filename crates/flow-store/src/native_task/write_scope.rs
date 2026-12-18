//! Predeclared native write exclusions. No external stop or repeat authority.
use super::*;
use flow_model::protected_admission::{WriteScope, WriteSet};

impl SqliteTaskStore {
    /// Pin a nonempty write set before dispatch. Scoped invocations must hold
    /// on loss; aliases must be resolved by the trusted submitter.
    pub fn submit_scoped(&mut self, invocation: &Invocation, writes: &WriteSet) -> Result<()> {
        self.submit_bound(invocation, None, &[], Some(writes), None, None)
    }

    /// Pin ordinary task placement and the complete write set atomically.
    /// Capabilities determine worker eligibility; the separate write set
    /// determines exclusion for all participating claims in this namespace.
    /// The same namespace, hold-on-loss and exact replay rules as
    /// [`Self::submit_scoped`] apply.
    pub fn submit_scoped_placed(
        &mut self,
        invocation: &Invocation,
        writes: &WriteSet,
        placement: &TaskPlacement,
    ) -> Result<()> {
        let bytes = placement.encode_for_submit()?;
        self.submit_bound(invocation, Some(&bytes), &[], Some(writes), None, None)
    }
}

pub(super) fn keys(writes: &WriteSet) -> Vec<(&str, &str, &str)> {
    let mut keys: Vec<_> = writes
        .scopes()
        .iter()
        .map(|scope| match scope {
            WriteScope::Asset { asset, partition } => (
                "asset",
                asset.as_str(),
                partition.as_ref().map_or("", |p| p.as_str()),
            ),
            WriteScope::Resource(resource) => ("resource", resource.as_str(), ""),
        })
        .collect();
    keys.sort_unstable();
    keys
}

pub(super) fn matches_declaration(
    conn: &Connection,
    id: &InvocationId,
    writes: Option<&WriteSet>,
) -> Result<bool> {
    let mut stmt = conn.prepare(
        "SELECT kind, name, slice FROM declared_write
        WHERE (run, revision, task) = (?1, ?2, ?3) ORDER BY kind, name, slice",
    )?;
    let expected = writes.map_or_else(Vec::new, keys);
    let mut rows = stmt.query(params![id.run, id.revision, id.task])?;
    for (kind, name, slice) in expected {
        let Some(row) = rows.next()? else {
            return Ok(false);
        };
        if (
            row.get::<_, String>(0)?.as_str(),
            row.get::<_, String>(1)?.as_str(),
            row.get::<_, String>(2)?.as_str(),
        ) != (kind, name, slice)
        {
            return Ok(false);
        }
    }
    Ok(rows.next()?.is_none())
}

pub(super) fn declare(conn: &Connection, id: &InvocationId, writes: &WriteSet) -> Result<()> {
    let mut stmt = conn.prepare("INSERT INTO declared_write VALUES (?1, ?2, ?3, ?4, ?5, ?6)")?;
    for (kind, name, slice) in keys(writes) {
        stmt.execute(params![id.run, id.revision, id.task, kind, name, slice])?;
    }
    Ok(())
}

const COUNT: &str = "SELECT scope_count, (SELECT count(*) FROM declared_write d
    WHERE (d.run,d.revision,d.task) = (i.run,i.revision,i.task)) FROM invocation i
    WHERE (i.run,i.revision,i.task) = (?1,?2,?3)";

fn scoped(conn: &Connection, id: &InvocationId) -> Result<bool> {
    let (expected, actual): (i64, i64) =
        conn.query_row(COUNT, params![id.run, id.revision, id.task], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })?;
    if expected != actual {
        return Err(CommandError::Format);
    }
    Ok(expected != 0)
}

pub(super) fn check_claim(conn: &Connection, id: &InvocationId) -> Result<Option<bool>> {
    check_claim_except(conn, id, None)
}

/// Admission-only check for another queued declaration, including a guarded
/// mapped invocation. Running and held scopes use the common reservation
/// check instead. Uses the same whole-scope/explicit-slice overlap relation.
#[cfg(target_os = "linux")]
pub(super) fn has_queued_overlap(conn: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(conn.query_row("SELECT EXISTS(SELECT 1 FROM declared_write d
        JOIN declared_write p ON p.kind = d.kind AND p.name = d.name
            AND (p.slice = d.slice OR p.slice = '' OR d.slice = '')
        JOIN invocation i ON (i.run,i.revision,i.task) = (p.run,p.revision,p.task) AND i.state = 'ready'
        WHERE (d.run,d.revision,d.task) = (?1,?2,?3)
            AND (p.run,p.revision,p.task) <> (d.run,d.revision,d.task))",
        params![id.run, id.revision, id.task], |r| r.get(0))?)
}

/// Current activity for a trusted explicit slice before its root is declared.
/// Whole-asset declarations overlap it; accepted failures and holds continue
/// to count for as long as the native reservation is unreleased.
#[cfg(target_os = "linux")]
pub(super) fn asset_slice_in_flight(conn: &Connection, asset: &str, slice: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM declared_write d
         JOIN invocation i USING (run, revision, task)
         LEFT JOIN write_reservation r USING (run, revision, task)
         WHERE d.kind = 'asset' AND d.name = ?1 AND d.slice IN ('', ?2)
           AND (i.state = 'ready' OR r.released = 0))",
        params![asset, slice],
        |row| row.get(0),
    )?)
}

pub(super) fn check_claim_except(
    conn: &Connection,
    id: &InvocationId,
    transferring_generation: Option<i64>,
) -> Result<Option<bool>> {
    if !scoped(conn, id)? {
        return Ok(Some(false));
    }
    // Transferring exclusion does not authorize reuse of a once-only guard.
    if once::blocks_claim(conn, id)? {
        return Ok(None);
    }
    check_reservations_except(conn, id, transferring_generation)
}

/// Only the once recovery route can call this directly, after validating
/// complete original guard ownership and ruling out all other overlap.
pub(super) fn check_reservations_except(
    conn: &Connection,
    id: &InvocationId,
    transferring_generation: Option<i64>,
) -> Result<Option<bool>> {
    if !scoped(conn, id)? {
        return Ok(Some(false));
    }
    let blocked: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM declared_write d
        JOIN declared_write p ON p.kind = d.kind AND p.name = d.name
            AND (p.slice = d.slice OR p.slice = '' OR d.slice = '')
        JOIN write_reservation r ON (r.run,r.revision,r.task) = (p.run,p.revision,p.task) AND r.released = 0
        WHERE (d.run,d.revision,d.task) = (?1,?2,?3) AND r.generation IS NOT ?4)",
        params![id.run,id.revision,id.task,transferring_generation], |r| r.get(0))?;
    Ok((!blocked).then_some(true))
}

pub(super) fn reserve(conn: &Connection, id: &InvocationId, epoch: i64) -> Result<i64> {
    let generation = next_generation(conn)?;
    let inserted = conn.execute(
        "INSERT INTO write_reservation (generation,run,revision,task,epoch) VALUES (?1,?2,?3,?4,?5)",
        params![generation, id.run, id.revision, id.task, epoch],
    )?;
    if inserted != 1 {
        return Err(CommandError::Format);
    }
    Ok(generation)
}

pub(super) fn next_generation(conn: &Connection) -> Result<i64> {
    conn.query_row(
        "UPDATE write_generation SET highwater = highwater + 1
         WHERE singleton = 1 AND highwater < 9223372036854775807 RETURNING highwater",
        [],
        |row| row.get(0),
    )
    .optional()?
    .ok_or(CommandError::Format)
}

pub(super) fn finish(conn: &Connection, completion: &Completion) -> Result<()> {
    let fence = &completion.fence;
    let id = &fence.invocation;
    if !scoped(conn, id)? {
        return Ok(());
    }
    #[cfg(target_os = "linux")]
    let retained =
        super::preview_materialization::retry::retained_generation(conn, id, fence.epoch)?;
    #[cfg(not(target_os = "linux"))]
    let retained: Option<i64> = None;
    let generation: i64 = match retained {
        Some(generation) => generation,
        None => conn
            .query_row(
                "SELECT generation FROM write_reservation
        WHERE (run,revision,task,epoch) = (?1,?2,?3,?4) AND released = 0",
                params![id.run, id.revision, id.task, fence.epoch],
                |r| r.get(0),
            )
            .optional()?
            .ok_or(CommandError::Format)?,
    };
    // Success is the native release signal for this prebound writer. Failure
    // says nothing about outstanding effects and leaves the exclusion intact.
    if completion.status == OutcomeStatus::Succeeded {
        conn.execute(
            "UPDATE write_reservation SET released = 1 WHERE generation = ?1",
            [generation],
        )?;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(conn: &Connection) -> Result<()> {
    // Generations are contiguous: each allocation path commits the counter and
    // exactly one immutable history row together. Activation only marks the cut.
    let valid_generations: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM write_generation g WHERE g.singleton = 1
             AND g.highwater = (SELECT count(*) FROM write_reservation) + (SELECT count(*) FROM hold_release)
                             + (SELECT count(*) FROM consumption_reconciliation)
                             + (SELECT count(*) FROM held_resolution)
                             + (SELECT count(*) FROM once_reconciliation)
            AND g.highwater >= coalesce((SELECT max(generation) FROM write_reservation), 0)
            AND g.highwater >= coalesce((SELECT max(release_generation) FROM hold_release), 0)
             AND g.highwater >= coalesce((SELECT max(resolution_generation) FROM consumption_reconciliation), 0)
             AND NOT EXISTS (SELECT 1 FROM hold_release h JOIN write_reservation r ON r.generation = h.release_generation)
             AND NOT EXISTS (SELECT 1 FROM consumption_reconciliation q JOIN write_reservation r ON r.generation = q.resolution_generation)
             AND NOT EXISTS (SELECT 1 FROM consumption_reconciliation q JOIN hold_release h ON h.release_generation = q.resolution_generation))",
        [], |row| row.get(0),
    )?;
    if !valid_generations {
        return Err(CommandError::Format);
    }
    let invalid: bool = conn.query_row(
        "SELECT EXISTS (
        SELECT 1 FROM invocation i
        LEFT JOIN write_reservation r USING (run, revision, task)
        LEFT JOIN accepted a USING (run, revision, task)
        LEFT JOIN hold_release h ON h.hold_generation = r.generation
        LEFT JOIN dispatch_gate_seal s0 ON s0.hold_generation = r.generation
        LEFT JOIN non_start_use u ON u.attempt = s0.attempt
        LEFT JOIN deliberate_repeat d0 ON d0.hold_generation = r.generation
        LEFT JOIN deliberate_repeat_use du ON du.attempt = d0.attempt
        LEFT JOIN once_recovery_use ou ON ou.hold_generation = r.generation
        WHERE i.scope_count != (SELECT count(*) FROM declared_write d
            WHERE (d.run,d.revision,d.task) = (i.run,i.revision,i.task))
           OR (r.generation IS NOT NULL) != (i.scope_count > 0 AND i.epoch > 0)
           OR (r.generation IS NOT NULL AND (
               -- A retried standalone materialization batch keeps its original
               -- reservation through every classified retry attempt.
               (i.epoch != r.epoch AND NOT (i.run = 'local-materialization-v1'
                   AND i.retry_delay_ms IS NOT NULL AND r.epoch = 1
                   AND (SELECT count(*) FROM preview_retry_failure f
                        WHERE (f.run,f.revision,f.task) = (i.run,i.revision,i.task)
                          AND f.epoch < i.epoch) = i.epoch - 1))
               OR i.state = 'cancelled'
               OR (i.state = 'ready' AND NOT (i.run = 'local-materialization-v1'
                   AND i.retry_delay_ms IS NOT NULL AND r.released = 0
                   AND EXISTS (SELECT 1 FROM preview_retry_failure f
                        WHERE (f.run,f.revision,f.task,f.epoch) = (i.run,i.revision,i.task,i.epoch))))
               -- An original that adopted its deliberate replacement's result
               -- counts once, through the transfer.
               OR ((coalesce(a.succeeded, 0) = 1 AND ou.hold_generation IS NULL) + (h.hold_generation IS NOT NULL) + (u.attempt IS NOT NULL) + (du.attempt IS NOT NULL) + (ou.hold_generation IS NOT NULL)) > 1
               OR r.released != (coalesce(a.succeeded, 0) = 1 OR h.hold_generation IS NOT NULL OR u.attempt IS NOT NULL OR du.attempt IS NOT NULL OR ou.hold_generation IS NOT NULL)))
        UNION ALL SELECT 1 FROM declared_write
        WHERE name GLOB '*[^a-zA-Z0-9_.:-]*' OR slice GLOB '*[^a-zA-Z0-9_.:-]*'
        UNION ALL SELECT 1 FROM write_reservation r
        JOIN declared_write d USING (run, revision, task)
        JOIN declared_write p ON p.kind = d.kind AND p.name = d.name
            AND (p.slice = d.slice OR p.slice = '' OR d.slice = '')
        JOIN write_reservation s ON (s.run,s.revision,s.task) = (p.run,p.revision,p.task)
        WHERE r.released = 0 AND s.released = 0 AND r.generation < s.generation
        UNION ALL SELECT 1 FROM deployment d
        WHERE d.incarnation IS NOT (SELECT incarnation FROM deployment_history ORDER BY sequence DESC LIMIT 1)
        UNION ALL SELECT 1 FROM deployment_history h
        LEFT JOIN deployment_history previous ON previous.sequence = h.sequence - 1
        WHERE (h.sequence = 1 AND h.generation_floor != 0)
           OR (h.sequence > 1 AND (previous.sequence IS NULL OR h.generation_floor < previous.generation_floor))
           OR h.generation_floor > (SELECT highwater FROM write_generation)
        UNION ALL SELECT 1 FROM write_reservation r
        JOIN attempt a USING (run,revision,task,epoch)
        JOIN deployment_history h ON h.incarnation = a.deployment
        LEFT JOIN deployment_history next ON next.sequence = h.sequence + 1
        WHERE r.generation <= h.generation_floor OR r.generation > next.generation_floor
        UNION ALL SELECT 1 FROM hold_release r
        JOIN deployment_history h ON h.incarnation = r.authority
        LEFT JOIN deployment_history next ON next.sequence = h.sequence + 1
        WHERE r.release_generation <= h.generation_floor OR r.release_generation > next.generation_floor
    )",
        [],
        |r| r.get(0),
    )?;
    if invalid {
        return Err(CommandError::Format);
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
