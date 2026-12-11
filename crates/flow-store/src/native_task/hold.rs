//! Discovery and audited exclusion-only resolution of unresolved writes.
use super::*;
use flow_model::{
    native_hold::{
        HoldDetails, HoldPage, HoldReason, HoldReleaseReceipt, HoldReleaseRecord, HoldSummary,
        StoppedAndAssessed,
    },
    protected_admission::{MAX_WRITE_SCOPES, StableKey, WriteScope, WriteSet},
};

// Both reads use the exact attempt referenced by the reservation. Scope
// inspection runs in the same snapshot as the matching hold summary.
const JOINS: &str = "
    JOIN invocation i USING (run, revision, task)
    JOIN attempt a ON (a.run,a.revision,a.task,a.epoch) = (r.run,r.revision,r.task,r.epoch)
    LEFT JOIN accepted c ON (c.run,c.revision,c.task,c.epoch) = (r.run,r.revision,r.task,r.epoch)";

const AUDIT_COLUMNS: &str = "r.run, r.revision, r.task, a.id, r.epoch, r.generation, i.state,
    c.commit_id, c.succeeded, i.scope_count, h.release_generation, h.authority, h.actor,
    h.reason, h.evidence, h.binding_digest, a.state, r.released,
    EXISTS(SELECT 1 FROM deployment_history d
        LEFT JOIN deployment_history next ON next.sequence = d.sequence + 1
        WHERE d.incarnation = h.authority AND h.release_generation > d.generation_floor
          AND (next.sequence IS NULL OR h.release_generation <= next.generation_floor)),
    (EXISTS(SELECT 1 FROM write_generation g WHERE g.highwater >= h.release_generation)
        AND NOT EXISTS(SELECT 1 FROM write_reservation other WHERE other.generation = h.release_generation)),
    (EXISTS(SELECT 1 FROM dispatch_gate_seal s JOIN non_start_use u USING (attempt)
        WHERE s.hold_generation = r.generation)
     OR EXISTS(SELECT 1 FROM once_recovery_use u WHERE u.hold_generation = r.generation)
     OR EXISTS(SELECT 1 FROM deliberate_repeat d JOIN deliberate_repeat_use u USING (attempt)
        WHERE d.hold_generation = r.generation))";

fn summary(row: &Row<'_>) -> Result<Option<HoldSummary>> {
    let reason = match row.get_ref(6)?.as_str().map_err(|_| CommandError::Format)? {
        "held" => HoldReason::PriorDispatchUnresolved,
        "cancel_held" => HoldReason::CancelledAfterAdmission,
        "accepted" if row.get::<_, Option<bool>>(8)? == Some(false) => {
            let commit: String = row.get(7)?;
            if !valid_key(&commit) {
                return Err(CommandError::Format);
            }
            HoldReason::AcceptedFailure { commit }
        }
        "claimed" => return Ok(None),
        _ => return Err(CommandError::Format),
    };
    let invocation = read_id(row)?;
    let attempt: String = row.get(3)?;
    let epoch = row.get(4)?;
    let generation = row.get(5)?;
    if !invocation.is_valid() || !valid_key(&attempt) || epoch != 1 || generation <= 0 {
        return Err(CommandError::Format);
    }
    Ok(Some(HoldSummary {
        invocation,
        attempt,
        epoch,
        generation,
        reason,
    }))
}

impl SqliteTaskStore {
    /// Scan a bounded page of unreleased reservations in generation order.
    /// An active reservation counts toward the scan but is not a hold.
    pub fn list_holds(&self, after: Option<i64>, limit: u32) -> Result<HoldPage> {
        require((1..=MAX_DISCOVERY_PAGE).contains(&limit) && after.is_none_or(|n| n > 0))?;
        let mut stmt = self.conn.prepare(&format!(
            "WITH candidates AS MATERIALIZED (
                SELECT generation, run, revision, task, epoch FROM write_reservation
                INDEXED BY write_reservation_unreleased WHERE released = 0 AND generation > ?1
                ORDER BY generation LIMIT ?2
            ) SELECT r.run, r.revision, r.task, a.id, r.epoch, r.generation, i.state, c.commit_id, c.succeeded
              FROM candidates r {JOINS} ORDER BY r.generation"
        ))?;
        let mut rows = stmt.query(params![after.unwrap_or(0), limit])?;
        let mut page = HoldPage::default();
        while let Some(row) = rows.next()? {
            page.scanned += 1;
            if page.scanned == limit {
                page.next = Some(row.get(5)?);
            }
            if let Some(hold) = summary(row)? {
                page.holds.push(hold);
            }
        }
        Ok(page)
    }

    /// Return the unresolved attempt and its complete, immutable write set.
    pub fn inspect_hold(&self, id: &InvocationId) -> Result<Option<HoldDetails>> {
        require(id.is_valid())?;
        let tx = self.conn.unchecked_transaction()?;
        let result = read_details(&tx, id, &self.deployment.namespace, false)?;
        tx.commit()?;
        Ok(result)
    }

    /// Read the historical assessed release for this invocation, if any.
    /// Matching inactive stores can read history; an old handle cannot read
    /// through a later activation. This does not replay the release command.
    pub fn lookup_hold_release(&self, id: &InvocationId) -> Result<Option<HoldReleaseRecord>> {
        require(id.is_valid())?;
        let tx = self.conn.unchecked_transaction()?;
        let matches: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM deployment WHERE singleton = 1 AND namespace = ?1 AND incarnation = ?2)",
            params![self.deployment.namespace, self.deployment.incarnation],
            |row| row.get(0),
        )?;
        if !matches {
            return Err(Rejection::Inactive.into());
        }
        let result = {
            let mut stmt = tx.prepare(&format!(
                "SELECT {AUDIT_COLUMNS} FROM write_reservation r
                 LEFT JOIN hold_release h ON h.hold_generation = r.generation {JOINS}
                 WHERE (r.run,r.revision,r.task) = (?1,?2,?3)"
            ))?;
            let mut rows = stmt.query(params![id.run, id.revision, id.task])?;
            match rows.next()? {
                None => None,
                Some(row) if row.get::<_, Option<i64>>(10)?.is_some() => {
                    Some(decode_release(&tx, row, &self.deployment.namespace)?)
                }
                Some(row)
                    if row.get::<_, bool>(17)?
                        == (row.get::<_, Option<bool>>(8)?.unwrap_or(false)
                            || row.get::<_, bool>(20)?) =>
                {
                    None
                }
                Some(_) => return Err(CommandError::Format),
            }
        };
        tx.commit()?;
        Ok(result)
    }

    /// Release all pinned scopes without accepting an outcome or allowing a
    /// repeat. Only a trusted operator adapter may call this; it authenticates
    /// the actor and verifies the bound assessment. It runs outside SQL.
    pub fn release_stopped_and_assessed(
        &mut self,
        request: &StoppedAndAssessed,
        authorize: impl FnOnce(&StoppedAndAssessed) -> bool,
    ) -> Result<HoldReleaseReceipt> {
        require(request.is_valid())?;
        #[cfg(target_os = "linux")]
        if self.deployment.namespace != local_preview::NAMESPACE
            && request.hold.summary.invocation.run
                == materialization::local_text_check::PREVIEW_CHECK_RUN
        {
            return Err(Rejection::Conflict.into());
        }
        if request.deployment != self.deployment {
            return Err(Rejection::Stale.into());
        }
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &request.deployment)?;
        let replay = match_release(&tx, request)?;
        tx.commit()?;
        if let Some(receipt) = replay {
            return Ok(receipt);
        }
        let authorized = authorize(request);
        self.write(|tx, _| {
            // The adapter may be slow and other handles may act while it runs.
            // Even after denial, replay a decision that just committed.
            if let Some(receipt) = match_release(tx, request)? {
                return Ok(receipt);
            }
            require(authorized)?;
            let hold_generation = request.hold.summary.generation;
            let release_generation = super::write_scope::next_generation(tx)?;
            let appended = tx.execute(
                "INSERT INTO hold_release VALUES (?1,?2,?3,?4,?5,?6,?7)",
                params![
                    hold_generation,
                    release_generation,
                    request.deployment.incarnation,
                    request.actor.as_str(),
                    request.reason.as_str(),
                    request.evidence,
                    binding_digest(request, release_generation)
                ],
            )?;
            if appended != 1 {
                return Err(CommandError::Format);
            }
            let changed = tx.execute(
                "UPDATE write_reservation SET released = 1 WHERE generation = ?1 AND released = 0",
                [hold_generation],
            )?;
            if changed != 1 {
                return Err(CommandError::Format);
            }
            Ok(HoldReleaseReceipt {
                hold_generation,
                release_generation,
            })
        })
    }
}

pub(super) fn exclusion_released(conn: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM write_reservation r
         WHERE (r.run,r.revision,r.task) = (?1,?2,?3) AND r.released = 1 AND (
             EXISTS(SELECT 1 FROM hold_release h WHERE h.hold_generation = r.generation)
             OR EXISTS(SELECT 1 FROM dispatch_gate_seal s JOIN non_start_use u USING (attempt)
                WHERE s.hold_generation = r.generation)
             OR EXISTS(SELECT 1 FROM once_recovery_use u WHERE u.hold_generation = r.generation)
             OR EXISTS(SELECT 1 FROM deliberate_repeat d JOIN deliberate_repeat_use u USING (attempt)
                WHERE d.hold_generation = r.generation)))",
        params![id.run, id.revision, id.task],
        |row| row.get(0),
    )?)
}

fn match_release(
    conn: &Connection,
    request: &StoppedAndAssessed,
) -> Result<Option<HoldReleaseReceipt>> {
    let wanted = &request.hold;
    #[cfg(target_os = "linux")]
    if wanted
        .summary
        .invocation
        .run
        .starts_with(super::mapped_admission::RUN_PREFIX)
    {
        return Err(Rejection::Conflict.into());
    }
    #[cfg(target_os = "linux")]
    if wanted.summary.invocation.run == super::preview_materialization::RUN
        && super::preview_materialization::closed(conn)?
    {
        return Err(Rejection::Conflict.into());
    }
    if read_details(
        conn,
        &wanted.summary.invocation,
        &request.deployment.namespace,
        true,
    )?
    .as_ref()
        != Some(wanted)
    {
        return Err(Rejection::Stale.into());
    }
    if super::protected::gated_route(conn, &wanted.summary.invocation)? {
        return Err(Rejection::Conflict.into());
    }
    let hold_generation = wanted.summary.generation;
    let audit: Option<(i64, String, bool, bool)> = conn
        .query_row(
            "SELECT release_generation,binding_digest,r.released,
            authority = ?2 AND actor = ?3 AND reason = ?4 AND evidence = ?5
         FROM hold_release h JOIN write_reservation r ON r.generation = h.hold_generation
         WHERE h.hold_generation = ?1",
            params![
                hold_generation,
                request.deployment.incarnation,
                request.actor.as_str(),
                request.reason.as_str(),
                request.evidence
            ],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    match audit {
        None => Ok(None),
        Some((_, _, false, _)) => Err(CommandError::Format),
        Some((release_generation, digest, true, true))
            if digest == binding_digest(request, release_generation) =>
        {
            Ok(Some(HoldReleaseReceipt {
                hold_generation,
                release_generation,
            }))
        }
        Some(_) => Err(Rejection::Conflict.into()),
    }
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(conn: &Connection, namespace: &str) -> Result<()> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {AUDIT_COLUMNS}
         FROM hold_release h JOIN write_reservation r ON r.generation = h.hold_generation {JOINS}"
    ))?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        decode_release(conn, row, namespace)?;
    }
    Ok(())
}

fn decode_release(conn: &Connection, row: &Row<'_>, namespace: &str) -> Result<HoldReleaseRecord> {
    if !row.get::<_, bool>(17)?
        || !row.get::<_, bool>(18)?
        || !row.get::<_, bool>(19)?
        || row.get::<_, bool>(20)?
    {
        return Err(CommandError::Format);
    }
    let hold = details(conn, row, namespace, 16)?.ok_or(CommandError::Format)?;
    if super::protected::gated_route(conn, &hold.summary.invocation)? {
        return Err(CommandError::Format);
    }
    let receipt = HoldReleaseReceipt {
        hold_generation: hold.summary.generation,
        release_generation: row.get(10)?,
    };
    let request = StoppedAndAssessed {
        deployment: Deployment {
            namespace: namespace.to_owned(),
            incarnation: row.get(11)?,
        },
        hold,
        actor: StableKey::new(&row.get::<_, String>(12)?).map_err(|_| CommandError::Format)?,
        reason: StableKey::new(&row.get::<_, String>(13)?).map_err(|_| CommandError::Format)?,
        evidence: row.get(14)?,
    };
    if !request.is_valid()
        || receipt.release_generation <= receipt.hold_generation
        || binding_digest(&request, receipt.release_generation) != row.get::<_, String>(15)?
    {
        return Err(CommandError::Format);
    }
    Ok(HoldReleaseRecord {
        authority: request.deployment,
        hold: request.hold,
        actor: request.actor,
        reason: request.reason,
        evidence: request.evidence,
        receipt,
    })
}

pub(super) fn read_details(
    conn: &Connection,
    id: &InvocationId,
    namespace: &str,
    historical: bool,
) -> Result<Option<HoldDetails>> {
    read_details_inner(conn, id, namespace, historical, false, false)
}

pub(super) fn read_sealed_details(
    conn: &Connection,
    id: &InvocationId,
    namespace: &str,
) -> Result<Option<HoldDetails>> {
    read_details_inner(conn, id, namespace, false, true, true)
}

pub(super) fn read_once_recovery_details(
    conn: &Connection,
    id: &InvocationId,
    namespace: &str,
) -> Result<Option<HoldDetails>> {
    read_details_inner(conn, id, namespace, true, false, true)
}

fn read_details_inner(
    conn: &Connection,
    id: &InvocationId,
    namespace: &str,
    assessed: bool,
    transferred: bool,
    once_transferred: bool,
) -> Result<Option<HoldDetails>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT r.run, r.revision, r.task, a.id, r.epoch, r.generation, i.state, c.commit_id, c.succeeded, i.scope_count, a.state
         FROM write_reservation r {JOINS}
         WHERE (r.run,r.revision,r.task) = (?1,?2,?3) AND (r.released = 0 OR (?4 AND EXISTS(
             SELECT 1 FROM hold_release h WHERE h.hold_generation = r.generation)) OR (?5 AND EXISTS(
             SELECT 1 FROM dispatch_gate_seal s JOIN non_start_use u USING (attempt)
             WHERE s.hold_generation = r.generation)) OR (?6 AND EXISTS(
             SELECT 1 FROM once_recovery_use u WHERE u.hold_generation = r.generation)))"
    ))?;
    let mut rows = stmt.query(params![
        id.run,
        id.revision,
        id.task,
        assessed,
        transferred,
        once_transferred
    ])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    details(conn, row, namespace, 10)
}

fn details(
    conn: &Connection,
    row: &Row<'_>,
    namespace: &str,
    attempt_state: usize,
) -> Result<Option<HoldDetails>> {
    let Some(summary) = summary(row)? else {
        return Ok(None);
    };
    let expected = match summary.reason {
        HoldReason::AcceptedFailure { .. } => "accepted",
        _ => "held",
    };
    if row.get::<_, String>(attempt_state)? != expected {
        return Err(CommandError::Format);
    }
    Ok(Some(HoldDetails {
        writes: read_writes(conn, &summary.invocation, namespace, row.get(9)?)?,
        summary,
    }))
}

// All variable identifiers are validated and cannot contain NUL. Each scope
// has a fixed-width tuple, in canonical WriteSet order, with empty = whole asset.
fn binding_digest(request: &StoppedAndAssessed, release_generation: i64) -> String {
    use std::fmt::Write as _;
    let hold = &request.hold.summary;
    let (state, commit) = match &hold.reason {
        HoldReason::PriorDispatchUnresolved => ("held", ""),
        HoldReason::CancelledAfterAdmission => ("cancel_held", ""),
        HoldReason::AcceptedFailure { commit } => ("accepted_failure", commit.as_str()),
    };
    let mut binding = format!(
        "rustflow/sqlite-hold-release/v1\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{release_generation}\0{state}\0{commit}\0{}\0{}\0{}",
        request.deployment.namespace,
        request.deployment.incarnation,
        hold.invocation.run,
        hold.invocation.revision,
        hold.invocation.task,
        hold.attempt,
        hold.epoch,
        hold.generation,
        request.hold.writes.namespace().as_str(),
        request.actor.as_str(),
        request.reason.as_str(),
        request.evidence,
    );
    for scope in request.hold.writes.scopes() {
        match scope {
            WriteScope::Asset { asset, partition } => write!(
                binding,
                "\0asset\0{}\0{}",
                asset.as_str(),
                partition.as_ref().map_or("", StableKey::as_str)
            ),
            WriteScope::Resource(resource) => {
                write!(binding, "\0resource\0{}\0", resource.as_str())
            }
        }
        .expect("write to String");
    }
    flow_model::identity::blob_digest(binding.as_bytes())
}

pub(super) fn read_writes(
    conn: &Connection,
    id: &InvocationId,
    namespace: &str,
    count: i64,
) -> Result<WriteSet> {
    if !(1..=MAX_WRITE_SCOPES as i64).contains(&count) {
        return Err(CommandError::Format);
    }
    let mut stmt = conn.prepare(
        "SELECT kind,name,slice FROM declared_write WHERE (run,revision,task) = (?1,?2,?3) LIMIT ?4",
    )?;
    let mut rows = stmt.query(params![id.run, id.revision, id.task, count + 1])?;
    let mut scopes = Vec::with_capacity(count as usize);
    let key = |raw: &str| StableKey::new(raw).map_err(|_| CommandError::Format);
    while let Some(row) = rows.next()? {
        let kind: String = row.get(0)?;
        let name: String = row.get(1)?;
        let slice: String = row.get(2)?;
        scopes.push(match (kind.as_str(), slice.as_str()) {
            ("resource", "") => WriteScope::Resource(key(&name)?),
            ("asset", slice) => WriteScope::Asset {
                asset: key(&name)?,
                partition: (!slice.is_empty()).then(|| key(slice)).transpose()?,
            },
            _ => return Err(CommandError::Format),
        });
    }
    if scopes.len() != count as usize {
        return Err(CommandError::Format);
    }
    WriteSet::new(key(namespace)?, &scopes).map_err(|_| CommandError::Format)
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
