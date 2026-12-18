//! Discovery and audited exclusion-only resolution of unresolved writes.
use super::*;
use flow_model::{
    native_hold::{
        ExclusionReleaseRecord, ExclusionReleaseSelection, HoldDetails, HoldPage, HoldReason,
        HoldReleaseReceipt, HoldReleaseRecord, HoldSummary, StoppedAndAssessed,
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
        Ok(self.lookup_release(id)?.and_then(|(record, evidence)| {
            Some(HoldReleaseRecord {
                authority: record.authority,
                hold: record.hold,
                actor: record.actor,
                reason: record.reason,
                evidence: evidence?,
                receipt: record.receipt,
            })
        }))
    }

    pub fn lookup_exclusion_release(
        &self,
        id: &InvocationId,
    ) -> Result<Option<ExclusionReleaseRecord>> {
        Ok(self
            .lookup_release(id)?
            .and_then(|(record, evidence)| evidence.is_none().then_some(record)))
    }

    fn lookup_release(
        &self,
        id: &InvocationId,
    ) -> Result<Option<(ExclusionReleaseRecord, Option<String>)>> {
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
        let result = read_release(&tx, id, &self.deployment.namespace)?;
        tx.commit()?;
        Ok(result)
    }

    /// Trusted local operator only. Atomically remove exclusion while keeping
    /// the original attempt, result (if any), and every once-only guard intact.
    pub fn release_without_repeat(
        &mut self,
        request: &ExclusionReleaseSelection,
    ) -> Result<ExclusionReleaseRecord> {
        require(request.invocation.is_valid() && request.hold_generation > 0)?;
        self.write(|tx, authority| {
            if authority != &request.authority {
                return Err(Rejection::Stale.into());
            }
            let exact = |hold: &HoldDetails| {
                hold.summary.attempt == request.attempt.as_str()
                    && hold.summary.generation == request.hold_generation
            };
            let id = &request.invocation;
            if let Some((prior, evidence)) = read_release(tx, id, &authority.namespace)? {
                return if evidence.is_none()
                    && prior.authority == *authority
                    && exact(&prior.hold)
                    && prior.actor == request.actor
                    && prior.reason == request.reason
                {
                    Ok(prior)
                } else {
                    Err(Rejection::Conflict.into())
                };
            }
            let hold = read_details(tx, id, &authority.namespace, false)?
                .filter(exact)
                .ok_or(Rejection::Stale)?;
            if !once_recovery::can_release_without_repeat(tx, &hold)? {
                return Err(Rejection::Conflict.into());
            }
            let record = ExclusionReleaseRecord {
                authority: authority.clone(),
                receipt: HoldReleaseReceipt {
                    hold_generation: hold.summary.generation,
                    release_generation: write_scope::next_generation(tx)?,
                },
                hold,
                actor: request.actor.clone(),
                reason: request.reason.clone(),
            };
            append_release(tx, &record, None)?;
            Ok(record)
        })
    }

    /// Decide, without writing, whether `release_stopped_and_assessed` would
    /// definitively refuse this exact hold because of its route (for example a
    /// gated original, which keeps its own reconciliation and non-start
    /// lifecycle). Adapters call this before any external stop is recorded, so
    /// a refusal leaves no destination stop record behind. The route of an
    /// invocation is fixed at submission, so the answer cannot change later.
    /// `Ok(false)` is not authorization; the release still rechecks everything.
    pub fn assessed_release_route_refused(&self, hold: &HoldDetails) -> Result<bool> {
        if self.preview_check_refused(hold) {
            return Ok(true);
        }
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let refused = route_refused(&tx, &hold.summary.invocation)?;
        tx.commit()?;
        Ok(refused)
    }

    fn preview_check_refused(&self, hold: &HoldDetails) -> bool {
        #[cfg(target_os = "linux")]
        if self.deployment.namespace != local_preview::NAMESPACE
            && hold.summary.invocation.run == materialization::local_text_check::PREVIEW_CHECK_RUN
        {
            return true;
        }
        let _ = hold;
        false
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
        if self.preview_check_refused(&request.hold) {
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
            let receipt = HoldReleaseReceipt {
                hold_generation,
                release_generation,
            };
            append_release(
                tx,
                &assessed_record(request, receipt),
                Some(&request.evidence),
            )?;
            Ok(receipt)
        })
    }
}

fn append_release(
    conn: &Connection,
    record: &ExclusionReleaseRecord,
    evidence: Option<&str>,
) -> Result<()> {
    if conn.execute(
        "INSERT INTO hold_release VALUES (?1,?2,?3,?4,?5,?6,?7)",
        params![
            record.receipt.hold_generation,
            record.receipt.release_generation,
            record.authority.incarnation,
            record.actor.as_str(),
            record.reason.as_str(),
            evidence,
            release_digest(record, evidence),
        ],
    )? != 1
        || conn.execute(
            "UPDATE write_reservation SET released = 1 WHERE generation = ?1 AND released = 0",
            [record.receipt.hold_generation],
        )? != 1
    {
        return Err(CommandError::Format);
    }
    Ok(())
}

fn read_release(
    conn: &Connection,
    id: &InvocationId,
    namespace: &str,
) -> Result<Option<(ExclusionReleaseRecord, Option<String>)>> {
    let mut stmt = conn.prepare(&format!(
        "SELECT {AUDIT_COLUMNS} FROM write_reservation r
         LEFT JOIN hold_release h ON h.hold_generation = r.generation {JOINS}
         WHERE (r.run,r.revision,r.task) = (?1,?2,?3)"
    ))?;
    let mut rows = stmt.query(params![id.run, id.revision, id.task])?;
    match rows.next()? {
        None => Ok(None),
        Some(row) if row.get::<_, Option<i64>>(10)?.is_some() => {
            decode_release(conn, row, namespace).map(Some)
        }
        Some(row)
            if row.get::<_, bool>(17)?
                == (row.get::<_, Option<bool>>(8)?.unwrap_or(false)
                    || row.get::<_, bool>(20)?) =>
        {
            Ok(None)
        }
        Some(_) => Err(CommandError::Format),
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
    if route_refused_before_hold(conn, &wanted.summary.invocation)? {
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
            authority = ?2 AND actor = ?3 AND reason = ?4 AND evidence IS ?5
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

/// Routes that never take an assessed release, checked before the exact hold.
fn route_refused_before_hold(conn: &Connection, id: &InvocationId) -> Result<bool> {
    #[cfg(target_os = "linux")]
    if id.run.starts_with(super::mapped_admission::RUN_PREFIX)
        || id.run == super::preview_materialization::monthly::RUN
        || (id.run == super::preview_materialization::RUN
            && super::preview_materialization::closed(conn)?)
    {
        return Ok(true);
    }
    let _ = (conn, id);
    Ok(false)
}

/// Every route refusal `match_release` applies; a gated original is refused.
fn route_refused(conn: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(route_refused_before_hold(conn, id)? || super::protected::gated_route(conn, id)?)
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

fn decode_release(
    conn: &Connection,
    row: &Row<'_>,
    namespace: &str,
) -> Result<(ExclusionReleaseRecord, Option<String>)> {
    if !row.get::<_, bool>(17)?
        || !row.get::<_, bool>(18)?
        || !row.get::<_, bool>(19)?
        || row.get::<_, bool>(20)?
    {
        return Err(CommandError::Format);
    }
    let hold = details(conn, row, namespace, 16)?.ok_or(CommandError::Format)?;
    let receipt = HoldReleaseReceipt {
        hold_generation: hold.summary.generation,
        release_generation: row.get(10)?,
    };
    let evidence: Option<String> = row.get(14)?;
    let record = ExclusionReleaseRecord {
        authority: Deployment {
            namespace: namespace.to_owned(),
            incarnation: row.get(11)?,
        },
        hold,
        actor: StableKey::new(&row.get::<_, String>(12)?).map_err(|_| CommandError::Format)?,
        reason: StableKey::new(&row.get::<_, String>(13)?).map_err(|_| CommandError::Format)?,
        receipt,
    };
    let admissible = match evidence.as_deref() {
        Some(digest) => {
            valid_digest(digest) && !protected::gated_route(conn, &record.hold.summary.invocation)?
        }
        None => once_recovery::can_release_without_repeat(conn, &record.hold)?,
    };
    if !valid_key(&record.authority.incarnation)
        || !admissible
        || receipt.release_generation <= receipt.hold_generation
        || release_digest(&record, evidence.as_deref()) != row.get::<_, String>(15)?
    {
        return Err(CommandError::Format);
    }
    Ok((record, evidence))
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
    #[cfg(target_os = "linux")]
    if once_transferred && let Some(adopted) = adopted_details(conn, row, namespace)? {
        return Ok(Some(adopted));
    }
    details(conn, row, namespace, 10)
}

/// An ordinary once original that adopted its deliberate replacement's
/// accepted result keeps its historical hold for once-recovery history.
#[cfg(target_os = "linux")]
fn adopted_details(
    conn: &Connection,
    row: &Row<'_>,
    namespace: &str,
) -> Result<Option<HoldDetails>> {
    let (state, commit, attempt_state): (String, Option<String>, String) =
        (row.get(6)?, row.get(7)?, row.get(10)?);
    let Some(commit) = commit.filter(|_| {
        state == "accepted" && row.get::<_, Option<bool>>(8).ok().flatten() == Some(true)
    }) else {
        return Ok(None);
    };
    let generation: i64 = row.get(5)?;
    let reason: Option<String> = conn
        .query_row(
            "SELECT hold_reason FROM once_reconciliation
             WHERE hold_generation = ?1 AND commit_id = ?2 AND replacement_commit IS NOT NULL",
            params![generation, commit],
            |r| r.get(0),
        )
        .optional()?;
    let Some(reason) = reason else {
        return Ok(None);
    };
    let invocation = read_id(row)?;
    let attempt: String = row.get(3)?;
    let epoch: i64 = row.get(4)?;
    if attempt_state != "accepted" || !invocation.is_valid() || !valid_key(&attempt) || epoch != 1 {
        return Err(CommandError::Format);
    }
    let reason = match reason.as_str() {
        "unresolved" => HoldReason::PriorDispatchUnresolved,
        "cancelled" => HoldReason::CancelledAfterAdmission,
        _ => return Err(CommandError::Format),
    };
    Ok(Some(HoldDetails {
        writes: read_writes(conn, &invocation, namespace, row.get(9)?)?,
        summary: HoldSummary {
            invocation,
            attempt,
            epoch,
            generation,
            reason,
        },
    }))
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
    let receipt = HoldReleaseReceipt {
        hold_generation: request.hold.summary.generation,
        release_generation,
    };
    release_digest(&assessed_record(request, receipt), Some(&request.evidence))
}

fn assessed_record(
    request: &StoppedAndAssessed,
    receipt: HoldReleaseReceipt,
) -> ExclusionReleaseRecord {
    ExclusionReleaseRecord {
        authority: request.deployment.clone(),
        hold: request.hold.clone(),
        actor: request.actor.clone(),
        reason: request.reason.clone(),
        receipt,
    }
}

fn release_digest(record: &ExclusionReleaseRecord, evidence: Option<&str>) -> String {
    use std::fmt::Write as _;
    let hold = &record.hold.summary;
    let (state, commit) = match &hold.reason {
        HoldReason::PriorDispatchUnresolved => ("held", ""),
        HoldReason::CancelledAfterAdmission => ("cancel_held", ""),
        HoldReason::AcceptedFailure { commit } => ("accepted_failure", commit.as_str()),
    };
    let domain = if evidence.is_some() {
        "rustflow/sqlite-hold-release/v1"
    } else {
        "rustflow/sqlite-release-without-repeat/v1"
    };
    let mut binding = format!(
        "{domain}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{}\0{state}\0{commit}\0{}\0{}\0{}",
        record.authority.namespace,
        record.authority.incarnation,
        hold.invocation.run,
        hold.invocation.revision,
        hold.invocation.task,
        hold.attempt,
        hold.epoch,
        hold.generation,
        record.hold.writes.namespace().as_str(),
        record.receipt.release_generation,
        record.actor.as_str(),
        record.reason.as_str(),
        evidence.unwrap_or(""),
    );
    for scope in record.hold.writes.scopes() {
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
