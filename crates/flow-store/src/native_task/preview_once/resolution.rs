//! Manual resolution of a held ordinary once-only invocation: reconcile its
//! completed result without executing it again, or run the one deliberate
//! replacement recorded for its hold and adopt that replacement's accepted
//! result. Neither stops an old process or proves what it did.
use super::*;
use crate::native_task::scheduled_once;
use flow_model::{
    identity::blob_digest,
    native_hold::{HoldDetails, HoldReason, HoldSummary},
    native_task::{PredecessorEvidence, Receipt},
    once_recovery::OnceRecoveryRequest,
    protected_admission::StableKey,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};

/// The only run that holds deliberate replacements of ordinary once tasks.
/// A replacement keeps the original revision and task name.
pub const REPEAT_RUN: &str = "local-preview-repeat-v1";

/// Exact operator selection and confirmed result of one held invocation on
/// the ordinary once route (an original or its deliberate replacement).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnceReconcileRequest {
    pub authority: Deployment,
    pub invocation: InvocationId,
    pub attempt: String,
    pub hold_generation: i64,
    /// The task's result as confirmed by the operator: null, bool or integer.
    pub value: ReturnValue,
    pub actor: StableKey,
    pub reason: StableKey,
}

/// Retained resolution of an ordinary once hold. `replacement` is present
/// when the original adopted the accepted result of its deliberate replacement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnceReconciliationRecord {
    pub authority: Deployment,
    pub original: HoldDetails,
    pub actor: StableKey,
    pub reason: StableKey,
    pub resolution_generation: i64,
    pub receipt: Receipt,
    pub value: ReturnValue,
    pub replacement: Option<Receipt>,
}

impl OnceReconciliationRecord {
    fn selected_by(&self, request: &OnceReconcileRequest) -> bool {
        let hold = &self.original.summary;
        self.authority == request.authority
            && hold.invocation == request.invocation
            && hold.attempt == request.attempt
            && hold.generation == request.hold_generation
            && self.value == request.value
            && self.actor == request.actor
            && self.reason == request.reason
            && self.replacement.is_none()
    }
}

/// The derived replacement identity for an ordinary once original: the
/// preview replacement run, or the scheduled replacement of a trigger run.
pub fn replacement_id(original: &InvocationId) -> InvocationId {
    scheduled_once::scheduled_replacement_id(original).unwrap_or_else(|| InvocationId {
        run: REPEAT_RUN.into(),
        revision: original.revision.clone(),
        task: original.task.clone(),
    })
}

/// The original run of an ordinary once replacement identity.
fn original_run(replacement: &InvocationId) -> Option<String> {
    if replacement.run == REPEAT_RUN {
        return Some(RUN.into());
    }
    scheduled_once::scheduled_original_id(replacement).map(|original| original.run)
}

/// An original on either ordinary once route: the preview scalar route or a
/// bound schedule-admitted root.
pub(in crate::native_task) fn is_ordinary_once(tx: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(is_preview_once(tx, id)? || scheduled_once::is_scheduled_once(tx, id)?)
}

impl SqliteTaskStore {
    /// Trusted operator command. Records the operator-confirmed result of a
    /// held ordinary once invocation as its accepted outcome in one native
    /// transaction, with actor, reason, original attempt, scopes and a new
    /// resolution generation. Nothing is executed. Exact replay returns the
    /// retained record; any other selection of a resolved hold conflicts.
    pub fn reconcile_preview_once(
        &mut self,
        request: &OnceReconcileRequest,
    ) -> Result<OnceReconciliationRecord> {
        let id = &request.invocation;
        require(
            id.is_valid()
                && valid_key(&request.attempt)
                && request.hold_generation > 0
                && matches!(
                    request.value,
                    ReturnValue::Null | ReturnValue::Bool(_) | ReturnValue::Integer(_)
                ),
        )?;
        self.write(|tx, authority| {
            if authority != &request.authority {
                return Err(Rejection::Stale.into());
            }
            let namespace = &authority.namespace;
            if let Some(prior) = read_record(tx, namespace, id)? {
                return if prior.selected_by(request) {
                    Ok(prior)
                } else {
                    Err(Rejection::Conflict.into())
                };
            }
            let preview = namespace == NAMESPACE;
            let replacement_of = match id.run.as_str() {
                RUN if preview && is_preview_once(tx, id)? => None,
                REPEAT_RUN if preview => {
                    Some(replaced_original(tx, id)?.ok_or(Rejection::Conflict)?)
                }
                _ if !preview && scheduled_once::is_scheduled_once(tx, id)? => None,
                run if !preview && run.starts_with(scheduled_once::SCHEDULED_REPEAT_PREFIX) => {
                    Some(replaced_original(tx, id)?.ok_or(Rejection::Conflict)?)
                }
                _ => return Err(Rejection::Conflict.into()),
            };
            let hold = hold::read_details(tx, id, namespace, false)?.ok_or(Rejection::Stale)?;
            let summary = &hold.summary;
            if summary.attempt != request.attempt || summary.generation != request.hold_generation {
                return Err(Rejection::Stale.into());
            }
            let hold_reason = match summary.reason {
                HoldReason::PriorDispatchUnresolved => "unresolved",
                HoldReason::CancelledAfterAdmission => "cancelled",
                // An accepted failure is an immutable outcome.
                HoldReason::AcceptedFailure { .. } => return Err(Rejection::Conflict.into()),
            };
            match &replacement_of {
                // A recorded deliberate repeat owns the next step of this hold.
                None if decided(tx, summary.generation)? => {
                    return Err(Rejection::Conflict.into());
                }
                Some((_, attempt)) if attempt != &summary.attempt => {
                    return Err(Rejection::Conflict.into());
                }
                _ => (),
            }
            let bundle = ResultBundle::new(
                namespace,
                ProposedOutcome::Succeeded {
                    returned: Some(request.value.clone()),
                    outputs: vec![],
                    checks: vec![],
                },
            )
            .map_err(|_| Rejection::Invalid)?;
            require(bundle.is_inline_ordinary())?;
            let commit = blob_digest(
                format!(
                    "rustflow/once-reconcile/v1\0{namespace}\0{}\0{}",
                    summary.attempt, summary.generation
                )
                .as_bytes(),
            );
            let generation = write_scope::next_generation(tx)?;
            accept(
                tx,
                summary,
                &commit,
                &bundle.outcome_digest(),
                bundle.canonical_bytes(),
            )?;
            if tx.execute(
                "UPDATE write_reservation SET released = 1 WHERE generation = ?1 AND released = 0",
                [summary.generation],
            )? != 1
            {
                return Err(CommandError::Format);
            }
            insert_record(
                tx,
                &RecordRow {
                    hold: &hold,
                    hold_reason,
                    generation,
                    commit: &commit,
                    incarnation: &authority.incarnation,
                    actor: request.actor.as_str(),
                    reason: request.reason.as_str(),
                    replacement_commit: None,
                },
            )?;
            if let Some((_, attempt)) = &replacement_of {
                adopt(tx, authority, attempt, &commit)?;
            }
            read_record(tx, namespace, id)?.ok_or(CommandError::Format)
        })
    }

    /// Passive history, including after the original was resolved.
    pub fn lookup_once_reconciliation(
        &self,
        id: &InvocationId,
    ) -> Result<Option<OnceReconciliationRecord>> {
        require(id.is_valid())?;
        let tx = self.conn.unchecked_transaction()?;
        let current: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM deployment WHERE singleton = 1 AND namespace = ?1 AND incarnation = ?2)",
            params![self.deployment.namespace, self.deployment.incarnation],
            |r| r.get(0),
        )?;
        if !current {
            return Err(Rejection::Inactive.into());
        }
        let record = read_record(&tx, &self.deployment.namespace, id)?;
        tx.commit()?;
        Ok(record)
    }

    /// Recorded, not yet used deliberate repeats of ordinary once originals.
    /// Each names the derived replacement; listing grants nothing.
    pub fn pending_preview_once_repeats(&self) -> Result<Vec<OnceRecoveryRequest>> {
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let mut stmt = tx.prepare(
            "SELECT r.run, r.revision, r.task FROM once_recovery o
             JOIN write_reservation r ON r.generation = o.hold_generation
             WHERE r.run = ?1 AND o.run = ?2
               AND NOT EXISTS (SELECT 1 FROM once_recovery_use u WHERE u.hold_generation = o.hold_generation)
             ORDER BY o.hold_generation LIMIT ?3",
        )?;
        let ids = stmt
            .query_map(params![RUN, REPEAT_RUN, ROUTE_TASKS], read_id)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut pending = Vec::with_capacity(ids.len());
        for id in ids {
            pending.push(
                super::once_recovery::read_audit(&tx, &self.deployment.namespace, &id)?
                    .ok_or(CommandError::Format)?,
            );
        }
        drop(stmt);
        tx.commit()?;
        Ok(pending)
    }

    /// The original's accepted required predecessors: the exact pinned inputs
    /// of its deliberate replacement.
    pub fn preview_once_replacement_inputs(
        &self,
        original: &InvocationId,
    ) -> Result<Vec<PredecessorEvidence>> {
        require(original.is_valid() && original.run == RUN)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        require(is_preview_once(&tx, original)?)?;
        let stored = read_invocation(&tx, original)?.ok_or(Rejection::Stale)?;
        let inputs = predecessors::successful(&tx, original, &stored.predecessors)?
            .ok_or(CommandError::Format)?;
        tx.commit()?;
        Ok(inputs)
    }
}

/// Before recording a deliberate repeat of an ordinary once original,
/// submit its derived gated replacement in the same writer transaction.
/// Other routes may never name the reserved replacement run.
pub(in crate::native_task) fn prepare_replacement(
    tx: &Connection,
    request: &OnceRecoveryRequest,
) -> Result<()> {
    let original = &request.original.summary.invocation;
    if !is_ordinary_once(tx, original)? {
        return if original_run(&request.replacement).is_some() {
            Err(Rejection::Conflict.into())
        } else {
            Ok(())
        };
    }
    // An accepted failure is immutable: the replacement could not feed it.
    if request.replacement != replacement_id(original)
        || matches!(
            request.original.summary.reason,
            HoldReason::AcceptedFailure { .. }
        )
    {
        return Err(Rejection::Conflict.into());
    }
    // A run-wide cancellation fences the cancelled run against restarting
    // work; its replacement is the same work.
    if run_cancelled(tx, original)? {
        return Err(Rejection::Conflict.into());
    }
    let replacement = &request.replacement;
    if read_invocation(tx, replacement)?.is_some() {
        return Ok(());
    }
    let stored = read_invocation(tx, original)?.ok_or(Rejection::Stale)?;
    let source = &stored.invocation;
    if tx.execute(
        "INSERT INTO invocation (run, revision, task, definition, inputs, output_contract,
            retry_safe, predecessors, scope_count, gated_dispatch, once_only)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, '[]', ?7, 1, 1)",
        params![
            replacement.run,
            replacement.revision,
            replacement.task,
            source.definition,
            source.inputs,
            source.output_contract,
            request.original.writes.scopes().len() as i64,
        ],
    )? != 1
    {
        return Err(CommandError::Format);
    }
    write_scope::declare(tx, replacement, &request.original.writes)
}

fn run_cancelled(tx: &Connection, original: &InvocationId) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM preview_run_cancellation WHERE (run, revision) = (?1, ?2))",
        params![original.run, original.revision],
        |row| row.get(0),
    )?)
}

/// Accepting a deliberate replacement's success also accepts its ordinary
/// original with the same result, in the same transaction. False means the
/// fence is not an ordinary once replacement.
pub(in crate::native_task) fn adopt(
    tx: &Connection,
    authority: &Deployment,
    replacement_attempt: &str,
    replacement_commit: &str,
) -> Result<bool> {
    let replacement = tx
        .query_row(
            "SELECT run, revision, task FROM attempt WHERE id = ?1",
            [replacement_attempt],
            read_id,
        )
        .optional()?;
    let Some((replacement, original_run)) =
        replacement.and_then(|id| original_run(&id).map(|run| (id, run)))
    else {
        return Ok(false);
    };
    let row = tx
        .query_row(
            "SELECT r.run, r.revision, r.task, u.hold_generation, a.id, r.epoch, o.actor, o.reason, i.state
             FROM once_recovery_use u JOIN once_recovery o USING (hold_generation)
             JOIN write_reservation r ON r.generation = u.hold_generation
             JOIN attempt a ON (a.run, a.revision, a.task, a.epoch) = (r.run, r.revision, r.task, r.epoch)
             JOIN invocation i ON (i.run, i.revision, i.task) = (r.run, r.revision, r.task)
             WHERE u.replacement_attempt = ?1 AND r.run = ?2 AND o.run = ?3",
            params![replacement_attempt, original_run, replacement.run],
            |row| {
                Ok((
                    row.get::<_, i64>(3)?,
                    read_id(row)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, String>(7)?,
                    row.get::<_, String>(8)?,
                ))
            },
        )
        .optional()?;
    let Some((generation, original, attempt, epoch, actor, reason, state)) = row else {
        return Ok(false);
    };
    let hold_reason = match state.as_str() {
        "held" => "unresolved",
        "cancel_held" => "cancelled",
        _ => return Err(CommandError::Format),
    };
    let (digest, bundle): (String, Vec<u8>) = tx.query_row(
        "SELECT digest, bundle FROM accepted WHERE commit_id = ?1 AND succeeded = 1
            AND bundle IS NOT NULL AND (run, revision, task) = (?2, ?3, ?4)",
        params![
            replacement_commit,
            replacement.run,
            original.revision,
            original.task
        ],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let count: i64 = tx.query_row(
        "SELECT scope_count FROM invocation WHERE (run, revision, task) = (?1, ?2, ?3)",
        params![original.run, original.revision, original.task],
        |row| row.get(0),
    )?;
    let writes = hold::read_writes(tx, &original, &authority.namespace, count)?;
    let hold = HoldDetails {
        summary: HoldSummary {
            invocation: original,
            attempt,
            epoch,
            generation,
            reason: if hold_reason == "cancelled" {
                HoldReason::CancelledAfterAdmission
            } else {
                HoldReason::PriorDispatchUnresolved
            },
        },
        writes,
    };
    let commit = blob_digest(format!("rustflow/once-adopt/v1\0{replacement_commit}").as_bytes());
    let resolution = write_scope::next_generation(tx)?;
    accept(tx, &hold.summary, &commit, &digest, &bundle)?;
    insert_record(
        tx,
        &RecordRow {
            hold: &hold,
            hold_reason,
            generation: resolution,
            commit: &commit,
            incarnation: &authority.incarnation,
            actor: &actor,
            reason: &reason,
            replacement_commit: Some(replacement_commit),
        },
    )?;
    Ok(true)
}

/// Accept a held attempt with an exact inline result. The caller has
/// selected the exact live or transferred hold and allocates its audit.
fn accept(
    tx: &Connection,
    hold: &HoldSummary,
    commit: &str,
    digest: &str,
    bundle: &[u8],
) -> Result<()> {
    let id = &hold.invocation;
    if !valid_key(commit)
        || tx.execute(
            "INSERT INTO accepted (commit_id, run, revision, task, epoch, succeeded, digest, bundle, bundled)
             VALUES (?1, ?2, ?3, ?4, ?5, 1, ?6, ?7, 1)",
            params![commit, id.run, id.revision, id.task, hold.epoch, digest, bundle],
        )? != 1
        || tx.execute(
            "UPDATE attempt SET state = 'accepted' WHERE id = ?1 AND state = 'held'
                AND (run, revision, task, epoch) = (?2, ?3, ?4, ?5)",
            params![hold.attempt, id.run, id.revision, id.task, hold.epoch],
        )? != 1
        || tx.execute(
            "UPDATE invocation SET state = 'accepted' WHERE (run, revision, task, epoch) = (?1, ?2, ?3, ?4)
                AND state IN ('held', 'cancel_held')",
            params![id.run, id.revision, id.task, hold.epoch],
        )? != 1
    {
        return Err(CommandError::Format);
    }
    Ok(())
}

/// The original of a replacement hold and the replacement attempt that used
/// the recorded decision.
fn replaced_original(tx: &Connection, id: &InvocationId) -> Result<Option<(InvocationId, String)>> {
    let Some(run) = original_run(id) else {
        return Ok(None);
    };
    Ok(tx
        .query_row(
            "SELECT r.run, r.revision, r.task, u.replacement_attempt FROM once_recovery o
             JOIN once_recovery_use u USING (hold_generation)
             JOIN write_reservation r ON r.generation = o.hold_generation
             WHERE (o.run, o.revision, o.task) = (?1, ?2, ?3) AND r.run = ?4",
            params![id.run, id.revision, id.task, run],
            |row| Ok((read_id(row)?, row.get(3)?)),
        )
        .optional()?)
}

fn decided(tx: &Connection, hold_generation: i64) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM once_recovery WHERE hold_generation = ?1)",
        [hold_generation],
        |row| row.get(0),
    )?)
}

struct RecordRow<'a> {
    hold: &'a HoldDetails,
    hold_reason: &'a str,
    generation: i64,
    commit: &'a str,
    incarnation: &'a str,
    actor: &'a str,
    reason: &'a str,
    replacement_commit: Option<&'a str>,
}

fn insert_record(tx: &Connection, row: &RecordRow<'_>) -> Result<()> {
    if tx.execute(
        "INSERT INTO once_reconciliation VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
        params![
            row.hold.summary.generation,
            row.generation,
            row.commit,
            row.incarnation,
            row.actor,
            row.reason,
            row.hold_reason,
            row.replacement_commit,
            audit_digest(row)?,
        ],
    )? != 1
    {
        return Err(CommandError::Format);
    }
    Ok(())
}

fn audit_digest(row: &RecordRow<'_>) -> Result<String> {
    let summary = &row.hold.summary;
    let writes: Vec<_> = row
        .hold
        .writes
        .scopes()
        .iter()
        .map(|scope| match scope {
            WriteScope::Asset { asset, partition } => (
                "asset",
                asset.as_str(),
                partition.as_ref().map(StableKey::as_str),
            ),
            WriteScope::Resource(key) => ("resource", key.as_str(), None),
        })
        .collect();
    let bytes = serde_json::to_vec(&(
        "rustflow/once-reconciliation/v1",
        row.hold.writes.namespace().as_str(),
        row.incarnation,
        (
            &summary.invocation,
            &summary.attempt,
            summary.epoch,
            summary.generation,
        ),
        row.hold_reason,
        writes,
        row.generation,
        row.commit,
        row.actor,
        row.reason,
        row.replacement_commit,
    ))
    .map_err(|_| CommandError::Format)?;
    Ok(blob_digest(&bytes))
}

pub(in crate::native_task) fn read_record(
    conn: &Connection,
    namespace: &str,
    id: &InvocationId,
) -> Result<Option<OnceReconciliationRecord>> {
    let row = conn
        .query_row(
            "SELECT x.hold_generation, x.resolution_generation, x.commit_id, x.authority, x.actor,
                x.reason, x.hold_reason, x.replacement_commit, x.audit_digest, t.id, r.epoch,
                i.scope_count, r.released
             FROM once_reconciliation x JOIN write_reservation r ON r.generation = x.hold_generation
             JOIN attempt t USING (run, revision, task, epoch)
             JOIN invocation i USING (run, revision, task)
             WHERE (r.run, r.revision, r.task) = (?1, ?2, ?3)",
            params![id.run, id.revision, id.task],
            |row| {
                Ok((
                    (row.get::<_, i64>(0)?, row.get::<_, i64>(1)?),
                    (row.get::<_, String>(2)?, row.get::<_, String>(3)?),
                    (row.get::<_, String>(4)?, row.get::<_, String>(5)?),
                    row.get::<_, String>(6)?,
                    row.get::<_, Option<String>>(7)?,
                    row.get::<_, String>(8)?,
                    (row.get::<_, String>(9)?, row.get::<_, i64>(10)?),
                    row.get::<_, i64>(11)?,
                    row.get::<_, bool>(12)?,
                ))
            },
        )
        .optional()?;
    let Some((
        (generation, resolution),
        (commit, incarnation),
        (actor, reason),
        hold_reason,
        replacement_commit,
        digest,
        (attempt, epoch),
        count,
        released,
    )) = row
    else {
        return Ok(None);
    };
    let reason_kind = match hold_reason.as_str() {
        "unresolved" => HoldReason::PriorDispatchUnresolved,
        "cancelled" => HoldReason::CancelledAfterAdmission,
        _ => return Err(CommandError::Format),
    };
    let key = |raw: &str| StableKey::new(raw).map_err(|_| CommandError::Format);
    let hold = HoldDetails {
        summary: HoldSummary {
            invocation: id.clone(),
            attempt,
            epoch,
            generation,
            reason: reason_kind,
        },
        writes: hold::read_writes(conn, id, namespace, count)?,
    };
    let expected = audit_digest(&RecordRow {
        hold: &hold,
        hold_reason: &hold_reason,
        generation: resolution,
        commit: &commit,
        incarnation: &incarnation,
        actor: &actor,
        reason: &reason,
        replacement_commit: replacement_commit.as_deref(),
    })?;
    let receipt = lookup(conn, namespace, &commit)?.ok_or(CommandError::Format)?;
    let bundle =
        SqliteTaskStore::read_bundle_at(conn, namespace, &commit)?.ok_or(CommandError::Format)?;
    let value = match bundle.proposal() {
        ProposedOutcome::Succeeded {
            returned:
                Some(value @ (ReturnValue::Null | ReturnValue::Bool(_) | ReturnValue::Integer(_))),
            outputs,
            checks,
        } if outputs.is_empty() && checks.is_empty() => value.clone(),
        _ => return Err(CommandError::Format),
    };
    let replacement = replacement_commit
        .map(|commit| {
            let receipt = lookup(conn, namespace, &commit)?.ok_or(CommandError::Format)?;
            let invocation = &receipt.completion.fence.invocation;
            if invocation != &replacement_id(id)
                || receipt.completion.outcome != bundle.outcome_digest()
            {
                return Err(CommandError::Format);
            }
            Ok(receipt)
        })
        .transpose()?;
    if digest != expected
        || !released
        || receipt.completion.fence.invocation != *id
        || receipt.completion.fence.attempt != hold.summary.attempt
        || receipt.completion.status != OutcomeStatus::Succeeded
        || resolution <= generation
        || (replacement.is_some()
            && id.run != RUN
            && !id
                .run
                .starts_with(flow_model::native_task::TRIGGER_RUN_PREFIX))
    {
        return Err(CommandError::Format);
    }
    Ok(Some(OnceReconciliationRecord {
        authority: Deployment {
            namespace: namespace.into(),
            incarnation,
        },
        original: hold,
        actor: key(&actor)?,
        reason: key(&reason)?,
        resolution_generation: resolution,
        receipt,
        value,
        replacement,
    }))
}

/// Restore and integrity check: every reconciliation is a readable record,
/// and every accepted original of a used ordinary repeat adopted its
/// replacement's exact result.
#[cfg(target_os = "linux")]
pub(in crate::native_task) fn validate_history(conn: &Connection, namespace: &str) -> Result<()> {
    let mut stmt = conn.prepare(
        "SELECT r.run, r.revision, r.task FROM once_reconciliation x
         JOIN write_reservation r ON r.generation = x.hold_generation",
    )?;
    for id in stmt.query_map([], read_id)? {
        read_record(conn, namespace, &id?)?.ok_or(CommandError::Format)?;
    }
    let invalid: bool = conn.query_row(
        "SELECT EXISTS (
            SELECT 1 FROM once_recovery_use u JOIN write_reservation r ON r.generation = u.hold_generation
            JOIN accepted a ON (a.run, a.revision, a.task) = (r.run, r.revision, r.task)
            LEFT JOIN once_reconciliation x ON x.commit_id = a.commit_id
            LEFT JOIN accepted rep ON rep.commit_id = x.replacement_commit
            LEFT JOIN attempt t ON t.id = u.replacement_attempt
            WHERE a.succeeded = 1 AND (x.commit_id IS NULL OR rep.commit_id IS NULL
                OR (t.run, t.revision, t.task, t.epoch) IS NOT (rep.run, rep.revision, rep.task, rep.epoch)
                OR rep.digest <> a.digest OR rep.bundle IS NOT a.bundle)
            UNION ALL SELECT 1 FROM once_reconciliation x
            LEFT JOIN once_recovery_use u ON u.hold_generation = x.hold_generation
            WHERE (x.replacement_commit IS NULL) != (u.hold_generation IS NULL)
            UNION ALL SELECT 1 FROM invocation i
            WHERE (i.run = ?1 OR i.run GLOB 'trigger-repeat-v1:*') AND NOT EXISTS (
                SELECT 1 FROM once_recovery o WHERE (o.run, o.revision, o.task) = (i.run, i.revision, i.task))
        )",
        [REPEAT_RUN],
        |row| row.get(0),
    )?;
    if invalid {
        return Err(CommandError::Format);
    }
    Ok(())
}
