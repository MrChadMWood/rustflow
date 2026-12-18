//! Manual resolution of a held declared once-only task on the unconfigured
//! scalar PostgreSQL preview, with the same rules as SQLite: reconcile its
//! completed result without executing it again, or run the one deliberate
//! replacement recorded for its hold and adopt that replacement's accepted
//! result. Neither stops an old process or proves what it did.
use super::*;
use flow_model::{
    identity::blob_digest,
    native_hold::{HoldDetails, HoldReason, HoldSummary},
    once_recovery::OnceRecoveryRequest,
    protected_admission::{StableKey, WriteScope},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::local_preview::{NAMESPACE, ROUTE_TASKS, RUN};
pub use flow_store::native_task::{
    ONCE_REPEAT_RUN as REPEAT_RUN, OnceReconcileRequest, OnceReconciliationRecord,
    once_replacement_id as replacement_id,
};

impl PostgresTasks {
    /// Trusted operator command. Records the operator-confirmed result of a
    /// held ordinary once invocation (an original or its deliberate
    /// replacement) as its accepted outcome in one transaction, with actor,
    /// reason, original attempt, scopes and a new resolution generation.
    /// Nothing is executed and the once guards stay. Exact replay returns the
    /// retained record; any other selection of a resolved hold conflicts.
    pub fn reconcile_preview_once(
        &mut self,
        request: &OnceReconcileRequest,
    ) -> Result<OnceReconciliationRecord, Error> {
        let id = &request.invocation;
        validate(
            id.is_valid()
                && valid_key(&request.attempt)
                && request.hold_generation > 0
                && self.deployment.namespace == NAMESPACE
                && matches!(
                    request.value,
                    ReturnValue::Null | ReturnValue::Bool(_) | ReturnValue::Integer(_)
                ),
        )?;
        if request.authority != self.deployment {
            return Err(Rejection::Stale.into());
        }
        self.command(|tx| {
            let authority = &self.deployment;
            let namespace = &authority.namespace;
            // Serialize with claims, expiry, cancellation, release and
            // repeat decisions on the same invocation.
            lock_invocation(tx, id)?.ok_or(Rejection::Stale)?;
            if let Some(prior) = read_record(tx, authority, id)? {
                return if selected_by(&prior, request) {
                    Ok(prior)
                } else {
                    Err(Rejection::Conflict.into())
                };
            }
            let replacement_of = match id.run.as_str() {
                RUN if is_preview_once(tx, id)? => None,
                REPEAT_RUN => Some(replaced_original(tx, id)?.ok_or(Rejection::Conflict)?),
                _ => return Err(Rejection::Conflict.into()),
            };
            if let Some((original, _)) = &replacement_of {
                lock_invocation(tx, original)?.ok_or(Error::Invariant)?;
            }
            let hold = hold::details(tx, namespace, id, false)?.ok_or(Rejection::Stale)?;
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
            validate(bundle.is_inline_ordinary())?;
            let commit = blob_digest(
                format!(
                    "rustflow/once-reconcile/v1\0{namespace}\0{}\0{}",
                    summary.attempt, summary.generation
                )
                .as_bytes(),
            );
            let generation = next_generation(tx)?;
            accept(
                tx,
                summary,
                &commit,
                &bundle.outcome_digest(),
                bundle.canonical_bytes(),
            )?;
            if tx.execute(
                "UPDATE flow_native_v1.write_reservation SET released = true
                 WHERE generation = $1 AND NOT released",
                &[&summary.generation],
            )? != 1
            {
                return Err(Error::Invariant);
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
            if let Some((_, attempt)) = &replacement_of
                && !adopt(tx, authority, attempt, &commit)?
            {
                return Err(Error::Invariant);
            }
            read_record(tx, authority, id)?.ok_or(Error::Invariant)
        })
    }

    /// Passive history, including after the original was resolved.
    pub fn lookup_once_reconciliation(
        &self,
        id: &InvocationId,
    ) -> Result<Option<OnceReconciliationRecord>, Error> {
        validate(id.is_valid())?;
        self.inspect(|tx| read_record(tx, &self.deployment, id))
    }

    /// Recorded, not yet used deliberate repeats of ordinary once originals.
    /// Each names the derived replacement; listing grants nothing.
    pub fn pending_preview_once_repeats(&self) -> Result<Vec<OnceRecoveryRequest>, Error> {
        self.inspect(|tx| {
            require_active_snapshot(tx)?;
            let rows = tx.query(
                "SELECT r.run, r.revision, r.task FROM flow_native_v1.once_recovery o
                 JOIN flow_native_v1.write_reservation r ON r.generation = o.hold_generation
                 WHERE r.run = $1 AND o.run = $2
                   AND NOT EXISTS (SELECT 1 FROM flow_native_v1.once_recovery_use u
                                   WHERE u.hold_generation = o.hold_generation)
                 ORDER BY o.hold_generation LIMIT $3",
                &[&RUN, &REPEAT_RUN, &i64::from(ROUTE_TASKS)],
            )?;
            let mut pending = Vec::with_capacity(rows.len());
            for row in &rows {
                let id = invocation_id(row);
                validate(id.is_valid())?;
                pending.push(
                    once_recovery::read_audit(tx, &self.deployment.namespace, &id)?
                        .ok_or(Error::Invariant)?,
                );
            }
            Ok(pending)
        })
    }

    /// The original's accepted required predecessors: the exact pinned inputs
    /// of its deliberate replacement.
    pub fn preview_once_replacement_inputs(
        &self,
        original: &InvocationId,
    ) -> Result<Vec<PredecessorEvidence>, Error> {
        validate(original.is_valid() && original.run == RUN)?;
        self.inspect(|tx| {
            require_active_snapshot(tx)?;
            validate(is_preview_once(tx, original)?)?;
            let stored = read_invocation(tx, original, false)?.ok_or(Rejection::Stale)?;
            predecessors::successful(tx, original, &stored.predecessors)?.ok_or(Error::Invariant)
        })
    }
}

fn selected_by(record: &OnceReconciliationRecord, request: &OnceReconcileRequest) -> bool {
    let hold = &record.original.summary;
    record.authority == request.authority
        && hold.invocation == request.invocation
        && hold.attempt == request.attempt
        && hold.generation == request.hold_generation
        && record.value == request.value
        && record.actor == request.actor
        && record.reason == request.reason
        && record.replacement.is_none()
}

/// Exact declared once invocation on the ungated local-preview route.
pub(super) fn is_preview_once(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
) -> Result<bool, Error> {
    if id.run != RUN {
        return Ok(false);
    }
    Ok(tx
        .query_opt(
            "SELECT once_only AND NOT gated_dispatch AND scope_count > 0
             FROM flow_native_v1.invocation WHERE (run, revision, task) = ($1, $2, $3)",
            &params(id),
        )?
        .map(|row| row.try_get::<_, bool>(0))
        .transpose()?
        .unwrap_or(false))
}

/// Whether a run-wide cancellation intent is recorded for the preview.
pub(super) fn run_cancelled(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    Ok(tx
        .query_opt(
            "SELECT 1 FROM flow_native_v1.local_preview_v1
             WHERE singleton AND run_cancel_requested_ms IS NOT NULL",
            &[],
        )?
        .is_some())
}

/// Before recording a deliberate repeat of an ordinary once original,
/// submit its derived gated replacement in the same writer transaction.
/// Other routes may never name the reserved replacement run. The caller
/// holds no invocation lock yet; this locks the original first.
pub(super) fn prepare_replacement(
    tx: &mut Transaction<'_>,
    request: &OnceRecoveryRequest,
) -> Result<(), Error> {
    let original = &request.original.summary.invocation;
    if !is_preview_once(tx, original)? {
        return if request.replacement.run == REPEAT_RUN {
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
    let stored = lock_invocation(tx, original)?.ok_or(Rejection::Stale)?;
    // A run-wide cancellation fences the cancelled run against restarting
    // work; its replacement is the same work. Read after the lock so a
    // concurrent cancellation that locked the original first is visible.
    if run_cancelled(tx)? {
        return Err(Rejection::Conflict.into());
    }
    let replacement = &request.replacement;
    if read_invocation(tx, replacement, false)?.is_some() {
        return Ok(());
    }
    let replacement = Invocation {
        id: replacement.clone(),
        ..stored.invocation.clone()
    };
    if !placement::submit_bound_any(
        tx,
        &replacement,
        None,
        &[],
        Some(&request.original.writes),
        None,
        Some(placement::CompletionPin::Once { gated: true }),
    )? {
        return Err(Error::Invariant);
    }
    Ok(())
}

/// Accepting a deliberate replacement's success also accepts its ordinary
/// original with the same result, in the same transaction. False means the
/// fence is not an ordinary once replacement.
pub(super) fn adopt(
    tx: &mut impl TransactionSql,
    authority: &Deployment,
    replacement_attempt: &str,
    replacement_commit: &str,
) -> Result<bool, Error> {
    let Some(row) = tx.query_opt(
        "SELECT r.run, r.revision, r.task, u.hold_generation, a.id, a.epoch, o.actor, o.reason, i.state
         FROM flow_native_v1.once_recovery_use u
         JOIN flow_native_v1.once_recovery o USING (hold_generation)
         JOIN flow_native_v1.write_reservation r ON r.generation = u.hold_generation
         JOIN flow_native_v1.attempt a ON (a.run, a.revision, a.task, a.epoch) = (r.run, r.revision, r.task, r.epoch)
         JOIN flow_native_v1.invocation i ON (i.run, i.revision, i.task) = (r.run, r.revision, r.task)
         WHERE u.replacement_attempt = $1 AND r.run = $2 AND o.run = $3",
        &[&replacement_attempt, &RUN, &REPEAT_RUN],
    )?
    else {
        return Ok(false);
    };
    let original = invocation_id(&row);
    let generation: i64 = row.try_get(3)?;
    let (attempt, epoch): (String, i64) = (row.try_get(4)?, row.try_get(5)?);
    let (actor, reason): (String, String) = (row.try_get(6)?, row.try_get(7)?);
    let (hold_reason, reason_kind) = match row.try_get::<_, &str>(8)? {
        "held" => ("unresolved", HoldReason::PriorDispatchUnresolved),
        "cancel_held" => ("cancelled", HoldReason::CancelledAfterAdmission),
        _ => return Err(Error::Invariant),
    };
    let accepted = tx
        .query_opt(
            "SELECT outcome, bundle FROM flow_native_v1.acceptance
             WHERE commit_id = $1 AND succeeded AND bundled AND NOT captured AND NOT reconciled
               AND consumption IS NULL AND NOT named_bundle AND (run, revision, task) = ($2, $3, $4)",
            &[
                &replacement_commit,
                &REPEAT_RUN,
                &original.revision,
                &original.task,
            ],
        )?
        .ok_or(Error::Invariant)?;
    let (digest, bundle): (String, Vec<u8>) = (accepted.try_get(0)?, accepted.try_get(1)?);
    let writes = declared_writes(tx, &authority.namespace, &original)?;
    let hold = HoldDetails {
        summary: HoldSummary {
            invocation: original,
            attempt,
            epoch,
            generation,
            reason: reason_kind,
        },
        writes,
    };
    let commit = blob_digest(format!("rustflow/once-adopt/v1\0{replacement_commit}").as_bytes());
    let resolution = next_generation(tx)?;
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

fn next_generation(tx: &mut impl TransactionSql) -> Result<i64, Error> {
    Ok(tx
        .query_one(
            "SELECT nextval('flow_native_v1.write_reservation_generation_seq'::regclass)",
            &[],
        )?
        .try_get(0)?)
}

/// Accept a held attempt with an exact inline result. The caller has
/// selected the exact live or transferred hold and allocates its audit.
fn accept(
    tx: &mut impl TransactionSql,
    hold: &HoldSummary,
    commit: &str,
    digest: &str,
    bundle: &[u8],
) -> Result<(), Error> {
    let id = &hold.invocation;
    let [run, rev, task] = params(id);
    if !valid_key(commit)
        || tx.execute(
            "INSERT INTO flow_native_v1.acceptance
               (commit_id, run, revision, task, attempt, succeeded, outcome, bundle, bundled)
             VALUES ($1, $2, $3, $4, $5, true, $6, $7, true)",
            &[&commit, run, rev, task, &hold.attempt, &digest, &bundle],
        )? != 1
        || tx.execute(
            "UPDATE flow_native_v1.attempt SET state = 'complete'
             WHERE id = $1 AND state = 'held' AND (run, revision, task, epoch) = ($2, $3, $4, $5)",
            &[&hold.attempt, run, rev, task, &hold.epoch],
        )? != 1
        || tx.execute(
            "UPDATE flow_native_v1.invocation SET state = 'complete'
             WHERE (run, revision, task, epoch) = ($1, $2, $3, $4) AND state IN ('held', 'cancel_held')",
            &[run, rev, task, &hold.epoch],
        )? != 1
    {
        return Err(Error::Invariant);
    }
    Ok(())
}

/// The original of a replacement hold and the replacement attempt that used
/// the recorded decision.
fn replaced_original(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
) -> Result<Option<(InvocationId, String)>, Error> {
    tx.query_opt(
        "SELECT r.run, r.revision, r.task, u.replacement_attempt FROM flow_native_v1.once_recovery o
         JOIN flow_native_v1.once_recovery_use u USING (hold_generation)
         JOIN flow_native_v1.write_reservation r ON r.generation = o.hold_generation
         WHERE (o.run, o.revision, o.task) = ($1, $2, $3) AND r.run = $4",
        &[&id.run, &id.revision, &id.task, &RUN],
    )?
    .map(|row| Ok((invocation_id(&row), row.try_get(3)?)))
    .transpose()
}

fn decided(tx: &mut impl TransactionSql, hold_generation: i64) -> Result<bool, Error> {
    Ok(tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.once_recovery WHERE hold_generation = $1)",
            &[&hold_generation],
        )?
        .try_get(0)?)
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

fn insert_record(tx: &mut impl TransactionSql, row: &RecordRow<'_>) -> Result<(), Error> {
    if tx.execute(
        "INSERT INTO flow_native_v1.once_reconciliation VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
        &[
            &row.hold.summary.generation,
            &row.generation,
            &row.commit,
            &row.incarnation,
            &row.actor,
            &row.reason,
            &row.hold_reason,
            &row.replacement_commit,
            &audit_digest(row)?,
        ],
    )? != 1
    {
        return Err(Error::Invariant);
    }
    Ok(())
}

fn audit_digest(row: &RecordRow<'_>) -> Result<String, Error> {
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
    .map_err(|_| Error::Invariant)?;
    Ok(blob_digest(&bytes))
}

/// The complete canonical declaration of an invocation, in any state.
fn declared_writes(
    tx: &mut impl TransactionSql,
    namespace: &str,
    id: &InvocationId,
) -> Result<flow_model::protected_admission::WriteSet, Error> {
    let scopes = write_scope::declaration(tx, id)?
        .iter()
        .map(hold::scope)
        .collect::<Result<Vec<_>, _>>()?;
    let key = StableKey::new(namespace).map_err(|_| Error::Invariant)?;
    flow_model::protected_admission::WriteSet::new(key, &scopes).map_err(|_| Error::Invariant)
}

fn read_record(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
    id: &InvocationId,
) -> Result<Option<OnceReconciliationRecord>, Error> {
    let namespace = deployment.namespace.as_str();
    let Some(row) = tx.query_opt(
        "SELECT x.hold_generation, x.resolution_generation, x.commit_id, x.authority, x.actor,
                x.reason, x.hold_reason, x.replacement_commit, x.audit_digest, t.id, r.epoch,
                r.released, EXISTS (SELECT 1 FROM flow_native_v1.deployment_incarnation k
                                    WHERE k.id = x.authority)
         FROM flow_native_v1.once_reconciliation x
         JOIN flow_native_v1.write_reservation r ON r.generation = x.hold_generation
         JOIN flow_native_v1.attempt t USING (run, revision, task, epoch)
         WHERE (r.run, r.revision, r.task) = ($1, $2, $3)",
        &params(id),
    )?
    else {
        return Ok(None);
    };
    let (generation, resolution): (i64, i64) = (row.try_get(0)?, row.try_get(1)?);
    let (commit, incarnation): (String, String) = (row.try_get(2)?, row.try_get(3)?);
    let (actor, reason): (String, String) = (row.try_get(4)?, row.try_get(5)?);
    let hold_reason: String = row.try_get(6)?;
    let replacement_commit: Option<String> = row.try_get(7)?;
    let digest: String = row.try_get(8)?;
    let (attempt, epoch): (String, i64) = (row.try_get(9)?, row.try_get(10)?);
    let (released, retained): (bool, bool) = (row.try_get(11)?, row.try_get(12)?);
    let reason_kind = match hold_reason.as_str() {
        "unresolved" => HoldReason::PriorDispatchUnresolved,
        "cancelled" => HoldReason::CancelledAfterAdmission,
        _ => return Err(Error::Invariant),
    };
    let key = |raw: &str| StableKey::new(raw).map_err(|_| Error::Invariant);
    let writes = declared_writes(tx, namespace, id)?;
    let hold = HoldDetails {
        summary: HoldSummary {
            invocation: id.clone(),
            attempt,
            epoch,
            generation,
            reason: reason_kind,
        },
        writes,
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
    let receipt = lookup_receipt(tx, &commit, namespace)?.ok_or(Error::Invariant)?;
    let bundle = bundle::read_bundle(tx, &commit, deployment)?.ok_or(Error::Invariant)?;
    let value = match bundle.proposal() {
        ProposedOutcome::Succeeded {
            returned:
                Some(value @ (ReturnValue::Null | ReturnValue::Bool(_) | ReturnValue::Integer(_))),
            outputs,
            checks,
        } if outputs.is_empty() && checks.is_empty() => value.clone(),
        _ => return Err(Error::Invariant),
    };
    let replacement = replacement_commit
        .map(|commit| {
            let receipt = lookup_receipt(tx, &commit, namespace)?.ok_or(Error::Invariant)?;
            if receipt.completion.fence.invocation != replacement_id(id)
                || receipt.completion.outcome != bundle.outcome_digest()
                || receipt.completion.status != OutcomeStatus::Succeeded
            {
                return Err(Error::Invariant);
            }
            Ok(receipt)
        })
        .transpose()?;
    if digest != expected
        || !released
        || !retained
        || receipt.completion.fence.invocation != *id
        || receipt.completion.fence.attempt != hold.summary.attempt
        || receipt.completion.status != OutcomeStatus::Succeeded
        || receipt.completion.outcome != bundle.outcome_digest()
        || resolution <= generation
        || (replacement.is_some() && id.run != RUN)
    {
        return Err(Error::Invariant);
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
/// every accepted original of a used ordinary repeat adopted its
/// replacement's exact result, and every derived replacement was named by
/// a recorded decision.
pub(super) fn validate_history(
    tx: &mut Transaction<'_>,
    deployment: &Deployment,
) -> Result<(), Error> {
    for row in tx.query(
        "SELECT r.run, r.revision, r.task FROM flow_native_v1.once_reconciliation x
         JOIN flow_native_v1.write_reservation r ON r.generation = x.hold_generation",
        &[],
    )? {
        let id = invocation_id(&row);
        validate(id.is_valid()).map_err(|_| Error::Invariant)?;
        read_record(tx, deployment, &id)?.ok_or(Error::Invariant)?;
    }
    let invalid: bool = tx
        .query_one(
            "SELECT EXISTS (
            SELECT 1 FROM flow_native_v1.once_recovery_use u
            JOIN flow_native_v1.write_reservation r ON r.generation = u.hold_generation
            JOIN flow_native_v1.acceptance a ON (a.run, a.revision, a.task) = (r.run, r.revision, r.task)
            LEFT JOIN flow_native_v1.once_reconciliation x ON x.commit_id = a.commit_id
            LEFT JOIN flow_native_v1.acceptance rep ON rep.commit_id = x.replacement_commit
            WHERE r.run = $2 AND a.succeeded AND (x.commit_id IS NULL OR rep.commit_id IS NULL
                OR rep.attempt <> u.replacement_attempt
                OR rep.outcome <> a.outcome OR rep.bundle IS DISTINCT FROM a.bundle)
            UNION ALL SELECT 1 FROM flow_native_v1.once_reconciliation x
            LEFT JOIN flow_native_v1.once_recovery_use u ON u.hold_generation = x.hold_generation
            WHERE (x.replacement_commit IS NULL) <> (u.hold_generation IS NULL)
            UNION ALL SELECT 1 FROM flow_native_v1.invocation i WHERE i.run = $1 AND NOT EXISTS (
                SELECT 1 FROM flow_native_v1.once_recovery o
                JOIN flow_native_v1.write_reservation r ON r.generation = o.hold_generation
                WHERE (o.run, o.revision, o.task) = (i.run, i.revision, i.task) AND r.run = $2
                  AND (r.revision, r.task) = (i.revision, i.task))
            UNION ALL SELECT 1 FROM flow_native_v1.once_reconciliation x
            WHERE x.resolution_generation > (SELECT CASE WHEN is_called THEN last_value ELSE last_value - 1 END
                                             FROM flow_native_v1.write_reservation_generation_seq)
               OR EXISTS (SELECT 1 FROM flow_native_v1.write_reservation o WHERE o.generation = x.resolution_generation)
               OR EXISTS (SELECT 1 FROM flow_native_v1.write_exclusion_release o WHERE o.release_generation = x.resolution_generation)
               OR EXISTS (SELECT 1 FROM flow_native_v1.held_resolution o WHERE o.audit_generation = x.resolution_generation)
               OR EXISTS (SELECT 1 FROM flow_native_v1.consumption_reconciliation o WHERE o.resolution_generation = x.resolution_generation)
        )",
            &[&REPEAT_RUN, &RUN],
        )?
        .try_get(0)?;
    if invalid {
        return Err(Error::Invariant);
    }
    Ok(())
}
