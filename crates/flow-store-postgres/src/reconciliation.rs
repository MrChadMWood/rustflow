//! Accept and inspect verified original destination results without reacquiring dispatch.
use super::*;
use flow_model::{
    native_consumption::{
        ConsumptionConfirmation, ConsumptionReconciliationHistory, ConsumptionReconciliationRecord,
        HeldConsumption, ProtectedConsumptionReconciliation, ReconcileConsumption,
        ReconciledConsumption,
    },
    native_hold::{HoldDetails, HoldReason, HoldSummary},
    protected_admission::{StableKey, WriteSet},
};

impl ConsumptionReconciliationHistory for PostgresTasks {
    type Error = Error;

    /// Read an exact invocation in the attached deployment's snapshot, even
    /// while inactive. The returned authority is historical, not a permit.
    fn lookup_consumption_reconciliation(
        &self,
        id: &InvocationId,
    ) -> Result<Option<ConsumptionReconciliationRecord>, Error> {
        validate(id.is_valid())?;
        self.inspect(|tx| {
            // Start from acceptance so a missing audit cannot hide a committed
            // reconciliation. An audit attached to ordinary acceptance is also
            // an invariant violation, not an absent decision.
            let Some(row) = tx.query_opt(
                "SELECT a.commit_id FROM flow_native_v1.acceptance a
                 LEFT JOIN flow_native_v1.consumption_reconciliation x USING (commit_id)
                 WHERE (a.run, a.revision, a.task) = ($1, $2, $3)
                   AND (a.reconciled OR x.commit_id IS NOT NULL)",
                &params(id),
            )?
            else {
                return Ok(None);
            };
            let commit: &str = row.try_get(0)?;
            let namespace = &self.deployment.namespace;
            let (retained, resolution_generation) = load_audit(tx, namespace, commit)?;
            let accepted = tx.query_opt(LOOKUP, &[&commit])?.ok_or(Error::Invariant)?;
            Ok(Some(ConsumptionReconciliationRecord::from_retained(
                retained,
                ReconciledConsumption {
                    receipt: receipt(accepted, namespace),
                    resolution_generation,
                },
            )))
        })
    }
}

impl ProtectedConsumptionReconciliation for PostgresTasks {
    fn check_reconciliation_authority(&self) -> Result<(), Error> {
        self.inspect(|tx| {
            let active: bool = tx
                .query_one(
                    "SELECT active FROM flow_native_v1.deployment WHERE singleton",
                    &[],
                )?
                .try_get(0)?;
            if !active {
                return Err(Rejection::Inactive.into());
            }
            Ok(())
        })
    }

    fn reconcile_consumption(
        &mut self,
        request: &ReconcileConsumption,
        verify: impl FnOnce(&ReconcileConsumption) -> bool,
    ) -> Result<ReconciledConsumption, Error> {
        validate(request.is_valid())?;
        if request.authority != self.deployment {
            return Err(Rejection::Stale.into());
        }
        if let Decision::Replay(replay) = self.command(|tx| match_request(tx, request))? {
            return Ok(replay);
        }

        // Authentication and destination lookup run with no SQL transaction
        // open. Never use this callback to dispatch, repeat, or renew work.
        let verified = verify(request);
        self.command(|tx| {
            let fence = match match_request(tx, request)? {
                Decision::Replay(replay) => return Ok(replay),
                Decision::Eligible(fence) => fence,
            };
            validate(verified)?;
            accept(tx, request, fence)
        })
    }
}

enum Decision {
    Replay(ReconciledConsumption),
    Eligible(Fence),
}

fn match_request(
    tx: &mut Transaction<'_>,
    request: &ReconcileConsumption,
) -> Result<Decision, Error> {
    let id = &request.held.hold.summary.invocation;
    // All decisions about this attempt, including assessed release, take this
    // lock. Read the replay and eligibility in fresh statements after waiting.
    if lock_invocation(tx, id)?.is_none() {
        return Err(Rejection::Stale.into());
    }
    let namespace = &request.authority.namespace;
    let commit = request.commit.as_str();
    if let Some(row) = tx.query_opt(LOOKUP, &[&commit])? {
        if !row.try_get::<_, bool>("reconciled")? || invocation_id(&row) != *id {
            return Err(Rejection::Conflict.into());
        }
        let (retained, resolution_generation) = load_audit(tx, namespace, commit)?;
        if *request != retained {
            return Err(Rejection::Conflict.into());
        }
        return Ok(Decision::Replay(ReconciledConsumption {
            receipt: receipt(row, namespace),
            resolution_generation,
        }));
    }

    let (held, fence) = consumption::held_attempt(tx, namespace, id)?.ok_or(Rejection::Stale)?;
    if held != request.held {
        return Err(Rejection::Stale.into());
    }
    Ok(Decision::Eligible(fence))
}

fn accept(
    tx: &mut Transaction<'_>,
    request: &ReconcileConsumption,
    fence: Fence,
) -> Result<ReconciledConsumption, Error> {
    let commit = request.commit.as_str();
    let id = &fence.invocation;
    let [run, revision, task] = params(id);
    let outcome = request.confirmation.outcome_digest();
    // The ordinary acceptance trigger also enqueues the outcome here. A
    // cross-task commit collision can still occur after the idempotency check.
    if tx.execute(
        "INSERT INTO flow_native_v1.acceptance
            (commit_id, run, revision, task, attempt, succeeded, outcome, consumption, reconciled)
         VALUES ($1,$2,$3,$4,$5,true,$6,$7,true) ON CONFLICT (commit_id) DO NOTHING",
        &[
            &commit,
            run,
            revision,
            task,
            &fence.attempt,
            &outcome,
            &request.confirmation.canonical_json(),
        ],
    )? != 1
    {
        return Err(Rejection::Conflict.into());
    }
    consumption::record(tx, commit, &request.confirmation, true)?;
    let resolution_generation: i64 = tx
        .query_one(
            "SELECT nextval('flow_native_v1.write_reservation_generation_seq'::regclass)",
            &[],
        )?
        .try_get(0)?;
    let hold = &request.held.hold.summary;
    let prior = match hold.reason {
        HoldReason::PriorDispatchUnresolved => "held",
        HoldReason::CancelledAfterAdmission => "cancel_held",
        HoldReason::AcceptedFailure { .. } => return Err(Error::Invariant),
    };
    tx.execute(
        "INSERT INTO flow_native_v1.consumption_reconciliation
            (commit_id, hold_generation, resolution_generation, authority, prior_state, actor, reason, digest)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
        &[&commit, &hold.generation, &resolution_generation, &request.authority.incarnation,
          &prior, &request.actor.as_str(), &request.reason.as_str(), &request.audit_digest(resolution_generation)],
    )?;
    if tx.execute(
        "UPDATE flow_native_v1.write_reservation SET released = true WHERE generation = $1 AND NOT released",
        &[&hold.generation],
    )? != 1 {
        return Err(Error::Invariant);
    }
    end_attempt(tx, id, &fence.attempt, "complete", "complete")?;
    Ok(ReconciledConsumption {
        receipt: Receipt {
            completion: Completion {
                fence,
                commit: commit.to_owned(),
                status: OutcomeStatus::Succeeded,
                outcome,
            },
        },
        resolution_generation,
    })
}

fn load_audit(
    tx: &mut Transaction<'_>,
    namespace: &str,
    commit: &str,
) -> Result<(ReconcileConsumption, i64), Error> {
    let row = tx
        .query_opt(
            concat!(
                include_str!("reconciliation_history.sql"),
                "WHERE x.commit_id = $1"
            ),
            &[&commit],
        )?
        .ok_or(Error::Invariant)?;
    decode_audit(tx, namespace, &row)
}

fn decode_audit(
    tx: &mut Transaction<'_>,
    namespace: &str,
    row: &Row,
) -> Result<(ReconcileConsumption, i64), Error> {
    if !row.try_get::<_, bool>("valid")? {
        return Err(Error::Invariant);
    }
    let id = invocation_id(row);
    let key = |value| StableKey::new(value).map_err(|_| Error::Invariant);
    let scopes = write_scope::declaration(tx, &id)?
        .iter()
        .map(hold::scope)
        .collect::<Result<Vec<_>, _>>()?;
    let writes = WriteSet::new(key(namespace)?, &scopes).map_err(|_| Error::Invariant)?;
    let binding = row
        .try_get::<_, Option<&str>>("protected_binding")?
        .ok_or(Error::Invariant)?;
    let intent = consumption::retained_intent(
        row.try_get("protected_consumption")?,
        row.try_get("consumption_contract")?,
        Some(binding),
        row.try_get("inputs")?,
        row.try_get("output_contract")?,
        namespace,
    )?
    .ok_or(Error::Invariant)?;
    let epoch = row.try_get("epoch")?;
    protected::validate_attempt_keys(tx, &id, epoch, binding, namespace)?;
    let request = ReconcileConsumption {
        authority: Deployment {
            namespace: namespace.into(),
            incarnation: row.try_get("authority")?,
        },
        held: HeldConsumption {
            hold: HoldDetails {
                summary: HoldSummary {
                    invocation: id,
                    attempt: row.try_get("attempt")?,
                    epoch,
                    generation: row.try_get("hold_generation")?,
                    reason: match row.try_get("prior_state")? {
                        "held" => HoldReason::PriorDispatchUnresolved,
                        "cancel_held" => HoldReason::CancelledAfterAdmission,
                        _ => return Err(Error::Invariant),
                    },
                },
                writes,
            },
            intent,
        },
        actor: key(row.try_get("actor")?)?,
        reason: key(row.try_get("reason")?)?,
        commit: key(row.try_get("commit_id")?)?,
        confirmation: ConsumptionConfirmation::parse_retained(
            row.try_get("consumption")?,
            namespace,
        )
        .map_err(|_| Error::Invariant)?,
    };
    let generation = row.try_get("resolution_generation")?;
    if !request.is_valid()
        || generation <= request.held.hold.summary.generation
        || request.confirmation.outcome_digest() != row.try_get::<_, &str>("outcome")?
        || request.audit_digest(generation) != row.try_get::<_, &str>("digest")?
    {
        return Err(Error::Invariant);
    }
    Ok((request, generation))
}

pub(super) fn validate_history(tx: &mut Transaction<'_>, namespace: &str) -> Result<(), Error> {
    let missing: bool = tx
        .query_one(
            "SELECT EXISTS(SELECT 1 FROM flow_native_v1.acceptance a
         LEFT JOIN flow_native_v1.consumption_reconciliation x USING (commit_id)
         WHERE a.reconciled AND x.commit_id IS NULL)",
            &[],
        )?
        .try_get(0)?;
    if missing {
        return Err(Error::Invariant);
    }
    tx.batch_execute(concat!(
        "DECLARE restored_reconciliations NO SCROLL CURSOR FOR ",
        include_str!("reconciliation_history.sql")
    ))?;
    loop {
        let rows = tx.query("FETCH FORWARD 16 FROM restored_reconciliations", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in &rows {
            decode_audit(tx, namespace, row)?;
        }
    }
    tx.batch_execute("CLOSE restored_reconciliations")?;
    Ok(())
}
