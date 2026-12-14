//! Audited acceptance of a held protected consumption, not worker authority.
use super::*;
use flow_model::{
    native_consumption::{
        ConsumptionConfirmation, ConsumptionReconciliationHistory, ConsumptionReconciliationRecord,
        HeldConsumption, ProtectedConsumptionReconciliation, ReconcileConsumption,
        ReconciledConsumption,
    },
    native_hold::{HoldDetails, HoldReason, HoldSummary},
    protected_admission::StableKey,
};

impl ConsumptionReconciliationHistory for SqliteTaskStore {
    type Error = CommandError;

    fn lookup_consumption_reconciliation(
        &self,
        id: &InvocationId,
    ) -> Result<Option<ConsumptionReconciliationRecord>> {
        require(id.is_valid())?;
        let tx = self.conn.unchecked_transaction()?;
        let matching: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM deployment WHERE singleton = 1 AND namespace = ?1 AND incarnation = ?2)",
            params![self.deployment.namespace, self.deployment.incarnation], |row| row.get(0),
        )?;
        if !matching {
            return Err(Rejection::Inactive.into());
        }
        let acceptance: Option<(String, bool)> = tx.query_row(
            "SELECT commit_id, reconciled FROM accepted WHERE (run, revision, task) = (?1, ?2, ?3)",
            params![id.run, id.revision, id.task], |row| Ok((row.get(0)?, row.get(1)?)),
        ).optional()?;
        let record = if let Some((commit, reconciled)) = acceptance {
            let mut stmt = tx.prepare(&format!("{AUDIT} WHERE q.commit_id = ?1"))?;
            let mut rows = stmt.query([commit])?;
            match (reconciled, rows.next()?) {
                (false, None) => None,
                (true, Some(row)) if row.get::<_, Option<String>>(11)?.is_some() => None,
                (true, Some(row)) => {
                    let (request, result) = decode_audit(&tx, row, &self.deployment.namespace)?;
                    Some(ConsumptionReconciliationRecord::from_retained(
                        request, result,
                    ))
                }
                _ => return Err(CommandError::Format),
            }
        } else {
            None
        };
        tx.commit()?;
        Ok(record)
    }
}

impl ProtectedConsumptionReconciliation for SqliteTaskStore {
    fn check_reconciliation_authority(&self) -> Result<()> {
        require_active(&self.conn, &self.deployment)
    }

    fn reconcile_consumption(
        &mut self,
        request: &ReconcileConsumption,
        verify: impl FnOnce(&ReconcileConsumption) -> bool,
    ) -> Result<ReconciledConsumption> {
        require(request.is_valid())?;
        if request.authority != self.deployment {
            return Err(Rejection::Stale.into());
        }
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &request.authority)?;
        match match_request(&tx, request)? {
            Candidate::Replay(receipt) => return Ok(receipt),
            Candidate::Held(_) => tx.commit()?,
        }

        // Verification may perform external I/O. No SQLite snapshot or write
        // transaction survives it. Release, cancel, activation or another
        // reconciliation may win in the meantime.
        let verified = verify(request);
        self.write(|tx, _| {
            let fence = match match_request(tx, request)? {
                Candidate::Replay(receipt) => return Ok(receipt),
                Candidate::Held(fence) => fence,
            };
            require(verified)?;
            let completion = Completion {
                fence,
                commit: request.commit.as_str().into(),
                outcome: request.confirmation.outcome_digest(),
                status: OutcomeStatus::Succeeded,
            };
            let id = &completion.fence.invocation;
            let epoch = completion.fence.epoch;
            let confirmation = &request.confirmation;
            consumption::validate_completion(tx, &completion, Some(confirmation))?;
            let generation = write_scope::next_generation(tx)?;
            // The accepted insert also appends the outcome outbox event.
            tx.execute(
                "INSERT INTO accepted (commit_id,run,revision,task,epoch,succeeded,digest,bundled,consumption,reconciled)
                 VALUES (?1,?2,?3,?4,?5,1,?6,0,?7,1)",
                params![completion.commit,id.run,id.revision,id.task,epoch,completion.outcome,confirmation.canonical_json()],
            )?;
            consumption::record(tx, &completion.commit, confirmation)?;
            write_scope::finish(tx, &completion)?;
            let prior = match request.held.hold.summary.reason {
                HoldReason::PriorDispatchUnresolved => "held",
                HoldReason::CancelledAfterAdmission => "cancel_held",
                HoldReason::AcceptedFailure { .. } => return Err(CommandError::Format),
            };
            if tx.execute("UPDATE attempt SET state = 'accepted' WHERE id = ?1 AND state = 'held'", [&completion.fence.attempt])? != 1
                || tx.execute("UPDATE invocation SET state = 'accepted' WHERE (run,revision,task,epoch) = (?1,?2,?3,?4) AND state = ?5", params![id.run,id.revision,id.task,epoch,prior])? != 1
                || tx.execute("INSERT INTO consumption_reconciliation VALUES (?1,?2,?3,?4,?5,?6,?7,?8,NULL)",
                    params![request.held.hold.summary.generation,generation,completion.commit,request.authority.incarnation,
                        request.actor.as_str(),request.reason.as_str(),prior,request.audit_digest(generation)])? != 1
            {
                return Err(CommandError::Format);
            }
            Ok(ReconciledConsumption {
                receipt: Receipt { completion },
                resolution_generation: generation,
            })
        })
    }
}

enum Candidate {
    Held(Fence),
    Replay(ReconciledConsumption),
}

fn match_request(conn: &Connection, request: &ReconcileConsumption) -> Result<Candidate> {
    let hold = &request.held.hold.summary;
    let namespace = &request.authority.namespace;
    let id = &hold.invocation;
    #[cfg(target_os = "linux")]
    if (id
        .run
        .starts_with(super::backfill_campaign::APPLY_RUN_PREFIX)
        && require_campaign_apply(conn, &request.authority, id)?)
        || ordered_consumption::verify_dispatch_binding(conn, &request.authority, id)?
    {
        require(
            dispatch_gate::gate(conn, &hold.attempt)?
                == Some(flow_model::native_dispatch_gate::DispatchGate::Authorized),
        )?;
    }
    let mut stmt = conn.prepare(&format!("{AUDIT} WHERE q.hold_generation = ?1"))?;
    if let Some(row) = stmt.query([hold.generation])?.next()? {
        if row.get::<_, Option<String>>(11)?.is_some() {
            return Err(Rejection::Conflict.into());
        }
        let (retained, receipt) = decode_audit(conn, row, namespace)?;
        return if &retained == request {
            Ok(Candidate::Replay(receipt))
        } else {
            Err(Rejection::Conflict.into())
        };
    }
    if consumption::read_held(conn, id, namespace)?.as_ref() != Some(&request.held) {
        return Err(Rejection::Stale.into());
    }
    // Any prior acceptance (including failure) or commit-ID reuse blocks this
    // decision, independently of the attempt and invocation state predicates.
    if conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM accepted WHERE (run,revision,task) = (?1,?2,?3) OR commit_id = ?4)",
        params![id.run,id.revision,id.task,request.commit.as_str()], |r| r.get::<_, bool>(0),
    )? {
        return Err(Rejection::Conflict.into());
    }
    let fence = conn.query_row(
        "SELECT a.deployment,a.worker FROM attempt a JOIN worker w ON w.incarnation = a.worker AND w.deployment = a.deployment
         WHERE a.id = ?1 AND a.state = 'held'",
        [&hold.attempt],
        |r| Ok(Fence {
            deployment: Deployment { namespace: namespace.clone(), incarnation: r.get(0)? },
            invocation: id.clone(), worker_incarnation: r.get(1)?, attempt: hold.attempt.clone(), epoch: hold.epoch,
        }),
    )?;
    if !valid_fence(&fence) {
        return Err(CommandError::Format);
    }
    Ok(Candidate::Held(fence))
}

#[cfg(target_os = "linux")]
fn require_campaign_apply(
    conn: &Connection,
    authority: &Deployment,
    id: &InvocationId,
) -> Result<bool> {
    require(super::backfill_campaign::apply_allowed(
        conn, authority, id, true,
    )?)?;
    Ok(true)
}

pub(super) const AUDIT: &str = "SELECT q.hold_generation,q.resolution_generation,q.commit_id,q.authority,q.actor,q.reason,q.prior_state,q.audit_digest,
    i.scope_count,a.consumption,
    (r.released = 1 AND a.reconciled = 1 AND a.succeeded = 1 AND i.state = 'accepted' AND t.state = 'accepted'
        AND i.epoch = r.epoch AND (a.run,a.revision,a.task,a.epoch) = (r.run,r.revision,r.task,r.epoch)
        AND NOT EXISTS(SELECT 1 FROM hold_release h WHERE h.hold_generation = r.generation)
        AND EXISTS(SELECT 1 FROM outcome_outbox o WHERE o.commit_id = a.commit_id)
        AND NOT EXISTS(SELECT 1 FROM write_reservation other WHERE other.generation = q.resolution_generation)
        AND NOT EXISTS(SELECT 1 FROM hold_release h WHERE h.release_generation = q.resolution_generation)
        AND EXISTS(SELECT 1 FROM write_generation g WHERE g.highwater >= q.resolution_generation)
        AND EXISTS(SELECT 1 FROM deployment_history d LEFT JOIN deployment_history n ON n.sequence = d.sequence + 1
            WHERE d.incarnation = q.authority AND q.resolution_generation > d.generation_floor
                AND (n.sequence IS NULL OR q.resolution_generation <= n.generation_floor))),
    q.finality_digest, a.bundle, i.combined_plan
    FROM consumption_reconciliation q JOIN write_reservation r ON r.generation = q.hold_generation
    JOIN accepted a ON a.commit_id = q.commit_id JOIN invocation i ON (i.run,i.revision,i.task) = (r.run,r.revision,r.task)
    JOIN attempt t ON (t.run,t.revision,t.task,t.epoch) = (r.run,r.revision,r.task,r.epoch)";

fn decode_audit(
    conn: &Connection,
    row: &Row<'_>,
    namespace: &str,
) -> Result<(ReconcileConsumption, ReconciledConsumption)> {
    if !row.get::<_, bool>(10)? {
        return Err(CommandError::Format);
    }
    let generation: i64 = row.get(0)?;
    let resolution_generation: i64 = row.get(1)?;
    let key = |col| StableKey::new(&row.get::<_, String>(col)?).map_err(|_| CommandError::Format);
    let commit = key(2)?;
    let receipt = lookup(conn, namespace, commit.as_str())?.ok_or(CommandError::Format)?;
    let fence = &receipt.completion.fence;
    let id = &fence.invocation;
    let reason = match row.get_ref(6)?.as_str().map_err(|_| CommandError::Format)? {
        "held" => HoldReason::PriorDispatchUnresolved,
        "cancel_held" => HoldReason::CancelledAfterAdmission,
        _ => return Err(CommandError::Format),
    };
    let intent = consumption::read_pinned_intent(conn, id, &fence.attempt, namespace)?
        .ok_or(CommandError::Format)?;
    let confirmation =
        ConsumptionConfirmation::parse_retained(&row.get::<_, String>(9)?, namespace)
            .map_err(|_| CommandError::Format)?;
    let request = ReconcileConsumption {
        authority: Deployment {
            namespace: namespace.to_owned(),
            incarnation: row.get(3)?,
        },
        held: HeldConsumption {
            hold: HoldDetails {
                summary: HoldSummary {
                    invocation: id.clone(),
                    attempt: fence.attempt.clone(),
                    epoch: fence.epoch,
                    generation,
                    reason,
                },
                writes: hold::read_writes(conn, id, namespace, row.get(8)?)?,
            },
            intent,
        },
        actor: key(4)?,
        reason: key(5)?,
        commit,
        confirmation,
    };
    if !request.is_valid()
        || resolution_generation <= generation
        || request.confirmation.outcome_digest() != receipt.completion.outcome
        || request.audit_digest(resolution_generation) != row.get::<_, String>(7)?
    {
        return Err(CommandError::Format);
    }
    Ok((
        request,
        ReconciledConsumption {
            receipt,
            resolution_generation,
        },
    ))
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(conn: &Connection, namespace: &str) -> Result<()> {
    let invalid: bool = conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM accepted a
         WHERE a.reconciled != EXISTS(SELECT 1 FROM consumption_reconciliation q WHERE q.commit_id = a.commit_id))",
        [], |r| r.get(0),
    )?;
    if invalid {
        return Err(CommandError::Format);
    }
    let mut stmt = conn.prepare(AUDIT)?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        if row.get::<_, Option<String>>(11)?.is_some() {
            super::combined_reconciliation::decode_audit(conn, row, namespace)?;
        } else {
            if row.get::<_, Option<String>>(13)?.is_some()
                || row.get::<_, Option<Vec<u8>>>(12)?.is_some()
            {
                return Err(CommandError::Format);
            }
            decode_audit(conn, row, namespace)?;
        }
    }
    Ok(())
}

#[cfg(all(
    target_os = "linux",
    any(test, feature = "sqlite-sensor-settled-reader-fixture")
))]
pub(super) fn read_fixture_audit_at(
    tx: &rusqlite::Transaction<'_>,
    namespace: &str,
    commit: &str,
) -> Result<ConsumptionReconciliationRecord> {
    let mut stmt = tx.prepare(&format!("{AUDIT} WHERE q.commit_id = ?1"))?;
    let mut rows = stmt.query([commit])?;
    let row = rows.next()?.ok_or(CommandError::Format)?;
    require(
        row.get::<_, Option<String>>(11)?.is_none()
            && row.get::<_, Option<Vec<u8>>>(12)?.is_none()
            && row.get::<_, Option<String>>(13)?.is_none(),
    )?;
    let (request, receipt) = decode_audit(tx, row, namespace)?;
    Ok(ConsumptionReconciliationRecord::from_retained(
        request, receipt,
    ))
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
