//! Exact audited acceptance of an authorized combined hold.
use super::*;
use flow_model::{
    combined_reconciliation::ReconcileCombinedConsumption,
    native_consumption::{ConsumptionConfirmation, ReconciledConsumption},
    native_dispatch_gate::DispatchGate,
    native_hold::{HoldDetails, HoldReason, HoldSummary},
    protected_admission::StableKey,
    result_bundle::ResultBundle,
};
use std::time::Instant;

/// Retained decision for the original invocation, not live authority.
pub struct CombinedReconciliationRecord {
    pub request: ReconcileCombinedConsumption,
    pub result: ReconciledConsumption,
}

impl SqliteTaskStore {
    /// Read the exact combined decision in one matching-incarnation snapshot,
    /// including inactive stores. No destination or artifact bytes are read.
    pub fn lookup_combined_reconciliation(
        &self,
        id: &InvocationId,
    ) -> Result<Option<CombinedReconciliationRecord>> {
        require(id.is_valid())?;
        let tx = self.conn.unchecked_transaction()?;
        consumption::require_consumption_snapshot(&tx, &self.deployment)?;
        let record = read_history(&tx, &self.deployment.namespace, id)?;
        tx.commit()?;
        Ok(record)
    }

    /// The caller must authenticate and authorize the exact request, even on
    /// replay. For fresh acceptance, `verify` independently verifies original
    /// destination finality and output provenance without side effects. Local
    /// artifact verification and the callback run outside SQL.
    pub fn reconcile_combined_consumption(
        &mut self,
        request: &ReconcileCombinedConsumption,
        verify: impl FnOnce(&ReconcileCombinedConsumption) -> bool,
        artifacts: &crate::native_artifacts::LocalArtifacts,
        byte_limit: u64,
        deadline: Instant,
    ) -> Result<ReconciledConsumption> {
        if request.authority != self.deployment {
            return Err(Rejection::Stale.into());
        }
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &request.authority)?;
        match candidate(&tx, request)? {
            Candidate::Replay(result) => return Ok(result),
            Candidate::Held(_) => tx.commit()?,
        }
        materialization::verify_local_outputs(&request.bundle, artifacts, byte_limit, deadline)?;
        require(Instant::now() < deadline && verify(request) && Instant::now() < deadline)?;
        self.write(|tx, _| {
            let completion = match candidate(tx, request)? {
                Candidate::Replay(result) => return Ok(result),
                Candidate::Held(completion) => completion,
            };
            require(Instant::now() < deadline)?;
            let hold = &request.hold.summary;
            let prior = prior_state(&hold.reason)?;
            let resolution_generation = write_scope::next_generation(tx)?;
            let id = &hold.invocation;
            let live = consumption::read_combined_hold(tx, id, &request.authority.namespace)?.ok_or(Rejection::Stale)?;
            let audit = request.validate(&request.authority, &live.hold, live.dispatch_gate, &live.contract)
                .and_then(|v| v.audit_digest(resolution_generation)).map_err(|_| Rejection::Conflict)?;
            tx.execute("INSERT INTO accepted (commit_id,run,revision,task,epoch,succeeded,digest,bundle,bundled,consumption,reconciled)
                VALUES (?1,?2,?3,?4,?5,1,?6,?7,1,?8,1)",
                params![completion.commit,id.run,id.revision,id.task,hold.epoch,completion.outcome,
                    request.bundle.canonical_bytes(),request.confirmation.canonical_json()])?;
            consumption::record(tx, &completion.commit, &request.confirmation)?;
            write_scope::finish(tx, &completion)?;
            if tx.execute("UPDATE attempt SET state = 'accepted' WHERE id = ?1 AND state = 'held'", [&hold.attempt])? != 1
                || tx.execute("UPDATE invocation SET state = 'accepted' WHERE (run,revision,task,epoch) = (?1,?2,?3,?4) AND state = ?5",
                    params![id.run,id.revision,id.task,hold.epoch,prior])? != 1
                || tx.execute("INSERT INTO consumption_reconciliation VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
                    params![hold.generation,resolution_generation,completion.commit,request.authority.incarnation,
                        request.actor.as_str(),request.reason.as_str(),prior,audit,request.finality_digest])? != 1
            { return Err(CommandError::Format); }
            Ok(ReconciledConsumption { receipt: Receipt { completion }, resolution_generation })
        })
    }
}

fn read_history(
    conn: &Connection,
    namespace: &str,
    id: &InvocationId,
) -> Result<Option<CombinedReconciliationRecord>> {
    let (combined, reconciled, commit, generation) = conn.query_row(
        "SELECT i.combined_plan IS NOT NULL, coalesce(a.reconciled,0), a.commit_id, r.generation
         FROM invocation i LEFT JOIN accepted a USING (run,revision,task)
         LEFT JOIN write_reservation r USING (run,revision,task)
         WHERE (i.run,i.revision,i.task) = (?1,?2,?3)",
        params![id.run,id.revision,id.task],
        |row| Ok((row.get::<_, bool>(0)?, row.get::<_, bool>(1)?, row.get::<_, Option<String>>(2)?, row.get::<_, Option<i64>>(3)?)),
    ).optional()?.unwrap_or_default();
    // Check either link before using the inner-join audit decoder so a broken
    // reference cannot silently turn a retained row into a miss.
    let mut links = conn.prepare(
        "SELECT hold_generation,commit_id,finality_digest IS NOT NULL
        FROM consumption_reconciliation WHERE hold_generation = ?1 OR commit_id = ?2",
    )?;
    let mut rows = links.query(params![generation, commit])?;
    let Some(row) = rows.next()? else {
        return if reconciled {
            Err(CommandError::Format)
        } else {
            Ok(None)
        };
    };
    let link = (
        row.get::<_, i64>(0)?,
        row.get::<_, String>(1)?,
        row.get::<_, bool>(2)?,
    );
    if rows.next()?.is_some()
        || !reconciled
        || Some(link.0) != generation
        || Some(link.1.as_str()) != commit.as_deref()
        || link.2 != combined
    {
        return Err(CommandError::Format);
    }
    if !combined {
        return Ok(None);
    }
    let mut stmt = conn.prepare(&format!(
        "{} WHERE q.hold_generation = ?1",
        reconciliation::AUDIT
    ))?;
    let mut rows = stmt.query([link.0])?;
    let row = rows.next()?.ok_or(CommandError::Format)?;
    let (request, _, result) = decode_audit(conn, row, namespace)?;
    Ok(Some(CombinedReconciliationRecord { request, result }))
}

fn prior_state(reason: &HoldReason) -> Result<&'static str> {
    match reason {
        HoldReason::PriorDispatchUnresolved => Ok("held"),
        HoldReason::CancelledAfterAdmission => Ok("cancel_held"),
        HoldReason::AcceptedFailure { .. } => Err(Rejection::Conflict.into()),
    }
}

enum Candidate {
    Held(Completion),
    Replay(ReconciledConsumption),
}

fn candidate(conn: &Connection, request: &ReconcileCombinedConsumption) -> Result<Candidate> {
    let summary = &request.hold.summary;
    let id = &summary.invocation;
    require(id.is_valid() && summary.generation > 0)?;
    let namespace = &request.authority.namespace;
    let mut stmt = conn.prepare(&format!(
        "{} WHERE q.hold_generation = ?1",
        reconciliation::AUDIT
    ))?;
    if let Some(row) = stmt.query([summary.generation])?.next()? {
        if row.get::<_, Option<String>>(11)?.is_none() {
            return Err(Rejection::Conflict.into());
        }
        let (retained, contract, result) = decode_audit(conn, row, namespace)?;
        let digest = request
            .validate(
                &retained.authority,
                &retained.hold,
                DispatchGate::Authorized,
                &contract,
            )
            .and_then(|v| v.audit_digest(result.resolution_generation))
            .map_err(|_| Rejection::Conflict)?;
        if digest != row.get::<_, String>(7)?
            || request.bundle.canonical_bytes() != retained.bundle.canonical_bytes()
            || request.confirmation != retained.confirmation
        {
            return Err(Rejection::Conflict.into());
        }
        return Ok(Candidate::Replay(result));
    }
    let live = consumption::read_combined_hold(conn, id, namespace)?.ok_or(Rejection::Stale)?;
    let validated = request
        .validate(
            &request.authority,
            &live.hold,
            live.dispatch_gate,
            &live.contract,
        )
        .map_err(|_| Rejection::Conflict)?;
    if !super::combined_provenance::matches_if_recorded(conn, &summary.attempt, &request.contract_digest, &request.bundle)?
        || !consumption::intent_pending(conn, live.contract.intent())? || conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM accepted WHERE (run,revision,task) = (?1,?2,?3) OR commit_id = ?4)",
        params![id.run,id.revision,id.task,request.commit.as_str()], |row| row.get::<_, bool>(0),
    )? { return Err(Rejection::Conflict.into()); }
    let fence = conn.query_row("SELECT a.deployment,a.worker FROM attempt a JOIN worker w ON w.incarnation = a.worker AND w.deployment = a.deployment WHERE a.id = ?1 AND a.state = 'held'",
        [&summary.attempt], |r| Ok(Fence { deployment: Deployment { namespace: namespace.into(), incarnation: r.get(0)? },
            invocation: id.clone(), worker_incarnation: r.get(1)?, attempt: summary.attempt.clone(), epoch: summary.epoch }))?;
    if !valid_fence(&fence) {
        return Err(CommandError::Format);
    }
    Ok(Candidate::Held(Completion {
        fence,
        commit: request.commit.as_str().into(),
        status: OutcomeStatus::Succeeded,
        outcome: validated.outcome_digest().into(),
    }))
}

pub(super) fn decode_audit(
    conn: &Connection,
    row: &Row<'_>,
    namespace: &str,
) -> Result<(
    ReconcileCombinedConsumption,
    flow_model::native_consumption::CombinedConsumptionContract,
    ReconciledConsumption,
)> {
    if !row.get::<_, bool>(10)? {
        return Err(CommandError::Format);
    }
    let key = |col| StableKey::new(&row.get::<_, String>(col)?).map_err(|_| CommandError::Format);
    let commit = key(2)?;
    let receipt = lookup(conn, namespace, commit.as_str())?.ok_or(CommandError::Format)?;
    let fence = &receipt.completion.fence;
    let id = &fence.invocation;
    let gate = dispatch_gate::gate(conn, &fence.attempt)?.ok_or(CommandError::Format)?;
    let contract =
        consumption::checked_combined_plan(conn, namespace, id, &row.get::<_, String>(13)?)?;
    let binding = contract
        .intent()
        .binding_pin()
        .map_err(|_| CommandError::Format)?;
    protected::validate_attempt_keys(conn, &fence.attempt, &binding, namespace)?;
    let raw: Vec<u8> = row.get(12)?;
    let bundle = ResultBundle::parse(&raw).map_err(|_| CommandError::Format)?;
    if raw != bundle.canonical_bytes() {
        return Err(CommandError::Format);
    }
    let request = ReconcileCombinedConsumption {
        authority: Deployment {
            namespace: namespace.into(),
            incarnation: row.get(3)?,
        },
        hold: HoldDetails {
            summary: HoldSummary {
                invocation: id.clone(),
                attempt: fence.attempt.clone(),
                epoch: fence.epoch,
                generation: row.get(0)?,
                reason: match row.get::<_, String>(6)?.as_str() {
                    "held" => HoldReason::PriorDispatchUnresolved,
                    "cancel_held" => HoldReason::CancelledAfterAdmission,
                    _ => return Err(CommandError::Format),
                },
            },
            writes: hold::read_writes(conn, id, namespace, row.get(8)?)?,
        },
        actor: key(4)?,
        reason: key(5)?,
        commit,
        contract_digest: contract.digest(),
        confirmation: ConsumptionConfirmation::parse_retained(&row.get::<_, String>(9)?, namespace)
            .map_err(|_| CommandError::Format)?,
        bundle,
        finality_digest: row.get(11)?,
    };
    let generation = row.get(1)?;
    let validated = request
        .validate(&request.authority, &request.hold, gate, &contract)
        .map_err(|_| CommandError::Format)?;
    if validated.outcome_digest() != receipt.completion.outcome
        || validated
            .audit_digest(generation)
            .map_err(|_| CommandError::Format)?
            != row.get::<_, String>(7)?
    {
        return Err(CommandError::Format);
    }
    let count: i64 = conn.query_row(
        "SELECT count(*) FROM consumed_input WHERE commit_id = ?1",
        [request.commit.as_str()],
        |row| row.get(0),
    )?;
    if count != request.confirmation.applied().len() as i64
        || !non_start::inputs_match_commit(conn, contract.intent(), Some(request.commit.as_str()))?
    {
        return Err(CommandError::Format);
    }
    Ok((
        request,
        contract,
        ReconciledConsumption {
            receipt,
            resolution_generation: generation,
        },
    ))
}
