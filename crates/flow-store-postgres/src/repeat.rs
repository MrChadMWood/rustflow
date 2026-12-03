//! Audited deliberate-repeat decision; recording never changes admission.
use super::*;
use flow_model::{
    native_consumption::ProtectedConsumptionIntent,
    native_dispatch_gate::DispatchGate,
    native_hold::{HoldDetails, HoldReason, HoldSummary},
    native_non_start::GatedConsumptionPins,
    native_repeat::{
        DeliberateRepeatRequest, HeldRepeatOriginal, RepeatRisk, validate_deliberate_repeat,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
};

const RISK: &str = "possible_overlap_and_duplicate_effects";

impl flow_model::native_repeat::DeliberateRepeatReservation for PostgresTasks {
    fn reserve_deliberate_repeat_exact(
        &mut self,
        decision: &DeliberateRepeatRequest,
        worker: &str,
        lease_ms: u32,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Result<Option<Fence>, Error> {
        PostgresTasks::reserve_deliberate_repeat_exact(
            self, decision, worker, lease_ms, intent, writes,
        )
    }
}

impl flow_model::native_repeat::RepeatRecording for PostgresTasks {
    fn inspect_hold_for_repeat(&self, id: &InvocationId) -> Result<Option<HoldDetails>, Error> {
        self.inspect_hold(id)
    }

    fn record_deliberate_repeat(
        &mut self,
        request: &DeliberateRepeatRequest,
    ) -> Result<bool, Error> {
        PostgresTasks::record_deliberate_repeat(self, request)
    }
}

impl PostgresTasks {
    /// Spend one exact audit; the returned fence is not dispatch authority.
    pub fn reserve_deliberate_repeat_exact(
        &mut self,
        decision: &DeliberateRepeatRequest,
        worker: &str,
        lease_ms: u32,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Result<Option<Fence>, Error> {
        let hold = &decision.original.summary;
        let original = &hold.invocation;
        let id = &decision.replacement;
        validate(
            original.is_valid()
                && id.is_valid()
                && original != id
                && valid_key(worker)
                && (1..=MAX_LEASE_MS).contains(&lease_ms),
        )?;
        self.command(|tx| {
            if self.deployment != decision.authority { return Err(Rejection::Stale.into()); }
            let namespace = &self.deployment.namespace;
            // Match ordinary claim lock order, with the two invocation rows
            // locked in native order before checking the live hold.
            let policy = placement::lock_head(tx, false)?;
            let slot = placement::registered_slot(tx, &self.deployment, worker)?;
            non_start::lock_pair(tx, original, id)?;
            let Some(retained) = read_decision(tx, namespace, original)? else { return Ok(None); };
            if &retained != decision { return Err(Rejection::Conflict.into()); }
            if use_link(tx, &hold.attempt)?.is_some()
                || held_resolution::abandoned(tx, namespace, original, hold.generation)?
                || hold::details(tx, namespace, original, false)?.as_ref() != Some(&decision.original)
            { return Ok(None); }
            let candidate = read_invocation(tx, id, false)?.ok_or(Error::Invariant)?;
            let (_, pinned) = consumption::read_protected_pins(tx, &candidate.invocation, namespace)?;
            if pinned.as_ref() != Some(intent) || writes != &decision.original.writes {
                return Err(Rejection::Conflict.into());
            }
            ordered_consumption::refuse_transfer(tx, intent)?;
            if candidate.epoch != 0 || candidate.state != "ready"
                || predecessors::successful(tx, id, &candidate.predecessors)?.is_none()
            { return Ok(None); }
            if let Some(revision) = policy { placement::check_claim(tx, revision, &candidate, worker, &slot)?; }
            match write_scope::check_claim(tx, id, Some(hold.generation))? {
                Some(true) => (), None => return Ok(None), Some(false) => return Err(Error::Invariant),
            }
            coverage::validate_pin(tx, &candidate.invocation, namespace)?;
            if !consumption::still_pending(tx, intent)? { return Ok(None); }
            if tx.execute("UPDATE flow_native_v1.write_reservation SET released = true WHERE generation = $1 AND NOT released",
                &[&hold.generation])? != 1 { return Err(Error::Invariant); }
            let (attempt, _, generation) = protected::insert_claim(tx, &candidate, 1, worker, lease_ms, policy, true)?.ok_or(Error::Invariant)?;
            let generation = generation.ok_or(Error::Invariant)?;
            if tx.execute("INSERT INTO flow_native_v1.deliberate_repeat_use VALUES ($1,$2,$3)",
                &[&hold.attempt,&attempt,&generation])? != 1 { return Err(Error::Invariant); }
            Ok(Some(Fence { deployment: self.deployment.clone(), invocation: id.clone(),
                worker_incarnation: worker.into(), attempt, epoch: 1 }))
        })
    }

    /// Trusted write; `false` acknowledges exact retained audit only.
    pub fn record_deliberate_repeat(
        &mut self,
        request: &DeliberateRepeatRequest,
    ) -> Result<bool, Error> {
        let id = &request.original.summary.invocation;
        validate(id.is_valid() && request.replacement.is_valid() && id != &request.replacement)?;
        self.command(|tx| {
            if self.deployment != request.authority { return Err(Rejection::Stale.into()); }
            non_start::lock_pair(tx, id, &request.replacement)?;
            if let Some(prior) = read_decision(tx, &self.deployment.namespace, id)? {
                return if &prior == request { Ok(false) } else { Err(Rejection::Conflict.into()) };
            }
            if hold::details(tx, &self.deployment.namespace, id, false)?.as_ref() != Some(&request.original) {
                return Err(Rejection::Stale.into());
            }
            let replacement = &request.replacement;
            if is_selected_replacement(tx, id)? || is_selected_replacement(tx, replacement)?
                || held_resolution::abandoned(tx, &self.deployment.namespace, id, request.original.summary.generation)?
                || tx.query_one("SELECT EXISTS(SELECT 1 FROM flow_native_v1.non_start_eligibility
                     WHERE (run,revision,task) = ($1,$2,$3))", &params(replacement))?.try_get::<_, bool>(0)?
            { return Err(Rejection::Conflict.into()); }
            let (candidate, digest) = check_pins(tx, request)?;
            if candidate.epoch != 0 || candidate.state != "ready" { return Err(Rejection::Conflict.into()); }
            let hold = &request.original.summary;
            let (reason, commit) = hold_reason(&hold.reason);
            if tx.execute("INSERT INTO flow_native_v1.deliberate_repeat VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)",
                &[&hold.attempt,&hold.generation,&request.authority.incarnation,&request.actor.as_str(),&request.reason.as_str(),
                  &reason,&commit,&risk(request.risk),&replacement.run,&replacement.revision,&replacement.task,&digest])? != 1
            { return Err(Error::Invariant); }
            Ok(true)
        })
    }

    /// Passive history, including after reconciliation and inactive restore.
    pub fn lookup_deliberate_repeat(
        &self,
        id: &InvocationId,
    ) -> Result<Option<DeliberateRepeatRequest>, Error> {
        validate(id.is_valid())?;
        self.inspect(|tx| read_decision(tx, &self.deployment.namespace, id))
    }
}

fn hold_reason(reason: &HoldReason) -> (&'static str, Option<&str>) {
    match reason {
        HoldReason::PriorDispatchUnresolved => ("unresolved", None),
        HoldReason::CancelledAfterAdmission => ("cancelled", None),
        HoldReason::AcceptedFailure { commit } => ("failed", Some(commit)),
    }
}

fn risk(risk: RepeatRisk) -> &'static str {
    match risk {
        RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects => RISK,
    }
}

pub(super) fn is_selected_replacement(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
) -> Result<bool, Error> {
    Ok(tx.query_one("SELECT EXISTS(SELECT 1 FROM flow_native_v1.deliberate_repeat WHERE (run,revision,task) = ($1,$2,$3))", &params(id))?.try_get(0)?)
}

fn check_pins(
    tx: &mut Transaction<'_>,
    request: &DeliberateRepeatRequest,
) -> Result<(LockedInvocation, String), Error> {
    let summary = &request.original.summary;
    let id = &summary.invocation;
    let namespace = &request.authority.namespace;
    let replacement = &request.replacement;
    let original = read_invocation(tx, id, false)?.ok_or(Rejection::Stale)?;
    let candidate = read_invocation(tx, replacement, false)?.ok_or(Rejection::Stale)?;
    let row = tx.query_opt("SELECT w.deployment, NOT EXISTS(SELECT 1 FROM flow_native_v1.non_start_use u WHERE u.replacement_attempt = a.id), a.dispatch_gate
        FROM flow_native_v1.attempt a JOIN flow_native_v1.write_reservation r USING (run,revision,task,epoch)
        JOIN flow_native_v1.worker w ON w.incarnation = a.worker
        WHERE a.id = $1 AND (a.run,a.revision,a.task,a.epoch,r.generation) = ($2,$3,$4,$5,$6)",
        &[&summary.attempt,&id.run,&id.revision,&id.task,&summary.epoch,&summary.generation])?.ok_or(Rejection::Stale)?;
    if !row.try_get::<_, bool>(1)?
        || is_selected_replacement(tx, id)?
        || original.epoch != summary.epoch
        || !original.gated_dispatch
        || !candidate.gated_dispatch
        || original.once_only
        || candidate.once_only
        || !write_scope::matches_declaration(tx, replacement, Some(&request.original.writes))?
    {
        return Err(Rejection::Conflict.into());
    }
    let (binding, intent) = consumption::read_protected_pins(tx, &original.invocation, namespace)?;
    let (new_binding, new_intent) =
        consumption::read_protected_pins(tx, &candidate.invocation, namespace)?;
    let intent = intent.ok_or(Error::Invariant)?;
    ordered_consumption::refuse_transfer(tx, &intent)?;
    ordered_consumption::refuse_transfer(tx, new_intent.as_ref().ok_or(Error::Invariant)?)?;
    protected::validate_owned_keys(tx, id, summary.epoch, &binding, namespace)?;
    validate_deliberate_repeat(
        request,
        &HeldRepeatOriginal {
            authority: &Deployment {
                namespace: namespace.clone(),
                incarnation: row.try_get(0)?,
            },
            hold: &request.original,
            // Recorders already hold the original invocation lock. Passive
            // readers use one repeatable, read-only snapshot instead.
            gate: row
                .try_get::<_, Option<&str>>(2)?
                .map(DispatchGate::parse)
                .transpose()
                .map_err(|_| Error::Invariant)?,
            pins: GatedConsumptionPins {
                invocation: &original.invocation,
                intent: &intent,
                writes: &request.original.writes,
                protected_binding: &binding,
            },
        },
        &GatedConsumptionPins {
            invocation: &candidate.invocation,
            intent: new_intent.as_ref().ok_or(Error::Invariant)?,
            writes: &request.original.writes,
            protected_binding: &new_binding,
        },
    )
    .map_err(|_| Rejection::Conflict)?;
    let scopes: Vec<_> = request
        .original
        .writes
        .scopes()
        .iter()
        .map(|scope| match scope {
            WriteScope::Resource(name) => ("resource", name.as_str(), None),
            WriteScope::Asset { asset, partition } => (
                "asset",
                asset.as_str(),
                partition.as_ref().map(StableKey::as_str),
            ),
        })
        .collect();
    let bytes = serde_json::to_vec(&(
        "rustflow/deliberate-repeat/v1",
        &request.authority,
        id,
        &summary.attempt,
        summary.epoch,
        summary.generation,
        hold_reason(&summary.reason),
        scopes,
        replacement,
        request.actor.as_str(),
        request.reason.as_str(),
        risk(request.risk),
        &original.invocation.definition,
        intent.canonical_json(),
        binding,
    ))
    .map_err(|_| Error::Invariant)?;
    Ok((candidate, flow_model::identity::blob_digest(&bytes)))
}

fn read_decision(
    tx: &mut Transaction<'_>,
    namespace: &str,
    id: &InvocationId,
) -> Result<Option<DeliberateRepeatRequest>, Error> {
    let rows = tx.query("SELECT d.attempt,d.hold_generation,d.authority,d.actor,d.reason,d.hold_reason,d.failure_commit,
        d.risk,d.run,d.revision,d.task,d.binding_digest,a.epoch FROM flow_native_v1.deliberate_repeat d
        JOIN flow_native_v1.attempt a ON a.id = d.attempt WHERE (a.run,a.revision,a.task) = ($1,$2,$3) LIMIT 2", &params(id))?;
    let row = match rows.as_slice() {
        [] => return Ok(None),
        [row] => row,
        _ => return Err(Error::Invariant),
    };
    let reason = match (
        row.try_get::<_, &str>(5)?,
        row.try_get::<_, Option<String>>(6)?,
    ) {
        ("unresolved", None) => HoldReason::PriorDispatchUnresolved,
        ("cancelled", None) => HoldReason::CancelledAfterAdmission,
        ("failed", Some(commit)) => HoldReason::AcceptedFailure { commit },
        _ => return Err(Error::Invariant),
    };
    if row.try_get::<_, &str>(7)? != RISK {
        return Err(Error::Invariant);
    }
    let key =
        |column| StableKey::new(row.try_get::<_, &str>(column)?).map_err(|_| Error::Invariant);
    let scopes = write_scope::declaration(tx, id)?
        .iter()
        .map(hold::scope)
        .collect::<Result<Vec<_>, _>>()?;
    let request = DeliberateRepeatRequest {
        authority: Deployment {
            namespace: namespace.into(),
            incarnation: row.try_get(2)?,
        },
        original: HoldDetails {
            summary: HoldSummary {
                invocation: id.clone(),
                attempt: row.try_get(0)?,
                epoch: row.try_get(12)?,
                generation: row.try_get(1)?,
                reason,
            },
            writes: WriteSet::new(
                StableKey::new(namespace).map_err(|_| Error::Invariant)?,
                &scopes,
            )
            .map_err(|_| Error::Invariant)?,
        },
        actor: key(3)?,
        reason: key(4)?,
        risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        replacement: InvocationId {
            run: row.try_get(8)?,
            revision: row.try_get(9)?,
            task: row.try_get(10)?,
        },
    };
    let (candidate, digest) = check_pins(tx, &request).map_err(|error| match error {
        Error::Rejected(_) => Error::Invariant,
        other => other,
    })?;
    if digest != row.try_get::<_, &str>(11)? {
        return Err(Error::Invariant);
    }
    if let Some((attempt, generation)) = use_link(tx, &request.original.summary.attempt)? {
        validate_use(tx, &request, &candidate, &attempt, generation)?;
    } else if candidate.epoch != 0 || !matches!(candidate.state.as_str(), "ready" | "cancelled") {
        return Err(Error::Invariant);
    }
    Ok(Some(request))
}

fn use_link(tx: &mut Transaction<'_>, attempt: &str) -> Result<Option<(String, i64)>, Error> {
    tx.query_opt("SELECT replacement_attempt,replacement_generation FROM flow_native_v1.deliberate_repeat_use WHERE attempt = $1", &[&attempt])?
        .map(|row| Ok((row.try_get(0)?, row.try_get(1)?))).transpose()
}

fn validate_use(
    tx: &mut Transaction<'_>,
    decision: &DeliberateRepeatRequest,
    candidate: &LockedInvocation,
    attempt: &str,
    generation: i64,
) -> Result<(), Error> {
    let id = &decision.replacement;
    let hold = &decision.original.summary;
    let (reason, failure) = hold_reason(&hold.reason);
    let valid: bool = tx.query_one("SELECT EXISTS(
        SELECT 1 FROM flow_native_v1.attempt a JOIN flow_native_v1.worker w ON w.incarnation = a.worker
        JOIN flow_native_v1.write_reservation r USING (run,revision,task,epoch)
        JOIN flow_native_v1.write_reservation prior ON prior.generation = $8
        JOIN flow_native_v1.invocation original ON (original.run,original.revision,original.task) = (prior.run,prior.revision,prior.task)
        WHERE a.id = $1 AND r.generation = $2 AND (a.run,a.revision,a.task) = ($3,$4,$5)
          AND a.epoch = 1 AND w.deployment = $6 AND a.dispatch_gate IS NOT NULL AND prior.released
          AND (($9 = 'unresolved' AND original.state IN ('held','cancel_held'))
            OR ($9 = 'cancelled' AND original.state = 'cancel_held')
            OR ($9 = 'failed' AND original.state = 'complete' AND EXISTS (
              SELECT 1 FROM flow_native_v1.acceptance c WHERE (c.run,c.revision,c.task) = (prior.run,prior.revision,prior.task)
                AND c.attempt = $11 AND NOT c.succeeded AND c.commit_id = $10)))
          AND (($7 = 'active' AND a.state = 'active' AND a.dispatch_gate <> 'sealed_without_authorization')
            OR ($7 IN ('held','cancel_held') AND a.state = 'held')
            OR ($7 = 'complete' AND a.state = 'complete' AND a.dispatch_gate = 'authorized'))
          AND NOT EXISTS(SELECT 1 FROM flow_native_v1.protected_key k WHERE (k.run,k.revision,k.task) = ($3,$4,$5))
          AND NOT EXISTS(SELECT 1 FROM flow_native_v1.non_start_eligibility WHERE attempt = a.id)
          AND NOT EXISTS(SELECT 1 FROM flow_native_v1.deliberate_repeat WHERE attempt = a.id))",
        &[&attempt,&generation,&id.run,&id.revision,&id.task,&decision.authority.incarnation,&candidate.state,&hold.generation,&reason,&failure,&hold.attempt])?.try_get(0)?;
    if !valid || !valid_key(attempt) || candidate.epoch != 1 || generation <= hold.generation {
        return Err(Error::Invariant);
    }
    Ok(())
}

pub(super) fn validate_replacement_keys(
    tx: &mut Transaction<'_>,
    namespace: &str,
    id: &InvocationId,
    epoch: i64,
) -> Result<bool, Error> {
    let Some(row) = tx.query_opt(
        "SELECT a.run,a.revision,a.task FROM flow_native_v1.deliberate_repeat_use u
        JOIN flow_native_v1.attempt a ON a.id = u.attempt
        JOIN flow_native_v1.attempt t ON t.id = u.replacement_attempt
        WHERE (t.run,t.revision,t.task,t.epoch) = ($1,$2,$3,$4)",
        &[&id.run, &id.revision, &id.task, &epoch],
    )?
    else {
        return Ok(false);
    };
    let original = invocation_id(&row);
    let decision = read_decision(tx, namespace, &original)?.ok_or(Error::Invariant)?;
    if &decision.replacement != id {
        return Err(Error::Invariant);
    }
    Ok(true)
}

pub(super) fn validate_history(tx: &mut Transaction<'_>, namespace: &str) -> Result<(), Error> {
    tx.batch_execute(
        "DECLARE restored_repeat NO SCROLL CURSOR FOR SELECT a.run,a.revision,a.task
        FROM flow_native_v1.deliberate_repeat d JOIN flow_native_v1.attempt a ON a.id = d.attempt",
    )?;
    loop {
        let rows = tx.query("FETCH FORWARD 64 FROM restored_repeat", &[])?;
        if rows.is_empty() {
            break;
        }
        for row in &rows {
            let id = InvocationId {
                run: row.try_get(0)?,
                revision: row.try_get(1)?,
                task: row.try_get(2)?,
            };
            read_decision(tx, namespace, &id)?.ok_or(Error::Invariant)?;
        }
    }
    tx.batch_execute("CLOSE restored_repeat")?;
    Ok(())
}
