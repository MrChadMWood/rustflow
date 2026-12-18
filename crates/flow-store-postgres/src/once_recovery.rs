//! Audit-only recovery for write-once admissions.
use super::*;
use flow_model::{
    identity::blob_digest,
    native_dispatch_gate::DispatchGate,
    native_hold::{HoldDetails, HoldReason},
    native_repeat::RepeatRisk,
    once_admission::OnceTarget,
    once_recovery::{
        OnceDispatch, OnceRecoveryAction, OnceRecoveryRequest, OnceRecoveryState,
        validate_once_recovery,
    },
    protected_admission::{MAX_WRITE_SCOPES, StableKey, WriteScope},
};

impl PostgresTasks {
    /// Spend one exact decision. A returned fence is reserved, not authorized.
    pub fn reserve_once_recovery(
        &mut self,
        decision: &OnceRecoveryRequest,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Fence>, Error> {
        let hold = &decision.original.summary;
        let original = &hold.invocation;
        let id = &decision.replacement;
        validate(
            original.is_valid()
                && id.is_valid()
                && id != original
                && valid_key(worker)
                && (1..=MAX_LEASE_MS).contains(&lease_ms),
        )?;
        self.command(|tx| {
            if self.deployment != decision.authority { return Err(Rejection::Stale.into()); }
            let namespace = &self.deployment.namespace;
            let policy = placement::lock_head(tx, false)?;
            let slot = placement::registered_slot(tx, &self.deployment, worker)?;
            non_start::lock_pair(tx, original, id)?;
            let Some(retained) = read_audit(tx, namespace, original)? else { return Ok(None); };
            if &retained != decision { return Err(Rejection::Conflict.into()); }
            if use_link(tx, hold.generation)?.is_some()
                || held_resolution::abandoned(tx, namespace, original, hold.generation)?
                || hold::details(tx, namespace, original, false)?.as_ref() != Some(&decision.original)
            { return Ok(None); }
            // A run-wide cancellation also fences the derived replacement of
            // an ordinary once task; its lock order matches cancellation.
            if id.run == preview_once::REPEAT_RUN && preview_once::run_cancelled(tx)? {
                return Ok(None);
            }
            let candidate = read_invocation(tx, id, false)?.ok_or(Error::Invariant)?;
            if candidate.epoch != 0 || candidate.state != "ready"
                || predecessors::successful(tx, id, &candidate.predecessors)?.is_none()
            { return Ok(None); }
            placement::check_claim(tx, policy, &candidate, worker, &slot)?;
            if !write_scope::lock_anchors(tx, id)? { return Err(Error::Invariant); }
            // Re-read guard ownership and overlap after waiting on anchors.
            check_binding(tx, decision, true)?;
            if write_scope::reservations_block(tx, id, Some(hold.generation))? { return Ok(None); }
            if tx.execute("UPDATE flow_native_v1.write_reservation SET released = true WHERE generation = $1 AND NOT released", &[&hold.generation])? != 1 {
                return Err(Error::Invariant);
            }
            let (attempt, _, generation) = protected::insert_claim(tx, &candidate, 1, worker, lease_ms, policy, true)?.ok_or(Error::Invariant)?;
            let generation = generation.ok_or(Error::Invariant)?;
            if tx.execute("INSERT INTO flow_native_v1.once_recovery_use VALUES ($1,$2,$3)", &[&hold.generation,&attempt,&generation])? != 1 {
                return Err(Error::Invariant);
            }
            Ok(Some(Fence { deployment: self.deployment.clone(), invocation: id.clone(), worker_incarnation: worker.into(), attempt, epoch: 1 }))
        })
    }

    /// Record one exact operator decision. False acknowledges retained history only.
    pub fn record_once_recovery(&mut self, request: &OnceRecoveryRequest) -> Result<bool, Error> {
        let id = &request.original.summary.invocation;
        let replacement = &request.replacement;
        validate(id.is_valid() && replacement.is_valid() && id != replacement)?;
        self.command(|tx| {
            if self.deployment != request.authority {
                return Err(Rejection::Stale.into());
            }
            // The ordinary once route submits its derived replacement here,
            // under the original's lock, before both invocations are locked.
            preview_once::prepare_replacement(tx, request)?;
            // Serialize with cancellation, release, abandonment and competing
            // decisions naming either invocation. No guards are changed here.
            non_start::lock_pair(tx, id, replacement)?;
            let namespace = &self.deployment.namespace;
            if let Some(prior) = read_audit(tx, namespace, id)? {
                return if &prior == request {
                    Ok(false)
                } else {
                    Err(Rejection::Conflict.into())
                };
            }
            if hold::details(tx, namespace, id, false)?.as_ref() != Some(&request.original) {
                return Err(Rejection::Stale.into());
            }
            let binding = check_binding(tx, request, true)?;
            if is_selected_replacement(tx, replacement)? {
                return Err(Rejection::Conflict.into());
            }
            if tx.execute(
                "INSERT INTO flow_native_v1.once_recovery VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)",
                &[
                    &request.original.summary.generation,
                    &request.authority.incarnation,
                    &request.actor.as_str(),
                    &request.reason.as_str(),
                    &action_label(&request.action),
                    &reason_label(&request.original.summary.reason),
                    &replacement.run,
                    &replacement.revision,
                    &replacement.task,
                    &binding,
                ],
            )? != 1
            {
                return Err(Error::Invariant);
            }
            Ok(true)
        })
    }

    /// Read validated history from a nonlocking snapshot, including inactive copies.
    pub fn lookup_once_recovery(
        &self,
        id: &InvocationId,
    ) -> Result<Option<OnceRecoveryRequest>, Error> {
        validate(id.is_valid())?;
        self.inspect(|tx| read_audit(tx, &self.deployment.namespace, id))
    }
}

pub(super) fn is_selected_replacement(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
) -> Result<bool, Error> {
    Ok(tx
        .query_opt(
            "SELECT 1 FROM flow_native_v1.once_recovery WHERE (run,revision,task) = ($1,$2,$3)",
            &params(id),
        )?
        .is_some())
}

impl flow_model::once_recovery::OnceReplacementCommands for PostgresTasks {
    fn reserve_once_recovery(
        &mut self,
        decision: &OnceRecoveryRequest,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Fence>, Error> {
        PostgresTasks::reserve_once_recovery(self, decision, worker, lease_ms)
    }

    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool, Error> {
        PostgresTasks::authorize_gated_dispatch(self, fence)
    }
}

impl flow_model::once_recovery::OnceRecoveryRecording for PostgresTasks {
    fn inspect_hold_for_once_recovery(
        &self,
        id: &InvocationId,
    ) -> Result<Option<flow_model::native_hold::HoldDetails>, Error> {
        self.inspect_hold(id)
    }

    fn record_once_recovery(&mut self, decision: &OnceRecoveryRequest) -> Result<bool, Error> {
        PostgresTasks::record_once_recovery(self, decision)
    }
}

fn key(value: &str) -> Result<StableKey, Error> {
    StableKey::new(value).map_err(|_| Error::Invariant)
}

const REPEAT: &str = "accept_possible_overlap_and_duplicate_effects";

fn action_label(action: &OnceRecoveryAction) -> &'static str {
    match action {
        OnceRecoveryAction::NonStart { .. } => "non_start",
        OnceRecoveryAction::DeliberateRepeat {
            risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        } => REPEAT,
    }
}

fn reason_label(reason: &HoldReason) -> &'static str {
    match reason {
        HoldReason::PriorDispatchUnresolved => "unresolved",
        HoldReason::CancelledAfterAdmission => "cancelled",
        HoldReason::AcceptedFailure { .. } => "failed",
    }
}

fn check_binding(
    tx: &mut Transaction<'_>,
    request: &OnceRecoveryRequest,
    fresh: bool,
) -> Result<String, Error> {
    let hold = &request.original.summary;
    let id = &hold.invocation;
    let namespace = &request.authority.namespace;
    let original = read_invocation(tx, id, false)?.ok_or(Rejection::Stale)?;
    let replacement = read_invocation(tx, &request.replacement, false)?.ok_or(Rejection::Stale)?;
    if !original.once_only
        || !replacement.once_only
        || !replacement.gated_dispatch
        || !write_scope::matches_declaration(
            tx,
            &request.replacement,
            Some(&request.original.writes),
        )?
    {
        return Err(Rejection::Conflict.into());
    }
    // On writes both invocation rows are already locked; on reads use the
    // passive snapshot. Do not use the locking gate accessor for history.
    let attempt = tx
        .query_opt(
            "SELECT w.deployment, a.dispatch_gate FROM flow_native_v1.attempt a
        JOIN flow_native_v1.worker w ON w.incarnation = a.worker
        WHERE a.id = $1 AND (a.run,a.revision,a.task,a.epoch) = ($2,$3,$4,$5)",
            &[&hold.attempt, &id.run, &id.revision, &id.task, &hold.epoch],
        )?
        .ok_or(Error::Invariant)?;
    let authority = Deployment {
        namespace: namespace.clone(),
        incarnation: attempt.try_get(0)?,
    };
    let gate = attempt
        .try_get::<_, Option<&str>>(1)?
        .map(DispatchGate::parse)
        .transpose()
        .map_err(|_| Error::Invariant)?;
    let seal = dispatch_gate::read_seal(tx, namespace, id)?;
    let dispatch = match (original.gated_dispatch, gate, seal.as_ref()) {
        (false, None, None) => OnceDispatch::Ungated,
        (true, Some(DispatchGate::SealedWithoutAuthorization), Some(seal)) => {
            OnceDispatch::Sealed(seal)
        }
        (true, Some(gate), None) => OnceDispatch::Gated(gate),
        _ => return Err(Error::Invariant),
    };
    let guards = owned_guards(tx, &hold.attempt)?;
    let other_guard_overlap = tx.query_one("SELECT EXISTS(SELECT 1 FROM flow_native_v1.declared_write d
        JOIN flow_native_v1.once_guard g ON g.asset = d.name AND (g.slice = d.slice OR g.slice = '' OR d.slice = '')
        WHERE (d.run,d.revision,d.task) = ($1,$2,$3) AND d.kind = 'asset' AND g.attempt <> $4)",
        &[&id.run,&id.revision,&id.task,&hold.attempt])?.try_get(0)?;
    validate_once_recovery(
        request,
        &OnceRecoveryState {
            active_authority: &request.authority,
            original_authority: &authority,
            live_hold: Some(&request.original),
            original: &original.invocation,
            replacement: &replacement.invocation,
            replacement_writes: Some(&request.original.writes),
            original_dispatch: dispatch,
            owned_guards: &guards,
            other_guard_overlap,
            replacement_ready_unclaimed: !fresh
                || (replacement.state == "ready" && replacement.epoch == 0),
            original_is_replacement: tx
                .query_opt(
                    "SELECT 1 FROM flow_native_v1.once_recovery_use WHERE replacement_attempt = $1",
                    &[&hold.attempt],
                )?
                .is_some(),
            abandoned: fresh && held_resolution::abandoned(tx, namespace, id, hold.generation)?,
        },
    )
    .map_err(|_| Rejection::Conflict)?;
    binding_digest(request, &original.invocation, &authority)
}

/// The exact original attempt's retained once guards, in canonical order.
fn owned_guards(tx: &mut Transaction<'_>, attempt: &str) -> Result<Vec<OnceTarget>, Error> {
    let mut guards = Vec::new();
    for row in tx.query(
        "SELECT asset,slice FROM flow_native_v1.once_guard WHERE attempt = $1 LIMIT $2",
        &[&attempt, &((MAX_WRITE_SCOPES + 1) as i64)],
    )? {
        let asset = key(row.try_get(0)?)?;
        let slice: &str = row.try_get(1)?;
        guards.push(if slice.is_empty() {
            OnceTarget::Asset { asset }
        } else {
            OnceTarget::Partition {
                asset,
                partition: key(slice)?,
            }
        });
    }
    guards.sort_unstable();
    Ok(guards)
}

/// Exclusion can be released without an assessment only when separate
/// immutable admission keys already cover the original possible dispatch:
/// the complete once-guard set of an ungated or authorized once-only attempt,
/// or the owned operation/application keys of an ungated protected binding.
/// Reserved and sealed gates, destination-confirmation consumption and plain
/// scoped writes are refused. Works on the passive history snapshot, too.
pub(super) fn can_release_without_repeat(
    tx: &mut Transaction<'_>,
    hold: &HoldDetails,
) -> Result<bool, Error> {
    use flow_model::once_admission::OnceAdmission;
    let summary = &hold.summary;
    let id = &summary.invocation;
    let namespace = hold.writes.namespace().as_str();
    let invocation = read_invocation(tx, id, false)?.ok_or(Error::Invariant)?;
    let gate = tx
        .query_opt(
            "SELECT dispatch_gate FROM flow_native_v1.attempt
             WHERE id = $1 AND (run,revision,task,epoch) = ($2,$3,$4,$5)",
            &[
                &summary.attempt,
                &id.run,
                &id.revision,
                &id.task,
                &summary.epoch,
            ],
        )?
        .ok_or(Error::Invariant)?
        .try_get::<_, Option<&str>>(0)?
        .map(DispatchGate::parse)
        .transpose()
        .map_err(|_| Error::Invariant)?;
    let sealed = dispatch_gate::read_seal(tx, namespace, id)?.is_some();
    let ungated = match (invocation.gated_dispatch, gate, sealed) {
        (false, None, false) => true,
        (true, Some(DispatchGate::Authorized), false) => false,
        (true, Some(_), _) => return Ok(false),
        _ => return Err(Error::Invariant),
    };
    if invocation.once_only {
        let targets = OnceAdmission::for_writes(&hold.writes).map_err(|_| Error::Invariant)?;
        return Ok(targets.targets() == owned_guards(tx, &summary.attempt)?.as_slice());
    }
    if !ungated {
        return Ok(false);
    }
    let binding: Option<String> = tx
        .query_one(
            "SELECT CASE WHEN protected_consumption IS NULL THEN protected_binding END
             FROM flow_native_v1.invocation WHERE (run,revision,task) = ($1,$2,$3)",
            &params(id),
        )?
        .try_get(0)?;
    let Some(binding) = binding else {
        return Ok(false);
    };
    protected::validate_attempt_keys(tx, id, summary.epoch, &binding, namespace)?;
    Ok(true)
}

fn use_link(tx: &mut Transaction<'_>, generation: i64) -> Result<Option<(String, i64)>, Error> {
    tx.query_opt("SELECT replacement_attempt,replacement_generation FROM flow_native_v1.once_recovery_use WHERE hold_generation = $1", &[&generation])?
        .map(|row| Ok((row.try_get(0)?, row.try_get(1)?))).transpose()
}

fn validate_use(tx: &mut Transaction<'_>, request: &OnceRecoveryRequest) -> Result<(), Error> {
    let id = &request.replacement;
    let prior = request.original.summary.generation;
    let valid: bool = if let Some((attempt, generation)) = use_link(tx, prior)? {
        tx.query_one("SELECT EXISTS(SELECT 1 FROM flow_native_v1.attempt a
            JOIN flow_native_v1.worker w ON w.incarnation = a.worker
            JOIN flow_native_v1.write_reservation r USING (run,revision,task,epoch)
            JOIN flow_native_v1.write_reservation prior ON prior.generation = $1
            JOIN flow_native_v1.invocation i ON (i.run,i.revision,i.task) = (a.run,a.revision,a.task)
            WHERE prior.released AND r.generation = $2 AND r.generation > prior.generation
              AND a.id = $3 AND (a.run,a.revision,a.task) = ($4,$5,$6) AND a.epoch = 1 AND i.epoch = 1
              AND w.deployment = $7 AND a.dispatch_gate IS NOT NULL
              AND NOT EXISTS(SELECT 1 FROM flow_native_v1.once_guard WHERE attempt = a.id))",
            &[&prior,&generation,&attempt,&id.run,&id.revision,&id.task,&request.authority.incarnation])?.try_get(0)?
    } else {
        read_invocation(tx, id, false)?
            .is_some_and(|i| i.epoch == 0 && matches!(i.state.as_str(), "ready" | "cancelled"))
    };
    if !valid {
        return Err(Error::Invariant);
    }
    Ok(())
}

fn binding_digest(
    request: &OnceRecoveryRequest,
    original: &Invocation,
    authority: &Deployment,
) -> Result<String, Error> {
    let hold = &request.original.summary;
    let writes: Vec<_> = request
        .original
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
    let seal = match &request.action {
        OnceRecoveryAction::NonStart { seal } => Some((
            &seal.authority,
            seal.actor.as_str(),
            seal.reason.as_str(),
            reason_label(&seal.original.summary.reason),
        )),
        _ => None,
    };
    let failure = match &hold.reason {
        HoldReason::AcceptedFailure { commit } => Some(commit),
        _ => None,
    };
    let bytes = serde_json::to_vec(&(
        "rustflow/once-recovery/v1",
        &request.authority,
        authority,
        (
            &hold.invocation,
            &hold.attempt,
            hold.epoch,
            hold.generation,
            reason_label(&hold.reason),
            failure,
        ),
        (
            &original.definition,
            &original.inputs,
            &original.output_contract,
        ),
        writes,
        &request.replacement,
        request.actor.as_str(),
        request.reason.as_str(),
        action_label(&request.action),
        seal,
    ))
    .map_err(|_| Error::Invariant)?;
    Ok(blob_digest(&bytes))
}

pub(super) fn read_audit(
    tx: &mut Transaction<'_>,
    namespace: &str,
    id: &InvocationId,
) -> Result<Option<OnceRecoveryRequest>, Error> {
    let Some(row) = tx.query_opt("SELECT o.hold_generation,o.authority,o.actor,o.reason,o.action,o.hold_reason,
        o.run,o.revision,o.task,o.binding, (NOT r.released OR EXISTS(SELECT 1 FROM flow_native_v1.write_exclusion_release x WHERE x.hold_generation = r.generation)
          OR EXISTS(SELECT 1 FROM flow_native_v1.once_recovery_use u WHERE u.hold_generation = r.generation))
        FROM flow_native_v1.once_recovery o JOIN flow_native_v1.write_reservation r ON r.generation = o.hold_generation
        WHERE (r.run,r.revision,r.task) = ($1,$2,$3)", &params(id))? else { return Ok(None); };
    let mut original = hold::details(tx, namespace, id, true)?.ok_or(Error::Invariant)?;
    if !row.try_get::<_, bool>(10)? || original.summary.generation != row.try_get::<_, i64>(0)? {
        return Err(Error::Invariant);
    }
    match (row.try_get::<_, &str>(5)?, &original.summary.reason) {
        (
            "unresolved",
            HoldReason::PriorDispatchUnresolved | HoldReason::CancelledAfterAdmission,
        ) => original.summary.reason = HoldReason::PriorDispatchUnresolved,
        ("cancelled", HoldReason::CancelledAfterAdmission)
        | ("failed", HoldReason::AcceptedFailure { .. }) => (),
        _ => return Err(Error::Invariant),
    }
    let action = match row.try_get::<_, &str>(4)? {
        "non_start" => OnceRecoveryAction::NonStart {
            seal: Box::new(dispatch_gate::read_seal(tx, namespace, id)?.ok_or(Error::Invariant)?),
        },
        REPEAT => OnceRecoveryAction::DeliberateRepeat {
            risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        },
        _ => return Err(Error::Invariant),
    };
    let request = OnceRecoveryRequest {
        authority: Deployment {
            namespace: namespace.into(),
            incarnation: row.try_get(1)?,
        },
        original,
        action,
        actor: key(row.try_get(2)?)?,
        reason: key(row.try_get(3)?)?,
        replacement: InvocationId {
            run: row.try_get(6)?,
            revision: row.try_get(7)?,
            task: row.try_get(8)?,
        },
    };
    let binding = check_binding(tx, &request, false).map_err(|error| match error {
        Error::Rejected(_) => Error::Invariant,
        other => other,
    })?;
    if binding != row.try_get::<_, &str>(9)? {
        return Err(Error::Invariant);
    }
    validate_use(tx, &request)?;
    Ok(Some(request))
}

pub(super) fn validate_history(tx: &mut Transaction<'_>, namespace: &str) -> Result<(), Error> {
    for row in tx.query(
        "SELECT r.run,r.revision,r.task FROM flow_native_v1.once_recovery o
        JOIN flow_native_v1.write_reservation r ON r.generation = o.hold_generation",
        &[],
    )? {
        read_audit(tx, namespace, &invocation_id(&row))?.ok_or(Error::Invariant)?;
    }
    Ok(())
}
