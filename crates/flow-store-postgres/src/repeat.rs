//! Audited deliberate-repeat decision; recording never changes admission.
use super::*;
use flow_model::{
    native_dispatch_gate::DispatchGate,
    native_hold::{HoldDetails, HoldReason, HoldSummary},
    native_non_start::GatedConsumptionPins,
    native_repeat::{
        DeliberateRepeatRequest, HeldRepeatOriginal, RepeatRisk, validate_deliberate_repeat,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
};

const RISK: &str = "possible_overlap_and_duplicate_effects";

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
    tx: &mut Transaction<'_>,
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
        || original.epoch != summary.epoch
        || !original.gated_dispatch
        || !candidate.gated_dispatch
        || !write_scope::matches_declaration(tx, replacement, Some(&request.original.writes))?
    {
        return Err(Rejection::Conflict.into());
    }
    let (binding, intent) = consumption::read_protected_pins(tx, &original.invocation, namespace)?;
    let (new_binding, new_intent) =
        consumption::read_protected_pins(tx, &candidate.invocation, namespace)?;
    let intent = intent.ok_or(Error::Invariant)?;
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
    let (_, digest) = check_pins(tx, &request).map_err(|error| match error {
        Error::Rejected(_) => Error::Invariant,
        other => other,
    })?;
    if digest != row.try_get::<_, &str>(11)? {
        return Err(Error::Invariant);
    }
    Ok(Some(request))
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
