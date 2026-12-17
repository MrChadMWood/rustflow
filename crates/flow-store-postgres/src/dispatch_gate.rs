//! Exact fenced gate decisions using native invocation/attempt locking.
use super::*;
use flow_model::native_dispatch_gate::{
    DispatchGate, DispatchGateSealRecord, GateCommand, GateDecision, SealDecision,
    SealDispatchGate, SealRefusal, decide, retained_seal_hold_reason, seal_hold_reason_label,
};

pub(super) fn gate(
    tx: &mut impl TransactionSql,
    attempt: &str,
) -> Result<Option<DispatchGate>, Error> {
    let raw: Option<String> = tx
        .query_one(
            "SELECT dispatch_gate FROM flow_native_v1.attempt WHERE id = $1 FOR UPDATE",
            &[&attempt],
        )?
        .try_get(0)?;
    raw.as_deref()
        .map(DispatchGate::parse)
        .transpose()
        .map_err(|_| Error::Invariant)
}

fn advance(tx: &mut Transaction<'_>, attempt: &str, next: DispatchGate) -> Result<(), Error> {
    if tx.execute("UPDATE flow_native_v1.attempt SET dispatch_gate = $2 WHERE id = $1 AND dispatch_gate = 'reserved'", &[&attempt, &next.label()])? != 1 {
        return Err(Error::Invariant);
    }
    Ok(())
}

impl PostgresTasks {
    /// Read the exact retained seal, including while the deployment is inactive.
    pub fn lookup_dispatch_gate_seal(
        &self,
        id: &InvocationId,
    ) -> Result<Option<DispatchGateSealRecord>, Error> {
        validate(id.is_valid())?;
        self.inspect(|tx| read_seal(tx, &self.deployment.namespace, id))
    }
}

pub(super) fn read_seal(
    tx: &mut Transaction<'_>,
    namespace: &str,
    id: &InvocationId,
) -> Result<Option<DispatchGateSealRecord>, Error> {
    let row = tx.query_opt("SELECT a.id, a.dispatch_gate, s.hold_generation, s.authority, s.actor, s.reason, s.original_hold_reason, i.gated_dispatch,
                  (a.state = 'held' AND r.released = (u.original_attempt IS NOT NULL OR ou.hold_generation IS NOT NULL)) IS TRUE
              FROM flow_native_v1.attempt a JOIN flow_native_v1.invocation i USING (run,revision,task)
              LEFT JOIN flow_native_v1.dispatch_gate_seal s ON s.attempt = a.id
              LEFT JOIN flow_native_v1.write_reservation r ON r.generation = s.hold_generation
              LEFT JOIN flow_native_v1.non_start_use u ON u.original_attempt = s.attempt
              LEFT JOIN flow_native_v1.once_recovery_use ou ON ou.hold_generation = s.hold_generation
              WHERE (a.run,a.revision,a.task) = ($1,$2,$3) AND (a.dispatch_gate = 'sealed_without_authorization' OR s.attempt IS NOT NULL) LIMIT 2", &params(id))?;
    let Some(row) = row else {
        return Ok(None);
    };
    let incarnation: String = row.try_get(3)?;
    if !valid_key(&incarnation)
        || !row.try_get::<_, bool>(7)?
        || !row.try_get::<_, bool>(8)?
        || row.try_get::<_, Option<&str>>(1)?
            != Some(DispatchGate::SealedWithoutAuthorization.label())
    {
        return Err(Error::Invariant);
    }
    let mut original = hold::details(tx, namespace, id, true)?.ok_or(Error::Invariant)?;
    if original.summary.attempt != row.try_get::<_, &str>(0)?
        || original.summary.generation != row.try_get::<_, i64>(2)?
    {
        return Err(Error::Invariant);
    }
    original.summary.reason = retained_seal_hold_reason(row.try_get(6)?, &original.summary.reason)
        .ok_or(Error::Invariant)?;
    Ok(Some(DispatchGateSealRecord {
        authority: Deployment {
            namespace: namespace.into(),
            incarnation,
        },
        original,
        actor: flow_model::protected_admission::StableKey::new(row.try_get(4)?)
            .map_err(|_| Error::Invariant)?,
        reason: flow_model::protected_admission::StableKey::new(row.try_get(5)?)
            .map_err(|_| Error::Invariant)?,
    }))
}

impl PostgresTasks {
    /// True only for fresh committed authorization. Never dispatch after false
    /// or an error, including an ambiguous commit response.
    pub fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool, Error> {
        validate(valid_fence(fence))?;
        self.command(|tx| {
            if fence.deployment != self.deployment {
                return Err(Rejection::Stale.into());
            }
            let invocation = lock_invocation(tx, &fence.invocation)?.ok_or(Rejection::Stale)?;
            active_fence(tx, Some(&invocation), fence)?;
            if !invocation.gated_dispatch {
                return Ok(false);
            }
            let GateDecision::Advance(next) =
                decide(gate(tx, &fence.attempt)?, GateCommand::Authorize)
            else {
                return Ok(false);
            };
            advance(tx, &fence.attempt, next)?;
            Ok(true)
        })
    }

    /// Trusted operator entry; the caller authenticates and authorizes the
    /// complete request before entry. False is exact audit replay, not mutation.
    pub fn seal_dispatch_without_authorization(
        &mut self,
        request: &SealDispatchGate,
    ) -> Result<bool, Error> {
        self.seal_gate(request, true, &mut None)
    }

    /// Every refusal below is decided before the gate advance or the seal
    /// insert, and an error rolls the whole transaction back. `refusal`
    /// records a reason that a bare rejection cannot carry.
    fn seal_gate(
        &mut self,
        request: &SealDispatchGate,
        allow_once: bool,
        refusal: &mut Option<SealRefusal>,
    ) -> Result<bool, Error> {
        validate(request.is_valid())?;
        self.command(|tx| {
            let hold = &request.hold.summary;
            if request.authority != self.deployment { return Err(Rejection::Stale.into()); }
            let invocation = lock_invocation(tx, &hold.invocation)?.ok_or(Rejection::Stale)?;
            if hold::details(tx, &self.deployment.namespace, &hold.invocation, false)?.as_ref() != Some(&request.hold) {
                return Err(Rejection::Stale.into());
            }
            if !invocation.gated_dispatch || (invocation.once_only && !allow_once) { return Err(Rejection::Conflict.into()); }
            let original_reason = seal_hold_reason_label(&hold.reason).ok_or(Rejection::Invalid)?;
            let args: &[&(dyn postgres::types::ToSql + Sync)] = &[&hold.attempt, &hold.generation, &request.authority.incarnation, &request.actor.as_str(), &request.reason.as_str(), &original_reason];
            let current = gate(tx, &hold.attempt)?;
            match decide(current, GateCommand::SealWithoutAuthorization) {
                GateDecision::Advance(next) => {
                    advance(tx, &hold.attempt, next)?;
                    if tx.execute("INSERT INTO flow_native_v1.dispatch_gate_seal VALUES ($1,$2,$3,$4,$5,$6)", args)? != 1 { return Err(Error::Invariant); }
                    Ok(true)
                }
                GateDecision::Retained if tx.query_one("SELECT EXISTS(SELECT 1 FROM flow_native_v1.dispatch_gate_seal WHERE (attempt,hold_generation,authority,actor,reason,original_hold_reason) = ($1,$2,$3,$4,$5,$6))", args)?.try_get::<_, bool>(0)? => Ok(false),
                _ => {
                    if current == Some(DispatchGate::Authorized) {
                        *refusal = Some(SealRefusal::GateAuthorized);
                    }
                    Err(Rejection::Conflict.into())
                }
            }
        })
    }
}

impl flow_model::native_dispatch_gate::DispatchGateSealing for PostgresTasks {
    fn inspect_hold_for_seal(
        &self,
        id: &InvocationId,
    ) -> Result<Option<flow_model::native_hold::HoldDetails>, Error> {
        validate(id.is_valid())?;
        self.inspect(|tx| {
            if read_invocation(tx, id, false)?.is_some_and(|invocation| invocation.once_only) {
                return Ok(None);
            }
            hold::details(tx, &self.deployment.namespace, id, false)
        })
    }

    fn seal_dispatch_without_authorization(
        &mut self,
        request: &SealDispatchGate,
    ) -> Result<SealDecision, Error> {
        let mut refusal = None;
        match self.seal_gate(request, false, &mut refusal) {
            Ok(true) => Ok(SealDecision::Sealed),
            Ok(false) => Ok(SealDecision::Retained),
            // A rejection is only ever returned before the commit, and the
            // dropped transaction rolls back: nothing was written.
            Err(Error::Rejected(rejection)) => Ok(SealDecision::Refused(
                refusal.unwrap_or(SealRefusal::from_rejection(rejection)),
            )),
            Err(error) => Err(error),
        }
    }
}

impl flow_model::native_consumption::GatedConsumptionCommands for PostgresTasks {
    fn reserve_gated_consumption(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        admission: &flow_model::protected_admission::ProtectedAdmission,
        intent: &flow_model::native_consumption::ProtectedConsumptionIntent,
    ) -> std::result::Result<Option<Fence>, Error> {
        PostgresTasks::reserve_gated_consumption(self, id, worker, lease_ms, admission, intent)
    }

    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> std::result::Result<bool, Error> {
        PostgresTasks::authorize_gated_dispatch(self, fence)
    }
}
