//! Exact fenced gate decisions using native invocation/attempt locking.
use super::*;
use flow_model::native_dispatch_gate::{
    DispatchGate, GateCommand, GateDecision, SealDispatchGate, decide,
};

pub(super) fn gate(tx: &mut Transaction<'_>, attempt: &str) -> Result<Option<DispatchGate>, Error> {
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
        validate(request.is_valid())?;
        self.command(|tx| {
            let hold = &request.hold.summary;
            if request.authority != self.deployment { return Err(Rejection::Stale.into()); }
            let invocation = lock_invocation(tx, &hold.invocation)?.ok_or(Rejection::Stale)?;
            if hold::details(tx, &self.deployment.namespace, &hold.invocation, false)?.as_ref() != Some(&request.hold) {
                return Err(Rejection::Stale.into());
            }
            if !invocation.gated_dispatch { return Err(Rejection::Conflict.into()); }
            let args: &[&(dyn postgres::types::ToSql + Sync)] = &[&hold.attempt, &hold.generation, &request.authority.incarnation, &request.actor.as_str(), &request.reason.as_str()];
            match decide(gate(tx, &hold.attempt)?, GateCommand::SealWithoutAuthorization) {
                GateDecision::Advance(next) => {
                    advance(tx, &hold.attempt, next)?;
                    if tx.execute("INSERT INTO flow_native_v1.dispatch_gate_seal VALUES ($1,$2,$3,$4,$5)", args)? != 1 { return Err(Error::Invariant); }
                    Ok(true)
                }
                GateDecision::Retained if tx.query_one("SELECT EXISTS(SELECT 1 FROM flow_native_v1.dispatch_gate_seal WHERE (attempt,hold_generation,authority,actor,reason) = ($1,$2,$3,$4,$5))", args)?.try_get::<_, bool>(0)? => Ok(false),
                _ => Err(Rejection::Conflict.into()),
            }
        })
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
