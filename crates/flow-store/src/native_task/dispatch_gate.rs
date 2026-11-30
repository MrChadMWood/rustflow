//! Exact fenced gate decisions. Neither command releases a reservation.
use super::*;
use flow_model::native_dispatch_gate::{
    DispatchGate, GateCommand, GateDecision, SealDispatchGate, decide,
};

pub(super) fn gate(conn: &Connection, attempt: &str) -> Result<Option<DispatchGate>> {
    let raw: Option<String> = conn.query_row(
        "SELECT dispatch_gate FROM attempt WHERE id = ?1",
        [attempt],
        |r| r.get(0),
    )?;
    raw.as_deref()
        .map(DispatchGate::parse)
        .transpose()
        .map_err(|_| CommandError::Format)
}

fn advance(tx: &Connection, attempt: &str, next: DispatchGate) -> Result<()> {
    if tx.execute(
        "UPDATE attempt SET dispatch_gate = ?2 WHERE id = ?1 AND dispatch_gate = 'reserved'",
        params![attempt, next.label()],
    )? != 1
    {
        return Err(CommandError::Format);
    }
    Ok(())
}

impl SqliteTaskStore {
    /// True only for a fresh, committed authorization. Never dispatch after
    /// false or an error (including an ambiguous commit response).
    pub fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool> {
        require(valid_fence(fence))?;
        self.write(|tx, deployment| {
            active_deadline(tx, deployment, fence, now(tx)?)?;
            if !protected::gated_route(tx, &fence.invocation)? {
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
    ) -> Result<bool> {
        require(request.is_valid())?;
        self.write(|tx, deployment| {
            let hold = &request.hold.summary;
            if deployment != &request.authority || hold::read_details(tx, &hold.invocation, &deployment.namespace, false)?.as_ref() != Some(&request.hold) {
                return Err(Rejection::Stale.into());
            }
            if !protected::gated_route(tx, &hold.invocation)? { return Err(Rejection::Conflict.into()); }
            let args = params![hold.attempt, hold.generation, deployment.incarnation, request.actor.as_str(), request.reason.as_str()];
            match decide(gate(tx, &hold.attempt)?, GateCommand::SealWithoutAuthorization) {
                GateDecision::Advance(next) => {
                    advance(tx, &hold.attempt, next)?;
                    if tx.execute("INSERT INTO dispatch_gate_seal VALUES (?1,?2,?3,?4,?5)", args)? != 1 { return Err(CommandError::Format); }
                    Ok(true)
                }
                GateDecision::Retained if tx.query_row("SELECT EXISTS(SELECT 1 FROM dispatch_gate_seal WHERE (attempt,hold_generation,authority,actor,reason) = (?1,?2,?3,?4,?5))", args, |row| row.get::<_, bool>(0))? => Ok(false),
                _ => Err(Rejection::Conflict.into()),
            }
        })
    }
}

impl flow_model::native_consumption::GatedConsumptionCommands for SqliteTaskStore {
    fn reserve_gated_consumption(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        admission: &flow_model::protected_admission::ProtectedAdmission,
        intent: &flow_model::native_consumption::ProtectedConsumptionIntent,
    ) -> std::result::Result<Option<Fence>, CommandError> {
        SqliteTaskStore::reserve_gated_consumption(self, id, worker, lease_ms, admission, intent)
    }

    fn authorize_gated_dispatch(
        &mut self,
        fence: &Fence,
    ) -> std::result::Result<bool, CommandError> {
        SqliteTaskStore::authorize_gated_dispatch(self, fence)
    }
}
