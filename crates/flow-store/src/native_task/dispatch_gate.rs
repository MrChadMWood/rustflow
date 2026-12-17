//! Exact fenced gate decisions. Neither command releases a reservation.
use super::*;
use flow_model::native_dispatch_gate::{
    DispatchGate, DispatchGateSealRecord, GateCommand, GateDecision, SealDecision,
    SealDispatchGate, SealRefusal, decide, retained_seal_hold_reason, seal_hold_reason_label,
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
    /// Read the exact retained seal, including while the deployment is inactive.
    pub fn lookup_dispatch_gate_seal(
        &self,
        id: &InvocationId,
    ) -> Result<Option<DispatchGateSealRecord>> {
        require(id.is_valid())?;
        let tx = self.conn.unchecked_transaction()?;
        let current: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM deployment WHERE singleton = 1 AND namespace = ?1 AND incarnation = ?2)", params![self.deployment.namespace, self.deployment.incarnation], |r| r.get(0))?;
        if !current {
            return Err(Rejection::Inactive.into());
        }
        let result = read_seal(&tx, &self.deployment.namespace, id)?;
        tx.commit()?;
        Ok(result)
    }

    /// True only for a fresh, committed authorization. Never dispatch after
    /// false or an error (including an ambiguous commit response).
    pub fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool> {
        require(valid_fence(fence))?;
        self.write(|tx, deployment| {
            active_deadline(tx, deployment, fence, now(tx)?)?;
            if !protected::gated_route(tx, &fence.invocation)? {
                return Ok(false);
            }
            #[cfg(target_os = "linux")]
            if fence
                .invocation
                .run
                .starts_with(super::backfill_campaign::APPLY_RUN_PREFIX)
                && !super::backfill_campaign::apply_allowed(
                    tx,
                    deployment,
                    &fence.invocation,
                    false,
                )?
            {
                return Ok(false);
            }
            let GateDecision::Advance(next) =
                decide(gate(tx, &fence.attempt)?, GateCommand::Authorize)
            else {
                return Ok(false);
            };
            #[cfg(target_os = "linux")]
            ordered_consumption::verify_dispatch_binding(tx, deployment, &fence.invocation)?;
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
    ) -> Result<bool> {
        require(request.is_valid())?;
        self.write(|tx, deployment| {
            let hold = &request.hold.summary;
            if deployment != &request.authority || hold::read_details(tx, &hold.invocation, &deployment.namespace, false)?.as_ref() != Some(&request.hold) {
                return Err(Rejection::Stale.into());
            }
            if !protected::gated_route(tx, &hold.invocation)? { return Err(Rejection::Conflict.into()); }
            if super::consumption::read_combined_plan(tx, &hold.invocation)?.is_some() { return Err(Rejection::Conflict.into()); }
            if !allow_once && once::route(tx, &hold.invocation)? { return Err(Rejection::Conflict.into()); }
            let original_reason = seal_hold_reason_label(&hold.reason).ok_or(Rejection::Invalid)?;
            let args = params![hold.attempt, hold.generation, deployment.incarnation, request.actor.as_str(), request.reason.as_str(), original_reason];
            let current = gate(tx, &hold.attempt)?;
            match decide(current, GateCommand::SealWithoutAuthorization) {
                GateDecision::Advance(next) => {
                    advance(tx, &hold.attempt, next)?;
                    if tx.execute("INSERT INTO dispatch_gate_seal VALUES (?1,?2,?3,?4,?5,?6)", args)? != 1 { return Err(CommandError::Format); }
                    Ok(true)
                }
                GateDecision::Retained if tx.query_row("SELECT EXISTS(SELECT 1 FROM dispatch_gate_seal WHERE (attempt,hold_generation,authority,actor,reason,original_hold_reason) = (?1,?2,?3,?4,?5,?6))", args, |row| row.get::<_, bool>(0))? => Ok(false),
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

pub(super) fn read_seal(
    conn: &Connection,
    namespace: &str,
    id: &InvocationId,
) -> Result<Option<DispatchGateSealRecord>> {
    let mut stmt = conn.prepare("SELECT a.id, a.dispatch_gate, s.hold_generation, s.authority, s.actor, s.reason, s.original_hold_reason
      FROM attempt a LEFT JOIN dispatch_gate_seal s ON s.attempt = a.id
      WHERE (a.run,a.revision,a.task) = (?1,?2,?3) AND (a.dispatch_gate = 'sealed_without_authorization' OR s.attempt IS NOT NULL) LIMIT 2")?;
    let mut rows = stmt.query(params![id.run, id.revision, id.task])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let attempt: String = row.get(0)?;
    let state: Option<String> = row.get(1)?;
    let generation: i64 = row.get(2)?;
    let incarnation: String = row.get(3)?;
    let actor: String = row.get(4)?;
    let reason: String = row.get(5)?;
    let original_reason: String = row.get(6)?;
    if rows.next()?.is_some()
        || state.as_deref() != Some(DispatchGate::SealedWithoutAuthorization.label())
        || !valid_key(&incarnation)
        || !protected::gated_route(conn, id)?
    {
        return Err(CommandError::Format);
    }
    let mut original =
        hold::read_sealed_details(conn, id, namespace)?.ok_or(CommandError::Format)?;
    if original.summary.attempt != attempt || original.summary.generation != generation {
        return Err(CommandError::Format);
    }
    original.summary.reason = retained_seal_hold_reason(&original_reason, &original.summary.reason)
        .ok_or(CommandError::Format)?;
    Ok(Some(DispatchGateSealRecord {
        authority: Deployment {
            namespace: namespace.into(),
            incarnation,
        },
        original,
        actor: flow_model::protected_admission::StableKey::new(&actor)
            .map_err(|_| CommandError::Format)?,
        reason: flow_model::protected_admission::StableKey::new(&reason)
            .map_err(|_| CommandError::Format)?,
    }))
}

impl flow_model::native_dispatch_gate::DispatchGateSealing for SqliteTaskStore {
    fn inspect_hold_for_seal(
        &self,
        id: &InvocationId,
    ) -> Result<Option<flow_model::native_hold::HoldDetails>> {
        let hold = self.inspect_hold(id)?;
        if hold.is_some() && once::route(&self.conn, id)? {
            return Ok(None);
        }
        Ok(hold)
    }

    fn seal_dispatch_without_authorization(
        &mut self,
        request: &SealDispatchGate,
    ) -> Result<SealDecision> {
        // The existing operator service exposes consumption sealing only.
        let mut refusal = None;
        match self.seal_gate(request, false, &mut refusal) {
            Ok(true) => Ok(SealDecision::Sealed),
            Ok(false) => Ok(SealDecision::Retained),
            // A rejection is only ever returned before the commit, and the
            // immediate transaction is rolled back: nothing was written.
            Err(CommandError::Rejected(rejection)) => Ok(SealDecision::Refused(
                refusal.unwrap_or(SealRefusal::from_rejection(rejection)),
            )),
            Err(error) => Err(error),
        }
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
