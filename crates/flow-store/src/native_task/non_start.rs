//! Audit a replacement decision without releasing exclusion or changing claims.
use super::*;
use flow_model::{
    native_consumption::ProtectedConsumptionIntent,
    native_non_start::{
        GatedConsumptionPins, NonStartEligibilityRequest, validate_non_start_eligibility,
    },
    protected_admission::StableKey,
};

impl SqliteTaskStore {
    /// Trusted operator command. Exact replay returns false, not a grant.
    pub fn record_non_start_eligibility(
        &mut self,
        request: &NonStartEligibilityRequest,
    ) -> Result<bool> {
        require(request.original.is_valid() && request.replacement.is_valid())?;
        self.write(|tx, authority| {
            if authority != &request.authority { return Err(Rejection::Stale.into()); }
            if let Some(prior) = read_decision(tx, &authority.namespace, &request.original)? {
                return if &prior == request { Ok(false) } else { Err(Rejection::Conflict.into()) };
            }
            check_pins(tx, request, true)?;
            let id = &request.replacement;
            let inserted = tx.execute("INSERT INTO non_start_eligibility VALUES (?1,?2,?3,?4,?5,?6,?7) ON CONFLICT DO NOTHING",
                params![request.attempt.as_str(), authority.incarnation, request.actor.as_str(), request.reason.as_str(), id.run,id.revision,id.task])?;
            if inserted != 1 { return Err(Rejection::Conflict.into()); }
            Ok(true)
        })
    }

    /// Inspect an audited decision, including on inactive restore. Not authority.
    pub fn lookup_non_start_eligibility(
        &self,
        original: &InvocationId,
    ) -> Result<Option<NonStartEligibilityRequest>> {
        require(original.is_valid())?;
        let tx = self.conn.unchecked_transaction()?;
        let current: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM deployment WHERE singleton = 1 AND namespace = ?1 AND incarnation = ?2)", params![self.deployment.namespace,self.deployment.incarnation], |row| row.get(0))?;
        if !current {
            return Err(Rejection::Inactive.into());
        }
        let result = read_decision(&tx, &self.deployment.namespace, original)?;
        tx.commit()?;
        Ok(result)
    }
}

fn check_pins(conn: &Connection, request: &NonStartEligibilityRequest, new: bool) -> Result<()> {
    let namespace = &request.authority.namespace;
    let seal =
        dispatch_gate::read_seal(conn, namespace, &request.original)?.ok_or(Rejection::Stale)?;
    let original = read_invocation(conn, &request.original)?.ok_or(CommandError::Format)?;
    let replacement = read_invocation(conn, &request.replacement)?.ok_or(Rejection::Stale)?;
    if !protected::gated_route(conn, &request.replacement)?
        || replacement.epoch != 0
        || (new && replacement.state != "ready")
        || !write_scope::matches_declaration(
            conn,
            &request.replacement,
            Some(&seal.original.writes),
        )?
    {
        return Err(Rejection::Conflict.into());
    }
    let original_intent = consumption::read_pinned_intent(
        conn,
        &request.original,
        &seal.original.summary.attempt,
        namespace,
    )?
    .ok_or(CommandError::Format)?;
    let raw = consumption::read_intent(conn, &request.replacement)?.ok_or(CommandError::Format)?;
    let replacement_intent = ProtectedConsumptionIntent::parse_retained(&raw, namespace)
        .map_err(|_| CommandError::Format)?;
    let old_binding =
        protected::read_binding(conn, &request.original)?.ok_or(CommandError::Format)?;
    let new_binding =
        protected::read_binding(conn, &request.replacement)?.ok_or(CommandError::Format)?;
    if consumption::read_contract(conn, &request.replacement)?.as_deref()
        != Some(replacement.invocation.output_contract.as_str())
    {
        return Err(CommandError::Format);
    }
    validate_non_start_eligibility(
        request,
        &seal,
        &GatedConsumptionPins {
            invocation: &original.invocation,
            intent: &original_intent,
            writes: &seal.original.writes,
            protected_binding: &old_binding,
        },
        &GatedConsumptionPins {
            invocation: &replacement.invocation,
            intent: &replacement_intent,
            writes: &seal.original.writes,
            protected_binding: &new_binding,
        },
    )
    .map_err(|_| Rejection::Conflict.into())
}

fn read_decision(
    conn: &Connection,
    namespace: &str,
    original: &InvocationId,
) -> Result<Option<NonStartEligibilityRequest>> {
    let mut stmt = conn.prepare("SELECT e.authority,e.attempt,s.hold_generation,e.actor,e.reason,e.run,e.revision,e.task
      FROM non_start_eligibility e JOIN dispatch_gate_seal s USING (attempt) JOIN attempt a ON a.id = e.attempt
      WHERE (a.run,a.revision,a.task) = (?1,?2,?3) LIMIT 2")?;
    let mut rows = stmt.query(params![original.run, original.revision, original.task])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let key =
        |index| StableKey::new(&row.get::<_, String>(index)?).map_err(|_| CommandError::Format);
    let result = NonStartEligibilityRequest {
        authority: Deployment {
            namespace: namespace.into(),
            incarnation: row.get(0)?,
        },
        original: original.clone(),
        attempt: key(1)?,
        hold_generation: row.get(2)?,
        actor: key(3)?,
        reason: key(4)?,
        replacement: InvocationId {
            run: row.get(5)?,
            revision: row.get(6)?,
            task: row.get(7)?,
        },
    };
    if rows.next()?.is_some() {
        return Err(CommandError::Format);
    }
    check_pins(conn, &result, false).map_err(|_| CommandError::Format)?;
    Ok(Some(result))
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(conn: &Connection, namespace: &str) -> Result<()> {
    let mut stmt = conn.prepare("SELECT a.run,a.revision,a.task FROM non_start_eligibility e JOIN attempt a ON a.id = e.attempt")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let id = InvocationId {
            run: row.get(0)?,
            revision: row.get(1)?,
            task: row.get(2)?,
        };
        read_decision(conn, namespace, &id)?.ok_or(CommandError::Format)?;
    }
    Ok(())
}
