//! Audit and consume an exact non-start decision on separate command paths.
use super::*;
use flow_model::{
    native_consumption::ProtectedConsumptionIntent,
    native_dispatch_gate::{DispatchGate, DispatchGateSealRecord},
    native_non_start::{
        EligibilityRecording, GatedConsumptionPins, NonStartEligibilityRequest,
        validate_non_start_eligibility,
    },
    protected_admission::{StableKey, WriteSet},
};

impl EligibilityRecording for SqliteTaskStore {
    fn lookup_dispatch_gate_seal(
        &self,
        id: &InvocationId,
    ) -> Result<Option<DispatchGateSealRecord>> {
        SqliteTaskStore::lookup_dispatch_gate_seal(self, id)
    }

    fn record_bound_non_start_eligibility(
        &mut self,
        request: &NonStartEligibilityRequest,
        seal: &DispatchGateSealRecord,
    ) -> Result<bool> {
        self.record_eligibility_inner(request, Some(seal))
    }
}

impl flow_model::native_non_start::NonStartReplacementCommands for SqliteTaskStore {
    fn reserve_non_start_replacement_exact(
        &mut self,
        request: &NonStartEligibilityRequest,
        worker: &str,
        lease_ms: u32,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Result<Option<Fence>> {
        SqliteTaskStore::reserve_non_start_replacement_exact(
            self, request, worker, lease_ms, intent, writes,
        )
    }
}

impl SqliteTaskStore {
    /// Trusted operator command. Exact replay returns false, not a grant.
    pub fn record_non_start_eligibility(
        &mut self,
        request: &NonStartEligibilityRequest,
    ) -> Result<bool> {
        self.record_eligibility_inner(request, None)
    }

    fn record_eligibility_inner(
        &mut self,
        request: &NonStartEligibilityRequest,
        expected: Option<&DispatchGateSealRecord>,
    ) -> Result<bool> {
        require(request.original.is_valid() && request.replacement.is_valid())?;
        self.write(|tx, authority| {
            if authority != &request.authority { return Err(Rejection::Stale.into()); }
            if let Some(seal) = expected
                && dispatch_gate::read_seal(tx, &authority.namespace, &request.original)?.as_ref() != Some(seal)
            { return Err(Rejection::Stale.into()); }
            if let Some(prior) = read_decision(tx, &authority.namespace, &request.original)? {
                return if &prior.request == request { Ok(false) } else { Err(Rejection::Conflict.into()) };
            }
            if is_replacement(tx, request.attempt.as_str())?
                || repeat::is_selected_replacement(tx, &request.replacement)?
                || held_resolution::abandoned(tx, &authority.namespace, &request.original, request.hold_generation)?
            {
                return Err(Rejection::Conflict.into());
            }
            let (replacement, _) = check_pins(tx, request)?;
            if replacement.epoch != 0 || replacement.state != "ready" {
                return Err(Rejection::Conflict.into());
            }
            if hold::read_details(tx, &request.original, &authority.namespace, false)?.is_none() {
                return Err(Rejection::Stale.into());
            }
            let id = &request.replacement;
            let inserted = tx.execute("INSERT INTO non_start_eligibility VALUES (?1,?2,?3,?4,?5,?6,?7) ON CONFLICT DO NOTHING",
                params![request.attempt.as_str(), authority.incarnation, request.actor.as_str(), request.reason.as_str(), id.run,id.revision,id.task])?;
            if inserted != 1 { return Err(Rejection::Conflict.into()); }
            Ok(true)
        })
    }

    /// Trusted command using the retained pins for a single replacement.
    /// The returned fence is reserved; it still needs fresh dispatch authorization.
    pub fn reserve_non_start_replacement(
        &mut self,
        request: &NonStartEligibilityRequest,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Fence>> {
        self.reserve_non_start_replacement_inner(request, worker, lease_ms, None)
    }

    /// Compare independently prepared pins before consuming the retained decision.
    /// The returned fence is reserved; it still needs fresh dispatch authorization.
    pub fn reserve_non_start_replacement_exact(
        &mut self,
        request: &NonStartEligibilityRequest,
        worker: &str,
        lease_ms: u32,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Result<Option<Fence>> {
        self.reserve_non_start_replacement_inner(request, worker, lease_ms, Some((intent, writes)))
    }

    fn reserve_non_start_replacement_inner(
        &mut self,
        request: &NonStartEligibilityRequest,
        worker: &str,
        lease_ms: u32,
        expected: Option<(&ProtectedConsumptionIntent, &WriteSet)>,
    ) -> Result<Option<Fence>> {
        require(
            request.original.is_valid()
                && request.replacement.is_valid()
                && valid_key(worker)
                && (1..=MAX_LEASE_MS).contains(&lease_ms),
        )?;
        self.write(|tx, deployment| {
            if deployment != &request.authority { return Err(Rejection::Stale.into()); }
            let Some(decision) = read_decision(tx, &deployment.namespace, &request.original)? else {
                return Ok(None);
            };
            if &decision.request != request { return Err(Rejection::Conflict.into()); }
            let id = &request.replacement;
            if let Some((intent, writes)) = expected
                && (intent != &decision.intent
                    || writes.namespace().as_str() != deployment.namespace
                    || !write_scope::matches_declaration(tx, id, Some(writes))?)
            {
                return Err(Rejection::Conflict.into());
            }
            let replacement = decision.replacement;
            if decision.used || replacement.state != "ready" || replacement.epoch != 0
                || held_resolution::abandoned(tx, &deployment.namespace, &request.original, request.hold_generation)?
            {
                return Ok(None);
            }
            let generation = request.hold_generation;
            if !inputs_match_commit(tx, &decision.intent, None)?
                || predecessors::successful(tx, id, &replacement.predecessors)?.is_none()
                || write_scope::check_claim_except(tx, id, Some(generation))? != Some(true)
            {
                return Ok(None);
            }
            coverage::validate_pin(tx, &replacement.invocation, &deployment.namespace)?;
            let slot = placement::registered_slot(tx, deployment, worker)?;
            let policy = placement::check_claim(tx, &replacement.invocation, replacement.placement.as_deref(), worker, &slot)?;
            let (fence, _) = protected::begin_attempt(tx, deployment, id, 1, worker, lease_ms, policy, Some(DispatchGate::Reserved.label()))?;
            let replacement_generation = write_scope::reserve(tx, id, fence.epoch)?;
            if tx.execute("INSERT INTO non_start_use VALUES (?1,?2,?3)",
                params![request.attempt.as_str(), fence.attempt, replacement_generation])? != 1
                || tx.execute("UPDATE write_reservation SET released = 1 WHERE generation = ?1 AND released = 0", [generation])? != 1
            {
                return Err(CommandError::Format);
            }
            Ok(Some(fence))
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
        let result = read_decision(&tx, &self.deployment.namespace, original)?
            .map(|decision| decision.request);
        tx.commit()?;
        Ok(result)
    }
}

fn check_pins(
    conn: &Connection,
    request: &NonStartEligibilityRequest,
) -> Result<(StoredInvocation, ProtectedConsumptionIntent)> {
    let namespace = &request.authority.namespace;
    let seal =
        dispatch_gate::read_seal(conn, namespace, &request.original)?.ok_or(Rejection::Stale)?;
    let original = read_invocation(conn, &request.original)?.ok_or(CommandError::Format)?;
    let replacement = read_invocation(conn, &request.replacement)?.ok_or(Rejection::Stale)?;
    if !protected::gated_route(conn, &request.replacement)?
        || original.epoch != seal.original.summary.epoch
        || is_replacement(conn, &seal.original.summary.attempt)?
        || repeat::is_selected_replacement(conn, &request.original)?
        || !write_scope::matches_declaration(
            conn,
            &request.replacement,
            Some(&seal.original.writes),
        )?
    {
        return Err(Rejection::Conflict.into());
    }
    let (original_intent, old_binding) =
        consumption::read_intent_pins(conn, &request.original, namespace)?
            .ok_or(CommandError::Format)?;
    protected::validate_attempt_keys(
        conn,
        &seal.original.summary.attempt,
        &old_binding,
        namespace,
    )?;
    let (replacement_intent, new_binding) =
        consumption::read_intent_pins(conn, &request.replacement, namespace)?
            .ok_or(CommandError::Format)?;
    if super::ordered_consumption::applies(conn, &original_intent)?
        || super::ordered_consumption::applies(conn, &replacement_intent)?
    {
        return Err(Rejection::Conflict.into());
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
    .map_err(|_| Rejection::Conflict)?;
    Ok((replacement, replacement_intent))
}

struct Decision {
    request: NonStartEligibilityRequest,
    replacement: StoredInvocation,
    intent: ProtectedConsumptionIntent,
    used: bool,
}

fn read_decision(
    conn: &Connection,
    namespace: &str,
    original: &InvocationId,
) -> Result<Option<Decision>> {
    let mut stmt = conn.prepare("SELECT e.authority,e.attempt,s.hold_generation,e.actor,e.reason,e.run,e.revision,e.task,
      r.released, u.replacement_attempt, u.replacement_generation,
      EXISTS (SELECT 1 FROM hold_release h WHERE h.hold_generation = r.generation),
      EXISTS (SELECT 1 FROM deployment_history ed JOIN deployment_history sd ON sd.incarnation = s.authority
        WHERE ed.incarnation = e.authority AND ed.sequence >= sd.sequence)
      FROM non_start_eligibility e JOIN dispatch_gate_seal s USING (attempt) JOIN attempt a ON a.id = e.attempt
      JOIN write_reservation r ON r.generation = s.hold_generation
      LEFT JOIN non_start_use u ON u.attempt = e.attempt
      WHERE (a.run,a.revision,a.task) = (?1,?2,?3) LIMIT 2")?;
    let mut rows = stmt.query(params![original.run, original.revision, original.task])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let key =
        |index| StableKey::new(&row.get::<_, String>(index)?).map_err(|_| CommandError::Format);
    let request = NonStartEligibilityRequest {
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
    let replacement_attempt: Option<String> = row.get(9)?;
    let generation: Option<i64> = row.get(10)?;
    if row.get::<_, bool>(8)? != replacement_attempt.is_some()
        || row.get::<_, bool>(11)?
        || !row.get::<_, bool>(12)?
        || rows.next()?.is_some()
        || is_replacement(conn, request.attempt.as_str())?
    {
        return Err(CommandError::Format);
    }
    let (replacement, intent) = check_pins(conn, &request).map_err(|_| CommandError::Format)?;
    let used = match (replacement_attempt, generation) {
        (None, None)
            if replacement.epoch == 0
                && matches!(replacement.state.as_str(), "ready" | "cancelled") =>
        {
            false
        }
        (Some(attempt), Some(generation)) => {
            validate_use(conn, &request, &replacement, &attempt, generation)?;
            true
        }
        _ => return Err(CommandError::Format),
    };
    Ok(Some(Decision {
        request,
        replacement,
        intent,
        used,
    }))
}

pub(super) fn is_replacement(conn: &Connection, attempt: &str) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM non_start_use WHERE replacement_attempt = ?1)",
        [attempt],
        |r| r.get(0),
    )?)
}

pub(super) fn is_selected_replacement(conn: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM non_start_eligibility WHERE (run,revision,task) = (?1,?2,?3))",
        params![id.run, id.revision, id.task],
        |r| r.get(0),
    )?)
}

fn validate_use(
    conn: &Connection,
    request: &NonStartEligibilityRequest,
    replacement: &StoredInvocation,
    attempt: &str,
    generation: i64,
) -> Result<()> {
    let id = &request.replacement;
    let valid: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM attempt a JOIN write_reservation r USING (run,revision,task,epoch)
        WHERE a.id = ?1 AND r.generation = ?2 AND (a.run,a.revision,a.task) = (?3,?4,?5)
          AND a.deployment = ?6 AND a.epoch = 1 AND a.dispatch_gate IS NOT NULL
          AND ((?7 = 'claimed' AND a.state = 'dispatch' AND a.dispatch_gate <> 'sealed_without_authorization')
               OR (?7 IN ('held','cancel_held') AND a.state = 'held')
               OR (?7 = 'accepted' AND a.state = 'accepted' AND a.dispatch_gate = 'authorized'))
          AND NOT EXISTS(SELECT 1 FROM non_start_eligibility WHERE attempt = a.id)
          AND NOT EXISTS(SELECT 1 FROM protected_key WHERE attempt = a.id))",
        params![attempt, generation, id.run, id.revision, id.task, request.authority.incarnation, replacement.state], |r| r.get(0))?;
    if !valid
        || !valid_key(attempt)
        || replacement.epoch != 1
        || generation <= request.hold_generation
    {
        return Err(CommandError::Format);
    }
    Ok(())
}

// Repeat keys never move. For a replacement, validate the bound decision and
// the original owner's complete key set, not a fresh set on the new attempt.
pub(super) fn validate_key_owner(
    conn: &Connection,
    attempt: &str,
    binding: &str,
    namespace: &str,
) -> Result<()> {
    if repeat::validate_replacement_keys(conn, attempt, binding, namespace)? {
        return Ok(());
    }
    let original = conn
        .query_row(
            "SELECT a.run,a.revision,a.task FROM non_start_use u
        JOIN attempt a ON a.id = u.attempt WHERE u.replacement_attempt = ?1",
            [attempt],
            read_id,
        )
        .optional()?;
    if let Some(id) = original {
        let decision = read_decision(conn, namespace, &id)?.ok_or(CommandError::Format)?;
        if !decision.used || decision.intent.binding_pin().ok().as_deref() != Some(binding) {
            return Err(CommandError::Format);
        }
        // read_decision checked the original's own keys via check_pins.
        return Ok(());
    }
    protected::validate_attempt_keys(conn, attempt, binding, namespace)
}

pub(super) fn inputs_match_commit(
    conn: &Connection,
    intent: &ProtectedConsumptionIntent,
    commit: Option<&str>,
) -> Result<bool> {
    let scope = intent.scope_digest();
    for input in intent.inputs() {
        if consumption::lookup_input(conn, &scope, input)?.as_deref() != commit {
            return Ok(false);
        }
    }
    Ok(true)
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
        let decision = read_decision(conn, namespace, &id)?.ok_or(CommandError::Format)?;
        let commit = if decision.used {
            let id = &decision.request.replacement;
            conn.query_row(
                "SELECT commit_id FROM accepted
                WHERE (run,revision,task) = (?1,?2,?3) AND succeeded = 1",
                params![id.run, id.revision, id.task],
                |r| r.get::<_, String>(0),
            )
            .optional()?
        } else {
            None
        };
        if !inputs_match_commit(conn, &decision.intent, commit.as_deref())? {
            return Err(CommandError::Format);
        }
    }
    Ok(())
}
