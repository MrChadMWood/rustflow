//! Audit an explicit repeat decision without changing execution or exclusion.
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

impl flow_model::native_repeat::DeliberateRepeatReservation for SqliteTaskStore {
    fn reserve_deliberate_repeat_exact(
        &mut self,
        decision: &DeliberateRepeatRequest,
        worker: &str,
        lease_ms: u32,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Result<Option<Fence>> {
        SqliteTaskStore::reserve_deliberate_repeat_exact(
            self, decision, worker, lease_ms, intent, writes,
        )
    }
}

impl flow_model::native_repeat::RepeatRecording for SqliteTaskStore {
    fn inspect_hold_for_repeat(&self, id: &InvocationId) -> Result<Option<HoldDetails>> {
        self.inspect_hold(id)
    }

    fn record_deliberate_repeat(&mut self, request: &DeliberateRepeatRequest) -> Result<bool> {
        SqliteTaskStore::record_deliberate_repeat(self, request)
    }
}

impl SqliteTaskStore {
    /// Consume one exact decision and transfer native exclusion. The returned
    /// fence is reserved only, never a grant to call the destination.
    pub fn reserve_deliberate_repeat_exact(
        &mut self,
        decision: &DeliberateRepeatRequest,
        worker: &str,
        lease_ms: u32,
        intent: &ProtectedConsumptionIntent,
        writes: &WriteSet,
    ) -> Result<Option<Fence>> {
        let hold = &decision.original.summary;
        let id = &decision.replacement;
        require(
            hold.invocation.is_valid()
                && id.is_valid()
                && valid_key(worker)
                && (1..=MAX_LEASE_MS).contains(&lease_ms),
        )?;
        self.write(|tx, authority| {
            if authority != &decision.authority { return Err(Rejection::Stale.into()); }
            let Some(retained) = read_decision(tx, &authority.namespace, &hold.invocation)? else { return Ok(None); };
            if &retained != decision { return Err(Rejection::Conflict.into()); }
            if use_link(tx, &hold.attempt)?.is_some()
                || held_resolution::abandoned(tx, &authority.namespace, &hold.invocation, hold.generation)?
            { return Ok(None); }
            let live = hold::read_details(tx, &hold.invocation, &authority.namespace, false)?;
            if live.as_ref() != Some(&decision.original) { return Ok(None); }
            let candidate = read_invocation(tx, id)?.ok_or(CommandError::Format)?;
            let (pinned, _) = consumption::read_intent_pins(tx, id, &authority.namespace)?.ok_or(CommandError::Format)?;
            if super::ordered_consumption::applies(tx, &pinned)? {
                return Ok(None);
            }
            if intent != &pinned || writes != &decision.original.writes { return Err(Rejection::Conflict.into()); }
            if candidate.epoch != 0 || candidate.state != "ready"
                || !non_start::inputs_match_commit(tx, &pinned, None)?
                || predecessors::successful(tx, id, &candidate.predecessors)?.is_none()
                || write_scope::check_claim_except(tx, id, Some(hold.generation))? != Some(true)
            { return Ok(None); }
            coverage::validate_pin(tx, &candidate.invocation, &authority.namespace)?;
            let slot = placement::registered_slot(tx, authority, worker)?;
            let policy = placement::check_claim(tx, &candidate.invocation, candidate.placement.as_deref(), worker, &slot)?;
            let (fence, _) = protected::begin_attempt(tx, authority, id, 1, worker, lease_ms, policy, Some(DispatchGate::Reserved.label()))?;
            let generation = write_scope::reserve(tx, id, fence.epoch)?;
            if tx.execute("INSERT INTO deliberate_repeat_use VALUES (?1,?2,?3)", params![hold.attempt,fence.attempt,generation])? != 1
                || tx.execute("UPDATE write_reservation SET released = 1 WHERE generation = ?1 AND released = 0", [hold.generation])? != 1
            { return Err(CommandError::Format); }
            Ok(Some(fence))
        })
    }

    /// Trusted operator command. `false` acknowledges retained audit only.
    pub fn record_deliberate_repeat(&mut self, request: &DeliberateRepeatRequest) -> Result<bool> {
        let id = &request.original.summary.invocation;
        require(id.is_valid() && request.replacement.is_valid())?;
        self.write(|tx, authority| {
            if authority != &request.authority {
                return Err(Rejection::Stale.into());
            }
            if let Some(prior) = read_decision(tx, &authority.namespace, id)? {
                return if &prior == request {
                    Ok(false)
                } else {
                    Err(Rejection::Conflict.into())
                };
            }
            if hold::read_details(tx, id, &authority.namespace, false)?.as_ref()
                != Some(&request.original)
            {
                return Err(Rejection::Stale.into());
            }
            let replacement = &request.replacement;
            if is_selected_replacement(tx, replacement)?
                || is_selected_replacement(tx, id)?
                || non_start::is_selected_replacement(tx, replacement)?
                || held_resolution::abandoned(
                    tx,
                    &authority.namespace,
                    id,
                    request.original.summary.generation,
                )?
            {
                return Err(Rejection::Conflict.into());
            }
            let (candidate, digest) = check_pins(tx, request)?;
            if candidate.epoch != 0 || candidate.state != "ready" {
                return Err(Rejection::Conflict.into());
            }
            let hold = &request.original.summary;
            let (reason, commit) = hold_reason(&hold.reason);
            if tx.execute(
                "INSERT INTO deliberate_repeat VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
                params![
                    hold.attempt,
                    hold.generation,
                    authority.incarnation,
                    request.actor.as_str(),
                    request.reason.as_str(),
                    reason,
                    commit,
                    risk(request.risk),
                    replacement.run,
                    replacement.revision,
                    replacement.task,
                    digest
                ],
            )? != 1
            {
                return Err(CommandError::Format);
            }
            Ok(true)
        })
    }

    /// Passive historical audit, even if the original later reconciles.
    pub fn lookup_deliberate_repeat(
        &self,
        id: &InvocationId,
    ) -> Result<Option<DeliberateRepeatRequest>> {
        require(id.is_valid())?;
        let tx = self.conn.unchecked_transaction()?;
        let matching: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM deployment WHERE singleton = 1 AND namespace = ?1 AND incarnation = ?2)",
            params![self.deployment.namespace,self.deployment.incarnation], |r| r.get(0))?;
        if !matching {
            return Err(Rejection::Inactive.into());
        }
        let record = read_decision(&tx, &self.deployment.namespace, id)?;
        tx.commit()?;
        Ok(record)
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

pub(super) fn is_selected_replacement(conn: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM deliberate_repeat WHERE (run,revision,task) = (?1,?2,?3))",
        params![id.run, id.revision, id.task],
        |r| r.get(0),
    )?)
}

fn check_pins(
    conn: &Connection,
    request: &DeliberateRepeatRequest,
) -> Result<(StoredInvocation, String)> {
    let hold = &request.original.summary;
    let id = &hold.invocation;
    let namespace = &request.authority.namespace;
    let replacement = &request.replacement;
    let original = read_invocation(conn, id)?.ok_or(Rejection::Stale)?;
    let candidate = read_invocation(conn, replacement)?.ok_or(Rejection::Stale)?;
    let deployment: String = conn
        .query_row(
            "SELECT a.deployment FROM attempt a
        JOIN write_reservation r USING (run,revision,task,epoch)
        WHERE a.id = ?1 AND (a.run,a.revision,a.task,a.epoch,r.generation) = (?2,?3,?4,?5,?6)",
            params![
                hold.attempt,
                id.run,
                id.revision,
                id.task,
                hold.epoch,
                hold.generation
            ],
            |r| r.get(0),
        )
        .optional()?
        .ok_or(Rejection::Stale)?;
    if original.epoch != hold.epoch
        || !protected::gated_route(conn, id)?
        || !protected::gated_route(conn, replacement)?
        || non_start::is_replacement(conn, &hold.attempt)?
        || is_selected_replacement(conn, id)?
        || !write_scope::matches_declaration(conn, replacement, Some(&request.original.writes))?
    {
        return Err(Rejection::Conflict.into());
    }
    let (intent, binding) =
        consumption::read_intent_pins(conn, id, namespace)?.ok_or(CommandError::Format)?;
    let (new_intent, new_binding) =
        consumption::read_intent_pins(conn, replacement, namespace)?.ok_or(CommandError::Format)?;
    if super::ordered_consumption::applies(conn, &intent)?
        || super::ordered_consumption::applies(conn, &new_intent)?
    {
        return Err(Rejection::Conflict.into());
    }
    protected::validate_attempt_keys(conn, &hold.attempt, &binding, namespace)?;
    validate_deliberate_repeat(
        request,
        &HeldRepeatOriginal {
            authority: &Deployment {
                namespace: namespace.clone(),
                incarnation: deployment,
            },
            hold: &request.original,
            gate: dispatch_gate::gate(conn, &hold.attempt)?,
            pins: GatedConsumptionPins {
                invocation: &original.invocation,
                intent: &intent,
                writes: &request.original.writes,
                protected_binding: &binding,
            },
        },
        &GatedConsumptionPins {
            invocation: &candidate.invocation,
            intent: &new_intent,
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
        &hold.attempt,
        hold.epoch,
        hold.generation,
        hold_reason(&hold.reason),
        scopes,
        replacement,
        request.actor.as_str(),
        request.reason.as_str(),
        risk(request.risk),
        &original.invocation.definition,
        intent.canonical_json(),
        binding,
    ))
    .map_err(|_| CommandError::Format)?;
    Ok((candidate, flow_model::identity::blob_digest(&bytes)))
}

fn read_decision(
    conn: &Connection,
    namespace: &str,
    id: &InvocationId,
) -> Result<Option<DeliberateRepeatRequest>> {
    let mut stmt = conn.prepare("SELECT d.attempt,d.hold_generation,d.authority,d.actor,d.reason,d.hold_reason,d.failure_commit,
        d.risk,d.run,d.revision,d.task,d.binding_digest,a.epoch,i.scope_count
        FROM deliberate_repeat d JOIN attempt a ON a.id = d.attempt JOIN invocation i ON
        (i.run,i.revision,i.task) = (a.run,a.revision,a.task)
        WHERE (a.run,a.revision,a.task) = (?1,?2,?3) LIMIT 2")?;
    let mut rows = stmt.query(params![id.run, id.revision, id.task])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let reason = match (
        row.get_ref(5)?.as_str().map_err(|_| CommandError::Format)?,
        row.get::<_, Option<String>>(6)?,
    ) {
        ("unresolved", None) => HoldReason::PriorDispatchUnresolved,
        ("cancelled", None) => HoldReason::CancelledAfterAdmission,
        ("failed", Some(commit)) => HoldReason::AcceptedFailure { commit },
        _ => return Err(CommandError::Format),
    };
    if row.get::<_, String>(7)? != RISK {
        return Err(CommandError::Format);
    }
    let key =
        |column| StableKey::new(&row.get::<_, String>(column)?).map_err(|_| CommandError::Format);
    let request = DeliberateRepeatRequest {
        authority: Deployment {
            namespace: namespace.into(),
            incarnation: row.get(2)?,
        },
        original: HoldDetails {
            summary: HoldSummary {
                invocation: id.clone(),
                attempt: row.get(0)?,
                epoch: row.get(12)?,
                generation: row.get(1)?,
                reason,
            },
            writes: hold::read_writes(conn, id, namespace, row.get(13)?)?,
        },
        actor: key(3)?,
        reason: key(4)?,
        risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        replacement: InvocationId {
            run: row.get(8)?,
            revision: row.get(9)?,
            task: row.get(10)?,
        },
    };
    let digest: String = row.get(11)?;
    if rows.next()?.is_some() {
        return Err(CommandError::Format);
    }
    let (candidate, verified) = check_pins(conn, &request).map_err(|_| CommandError::Format)?;
    if verified != digest {
        return Err(CommandError::Format);
    }
    if let Some((attempt, generation)) = use_link(conn, &request.original.summary.attempt)? {
        validate_use(conn, &request, &candidate, &attempt, generation)?;
    } else if candidate.epoch != 0 || !matches!(candidate.state.as_str(), "ready" | "cancelled") {
        return Err(CommandError::Format);
    }
    Ok(Some(request))
}

fn use_link(conn: &Connection, attempt: &str) -> Result<Option<(String, i64)>> {
    Ok(conn.query_row("SELECT replacement_attempt,replacement_generation FROM deliberate_repeat_use WHERE attempt = ?1",
        [attempt], |r| Ok((r.get(0)?, r.get(1)?))).optional()?)
}

fn validate_use(
    conn: &Connection,
    decision: &DeliberateRepeatRequest,
    candidate: &StoredInvocation,
    attempt: &str,
    generation: i64,
) -> Result<()> {
    let id = &decision.replacement;
    let hold = &decision.original.summary;
    let (reason, failure) = hold_reason(&hold.reason);
    let valid: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM attempt a JOIN write_reservation r USING (run,revision,task,epoch)
        JOIN write_reservation prior ON prior.generation = ?8
        JOIN invocation original ON (original.run,original.revision,original.task) = (prior.run,prior.revision,prior.task)
        WHERE a.id = ?1 AND r.generation = ?2 AND (a.run,a.revision,a.task) = (?3,?4,?5)
        AND a.epoch = 1 AND a.deployment = ?6 AND a.dispatch_gate IS NOT NULL AND prior.released = 1
        AND ((?9 = 'unresolved' AND original.state IN ('held','cancel_held'))
          OR (?9 = 'cancelled' AND original.state = 'cancel_held')
          OR (?9 = 'failed' AND original.state = 'accepted' AND EXISTS(
            SELECT 1 FROM accepted c WHERE (c.run,c.revision,c.task,c.epoch) = (prior.run,prior.revision,prior.task,prior.epoch)
            AND c.succeeded = 0 AND c.commit_id = ?10)))
        AND ((?7 = 'claimed' AND a.state = 'dispatch' AND a.dispatch_gate <> 'sealed_without_authorization')
          OR (?7 IN ('held','cancel_held') AND a.state = 'held')
          OR (?7 = 'accepted' AND a.state = 'accepted' AND a.dispatch_gate = 'authorized'))
        AND NOT EXISTS(SELECT 1 FROM protected_key WHERE attempt = a.id)
        AND NOT EXISTS(SELECT 1 FROM non_start_eligibility WHERE attempt = a.id)
        AND NOT EXISTS(SELECT 1 FROM deliberate_repeat WHERE attempt = a.id))",
        params![attempt,generation,id.run,id.revision,id.task,decision.authority.incarnation,candidate.state,hold.generation,reason,failure], |r| r.get(0))?;
    if !valid || !valid_key(attempt) || candidate.epoch != 1 || generation <= hold.generation {
        return Err(CommandError::Format);
    }
    Ok(())
}

pub(super) fn validate_replacement_keys(
    conn: &Connection,
    attempt: &str,
    binding: &str,
    namespace: &str,
) -> Result<bool> {
    let original = conn
        .query_row(
            "SELECT a.run,a.revision,a.task FROM deliberate_repeat_use u
        JOIN attempt a ON a.id = u.attempt WHERE u.replacement_attempt = ?1",
            [attempt],
            read_id,
        )
        .optional()?;
    let Some(id) = original else {
        return Ok(false);
    };
    let decision = read_decision(conn, namespace, &id)?.ok_or(CommandError::Format)?;
    let (_, retained) = consumption::read_intent_pins(conn, &decision.replacement, namespace)?
        .ok_or(CommandError::Format)?;
    if binding != retained {
        return Err(CommandError::Format);
    }
    Ok(true)
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(conn: &Connection, namespace: &str) -> Result<()> {
    let mut stmt = conn.prepare("SELECT a.run,a.revision,a.task FROM deliberate_repeat d JOIN attempt a ON a.id = d.attempt")?;
    for id in stmt.query_map([], read_id)? {
        read_decision(conn, namespace, &id?)?.ok_or(CommandError::Format)?;
    }
    Ok(())
}
