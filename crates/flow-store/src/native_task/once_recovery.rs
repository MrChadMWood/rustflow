//! Exact write-once operator audits. Recording does not reserve or grant dispatch.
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

impl SqliteTaskStore {
    /// Spend an exact audit once. The committed fence reserves exclusion but
    /// permits no dispatch without a separate, freshly acknowledged grant.
    pub fn reserve_once_recovery(
        &mut self,
        decision: &OnceRecoveryRequest,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Fence>> {
        let hold = &decision.original.summary;
        let id = &decision.replacement;
        require(
            hold.invocation.is_valid()
                && id.is_valid()
                && id != &hold.invocation
                && valid_key(worker)
                && (1..=MAX_LEASE_MS).contains(&lease_ms),
        )?;
        self.write(|tx, authority| {
            if authority != &decision.authority { return Err(Rejection::Stale.into()); }
            let Some(retained) = read_audit(tx, &authority.namespace, &hold.invocation)? else { return Ok(None); };
            if &retained != decision { return Err(Rejection::Conflict.into()); }
            if use_link(tx, hold.generation)?.is_some()
                || held_resolution::abandoned(tx, &authority.namespace, &hold.invocation, hold.generation)?
                || hold::read_details(tx, &hold.invocation, &authority.namespace, false)?.as_ref() != Some(&decision.original)
            { return Ok(None); }
            let candidate = read_invocation(tx, id)?.ok_or(CommandError::Format)?;
            if candidate.state != "ready" || candidate.epoch != 0
                || predecessors::successful(tx, id, &candidate.predecessors)?.is_none()
            { return Ok(None); }
            // Recheck the complete guard set under the write lock before
            // bypassing the normal guard check for only this exact owner.
            check_binding(tx, decision, true)?;
            if write_scope::check_reservations_except(tx, id, Some(hold.generation))? != Some(true) {
                return Ok(None);
            }
            let slot = placement::registered_slot(tx, authority, worker)?;
            let policy = placement::check_claim(tx, &candidate.invocation, candidate.placement.as_deref(), worker, &slot)?;
            let (fence, _) = protected::begin_attempt(tx, authority, id, 1, worker, lease_ms, policy, Some(DispatchGate::Reserved.label()))?;
            let generation = write_scope::reserve(tx, id, fence.epoch)?;
            if tx.execute("INSERT INTO once_recovery_use VALUES (?1,?2,?3)", params![hold.generation, fence.attempt, generation])? != 1
                || tx.execute("UPDATE write_reservation SET released = 1 WHERE generation = ?1 AND released = 0", [hold.generation])? != 1
            { return Err(CommandError::Format); }
            Ok(Some(fence))
        })
    }

    /// Trusted operator command. False acknowledges an exact retained audit.
    pub fn record_once_recovery(&mut self, request: &OnceRecoveryRequest) -> Result<bool> {
        let id = &request.original.summary.invocation;
        require(id.is_valid() && request.replacement.is_valid())?;
        self.write(|tx, authority| {
            if authority != &request.authority {
                return Err(Rejection::Stale.into());
            }
            if let Some(prior) = read_audit(tx, &authority.namespace, id)? {
                return if &prior == request {
                    Ok(false)
                } else {
                    Err(Rejection::Conflict.into())
                };
            }
            // The ordinary once route submits its derived replacement here.
            #[cfg(target_os = "linux")]
            super::preview_once::prepare_replacement(tx, request)?;
            let live = hold::read_details(tx, id, &authority.namespace, false)?;
            if live.as_ref() != Some(&request.original) {
                return Err(Rejection::Stale.into());
            }
            let binding = check_binding(tx, request, true)?;
            if is_selected_replacement(tx, &request.replacement)? {
                return Err(Rejection::Conflict.into());
            }
            tx.execute(
                "INSERT INTO once_recovery VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
                params![
                    request.original.summary.generation,
                    authority.incarnation,
                    request.actor.as_str(),
                    request.reason.as_str(),
                    action_label(&request.action),
                    reason_label(&request.original.summary.reason),
                    request.replacement.run,
                    request.replacement.revision,
                    request.replacement.task,
                    binding,
                ],
            )?;
            Ok(true)
        })
    }

    /// Passive inspection, including after assessed release or inactive restore.
    pub fn lookup_once_recovery(&self, id: &InvocationId) -> Result<Option<OnceRecoveryRequest>> {
        require(id.is_valid())?;
        let tx = self.conn.unchecked_transaction()?;
        let current: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM deployment WHERE namespace = ?1 AND incarnation = ?2)",
            params![self.deployment.namespace, self.deployment.incarnation],
            |r| r.get(0),
        )?;
        if !current {
            return Err(Rejection::Inactive.into());
        }
        let audit = read_audit(&tx, &self.deployment.namespace, id)?;
        tx.commit()?;
        Ok(audit)
    }
}

pub(super) fn is_selected_replacement(conn: &Connection, id: &InvocationId) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM once_recovery WHERE (run,revision,task) = (?1,?2,?3))",
        params![id.run, id.revision, id.task],
        |r| r.get(0),
    )?)
}

impl flow_model::once_recovery::OnceReplacementCommands for SqliteTaskStore {
    fn reserve_once_recovery(
        &mut self,
        decision: &OnceRecoveryRequest,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Fence>> {
        SqliteTaskStore::reserve_once_recovery(self, decision, worker, lease_ms)
    }

    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool> {
        SqliteTaskStore::authorize_gated_dispatch(self, fence)
    }
}

impl flow_model::once_recovery::OnceRecoveryRecording for SqliteTaskStore {
    fn inspect_hold_for_once_recovery(&self, id: &InvocationId) -> Result<Option<HoldDetails>> {
        self.inspect_hold(id)
    }

    fn record_once_recovery(&mut self, decision: &OnceRecoveryRequest) -> Result<bool> {
        SqliteTaskStore::record_once_recovery(self, decision)
    }
}

fn key(value: &str) -> Result<StableKey> {
    StableKey::new(value).map_err(|_| CommandError::Format)
}

fn action_label(action: &OnceRecoveryAction) -> &'static str {
    match action {
        OnceRecoveryAction::NonStart { .. } => "non_start",
        OnceRecoveryAction::DeliberateRepeat {
            risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        } => "accept_possible_overlap_and_duplicate_effects",
    }
}

fn reason_label(reason: &HoldReason) -> &'static str {
    match reason {
        HoldReason::PriorDispatchUnresolved => "unresolved",
        HoldReason::CancelledAfterAdmission => "cancelled",
        HoldReason::AcceptedFailure { .. } => "failed",
    }
}

fn check_binding(conn: &Connection, request: &OnceRecoveryRequest, fresh: bool) -> Result<String> {
    let hold = &request.original.summary;
    let id = &hold.invocation;
    let namespace = &request.authority.namespace;
    let original = read_invocation(conn, id)?.ok_or(Rejection::Stale)?;
    let replacement = read_invocation(conn, &request.replacement)?.ok_or(Rejection::Stale)?;
    if !once::route(conn, id)?
        || !once::route(conn, &request.replacement)?
        || !protected::gated_route(conn, &request.replacement)?
        || !write_scope::matches_declaration(
            conn,
            &request.replacement,
            Some(&request.original.writes),
        )?
    {
        return Err(Rejection::Conflict.into());
    }
    let incarnation: String = conn.query_row("SELECT deployment FROM attempt WHERE id = ?1 AND (run,revision,task,epoch) = (?2,?3,?4,?5)",
        params![hold.attempt, id.run, id.revision, id.task, hold.epoch], |r| r.get(0))?;
    let original_authority = Deployment {
        namespace: namespace.clone(),
        incarnation,
    };
    let seal = dispatch_gate::read_seal(conn, namespace, id)?;
    let dispatch = original_dispatch(conn, hold, seal.as_ref())?;
    let guards = owned_guards(conn, &hold.attempt)?;
    let other_guard_overlap = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM declared_write d JOIN once_guard g
        ON g.asset = d.name AND (g.slice = d.slice OR g.slice = '' OR d.slice = '')
        WHERE (d.run,d.revision,d.task) = (?1,?2,?3) AND d.kind = 'asset' AND g.attempt != ?4)",
        params![id.run, id.revision, id.task, hold.attempt],
        |r| r.get(0),
    )?;
    // For passive history the caller has reconstructed the historical hold.
    // Later abandonment/cancellation of the replacement does not erase it.
    validate_once_recovery(
        request,
        &OnceRecoveryState {
            active_authority: &request.authority,
            original_authority: &original_authority,
            live_hold: Some(&request.original),
            original: &original.invocation,
            replacement: &replacement.invocation,
            replacement_writes: Some(&request.original.writes),
            original_dispatch: dispatch,
            owned_guards: &guards,
            other_guard_overlap,
            replacement_ready_unclaimed: !fresh
                || (replacement.state == "ready" && replacement.epoch == 0),
            original_is_replacement: conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM once_recovery_use WHERE replacement_attempt = ?1)",
                [&hold.attempt],
                |r| r.get(0),
            )?,
            abandoned: fresh && held_resolution::abandoned(conn, namespace, id, hold.generation)?,
        },
    )
    .map_err(|_| Rejection::Conflict)?;
    binding_digest(request, &original.invocation, &original_authority)
}

fn original_dispatch<'a>(
    conn: &Connection,
    hold: &flow_model::native_hold::HoldSummary,
    seal: Option<&'a flow_model::native_dispatch_gate::DispatchGateSealRecord>,
) -> Result<OnceDispatch<'a>> {
    let gate = dispatch_gate::gate(conn, &hold.attempt)?;
    match (protected::gated_route(conn, &hold.invocation)?, gate, seal) {
        (false, None, None) => Ok(OnceDispatch::Ungated),
        (true, Some(DispatchGate::SealedWithoutAuthorization), Some(seal)) => {
            Ok(OnceDispatch::Sealed(seal))
        }
        (true, Some(gate), None) => Ok(OnceDispatch::Gated(gate)),
        _ => Err(CommandError::Format),
    }
}

/// Exclusion can be released only when separate immutable admission keys
/// already cover the original possible dispatch.
pub(super) fn can_release_without_repeat(conn: &Connection, hold: &HoldDetails) -> Result<bool> {
    use flow_model::once_admission::OnceAdmission;
    let summary = &hold.summary;
    let id = &summary.invocation;
    let namespace = hold.writes.namespace().as_str();
    let seal = dispatch_gate::read_seal(conn, namespace, id)?;
    let dispatch = original_dispatch(conn, summary, seal.as_ref())?;
    if !matches!(
        dispatch,
        OnceDispatch::Ungated | OnceDispatch::Gated(DispatchGate::Authorized)
    ) {
        return Ok(false);
    }
    if once::route(conn, id)? {
        let targets = OnceAdmission::for_writes(&hold.writes).map_err(|_| CommandError::Format)?;
        return Ok(targets.targets() == owned_guards(conn, &summary.attempt)?);
    }
    // Dedicated destination-confirmation recipes have their own operator
    // lifecycle. Only the ordinary ungated operation-binding route joins once.
    if !matches!(dispatch, OnceDispatch::Ungated) {
        return Ok(false);
    }
    #[cfg(target_os = "linux")]
    if id.run.starts_with(super::mapped_admission::RUN_PREFIX) {
        return Ok(false);
    }
    let binding: Option<String> = conn.query_row(
        "SELECT CASE WHEN protected_consumption IS NULL THEN protected_binding END
         FROM invocation WHERE (run,revision,task) = (?1,?2,?3)",
        params![id.run, id.revision, id.task],
        |row| row.get(0),
    )?;
    let Some(binding) = binding else {
        return Ok(false);
    };
    protected::validate_attempt_keys(conn, &summary.attempt, &binding, namespace)?;
    Ok(true)
}

fn owned_guards(conn: &Connection, attempt: &str) -> Result<Vec<OnceTarget>> {
    let mut query =
        conn.prepare("SELECT asset,slice FROM once_guard WHERE attempt = ?1 LIMIT ?2")?;
    let mut rows = query.query(params![attempt, (MAX_WRITE_SCOPES + 1) as i64])?;
    let mut guards = Vec::new();
    while let Some(row) = rows.next()? {
        let asset = key(row.get_ref(0)?.as_str().map_err(|_| CommandError::Format)?)?;
        let slice = row.get_ref(1)?.as_str().map_err(|_| CommandError::Format)?;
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

fn use_link(conn: &Connection, generation: i64) -> Result<Option<(String, i64)>> {
    Ok(conn.query_row("SELECT replacement_attempt,replacement_generation FROM once_recovery_use WHERE hold_generation = ?1",
        [generation], |r| Ok((r.get(0)?, r.get(1)?))).optional()?)
}

fn validate_use(conn: &Connection, request: &OnceRecoveryRequest) -> Result<()> {
    let id = &request.replacement;
    let original_generation = request.original.summary.generation;
    let valid: bool = if let Some((attempt, generation)) = use_link(conn, original_generation)? {
        conn.query_row("SELECT EXISTS(SELECT 1 FROM attempt a JOIN write_reservation r USING (run,revision,task,epoch)
            JOIN write_reservation prior ON prior.generation = ?1
            JOIN invocation i ON (i.run,i.revision,i.task) = (a.run,a.revision,a.task)
            WHERE prior.released AND r.generation = ?2 AND r.generation > prior.generation
              AND a.id = ?3 AND (a.run,a.revision,a.task) = (?4,?5,?6) AND a.epoch = 1 AND i.epoch = 1
              AND a.deployment = ?7 AND a.dispatch_gate IS NOT NULL
              AND NOT EXISTS(SELECT 1 FROM once_guard WHERE attempt = a.id))",
            params![original_generation,generation,attempt,id.run,id.revision,id.task,request.authority.incarnation], |r| r.get(0))?
    } else {
        read_invocation(conn, id)?
            .is_some_and(|i| i.epoch == 0 && matches!(i.state.as_str(), "ready" | "cancelled"))
    };
    if !valid {
        return Err(CommandError::Format);
    }
    Ok(())
}

fn binding_digest(
    request: &OnceRecoveryRequest,
    original: &Invocation,
    original_authority: &Deployment,
) -> Result<String> {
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
        original_authority,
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
    .map_err(|_| CommandError::Format)?;
    Ok(blob_digest(&bytes))
}

pub(super) fn read_audit(
    conn: &Connection,
    namespace: &str,
    id: &InvocationId,
) -> Result<Option<OnceRecoveryRequest>> {
    let mut query = conn.prepare("SELECT o.hold_generation,o.authority,o.actor,o.reason,o.action,o.hold_reason,
        o.run,o.revision,o.task,o.binding FROM once_recovery o JOIN write_reservation r ON r.generation = o.hold_generation
        WHERE (r.run,r.revision,r.task) = (?1,?2,?3)")?;
    let mut rows = query.query(params![id.run, id.revision, id.task])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let mut original: HoldDetails =
        hold::read_once_recovery_details(conn, id, namespace)?.ok_or(CommandError::Format)?;
    if original.summary.generation != row.get::<_, i64>(0)? {
        return Err(CommandError::Format);
    }
    match (
        row.get_ref(5)?.as_str().map_err(|_| CommandError::Format)?,
        &original.summary.reason,
    ) {
        (
            "unresolved",
            HoldReason::PriorDispatchUnresolved | HoldReason::CancelledAfterAdmission,
        ) => original.summary.reason = HoldReason::PriorDispatchUnresolved,
        ("cancelled", HoldReason::CancelledAfterAdmission)
        | ("failed", HoldReason::AcceptedFailure { .. }) => (),
        _ => return Err(CommandError::Format),
    }
    let action = match row.get_ref(4)?.as_str().map_err(|_| CommandError::Format)? {
        "non_start" => OnceRecoveryAction::NonStart {
            seal: Box::new(
                dispatch_gate::read_seal(conn, namespace, id)?.ok_or(CommandError::Format)?,
            ),
        },
        "accept_possible_overlap_and_duplicate_effects" => OnceRecoveryAction::DeliberateRepeat {
            risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        },
        _ => return Err(CommandError::Format),
    };
    let request = OnceRecoveryRequest {
        authority: Deployment {
            namespace: namespace.into(),
            incarnation: row.get(1)?,
        },
        original,
        action,
        actor: key(&row.get::<_, String>(2)?)?,
        reason: key(&row.get::<_, String>(3)?)?,
        replacement: InvocationId {
            run: row.get(6)?,
            revision: row.get(7)?,
            task: row.get(8)?,
        },
    };
    let binding = check_binding(conn, &request, false).map_err(|err| match err {
        CommandError::Rejected(_) => CommandError::Format,
        other => other,
    })?;
    if binding != row.get::<_, String>(9)? || rows.next()?.is_some() {
        return Err(CommandError::Format);
    }
    validate_use(conn, &request)?;
    Ok(Some(request))
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(conn: &Connection, namespace: &str) -> Result<()> {
    let mut query = conn.prepare("SELECT r.run,r.revision,r.task FROM once_recovery o JOIN write_reservation r ON r.generation = o.hold_generation")?;
    let mut rows = query.query([])?;
    while let Some(row) = rows.next()? {
        read_audit(conn, namespace, &read_id(row)?)?.ok_or(CommandError::Format)?;
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::test_scratch::Scratch;
    use flow_model::protected_admission::WriteSet;

    #[test]
    fn once_audit_and_use_roll_back_and_tamper_refuses_restore() {
        let scratch = Scratch::new("once-audit");
        let source = scratch.path().join("source");
        let mut store = SqliteTaskStore::initialize(&source, "space").unwrap();
        let worker = store.register_worker("worker").unwrap();
        let writes = WriteSet::new(
            key("space").unwrap(),
            &[WriteScope::Asset {
                asset: key("orders").unwrap(),
                partition: None,
            }],
        )
        .unwrap();
        let original = Invocation {
            id: InvocationId {
                run: "original".into(),
                revision: "revision".into(),
                task: "task".into(),
            },
            definition: blob_digest(b"definition"),
            inputs: blob_digest(b"inputs"),
            output_contract: blob_digest(b"contract"),
            loss_policy: LossPolicy::Hold,
        };
        let mut replacement = original.clone();
        replacement.id.run = "replacement".into();
        store.submit_once(&original, &writes).unwrap();
        store.submit_gated_once(&replacement, &writes).unwrap();
        store
            .claim_once(&original.id, &worker, 60_000)
            .unwrap()
            .unwrap();
        store.cancel(&original.id).unwrap();
        let hold = store.inspect_hold(&original.id).unwrap().unwrap();
        let request = OnceRecoveryRequest {
            authority: store.deployment().clone(),
            original: hold.clone(),
            replacement: replacement.id.clone(),
            actor: key("operator").unwrap(),
            reason: key("reviewed").unwrap(),
            action: OnceRecoveryAction::DeliberateRepeat {
                risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
            },
        };
        store.conn.execute_batch("CREATE TEMP TRIGGER fail_audit AFTER INSERT ON once_recovery BEGIN SELECT RAISE(ABORT, 'fixture'); END;").unwrap();
        assert!(matches!(
            store.record_once_recovery(&request),
            Err(CommandError::Sqlite(_))
        ));
        let mut peer = SqliteTaskStore::open(&source).unwrap();
        assert_eq!(peer.lookup_once_recovery(&original.id).unwrap(), None);
        assert_eq!(peer.inspect_hold(&original.id).unwrap(), Some(hold.clone()));
        store.conn.execute_batch("DROP TRIGGER fail_audit").unwrap();
        assert!(store.record_once_recovery(&request).unwrap());
        assert_eq!(
            peer.lookup_once_recovery(&original.id).unwrap(),
            Some(request.clone())
        );
        store
            .conn
            .execute_batch(
                "CREATE TEMP TRIGGER fail_transfer AFTER UPDATE OF released ON write_reservation
            WHEN NEW.released = 1 BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
            )
            .unwrap();
        assert!(matches!(
            store.reserve_once_recovery(&request, &worker, 60_000),
            Err(CommandError::Sqlite(_))
        ));
        assert_eq!(peer.inspect_hold(&original.id).unwrap(), Some(hold));
        assert!(
            use_link(&peer.conn, request.original.summary.generation)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            read_invocation(&peer.conn, &replacement.id)
                .unwrap()
                .unwrap()
                .epoch,
            0
        );
        store
            .conn
            .execute_batch("DROP TRIGGER fail_transfer")
            .unwrap();
        // Discard the successful reservation response. Another connection
        // cannot recover authority by issuing the exact command again.
        assert!(
            store
                .reserve_once_recovery(&request, &worker, 60_000)
                .unwrap()
                .is_some()
        );
        assert!(
            peer.reserve_once_recovery(&request, &worker, 60_000)
                .unwrap()
                .is_none()
        );
        let (attempt, _) = use_link(&peer.conn, request.original.summary.generation)
            .unwrap()
            .unwrap();
        assert_eq!(
            dispatch_gate::gate(&peer.conn, &attempt).unwrap(),
            Some(DispatchGate::Reserved)
        );
        store.deactivate().unwrap();
        let good = scratch.path().join("valid");
        SqliteTaskStore::restore_inactive(&source, &good).unwrap();
        store
            .conn
            .execute("UPDATE once_recovery SET reason = 'changed'", [])
            .unwrap();
        let bad = scratch.path().join("invalid");
        assert!(matches!(
            SqliteTaskStore::restore_inactive(&source, &bad),
            Err(CommandError::Format)
        ));
        assert!(!bad.exists());
    }
}
