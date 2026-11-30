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
            let live = hold::read_details(tx, id, &authority.namespace, false)?;
            if live.as_ref() != Some(&request.original) {
                return Err(Rejection::Stale.into());
            }
            let binding = check_binding(tx, request, true)?;
            let selected: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM once_recovery WHERE (run,revision,task) = (?1,?2,?3))",
                params![
                    request.replacement.run,
                    request.replacement.revision,
                    request.replacement.task
                ],
                |r| r.get(0),
            )?;
            if selected {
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
        || replacement.epoch != 0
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
    let gate = dispatch_gate::gate(conn, &hold.attempt)?;
    let dispatch = match (protected::gated_route(conn, id)?, gate, seal.as_ref()) {
        (false, None, None) => OnceDispatch::Ungated,
        (true, Some(DispatchGate::SealedWithoutAuthorization), Some(seal)) => {
            OnceDispatch::Sealed(seal)
        }
        (true, Some(gate), None) => OnceDispatch::Gated(gate),
        _ => return Err(CommandError::Format),
    };
    let mut query =
        conn.prepare("SELECT asset,slice FROM once_guard WHERE attempt = ?1 LIMIT ?2")?;
    let mut rows = query.query(params![hold.attempt, (MAX_WRITE_SCOPES + 1) as i64])?;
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
            original_is_replacement: false, // There is no once recovery use route yet.
            abandoned: fresh && held_resolution::abandoned(conn, namespace, id, hold.generation)?,
        },
    )
    .map_err(|_| Rejection::Conflict)?;
    binding_digest(request, &original.invocation, &original_authority)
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

fn read_audit(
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
        hold::read_details(conn, id, namespace, true)?.ok_or(CommandError::Format)?;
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
    fn once_audit_rolls_back_and_tamper_refuses_restore() {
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
        let peer = SqliteTaskStore::open(&source).unwrap();
        assert_eq!(peer.lookup_once_recovery(&original.id).unwrap(), None);
        assert_eq!(peer.inspect_hold(&original.id).unwrap(), Some(hold));
        store.conn.execute_batch("DROP TRIGGER fail_audit").unwrap();
        assert!(store.record_once_recovery(&request).unwrap());
        assert_eq!(
            peer.lookup_once_recovery(&original.id).unwrap(),
            Some(request)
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
