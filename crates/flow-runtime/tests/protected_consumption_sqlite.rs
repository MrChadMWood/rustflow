#![cfg(target_os = "linux")]

use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_consumption::{
        ConsumptionConfirmation, DestinationEvidence, ProtectedConsumptionIntent,
        ReconcileConsumption, contract_digest, protected_admission,
    },
    native_hold::HoldReason,
    native_selection::{CaptureSelection, CaptureSelectionRequest},
    native_task::{
        Cancellation, Completion, EmptyCapture, Invocation, InvocationId, LossPolicy,
        OutcomeStatus, Recovery, TaskCommands,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use flow_runtime::{
    native_worker::{GatedTaskPlan, run_ordinary},
    protected_consumption::{
        DestinationLookup, DestinationReconciliation, Dispatch, DispatchError, DispatchResult,
        HeldLookup, ProtectedDestination, dispatch, lookup_held, reconcile_held,
    },
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{CommandError, SqliteTaskStore},
};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::Write,
    num::NonZeroU64,
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const OPERATION: &str = "original-load";
const BATCH: &[u8] = b"accepted orders";
const BYTES: u64 = BATCH.len() as u64;
const LEASE: u32 = 60_000;

impl flow_model::native_hold::HeldResolutionRecording for gated_fault::GateFault<SqliteTaskStore> {
    fn record_held_resolution(
        &mut self,
        request: &flow_model::native_hold::HeldResolutionRequest,
    ) -> Result<i64, CommandError> {
        self.store.record_held_resolution(request)?;
        Err(flow_model::native_task::Rejection::Stale.into())
    }
}

#[test]
fn held_resolution_peer_binds_full_grant_and_keeps_exclusion() {
    use flow_model::native_hold::{HeldResolutionAction, HeldResolutionRequest};
    use flow_runtime::operator_recovery::unix_held_resolution::{
        HeldResolutionError, HeldResolutionSelection, PeerHeldResolutionGrant, record_selected,
    };
    use std::os::unix::net::UnixStream;

    let (fixture, mut store) = Fixture::new();
    let task = invocation(
        "held-resolution",
        blob_digest(b"inputs"),
        blob_digest(b"contract"),
    );
    store.submit_scoped(&task, &fixture.writes).unwrap();
    store
        .claim(&task.id, &fixture.worker, LEASE)
        .unwrap()
        .unwrap();
    store.cancel(&task.id).unwrap();
    let hold = store.inspect_hold(&task.id).unwrap().unwrap();
    let decision = HeldResolutionRequest {
        authority: store.deployment().clone(),
        hold: hold.clone(),
        action: HeldResolutionAction::KeepHeld,
        actor: StableKey::new("operator").unwrap(),
        reason: StableKey::new("uncertain").unwrap(),
    };
    let mut selection = HeldResolutionSelection {
        deployment: decision.authority.clone(),
        invocation: task.id.clone(),
        attempt: StableKey::new(&hold.summary.attempt).unwrap(),
        hold_generation: hold.summary.generation,
    };
    let (stream, _client) = UnixStream::pair().unwrap();
    let uid = rustix::process::geteuid().as_raw();
    let mut grant = PeerHeldResolutionGrant {
        uid: uid ^ 1,
        decision: decision.clone(),
    };
    assert_eq!(
        record_selected(&stream, &grant, &mut store, &selection),
        Err(HeldResolutionError::Denied)
    );
    grant.uid = uid;
    selection.hold_generation += 1;
    assert_eq!(
        record_selected(&stream, &grant, &mut store, &selection),
        Err(HeldResolutionError::Denied)
    );
    selection.hold_generation -= 1;
    grant.decision.hold.writes = writes("different-target");
    assert_eq!(
        record_selected(&stream, &grant, &mut store, &selection),
        Err(HeldResolutionError::DecisionUnconfirmed)
    );
    assert!(store.lookup_held_resolutions(&task.id).unwrap().is_empty());
    grant.decision = decision.clone();
    let kept = record_selected(&stream, &grant, &mut store, &selection).unwrap();
    assert_eq!(
        record_selected(&stream, &grant, &mut store, &selection),
        Ok(kept)
    );
    grant.decision.action = HeldResolutionAction::Abandon;
    grant.decision.reason = StableKey::new("no-replacement").unwrap();
    // Discard the real committed acknowledgment and inspect via a separate handle.
    let mut fault = gated_fault::GateFault {
        store,
        authorize: |_, _| panic!("audit is not dispatch authority"),
        lose_replacement_ack: false,
    };
    assert_eq!(
        record_selected(&stream, &grant, &mut fault, &selection),
        Err(HeldResolutionError::DecisionUnconfirmed)
    );
    let mut store = fault.store;
    let history = fixture.reopen().lookup_held_resolutions(&task.id).unwrap();
    assert_eq!(history[0], (decision, kept));
    assert_eq!(history[1].0, grant.decision);
    assert!(history[1].1 > kept && kept > hold.summary.generation);
    assert_eq!(store.inspect_hold(&task.id).unwrap(), Some(hold));
    store.deactivate().unwrap();
    assert_eq!(
        record_selected(&stream, &grant, &mut store, &selection),
        Err(HeldResolutionError::DecisionUnconfirmed)
    );
    assert_eq!(store.lookup_held_resolutions(&task.id).unwrap(), history);
}

#[test]
fn held_resolution_wire_is_bounded_and_mode_specific() {
    use flow_model::native_hold::{HeldResolutionAction, HeldResolutionRequest};
    use flow_runtime::operator_recovery::{
        unix_held_resolution::{HeldResolutionSelection, PeerHeldResolutionGrant},
        unix_inbox::{
            InboxHoldSelector, serve_held_resolution_once, serve_seal_once, submit_held_resolution,
            submit_seal,
        },
        unix_seal::PeerSealGrant,
    };
    use serde_json::{json, to_vec};
    use std::{
        io::Read,
        net::Shutdown,
        os::unix::{
            fs::PermissionsExt,
            net::{UnixListener, UnixStream},
        },
    };

    let (fixture, mut store) = Fixture::new();
    let task = invocation(
        "held-wire",
        blob_digest(b"inputs"),
        blob_digest(b"contract"),
    );
    store.submit_scoped(&task, &fixture.writes).unwrap();
    store
        .claim(&task.id, &fixture.worker, LEASE)
        .unwrap()
        .unwrap();
    store.cancel(&task.id).unwrap();
    let hold = store.inspect_hold(&task.id).unwrap().unwrap();
    let uid = rustix::process::geteuid().as_raw();
    let mut grant = PeerHeldResolutionGrant {
        uid,
        decision: HeldResolutionRequest {
            authority: store.deployment().clone(),
            hold: hold.clone(),
            action: HeldResolutionAction::KeepHeld,
            actor: StableKey::new("operator").unwrap(),
            reason: StableKey::new("uncertain").unwrap(),
        },
    };
    let mut frame = json!({
        "version": 6,
        "namespace": grant.decision.authority.namespace,
        "incarnation": grant.decision.authority.incarnation,
        "run": task.id.run,
        "revision": task.id.revision,
        "task": task.id.task,
        "attempt": hold.summary.attempt,
        "hold_generation": hold.summary.generation,
    });
    let raw_submit = |store: &mut SqliteTaskStore, bytes: &[u8]| {
        let (server, mut client) = UnixStream::pair().unwrap();
        client.write_all(bytes).unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        serve_held_resolution_once(server, &grant, store).unwrap();
        let mut reply = Vec::new();
        client.read_to_end(&mut reply).unwrap();
        reply
    };
    for version in 1..=5 {
        frame["version"] = json!(version);
        assert_eq!(raw_submit(&mut store, &to_vec(&frame).unwrap()), [2]);
    }
    frame["version"] = json!(6);
    for field in [
        "action",
        "actor",
        "reason",
        "writes",
        "proof",
        "replacement_run",
    ] {
        frame[field] = json!("untrusted");
        assert_eq!(raw_submit(&mut store, &to_vec(&frame).unwrap()), [2]);
        frame.as_object_mut().unwrap().remove(field);
    }
    let mut bytes = to_vec(&frame).unwrap();
    bytes.resize(1025, b' ');
    assert_eq!(raw_submit(&mut store, &bytes), [2]);
    assert!(store.lookup_held_resolutions(&task.id).unwrap().is_empty());
    bytes.pop();
    assert_eq!(raw_submit(&mut store, &bytes), [11]);

    let seal_grant = PeerSealGrant {
        uid,
        decision: flow_model::native_dispatch_gate::SealDispatchGate {
            authority: grant.decision.authority.clone(),
            hold: hold.clone(),
            actor: grant.decision.actor.clone(),
            reason: grant.decision.reason.clone(),
        },
    };
    let deployment = store.deployment().clone();
    let selection = || HeldResolutionSelection {
        deployment: deployment.clone(),
        invocation: task.id.clone(),
        attempt: StableKey::new(&hold.summary.attempt).unwrap(),
        hold_generation: hold.summary.generation,
    };
    let socket = fixture.root.join("held.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).unwrap();
    let mut fault = gated_fault::GateFault {
        store,
        authorize: |_, _| panic!("audit is not dispatch authority"),
        lose_replacement_ack: false,
    };
    let accept = || listener.accept().unwrap().0;
    let keep = grant.decision.clone();
    let replies = std::thread::scope(|scope| {
        scope.spawn(|| {
            serve_seal_once(accept(), &seal_grant, &mut fault.store).unwrap();
            for _ in 0..3 {
                serve_held_resolution_once(accept(), &grant, &mut fault.store).unwrap();
            }
            grant.decision.action = HeldResolutionAction::Abandon;
            serve_held_resolution_once(accept(), &grant, &mut fault).unwrap();
        });
        let seal = selection();
        let mut wrong = selection();
        wrong.hold_generation += 1;
        [
            submit_held_resolution(&socket, uid, selection()),
            submit_seal(
                &socket,
                uid,
                InboxHoldSelector {
                    deployment: seal.deployment,
                    invocation: seal.invocation,
                    attempt: seal.attempt,
                    generation: seal.hold_generation,
                },
            ),
            submit_held_resolution(&socket, uid, wrong),
            submit_held_resolution(&socket, uid, selection()),
            submit_held_resolution(&socket, uid, selection()),
        ]
    });
    assert_eq!(
        replies,
        [
            Err(Error("INVALID_ARGUMENTS")),
            Err(Error("INVALID_ARGUMENTS")),
            Err(Error("HELD_RESOLUTION_DENIED")),
            Ok(()),
            Err(Error("HELD_RESOLUTION_UNKNOWN_CHECK_HISTORY")),
        ]
    );
    let history = fixture.reopen().lookup_held_resolutions(&task.id).unwrap();
    assert_eq!(history.len(), 2);
    assert_eq!(history[0].0, keep);
    assert_eq!(history[1].0, grant.decision);
    assert_eq!(fault.store.inspect_hold(&task.id).unwrap(), Some(hold));
}

#[path = "support/gated_fault.rs"]
mod gated_fault;

#[path = "support/combined_consumption.rs"]
mod combined_consumption;

#[path = "support/destination_no_change.rs"]
mod destination_no_change;

#[test]
fn planned_gated_task_keeps_uncertain_effect_held_across_fresh_runs() {
    let (fixture, mut store) = Fixture::new();
    let request = fixture.request();
    let predecessor = invocation(
        "prepare-load",
        blob_digest(b"inputs"),
        blob_digest(b"return"),
    );
    store.submit(&predecessor).unwrap();
    let predecessor = store
        .claim(&predecessor.id, &fixture.worker, LEASE)
        .unwrap()
        .unwrap();
    let load = InvocationId {
        task: "planned-load".into(),
        ..predecessor.invocation.id.clone()
    };
    let plan = GatedTaskPlan::submit(
        &mut store,
        load.clone(),
        blob_digest(b"load definition"),
        &[predecessor.invocation.id.task],
        &request,
        OPERATION,
        &fixture.writes,
    )
    .unwrap();
    assert!(matches!(
        GatedTaskPlan::submit(
            &mut store,
            load.clone(),
            blob_digest(b"load definition"),
            &[],
            &request,
            OPERATION,
            &fixture.writes,
        ),
        Err(CommandError::Rejected(
            flow_model::native_task::Rejection::Conflict
        ))
    ));
    let mut destination = Destination::new(&fixture, false);
    let verify = |selection: &CaptureSelection| fixture.pinned_input_available(selection);
    assert_eq!(
        plan.run(&mut store, &mut destination, &fixture.worker, LEASE, verify)
            .unwrap(),
        DispatchResult::NotAdmitted
    );
    assert!(destination.calls.is_empty());
    assert_eq!(store.list_holds(None, 10).unwrap().scanned, 0);

    store
        .complete(&Completion {
            fence: predecessor.fence,
            commit: "prepare-load-commit".into(),
            status: OutcomeStatus::Succeeded,
            outcome: blob_digest(b"prepared"),
        })
        .unwrap();
    // Successful predecessors do not turn a protected invocation into ordinary work.
    assert!(
        run_ordinary(
            &mut store,
            &load,
            &fixture.worker,
            LEASE,
            |_| panic!("ordinary worker dispatched a protected task"),
            |_: &()| -> Result<Vec<u8>, Error> { panic!("unexpected outcome preparation") },
        )
        .unwrap()
        .is_none()
    );
    assert_eq!(
        plan.run(&mut store, &mut destination, &fixture.worker, LEASE, verify)
            .unwrap(),
        DispatchResult::Uncertain
    );
    assert_eq!(destination.effects(), [(OPERATION.into(), None)]);
    assert_eq!(
        destination.calls,
        [("apply", OPERATION.into()), ("lookup", OPERATION.into())]
    );
    drop(store);

    let mut store = fixture.reopen();
    assert_eq!(store.cancel(&load).unwrap(), Cancellation::HeldForRecovery);
    assert_eq!(store.recover_expired(&load).unwrap(), Recovery::Held);
    let mut store = fixture.reopen();
    let HeldLookup::Unresolved(held) = lookup_held(&store, &mut destination, &load).unwrap() else {
        panic!("cancelled protected operation must retain its unresolved intent");
    };
    assert_eq!(held.hold.summary.invocation, load);
    assert_eq!(
        held.hold.summary.reason,
        HoldReason::CancelledAfterAdmission
    );
    assert_eq!(held.hold.writes, fixture.writes);
    assert_eq!(held.intent.operation(), OPERATION);
    assert_eq!(held.intent.inputs(), fixture.exact.as_slice());
    assert_eq!(
        store
            .consumed_input(held.intent.scope(), &fixture.exact[0])
            .unwrap(),
        None
    );

    // Neither a new run and definition nor disjoint write scopes permit a
    // retry of the already-admitted operation and exact consumer/input keys.
    let disjoint = writes("unrelated");
    assert!(!disjoint.overlaps(&fixture.writes));
    let fresh = GatedTaskPlan::submit(
        &mut store,
        InvocationId {
            run: "later-run".into(),
            ..load.clone()
        },
        blob_digest(b"edited load definition"),
        &[],
        &request,
        OPERATION,
        &disjoint,
    )
    .unwrap();
    let calls = destination.calls.clone();
    assert_eq!(
        fresh
            .run(&mut store, &mut destination, &fixture.worker, LEASE, verify)
            .unwrap(),
        DispatchResult::NotAdmitted
    );
    assert_eq!(destination.calls, calls);
    assert_eq!(destination.effects(), [(OPERATION.into(), None)]);

    let overlap = invocation("overlap", blob_digest(b"inputs"), blob_digest(b"return"));
    store.submit_scoped(&overlap, &fixture.writes).unwrap();
    assert!(
        store
            .claim(&overlap.id, &fixture.worker, LEASE)
            .unwrap()
            .is_none()
    );

    let reader = invocation(
        "reader",
        held.intent.selection_digest().into(),
        blob_digest(b"return"),
    );
    store.submit_scoped(&reader, &disjoint).unwrap();
    let accepted = run_ordinary(
        &mut store,
        &reader.id,
        &fixture.worker,
        LEASE,
        |admission| {
            let selection = fixture.reopen().plan_capture_inputs(&request).unwrap();
            assert_eq!(selection.digest(), admission.invocation.inputs);
            assert!(
                verify(&selection),
                "exact accepted artifact must remain readable while held"
            );
            false // An ordinary return, not a failure signal.
        },
        |value| Ok::<_, Error>(value.to_string().into_bytes()),
    )
    .unwrap()
    .unwrap();
    assert!(!accepted.value);
    assert_eq!(accepted.receipt.completion.status, OutcomeStatus::Succeeded);
    assert_eq!(store.inspect_hold(&load).unwrap(), Some(held.hold));
}

#[test]
fn planned_gated_task_is_discovered_after_sqlite_reopen_and_delivers_once() {
    use flow_model::{native_consumption::ConsumptionScope, native_task::ReadyPage};
    use flow_runtime::{destination_inbox::InboxWriter, native_worker::discover_gated_tasks};
    use flow_store::destination_inbox::Inbox;

    let (fixture, mut store) = Fixture::new();
    let request = fixture.request();
    let id = InvocationId {
        run: "run".into(),
        revision: "rev".into(),
        task: "planned-delivery".into(),
    };
    GatedTaskPlan::submit(
        &mut store,
        id.clone(),
        blob_digest(b"delivery definition"),
        &[],
        &request,
        OPERATION,
        &fixture.writes,
    )
    .unwrap();
    let selection = store.plan_capture_inputs(&request).unwrap();
    let scope = ConsumptionScope::new(
        WS,
        request.consumer,
        request.target,
        request.target_incarnation,
        request.generation,
    )
    .unwrap()
    .digest();
    let intent = ProtectedConsumptionIntent::for_selection(&selection, OPERATION).unwrap();
    let ordinary = invocation(
        "ordinary-no-recipe",
        selection.digest().into(),
        intent.contract_digest(),
    );
    store.submit_scoped(&ordinary, &fixture.writes).unwrap();
    let legacy = invocation(
        "a-gated-no-recipe",
        selection.digest().into(),
        intent.contract_digest(),
    );
    store
        .submit_gated_consumption(&legacy, &request, OPERATION, &fixture.writes)
        .unwrap();
    let blocked_writes = writes("other-warehouse");
    assert!(!blocked_writes.overlaps(&fixture.writes));
    let blocked_request = CaptureSelectionRequest {
        consumer: "other-loader",
        target: "other-warehouse",
        target_incarnation: "other-warehouse-v1",
        ..request
    };
    let blocked = ["blocked-load-a", "blocked-load-b"].map(|task| InvocationId {
        task: task.into(),
        ..id.clone()
    });
    for blocked_id in &blocked {
        GatedTaskPlan::submit(
            &mut store,
            blocked_id.clone(),
            blob_digest(b"blocked delivery definition"),
            std::slice::from_ref(&ordinary.id.task),
            &blocked_request,
            &blocked_id.task,
            &blocked_writes,
        )
        .unwrap();
    }
    drop(store);

    // The new worker has trusted destination bindings but no plan or invocation ID.
    let mut store = fixture.reopen();
    let worker = store.register_worker("reopened-worker").unwrap();
    let ordinary_page = store.ready(None, 2).unwrap();
    assert_eq!(ordinary_page.ready, std::slice::from_ref(&ordinary.id));
    assert_eq!(ordinary_page.scanned, 1);
    assert_eq!(ordinary_page.next, None);
    // Both candidates exhaust the scan budget without a successful predecessor.
    // The earlier gated invocation without a recipe must not consume the budget.
    let first = discover_gated_tasks(&store, None, 2).unwrap();
    assert_eq!(
        first,
        ReadyPage {
            ready: vec![],
            scanned: 2,
            next: Some(blocked[1].clone()),
        }
    );
    let second = discover_gated_tasks(&store, first.next.as_ref(), 2).unwrap();
    assert_eq!(second.ready, std::slice::from_ref(&id));
    assert_eq!(second.scanned, 1);
    assert_eq!(second.next, None);
    let [candidate] = second.ready.as_slice() else {
        panic!("expected one recoverable candidate");
    };
    let wrong_scope = blob_digest(b"different destination scope");
    let mut scopes = fixture.writes.scopes().to_vec();
    scopes.push(WriteScope::Resource(
        StableKey::new("extra-target").unwrap(),
    ));
    let wrong_writes = WriteSet::new(fixture.writes.namespace().clone(), &scopes).unwrap();
    for (operation, scope, writes) in [
        ("wrong-operation", scope.as_str(), &fixture.writes),
        (OPERATION, wrong_scope.as_str(), &fixture.writes),
        (OPERATION, scope.as_str(), &wrong_writes),
    ] {
        assert!(GatedTaskPlan::recover(&store, candidate, operation, scope, writes).is_err());
    }
    for without_recipe in [&ordinary.id, &legacy.id] {
        assert!(
            GatedTaskPlan::recover(&store, without_recipe, OPERATION, &scope, &fixture.writes)
                .unwrap()
                .is_none()
        );
    }
    let recovered = GatedTaskPlan::recover(&store, candidate, OPERATION, &scope, &fixture.writes)
        .unwrap()
        .expect("planned invocation must retain its recipe across reopen");
    let path = fixture.root.join("planned-destination.sqlite");
    let inbox = Inbox::initialize(&path, &scope, &fixture.writes).unwrap();
    let mut destination = InboxWriter::open(&path, &scope, fixture.writes.clone()).unwrap();
    let DispatchResult::Accepted(receipt) = recovered
        .run(&mut store, &mut destination, &worker, LEASE, |pinned| {
            assert_eq!(pinned, &selection);
            fixture.pinned_input_available(pinned)
        })
        .unwrap()
    else {
        panic!("confirmed delivery must be accepted");
    };
    assert_eq!(receipt.completion.fence.invocation, id);
    assert_eq!(receipt.completion.fence.worker_incarnation, worker);
    assert_eq!(inbox.effect_count().unwrap(), 1);
    drop(store);
    let mut store = fixture.reopen();
    let waiting = discover_gated_tasks(&store, None, 3).unwrap();
    assert!(waiting.ready.is_empty());
    assert_eq!(waiting.scanned, 2);
    assert_eq!(waiting.next, None);
    assert_eq!(store.ready(None, 2).unwrap(), ordinary_page);
    let finished = run_ordinary(
        &mut store,
        &ordinary_page.ready[0],
        &worker,
        LEASE,
        |_| false,
        |value| Ok::<_, Error>(value.to_string().into_bytes()),
    )
    .unwrap()
    .expect("gated polling and dispatch must leave ordinary work claimable");
    assert_eq!(finished.receipt.completion.status, OutcomeStatus::Succeeded);
    assert_eq!(
        discover_gated_tasks(&store, None, 3).unwrap().ready,
        blocked
    );
    assert!(store.inspect_hold(&id).unwrap().is_none());
    let commit = &receipt.completion.commit;
    assert_eq!(
        store.lookup(commit).unwrap().as_ref(),
        Some(receipt.as_ref())
    );
    assert_eq!(
        store
            .consumed_input(selection.scope(), &fixture.exact[0])
            .unwrap()
            .as_ref(),
        Some(commit)
    );

    // Success releases write exclusion but retains the operation and input keys.
    let repeat = InvocationId {
        run: "new-run".into(),
        ..id
    };
    GatedTaskPlan::submit(
        &mut store,
        repeat.clone(),
        blob_digest(b"delivery definition"),
        &[],
        &request,
        OPERATION,
        &fixture.writes,
    )
    .unwrap();
    drop(store);
    let mut store = fixture.reopen();
    let repeat = GatedTaskPlan::recover(&store, &repeat, OPERATION, &scope, &fixture.writes)
        .unwrap()
        .expect("the fresh run has a recipe, but it must not grant repeat authority");
    // An idempotent inbox could hide a second call; use a call oracle instead.
    let mut observable = Destination::new(&fixture, true);
    assert_eq!(
        repeat
            .run(&mut store, &mut observable, &worker, LEASE, |pinned| {
                fixture.pinned_input_available(pinned)
            })
            .unwrap(),
        DispatchResult::NotAdmitted
    );
    assert!(observable.calls.is_empty());
}

#[test]
fn gated_inbox_dispatch_requires_acknowledged_authorization() {
    use flow_runtime::{destination_inbox::InboxWriter, protected_consumption::dispatch_gated};
    use flow_store::destination_inbox::Inbox;
    for lose_ack in [false, true] {
        let (fixture, mut store) = Fixture::new();
        let request = fixture.request();
        let plan = store.plan_capture_inputs(&request).unwrap();
        let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
        let load = invocation("gated", plan.digest().into(), intent.contract_digest());
        store
            .submit_gated_consumption(&load, &request, OPERATION, &fixture.writes)
            .unwrap();
        let path = fixture.root.join("gated-destination.sqlite");
        let scope = intent.scope_digest();
        let inbox = Inbox::initialize(&path, &scope, &fixture.writes).unwrap();
        let mut destination = InboxWriter::open(&path, &scope, fixture.writes.clone()).unwrap();
        let arguments = || Dispatch {
            id: &load.id,
            worker: &fixture.worker,
            lease_ms: LEASE,
            request: &request,
            operation: OPERATION,
            writes: &fixture.writes,
        };
        if !lose_ack {
            let result =
                dispatch_gated(&mut store, &mut destination, arguments(), |_| true).unwrap();
            assert!(matches!(result, DispatchResult::Accepted(_)));
            assert_eq!(inbox.effect_count().unwrap(), 1);
            continue;
        }
        let mut wrapper = gated_fault::GateFault {
            lose_replacement_ack: false,
            store,
            authorize: |store, fence| {
                assert!(store.authorize_gated_dispatch(fence)?);
                Err(flow_model::native_task::Rejection::Stale.into())
            },
        };
        // The actual store commits the grant; only its response is discarded.
        let mut observable = Destination::new(&fixture, false);
        assert!(matches!(
            dispatch_gated(&mut wrapper, &mut observable, arguments(), |_| true),
            Err(DispatchError::Authorization(_))
        ));
        assert!(observable.calls.is_empty());
        store = wrapper.store;
        assert!(matches!(
            dispatch_gated(&mut store, &mut destination, arguments(), |_| true).unwrap(),
            DispatchResult::NotAdmitted
        ));
        assert_eq!(inbox.effect_count().unwrap(), 0);
        store.cancel(&load.id).unwrap();
        let hold = store.inspect_hold(&load.id).unwrap().unwrap();
        assert!(
            store
                .seal_dispatch_without_authorization(
                    &flow_model::native_dispatch_gate::SealDispatchGate {
                        authority: store.deployment().clone(),
                        hold: hold.clone(),
                        actor: StableKey::new("operator").unwrap(),
                        reason: StableKey::new("unknown").unwrap(),
                    }
                )
                .is_err()
        );
        assert_eq!(store.inspect_hold(&load.id).unwrap(), Some(hold));
    }
}

#[test]
fn gated_authorization_and_cancellation_serialize_on_sqlite() {
    let (fixture, mut store) = Fixture::new();
    let request = fixture.request();
    let plan = store.plan_capture_inputs(&request).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
    let load = invocation("gated-race", plan.digest().into(), intent.contract_digest());
    let admission = store
        .submit_gated_consumption(&load, &request, OPERATION, &fixture.writes)
        .unwrap();
    let fence = store
        .reserve_gated_consumption(&load.id, &fixture.worker, LEASE, &admission, &intent)
        .unwrap()
        .unwrap();
    let start = std::sync::Barrier::new(2);
    let mut peer = fixture.reopen();
    let authorization = std::thread::scope(|scope| {
        let (start, fence) = (&start, &fence);
        let authorizer = scope.spawn(move || {
            start.wait();
            peer.authorize_gated_dispatch(fence)
        });
        start.wait();
        store.cancel(&load.id).unwrap();
        authorizer.join().unwrap()
    });
    assert!(store.authorize_gated_dispatch(&fence).is_err());
    let seal = flow_model::native_dispatch_gate::SealDispatchGate {
        authority: store.deployment().clone(),
        hold: store.inspect_hold(&load.id).unwrap().unwrap(),
        actor: StableKey::new("operator").unwrap(),
        reason: StableKey::new("gate-race").unwrap(),
    };
    match authorization {
        Ok(true) => assert!(store.seal_dispatch_without_authorization(&seal).is_err()),
        Err(CommandError::Rejected(flow_model::native_task::Rejection::Stale)) => {
            assert!(store.seal_dispatch_without_authorization(&seal).unwrap())
        }
        another => panic!("unexpected authorization result: {another:?}"),
    }
}

#[test]
fn repeat_operator_grant_records_only_the_exact_held_replacement() {
    use flow_model::native_repeat::{DeliberateRepeatRequest, RepeatRisk};
    use flow_runtime::operator_recovery::unix_eligibility::EligibilitySelection;
    use flow_runtime::operator_recovery::unix_inbox::{
        serve_repeat_once, submit_eligibility, submit_repeat,
    };
    use flow_runtime::operator_recovery::unix_repeat::{
        PeerRepeatGrant, RepeatError, RepeatResult, RepeatSelection, record_selected,
    };
    use std::{
        io::Read,
        os::unix::{
            fs::PermissionsExt,
            net::{UnixListener, UnixStream},
        },
    };

    let (fixture, mut store) = Fixture::new();
    let request = fixture.request();
    let plan = store.plan_capture_inputs(&request).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
    let load = invocation(
        "repeat-original",
        plan.digest().into(),
        intent.contract_digest(),
    );
    let replacement = invocation(
        "repeat-replacement",
        plan.digest().into(),
        intent.contract_digest(),
    );
    let declaration = store
        .submit_gated_consumption(&load, &request, OPERATION, &fixture.writes)
        .unwrap();
    let candidate = store
        .submit_gated_consumption(&replacement, &request, OPERATION, &fixture.writes)
        .unwrap();
    let fence = store
        .reserve_gated_consumption(&load.id, &fixture.worker, LEASE, &declaration, &intent)
        .unwrap()
        .unwrap();
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
    store.cancel(&load.id).unwrap();
    let hold = store.inspect_hold(&load.id).unwrap().unwrap();
    let decision = DeliberateRepeatRequest {
        authority: store.deployment().clone(),
        original: hold.clone(),
        replacement: replacement.id.clone(),
        actor: StableKey::new("operator").unwrap(),
        reason: StableKey::new("repeat-exact").unwrap(),
        risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
    };
    let (server, _client) = UnixStream::pair().unwrap();
    let uid = rustix::process::geteuid().as_raw();
    let mut grant = PeerRepeatGrant {
        uid: uid ^ 1,
        decision: decision.clone(),
    };
    let mut selection = RepeatSelection {
        deployment: decision.authority.clone(),
        original: load.id.clone(),
        replacement: replacement.id.clone(),
        attempt: StableKey::new(&fence.attempt).unwrap(),
        hold_generation: hold.summary.generation,
    };
    assert_eq!(
        record_selected(&server, &grant, &mut store, &selection),
        Err(RepeatError::Denied)
    );
    grant.uid = uid;
    selection.replacement.run = "other".into();
    assert_eq!(
        record_selected(&server, &grant, &mut store, &selection),
        Err(RepeatError::Denied)
    );
    selection.replacement = replacement.id.clone();
    selection.deployment.incarnation = "stale-selection".into();
    assert_eq!(
        record_selected(&server, &grant, &mut store, &selection),
        Err(RepeatError::Denied)
    );
    selection.deployment = decision.authority.clone();
    grant.decision.original.writes = writes("wrong-target");
    assert_eq!(
        record_selected(&server, &grant, &mut store, &selection),
        Err(RepeatError::StaleSelection)
    );
    assert!(store.lookup_deliberate_repeat(&load.id).unwrap().is_none());
    grant.decision = decision.clone();

    let socket = fixture.root.join("repeat.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).unwrap();
    let repeat = || RepeatSelection {
        deployment: selection.deployment.clone(),
        original: selection.original.clone(),
        attempt: selection.attempt.clone(),
        hold_generation: selection.hold_generation,
        replacement: selection.replacement.clone(),
    };
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for index in 0..4 {
                let (stream, _) = listener.accept().unwrap();
                serve_repeat_once(stream, &grant, &mut store).unwrap();
                assert_eq!(
                    store.lookup_deliberate_repeat(&load.id).unwrap().as_ref(),
                    (index >= 2).then_some(&decision)
                );
            }
            let (stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(2)))
                .unwrap();
            std::io::copy(&mut stream.take(2049), &mut std::io::sink()).unwrap();
            // Lose the reply after receiving the selector.
        });
        let mut wrong = repeat();
        wrong.replacement.run = "other".into();
        assert_eq!(
            submit_repeat(&socket, uid, wrong),
            Err(flow_model::Error("DELIBERATE_REPEAT_DENIED"))
        );
        assert_eq!(
            submit_eligibility(
                &socket,
                uid,
                EligibilitySelection {
                    deployment: selection.deployment.clone(),
                    original: selection.original.clone(),
                    attempt: selection.attempt.clone(),
                    hold_generation: selection.hold_generation,
                    replacement: selection.replacement.clone(),
                }
            ),
            Err(flow_model::Error("INVALID_ARGUMENTS"))
        );
        assert_eq!(submit_repeat(&socket, uid, repeat()), Ok(()));
        assert_eq!(submit_repeat(&socket, uid, repeat()), Ok(()));
        assert_eq!(
            submit_repeat(&socket, uid, repeat()),
            Err(flow_model::Error("DELIBERATE_REPEAT_UNKNOWN_CHECK_HISTORY"))
        );
    });
    assert_eq!(
        record_selected(&server, &grant, &mut store, &selection),
        Ok(RepeatResult::Retained)
    );
    assert_eq!(store.inspect_hold(&load.id).unwrap(), Some(hold));
    assert!(
        store
            .reserve_gated_consumption(&replacement.id, &fixture.worker, LEASE, &candidate, &intent)
            .unwrap()
            .is_none()
    );
    store.deactivate().unwrap();
    assert_eq!(
        record_selected(&server, &grant, &mut store, &selection),
        Err(RepeatError::DecisionUnconfirmed)
    );
    assert_eq!(
        store.lookup_deliberate_repeat(&load.id).unwrap(),
        Some(decision)
    );
}

#[test]
fn gated_route_has_one_reservation_and_never_dispatches_from_a_claim() {
    use flow_model::native_consumption::ProtectedConsumptionCommands;
    let (fixture, mut store) = Fixture::new();
    let request = fixture.request();
    let plan = store.plan_capture_inputs(&request).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
    let load = invocation("gated", plan.digest().into(), intent.contract_digest());
    let admission = store
        .submit_gated_consumption(&load, &request, OPERATION, &fixture.writes)
        .unwrap();
    assert!(
        store
            .submit_protected_consumption(&load, &request, OPERATION, &fixture.writes)
            .is_err()
    );
    assert!(
        store
            .claim(&load.id, &fixture.worker, LEASE)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .claim_protected(&load.id, &fixture.worker, LEASE, &admission)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .claim_consumption(&load.id, &fixture.worker, LEASE, &admission, &intent)
            .unwrap()
            .is_none()
    );
    let start = std::sync::Barrier::new(2);
    let winners = std::thread::scope(|scope| {
        let mut peer = fixture.reopen();
        let (start, id, worker, declaration, expected) =
            (&start, &load.id, &fixture.worker, &admission, &intent);
        let other = scope.spawn(move || {
            start.wait();
            peer.reserve_gated_consumption(id, worker, LEASE, declaration, expected)
                .unwrap()
        });
        start.wait();
        let result = store
            .reserve_gated_consumption(&load.id, &fixture.worker, LEASE, &admission, &intent)
            .unwrap();
        [other.join().unwrap(), result]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
    });
    let [fence]: [_; 1] = winners.try_into().unwrap();
    let failure = Completion {
        fence,
        commit: "no-permit".into(),
        status: OutcomeStatus::Failed,
        outcome: blob_digest(b"not dispatched"),
    };
    assert!(store.complete(&failure).is_err());
    let mut wrong = failure.fence.clone();
    wrong.worker_incarnation = "other-worker".into();
    assert!(store.authorize_gated_dispatch(&wrong).is_err());
    store.cancel(&load.id).unwrap();
    let hold = store.inspect_hold(&load.id).unwrap().unwrap();
    assert_eq!(hold.writes, fixture.writes);
    assert_eq!(hold.summary.attempt, failure.fence.attempt);
    let mut destination = Destination::new(&fixture, false);
    assert_eq!(
        lookup_held(&store, &mut destination, &load.id).unwrap(),
        HeldLookup::NoHeldConsumption
    );
    assert!(destination.calls.is_empty());
    let seal = flow_model::native_dispatch_gate::SealDispatchGate {
        authority: store.deployment().clone(),
        hold: hold.clone(),
        actor: StableKey::new("operator").unwrap(),
        reason: StableKey::new("sealed").unwrap(),
    };
    use flow_runtime::operator_recovery::unix_seal::{
        PeerSealGrant, SealGateError, SealGateResult, SealGateSelection, seal_selected,
    };
    let socket = fixture.root.join("seal-grant.sock");
    let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let _client = std::os::unix::net::UnixStream::connect(&socket).unwrap();
    let (server, _) = listener.accept().unwrap();
    let uid = rustix::process::geteuid().as_raw();
    let mut grant = PeerSealGrant {
        uid: uid ^ 1,
        decision: seal,
    };
    let mut selection = SealGateSelection {
        deployment: store.deployment().clone(),
        invocation: load.id.clone(),
        attempt: StableKey::new(&hold.summary.attempt).unwrap(),
        hold_generation: hold.summary.generation,
    };
    assert_eq!(
        seal_selected(&server, &grant, &mut store, &selection),
        Err(SealGateError::Denied)
    );
    grant.uid = uid;
    selection.hold_generation += 1;
    assert_eq!(
        seal_selected(&server, &grant, &mut store, &selection),
        Err(SealGateError::Denied)
    );
    selection.hold_generation -= 1;
    grant.decision.hold.writes = writes("different-target");
    assert_eq!(
        seal_selected(&server, &grant, &mut store, &selection),
        Err(SealGateError::StaleSelection)
    );
    grant.decision.hold = hold.clone();
    assert!(store.lookup_dispatch_gate_seal(&load.id).unwrap().is_none());
    assert_eq!(
        seal_selected(&server, &grant, &mut store, &selection),
        Ok(SealGateResult::Sealed)
    );
    let seal = &grant.decision;
    let retained = store.lookup_dispatch_gate_seal(&load.id).unwrap().unwrap();
    assert_eq!(retained.original, hold);
    assert_eq!(retained.authority, seal.authority);
    assert_eq!(retained.actor, seal.actor);
    assert_eq!(retained.reason, seal.reason);
    let replacement = invocation(
        "replacement",
        plan.digest().into(),
        intent.contract_digest(),
    );
    let replacement_admission = store
        .submit_gated_consumption(&replacement, &request, OPERATION, &fixture.writes)
        .unwrap();
    let decision = flow_model::native_non_start::NonStartEligibilityRequest {
        authority: seal.authority.clone(),
        original: load.id.clone(),
        replacement: replacement.id.clone(),
        attempt: StableKey::new(&hold.summary.attempt).unwrap(),
        hold_generation: hold.summary.generation,
        actor: StableKey::new("operator").unwrap(),
        reason: StableKey::new("replace-unstarted").unwrap(),
    };
    use flow_runtime::operator_recovery::unix_eligibility::{
        EligibilityError, EligibilityResult, EligibilitySelection, PeerEligibilityGrant,
        record_selected,
    };
    let mut eligibility_grant = PeerEligibilityGrant {
        uid: uid ^ 1,
        decision: decision.clone(),
        seal: retained.clone(),
    };
    let mut eligibility_selection = EligibilitySelection {
        deployment: decision.authority.clone(),
        original: decision.original.clone(),
        attempt: decision.attempt.clone(),
        hold_generation: decision.hold_generation,
        replacement: decision.replacement.clone(),
    };
    assert_eq!(
        record_selected(
            &server,
            &eligibility_grant,
            &mut store,
            &eligibility_selection
        ),
        Err(EligibilityError::Denied)
    );
    eligibility_grant.uid = uid;
    eligibility_selection.replacement.task = "another-task".into();
    assert_eq!(
        record_selected(
            &server,
            &eligibility_grant,
            &mut store,
            &eligibility_selection
        ),
        Err(EligibilityError::Denied)
    );
    eligibility_selection.replacement = decision.replacement.clone();
    eligibility_grant.seal.original.writes = writes("wrong-target");
    assert_eq!(
        record_selected(
            &server,
            &eligibility_grant,
            &mut store,
            &eligibility_selection
        ),
        Err(EligibilityError::StaleSelection)
    );
    // Bypass the adapter precheck to exercise the transaction's own comparison.
    assert!(
        flow_model::native_non_start::EligibilityRecording::record_bound_non_start_eligibility(
            &mut store,
            &decision,
            &eligibility_grant.seal,
        )
        .is_err()
    );
    assert!(
        store
            .lookup_non_start_eligibility(&load.id)
            .unwrap()
            .is_none()
    );
    eligibility_grant.seal = retained.clone();
    // A peer connection records the decision first and the operator's exact
    // replay is retained. The order is fixed instead of raced: a race only
    // adds SQLite's writer wait, whose real-time busy bound a loaded host can
    // spend, and the IMMEDIATE transaction already serializes the writers.
    let mut peer = fixture.reopen();
    let (peer_server, _peer_client) = std::os::unix::net::UnixStream::pair().unwrap();
    assert_eq!(
        record_selected(
            &peer_server,
            &eligibility_grant,
            &mut peer,
            &eligibility_selection
        ),
        Ok(EligibilityResult::Recorded)
    );
    assert_eq!(
        record_selected(
            &server,
            &eligibility_grant,
            &mut store,
            &eligibility_selection
        ),
        Ok(EligibilityResult::Retained)
    );
    let mut wrong_seal = retained.clone();
    wrong_seal.original.writes = writes("wrong-target");
    assert!(
        flow_model::native_non_start::EligibilityRecording::record_bound_non_start_eligibility(
            &mut store,
            &decision,
            &wrong_seal,
        )
        .is_err()
    );
    assert_eq!(
        record_selected(
            &server,
            &eligibility_grant,
            &mut store,
            &eligibility_selection
        ),
        Ok(EligibilityResult::Retained)
    );
    {
        use flow_runtime::operator_recovery::unix_inbox::{
            InboxHoldSelector, serve_eligibility_once, submit_eligibility, submit_repeat,
            submit_seal,
        };
        use flow_runtime::operator_recovery::unix_repeat::RepeatSelection;
        use std::{io::Read, os::unix::fs::PermissionsExt};

        let socket = fixture.root.join("eligibility.sock");
        let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
        fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).unwrap();
        let hold_only = InboxHoldSelector {
            deployment: eligibility_selection.deployment.clone(),
            invocation: eligibility_selection.original.clone(),
            attempt: eligibility_selection.attempt.clone(),
            generation: eligibility_selection.hold_generation,
        };
        let selection = || EligibilitySelection {
            deployment: eligibility_selection.deployment.clone(),
            original: eligibility_selection.original.clone(),
            attempt: eligibility_selection.attempt.clone(),
            hold_generation: eligibility_selection.hold_generation,
            replacement: eligibility_selection.replacement.clone(),
        };
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for _ in 0..3 {
                    let (stream, _) = listener.accept().unwrap();
                    serve_eligibility_once(stream, &eligibility_grant, &mut store).unwrap();
                }
                let (stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(std::time::Duration::from_secs(2)))
                    .unwrap();
                std::io::copy(&mut stream.take(2049), &mut std::io::sink()).unwrap();
                // EOF without a decision reply is ambiguous, not a denial.
            });
            assert_eq!(
                submit_seal(&socket, uid, hold_only),
                Err(flow_model::Error("INVALID_ARGUMENTS"))
            );
            let eligibility = selection();
            assert_eq!(
                submit_repeat(
                    &socket,
                    uid,
                    RepeatSelection {
                        deployment: eligibility.deployment,
                        original: eligibility.original,
                        attempt: eligibility.attempt,
                        hold_generation: eligibility.hold_generation,
                        replacement: eligibility.replacement,
                    }
                ),
                Err(flow_model::Error("INVALID_ARGUMENTS"))
            );
            assert_eq!(submit_eligibility(&socket, uid, selection()), Ok(()));
            assert_eq!(
                submit_eligibility(&socket, uid, selection()),
                Err(flow_model::Error("ELIGIBILITY_UNKNOWN_CHECK_HISTORY"))
            );
        });
    }
    let conflicting = flow_model::native_non_start::NonStartEligibilityRequest {
        reason: StableKey::new("different").unwrap(),
        ..decision.clone()
    };
    assert!(store.record_non_start_eligibility(&conflicting).is_err());
    assert!(
        store
            .reserve_gated_consumption(
                &replacement.id,
                &fixture.worker,
                LEASE,
                &replacement_admission,
                &intent
            )
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .lookup_non_start_eligibility(&load.id)
            .unwrap()
            .as_ref(),
        Some(&decision)
    );
    assert_eq!(
        seal_selected(&server, &grant, &mut fixture.reopen(), &selection),
        Ok(SealGateResult::Retained)
    );
    assert!(store.authorize_gated_dispatch(&failure.fence).is_err());
    let release = flow_model::native_hold::StoppedAndAssessed {
        deployment: store.deployment().clone(),
        hold: hold.clone(),
        actor: StableKey::new("operator").unwrap(),
        reason: StableKey::new("unverified").unwrap(),
        evidence: blob_digest(b"not a gate seal"),
    };
    assert!(
        store
            .release_stopped_and_assessed(&release, |_| panic!(
                "gated hold reached generic verifier"
            ))
            .is_err()
    );
    store.deactivate().unwrap();
    let copy = fixture.root.join("gated-inactive.sqlite");
    let mut restored =
        SqliteTaskStore::restore_inactive(&fixture.root.join("coord.sqlite"), &copy).unwrap();
    // The inactive restored copy refuses before any write: definite.
    assert_eq!(
        seal_selected(&server, &grant, &mut restored, &selection),
        Err(SealGateError::Refused)
    );
    assert_eq!(restored.inspect_hold(&load.id).unwrap(), Some(hold));
    assert_eq!(
        restored
            .lookup_non_start_eligibility(&load.id)
            .unwrap()
            .as_ref(),
        Some(&decision)
    );
    assert!(restored.record_non_start_eligibility(&decision).is_err());
    assert_eq!(
        record_selected(
            &server,
            &eligibility_grant,
            &mut restored,
            &eligibility_selection
        ),
        Err(EligibilityError::DecisionUnconfirmed)
    );
    assert_eq!(
        restored.lookup_dispatch_gate_seal(&load.id).unwrap(),
        Some(retained)
    );
}

#[test]
fn fresh_gated_dispatch_authorization_has_one_winner_and_cannot_be_sealed() {
    let (fixture, mut store) = Fixture::new();
    let request = fixture.request();
    let plan = store.plan_capture_inputs(&request).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
    let load = invocation("gated", plan.digest().into(), intent.contract_digest());
    let admission = store
        .submit_gated_consumption(&load, &request, OPERATION, &fixture.writes)
        .unwrap();
    let fence = store
        .reserve_gated_consumption(&load.id, &fixture.worker, LEASE, &admission, &intent)
        .unwrap()
        .unwrap();
    let start = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        let mut peer = fixture.reopen();
        let (start, fence) = (&start, &fence);
        let rival = scope.spawn(move || {
            start.wait();
            peer.authorize_gated_dispatch(fence).unwrap()
        });
        start.wait();
        assert_ne!(
            store.authorize_gated_dispatch(fence).unwrap(),
            rival.join().unwrap()
        );
    });
    assert!(!fixture.reopen().authorize_gated_dispatch(&fence).unwrap());
    store.cancel(&load.id).unwrap();
    let seal = flow_model::native_dispatch_gate::SealDispatchGate {
        authority: store.deployment().clone(),
        hold: store.inspect_hold(&load.id).unwrap().unwrap(),
        actor: StableKey::new("operator").unwrap(),
        reason: StableKey::new("sealed").unwrap(),
    };
    assert!(store.seal_dispatch_without_authorization(&seal).is_err());
    assert_eq!(store.inspect_hold(&load.id).unwrap(), Some(seal.hold));
}

#[test]
fn replacement_runtime_checks_pins_and_requires_both_acknowledgements() {
    use flow_model::{
        native_dispatch_gate::SealDispatchGate, native_non_start::NonStartEligibilityRequest,
    };
    use flow_runtime::{
        destination_inbox::InboxWriter, protected_consumption::dispatch_non_start_replacement,
    };
    use flow_store::destination_inbox::Inbox;

    for fault in [None, Some(true), Some(false)] {
        let (fixture, mut store) = Fixture::new();
        let request = fixture.request();
        let plan = store.plan_capture_inputs(&request).unwrap();
        let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
        let original = invocation("original", plan.digest().into(), intent.contract_digest());
        let replacement = invocation(
            "replacement",
            plan.digest().into(),
            intent.contract_digest(),
        );
        let pins = store
            .submit_gated_consumption(&original, &request, OPERATION, &fixture.writes)
            .unwrap();
        store
            .submit_gated_consumption(&replacement, &request, OPERATION, &fixture.writes)
            .unwrap();
        let fence = store
            .reserve_gated_consumption(&original.id, &fixture.worker, LEASE, &pins, &intent)
            .unwrap()
            .unwrap();
        store.cancel(&original.id).unwrap();
        let hold = store.inspect_hold(&original.id).unwrap().unwrap();
        let authority = store.deployment().clone();
        let actor = StableKey::new("operator").unwrap();
        let reason = StableKey::new("verified-non-start").unwrap();
        assert!(
            store
                .seal_dispatch_without_authorization(&SealDispatchGate {
                    authority: authority.clone(),
                    hold: hold.clone(),
                    actor: actor.clone(),
                    reason: reason.clone()
                })
                .unwrap()
        );
        let decision = NonStartEligibilityRequest {
            authority,
            original: original.id.clone(),
            attempt: StableKey::new(&fence.attempt).unwrap(),
            hold_generation: hold.summary.generation,
            replacement: replacement.id.clone(),
            actor,
            reason,
        };
        assert!(store.record_non_start_eligibility(&decision).unwrap());

        let args = || Dispatch {
            id: &replacement.id,
            worker: &fixture.worker,
            lease_ms: LEASE,
            request: &request,
            operation: OPERATION,
            writes: &fixture.writes,
        };
        let mut observable = Destination::new(&fixture, false);
        for mismatch in [
            Dispatch {
                operation: "wrong-operation",
                ..args()
            },
            Dispatch {
                writes: &writes("wrong-target"),
                ..args()
            },
        ] {
            assert!(matches!(
                dispatch_non_start_replacement(
                    &mut store,
                    &mut observable,
                    &decision,
                    mismatch,
                    |_| true
                ),
                Err(DispatchError::Claim(_))
            ));
            assert_eq!(
                store.inspect_hold(&original.id).unwrap(),
                Some(hold.clone())
            );
        }
        assert!(observable.calls.is_empty());
        if let Some(lose_claim) = fault {
            let mut store =
                gated_fault::check_replacement_ack_loss(store, &decision, args, lose_claim);
            assert!(store.inspect_hold(&original.id).unwrap().is_none());
            store.cancel(&replacement.id).unwrap();
            assert!(store.inspect_hold(&replacement.id).unwrap().is_some());
            continue;
        }
        let path = fixture.root.join("replacement-runtime.sqlite");
        let scope = intent.scope_digest();
        let inbox = Inbox::initialize(&path, &scope, &fixture.writes).unwrap();
        let mut writer = InboxWriter::open(&path, &scope, fixture.writes.clone()).unwrap();
        assert!(matches!(
            dispatch_non_start_replacement(&mut store, &mut writer, &decision, args(), |_| true)
                .unwrap(),
            DispatchResult::Accepted(_)
        ));
        assert_eq!(inbox.effect_count().unwrap(), 1);
        assert_eq!(
            dispatch_non_start_replacement(&mut store, &mut writer, &decision, args(), |_| true)
                .unwrap(),
            DispatchResult::NotAdmitted
        );
    }
}

#[test]
fn deliberate_repeat_runtime_checks_pins_and_requires_both_acknowledgements() {
    use flow_model::{
        native_dispatch_gate::SealDispatchGate,
        native_repeat::{DeliberateRepeatRequest, RepeatRisk},
    };
    use flow_runtime::{
        destination_inbox::InboxWriter,
        protected_consumption::{dispatch_deliberate_repeat, dispatch_gated},
    };
    use flow_store::destination_inbox::Inbox;

    for fault in [None, Some(true), Some(false)] {
        let (fixture, mut store) = Fixture::new();
        let request = fixture.request();
        let plan = store.plan_capture_inputs(&request).unwrap();
        let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
        let original = invocation("original", plan.digest().into(), intent.contract_digest());
        let replacement = invocation(
            "replacement",
            plan.digest().into(),
            intent.contract_digest(),
        );
        let pins = store
            .submit_gated_consumption(&original, &request, OPERATION, &fixture.writes)
            .unwrap();
        store
            .submit_gated_consumption(&replacement, &request, OPERATION, &fixture.writes)
            .unwrap();
        let original_fence = store
            .reserve_gated_consumption(&original.id, &fixture.worker, LEASE, &pins, &intent)
            .unwrap()
            .unwrap();
        assert!(store.authorize_gated_dispatch(&original_fence).unwrap());
        store.cancel(&original.id).unwrap();
        let hold = store.inspect_hold(&original.id).unwrap().unwrap();
        let decision = DeliberateRepeatRequest {
            authority: store.deployment().clone(),
            original: hold.clone(),
            replacement: replacement.id.clone(),
            actor: StableKey::new("operator").unwrap(),
            reason: StableKey::new("accept-repeat-risk").unwrap(),
            risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        };
        assert!(store.record_deliberate_repeat(&decision).unwrap());

        let args = || Dispatch {
            id: &replacement.id,
            worker: &fixture.worker,
            lease_ms: LEASE,
            request: &request,
            operation: OPERATION,
            writes: &fixture.writes,
        };
        let mut observable = Destination::new(&fixture, false);
        assert_eq!(
            dispatch_gated(&mut store, &mut observable, args(), |_| true).unwrap(),
            DispatchResult::NotAdmitted
        );
        if let Some(lose_claim) = fault {
            gated_fault::check_repeat_ack_loss(store, &decision, args, lose_claim);
            let mut reopened = fixture.reopen();
            assert_eq!(reopened.inspect_hold(&original.id).unwrap(), None);
            assert_eq!(
                reopened
                    .consumed_input(plan.scope(), &fixture.exact[0])
                    .unwrap(),
                None
            );
            reopened.cancel(&replacement.id).unwrap();
            let replacement_hold = reopened.inspect_hold(&replacement.id).unwrap().unwrap();
            assert_eq!(replacement_hold.writes, hold.writes);
            assert_ne!(replacement_hold.summary.attempt, original_fence.attempt);
            assert_eq!(
                dispatch_deliberate_repeat(
                    &mut reopened,
                    &mut observable,
                    &decision,
                    args(),
                    |_| true
                )
                .unwrap(),
                DispatchResult::NotAdmitted
            );
            assert!(observable.calls.is_empty());
            let seal = reopened.seal_dispatch_without_authorization(&SealDispatchGate {
                authority: decision.authority.clone(),
                hold: replacement_hold,
                actor: decision.actor.clone(),
                reason: StableKey::new("check-replacement-gate").unwrap(),
            });
            if lose_claim {
                assert!(seal.unwrap()); // Reservation committed, but authorization was never requested.
            } else {
                assert!(seal.is_err()); // Lost response does not undo committed authorization.
            }
            continue;
        }

        let wrong_selection = CaptureSelectionRequest {
            target_incarnation: "warehouse-v2",
            ..fixture.request()
        };
        for mismatch in [
            Dispatch {
                request: &wrong_selection,
                ..args()
            },
            Dispatch {
                operation: "wrong-operation",
                ..args()
            },
            Dispatch {
                writes: &writes("wrong-target"),
                ..args()
            },
        ] {
            assert!(matches!(
                dispatch_deliberate_repeat(
                    &mut store,
                    &mut observable,
                    &decision,
                    mismatch,
                    |_| true
                ),
                Err(DispatchError::Claim(_))
            ));
        }
        assert!(matches!(
            dispatch_deliberate_repeat(&mut store, &mut observable, &decision, args(), |_| false),
            Err(DispatchError::InputsUnavailable)
        ));
        assert_eq!(store.inspect_hold(&original.id).unwrap(), Some(hold));
        assert!(observable.calls.is_empty());

        let path = fixture.root.join("repeat-runtime.sqlite");
        let scope = intent.scope_digest();
        let inbox = Inbox::initialize(&path, &scope, &fixture.writes).unwrap();
        let mut writer = InboxWriter::open(&path, &scope, fixture.writes.clone()).unwrap();
        let DispatchResult::Accepted(receipt) =
            dispatch_deliberate_repeat(&mut store, &mut writer, &decision, args(), |selection| {
                assert_eq!(selection, &plan);
                fixture
                    .artifacts
                    .read_verified(&fixture.artifact, BYTES, deadline())
                    .is_ok_and(|bytes| bytes == BATCH)
            })
            .unwrap()
        else {
            panic!("the exact deliberate repeat must be accepted");
        };
        assert_eq!(receipt.completion.fence.invocation, replacement.id);
        assert_ne!(receipt.completion.fence.attempt, original_fence.attempt);
        assert_eq!(inbox.effect_count().unwrap(), 1);
        let mut reopened = fixture.reopen();
        assert_eq!(reopened.inspect_hold(&original.id).unwrap(), None);
        assert_eq!(
            reopened
                .lookup_deliberate_repeat(&original.id)
                .unwrap()
                .as_ref(),
            Some(&decision)
        );
        assert_eq!(
            reopened
                .consumed_input(plan.scope(), &fixture.exact[0])
                .unwrap()
                .as_deref(),
            Some(receipt.completion.commit.as_str())
        );
        // A destination that does not deduplicate makes an unintended replay visible.
        assert_eq!(
            dispatch_deliberate_repeat(&mut reopened, &mut observable, &decision, args(), |_| true)
                .unwrap(),
            DispatchResult::NotAdmitted
        );
        assert!(observable.calls.is_empty());
    }
}

fn deadline() -> Instant {
    flow_store::native_artifacts::unbounded_deadline()
}

#[test]
fn non_start_replacement_claim_transfers_exclusion_once_without_a_dispatch_grant() {
    use flow_model::native_dispatch_gate::SealDispatchGate;
    use flow_model::native_non_start::NonStartEligibilityRequest;
    use flow_runtime::destination_inbox::InboxWriter;
    use flow_store::destination_inbox::Inbox;

    let (fixture, mut store) = Fixture::new();
    let request = fixture.request();
    let plan = store.plan_capture_inputs(&request).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
    let original = invocation(
        "non-start-original",
        plan.digest().into(),
        intent.contract_digest(),
    );
    let replacement = invocation(
        "non-start-replacement",
        plan.digest().into(),
        intent.contract_digest(),
    );
    let declaration = store
        .submit_gated_consumption(&original, &request, OPERATION, &fixture.writes)
        .unwrap();
    store
        .submit_gated_consumption(&replacement, &request, OPERATION, &fixture.writes)
        .unwrap();
    let old_fence = store
        .reserve_gated_consumption(&original.id, &fixture.worker, LEASE, &declaration, &intent)
        .unwrap()
        .unwrap();
    store.cancel(&original.id).unwrap();
    let hold = store.inspect_hold(&original.id).unwrap().unwrap();
    let actor = StableKey::new("operator").unwrap();
    let authority = store.deployment().clone();
    let seal = SealDispatchGate {
        authority: authority.clone(),
        hold: hold.clone(),
        actor: actor.clone(),
        reason: StableKey::new("did-not-start").unwrap(),
    };
    assert!(store.seal_dispatch_without_authorization(&seal).unwrap());
    let history = store
        .lookup_dispatch_gate_seal(&original.id)
        .unwrap()
        .unwrap();
    let eligibility = NonStartEligibilityRequest {
        authority,
        original: original.id.clone(),
        attempt: StableKey::new(&old_fence.attempt).unwrap(),
        hold_generation: hold.summary.generation,
        replacement: replacement.id.clone(),
        actor,
        reason: StableKey::new("admit-exact-replacement").unwrap(),
    };
    assert!(store.record_non_start_eligibility(&eligibility).unwrap());
    let regrouped_operation = "regrouped-non-start";
    let regrouped_intent =
        ProtectedConsumptionIntent::for_selection(&plan, regrouped_operation).unwrap();
    let regrouped = invocation(
        "regrouped",
        plan.digest().into(),
        regrouped_intent.contract_digest(),
    );
    let regrouped_admission = store
        .submit_gated_consumption(&regrouped, &request, regrouped_operation, &fixture.writes)
        .unwrap();
    let forged = NonStartEligibilityRequest {
        reason: StableKey::new("different").unwrap(),
        ..eligibility.clone()
    };
    assert!(!matches!(
        store.reserve_non_start_replacement(&forged, &fixture.worker, LEASE),
        Ok(Some(_))
    ));
    assert_eq!(
        store.inspect_hold(&original.id).unwrap(),
        Some(hold.clone())
    );

    let barrier = std::sync::Barrier::new(2);
    let worker = &fixture.worker;
    let decision = &eligibility;
    let mut peer = fixture.reopen();
    let [first, second] = std::thread::scope(|scope| {
        let start = &barrier;
        let rival = scope.spawn(move || {
            start.wait();
            peer.reserve_non_start_replacement(decision, worker, LEASE)
        });
        barrier.wait();
        [
            store.reserve_non_start_replacement(decision, worker, LEASE),
            rival.join().unwrap(),
        ]
    });
    let fence = match (first, second) {
        (Ok(Some(fence)), Ok(None)) | (Ok(None), Ok(Some(fence))) => fence,
        (first, second) => panic!("expected exactly one reservation, got {first:?}, {second:?}"),
    };
    assert_eq!(fence.invocation, replacement.id);
    assert_ne!(fence.attempt, old_fence.attempt);
    assert!(store.authorize_gated_dispatch(&old_fence).is_err());
    assert!(store.inspect_hold(&original.id).unwrap().is_none());
    assert!(store.lookup_hold_release(&original.id).unwrap().is_none());
    assert_eq!(
        store.lookup_dispatch_gate_seal(&original.id).unwrap(),
        Some(history.clone())
    );
    assert_eq!(
        store.lookup_non_start_eligibility(&original.id).unwrap(),
        Some(eligibility.clone())
    );
    assert!(
        !flow_model::native_non_start::EligibilityRecording::record_bound_non_start_eligibility(
            &mut store,
            &eligibility,
            &history,
        )
        .unwrap()
    );
    assert!(
        store
            .reserve_non_start_replacement(&eligibility, worker, LEASE)
            .unwrap()
            .is_none()
    );

    let competing = invocation(
        "overlapping",
        blob_digest(b"different"),
        blob_digest(b"plain"),
    );
    store.submit_scoped(&competing, &fixture.writes).unwrap();
    assert!(store.claim(&competing.id, worker, LEASE).unwrap().is_none());
    let path = fixture.root.join("non-start-inbox.sqlite");
    let scope = intent.scope_digest();
    let inbox = Inbox::initialize(&path, &scope, &fixture.writes).unwrap();
    let mut destination = InboxWriter::open(&path, &scope, fixture.writes.clone()).unwrap();
    let premature = Completion {
        fence: fence.clone(),
        commit: "premature".into(),
        status: OutcomeStatus::Failed,
        outcome: blob_digest(b"not executed"),
    };
    assert!(store.complete(&premature).is_err());
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
    assert!(!store.authorize_gated_dispatch(&fence).unwrap());
    let confirmation = destination
        .apply_once(&intent, &plan, &fixture.writes)
        .unwrap();
    let completion = Completion {
        fence,
        commit: "replacement-commit".into(),
        status: OutcomeStatus::Succeeded,
        outcome: confirmation.outcome_digest(),
    };
    store
        .complete_consumption(
            &completion,
            &request,
            &DestinationEvidence {
                scope: confirmation.scope(),
                operation: confirmation.operation(),
                selection_digest: confirmation.selection_digest(),
                receipt_digest: confirmation.receipt_digest(),
                applied: confirmation.applied(),
                changed_rows: confirmation.changed_rows(),
            },
            |candidate| destination.verify_confirmation(candidate),
        )
        .unwrap();
    assert_eq!(inbox.effect_count().unwrap(), 1);
    // The first reservation's application keys still block a regrouped claim.
    assert!(
        store
            .reserve_gated_consumption(
                &regrouped.id,
                worker,
                LEASE,
                &regrouped_admission,
                &regrouped_intent
            )
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .consumed_input(plan.scope(), &fixture.exact[0])
            .unwrap()
            .as_deref(),
        Some("replacement-commit")
    );
    assert!(store.claim(&competing.id, worker, LEASE).unwrap().is_some());

    store.deactivate().unwrap();
    let copy = fixture.root.join("non-start-use-inactive.sqlite");
    let mut restored =
        SqliteTaskStore::restore_inactive(&fixture.root.join("coord.sqlite"), &copy).unwrap();
    assert_eq!(
        restored.lookup_dispatch_gate_seal(&original.id).unwrap(),
        Some(history)
    );
    assert_eq!(
        restored.lookup_non_start_eligibility(&original.id).unwrap(),
        Some(eligibility.clone())
    );
    assert_eq!(
        restored
            .lookup(&completion.commit)
            .unwrap()
            .unwrap()
            .completion,
        completion
    );
    restored.activate_restored().unwrap();
    let mut active = SqliteTaskStore::open(&copy).unwrap();
    let restored_worker = active.register_worker("restored-worker").unwrap();
    assert!(!matches!(
        active.reserve_non_start_replacement(&eligibility, &restored_worker, LEASE),
        Ok(Some(_))
    ));
    assert!(active.authorize_gated_dispatch(&old_fence).is_err());
    assert_eq!(
        active.lookup_non_start_eligibility(&original.id).unwrap(),
        Some(eligibility)
    );
}

fn invocation(task: &str, inputs: String, output_contract: String) -> Invocation {
    Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"definition"),
        inputs,
        output_contract,
        loss_policy: LossPolicy::Hold,
    }
}

fn writes(resource: &str) -> WriteSet {
    WriteSet::new(
        StableKey::new(WS).unwrap(),
        &[WriteScope::Resource(StableKey::new(resource).unwrap())],
    )
    .unwrap()
}

struct Fixture {
    root: PathBuf,
    artifacts: LocalArtifacts,
    artifact: ArtifactRef,
    exact: [String; 1],
    worker: String,
    policy: String,
    readers: BTreeMap<String, String>,
    writes: WriteSet,
}

impl Fixture {
    fn new() -> (Self, SqliteTaskStore) {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let parent = PathBuf::from("/tmp/opencode");
        let parent = if parent.is_dir() {
            parent
        } else {
            std::env::temp_dir()
        }
        .canonicalize()
        .unwrap();
        let root = loop {
            let candidate = parent.join(format!(
                "rustflow-protected-dispatch-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            match fs::DirBuilder::new().mode(0o700).create(&candidate) {
                Ok(()) => break candidate,
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
                Err(e) => panic!("create fixture directory: {e}"),
            }
        };
        let artifacts = LocalArtifacts::initialize(&root, WS).unwrap();
        let artifact = artifacts.install(BATCH, BYTES, deadline()).unwrap();
        let mut store = SqliteTaskStore::initialize(&root.join("coord.sqlite"), WS).unwrap();
        let worker = store.register_worker("worker").unwrap();
        let slot = EmptyOutputSlot {
            coordinate: format!("asset_coordinate:sha256:{}", "a".repeat(64)),
            binding: format!("asset_binding:sha256:{}", "b".repeat(64)),
            asset: "orders".into(),
        };
        let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
        let bundle = ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: None,
                checks: vec![],
                outputs: vec![OutputEvidence {
                    coordinate: slot.coordinate,
                    binding: slot.binding,
                    coverage: Coverage::Materialized(artifact.clone()),
                }],
            },
        )
        .unwrap();
        let capture = EmptyCapture {
            source: "orders".into(),
            expected_revision: 0,
            next_cursor: blob_digest(b"cursor"),
            window: blob_digest(b"window"),
            schema: blob_digest(b"schema"),
        };
        let extract = invocation("extract", blob_digest(b"poll"), contract.digest());
        store
            .submit_capture_batch(&extract, &contract, "orders", 0)
            .unwrap();
        let admitted = store.claim(&extract.id, &worker, LEASE).unwrap().unwrap();
        let command = Completion {
            commit: "capture-commit".into(),
            fence: admitted.fence,
            status: OutcomeStatus::Succeeded,
            outcome: capture
                .batch_outcome_digest(&bundle.outcome_digest())
                .unwrap(),
        };
        store
            .complete_local_capture_batch(
                &command,
                &bundle,
                &capture,
                &artifacts,
                BYTES,
                deadline(),
            )
            .unwrap();
        let [accepted] = store
            .materializations(&command.commit)
            .unwrap()
            .try_into()
            .unwrap();
        assert_eq!(accepted.artifact, artifact);
        let fixture = Self {
            root,
            artifacts,
            artifact,
            exact: [accepted.id],
            worker,
            policy: blob_digest(b"load policy"),
            readers: [(capture.schema, blob_digest(b"orders reader"))].into(),
            writes: writes("warehouse"),
        };
        (fixture, store)
    }

    fn request(&self) -> CaptureSelectionRequest<'_> {
        CaptureSelectionRequest {
            consumer: "loader",
            target: "warehouse",
            target_incarnation: "warehouse-v1",
            generation: NonZeroU64::MIN,
            policy: &self.policy,
            source: "orders",
            cut: 1,
            after: 0,
            limit: 1,
            readers: &self.readers,
            exact_inputs: Some(&self.exact),
        }
    }

    fn submit(&self, store: &mut SqliteTaskStore) -> InvocationId {
        let selection = store.plan_capture_inputs(&self.request()).unwrap();
        let load = invocation(
            "load",
            selection.digest().into(),
            contract_digest(&selection, OPERATION).unwrap(),
        );
        store
            .submit_protected_consumption(&load, &self.request(), OPERATION, &self.writes)
            .unwrap();
        load.id
    }

    fn dispatch(
        &self,
        store: &mut SqliteTaskStore,
        destination: &mut impl ProtectedDestination,
        id: &InvocationId,
        lease_ms: u32,
    ) -> Result<DispatchResult, DispatchError<CommandError>> {
        dispatch(
            store,
            destination,
            Dispatch {
                id,
                worker: &self.worker,
                lease_ms,
                request: &self.request(),
                operation: OPERATION,
                writes: &self.writes,
            },
            |selection| self.pinned_input_available(selection),
        )
    }

    fn pinned_input_available(&self, selection: &CaptureSelection) -> bool {
        let [batch] = selection.batches() else {
            panic!("expected one selected batch");
        };
        let [input] = batch.batch.materializations.as_slice() else {
            panic!("expected one selected input");
        };
        assert_eq!(input.id, self.exact[0]);
        assert_eq!(input.artifact, self.artifact);
        self.artifacts
            .read_verified(&input.artifact, BYTES, deadline())
            .is_ok_and(|bytes| bytes == BATCH)
    }

    fn reopen(&self) -> SqliteTaskStore {
        SqliteTaskStore::open(&self.root.join("coord.sqlite")).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

// One durable journal row models one external effect. Every apply appends a
// row (no fixture dedup to hide retries). Lookup and verification read the
// separate journal afresh; a destination may commit without indexing a receipt.
struct Destination {
    journal: PathBuf,
    index_receipt: bool,
    final_outcome: bool,
    calls: Vec<(&'static str, String)>,
}

impl Destination {
    fn new(fixture: &Fixture, index_receipt: bool) -> Self {
        let journal = fixture.root.join("destination.jsonl");
        File::create(&journal).unwrap().sync_all().unwrap();
        File::open(&fixture.root).unwrap().sync_all().unwrap();
        Self {
            journal,
            index_receipt,
            final_outcome: true,
            calls: vec![],
        }
    }

    fn effects(&self) -> Vec<(String, Option<String>)> {
        fs::read_to_string(&self.journal)
            .unwrap()
            .lines()
            .map(|row| serde_json::from_str(row).unwrap())
            .collect()
    }

    fn saved_receipt(&self, operation: &str) -> Option<ConsumptionConfirmation> {
        self.effects()
            .into_iter()
            .find(|row| row.0 == operation)?
            .1
            .map(|raw| ConsumptionConfirmation::parse_retained(&raw, WS).unwrap())
    }
}

impl ProtectedDestination for Destination {
    fn apply_once(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        selection: &CaptureSelection,
        _: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.calls.push(("apply", intent.operation().into()));
        // An independent reader can see the reservation before any effect.
        let observer = SqliteTaskStore::open(&self.journal.with_file_name("coord.sqlite")).unwrap();
        assert_eq!(observer.list_holds(None, 10).unwrap().scanned, 1);
        let confirmation = ConsumptionConfirmation::for_selection(
            selection,
            &DestinationEvidence {
                scope: intent.scope(),
                operation: intent.operation(),
                selection_digest: intent.selection_digest(),
                receipt_digest: &blob_digest(b"committed destination receipt"),
                applied: intent.inputs(),
                changed_rows: 1,
            },
        )
        .unwrap();
        let row = (
            intent.operation(),
            self.index_receipt.then(|| confirmation.canonical_json()),
        );
        let mut journal = OpenOptions::new().append(true).open(&self.journal).unwrap();
        writeln!(journal, "{}", serde_json::to_string(&row).unwrap()).unwrap();
        journal.sync_all().unwrap();
        None // The effect is durable, but its apply acknowledgement is lost.
    }
}

impl DestinationLookup for Destination {
    fn lookup_original(
        &mut self,
        intent: &ProtectedConsumptionIntent,
        _: &WriteSet,
    ) -> Option<ConsumptionConfirmation> {
        self.calls.push(("lookup", intent.operation().into()));
        self.saved_receipt(intent.operation())
    }

    fn verify_confirmation(&mut self, confirmation: &ConsumptionConfirmation) -> Result<(), Error> {
        self.calls.push(("verify", confirmation.operation().into()));
        if self.saved_receipt(confirmation.operation()).as_ref() == Some(confirmation) {
            Ok(())
        } else {
            Err(Error("FIXTURE_DESTINATION_UNCONFIRMED"))
        }
    }
}

impl DestinationReconciliation for Destination {
    fn verify_final_outcome(&mut self, request: &ReconcileConsumption) -> Result<(), Error> {
        if !self.final_outcome {
            return Err(Error("FIXTURE_DESTINATION_MAY_STILL_WRITE"));
        }
        // Fixture writes are synchronous and the journal row is the entire effect.
        self.verify_confirmation(&request.confirmation)
    }
}

#[test]
fn held_lookup_finds_original_receipt_without_accepting_or_reapplying() {
    let (fixture, mut store) = Fixture::new();
    let load = fixture.submit(&mut store);
    let mut destination = Destination::new(&fixture, true);
    let request = fixture.request();
    let selection = store.plan_capture_inputs(&request).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&selection, OPERATION).unwrap();
    let declaration = protected_admission(&selection, OPERATION, fixture.writes.clone()).unwrap();
    assert_eq!(
        lookup_held(&store, &mut destination, &load).unwrap(),
        HeldLookup::NoHeldConsumption
    );
    store
        .claim_protected(&load, &fixture.worker, LEASE, &declaration)
        .unwrap()
        .unwrap();
    destination.apply_once(&intent, &selection, &fixture.writes);
    assert_eq!(
        lookup_held(&store, &mut destination, &load).unwrap(),
        HeldLookup::NoHeldConsumption
    );
    store.cancel(&load).unwrap();
    drop(store);
    fs::remove_file(
        fixture
            .root
            .join(WS)
            .join(fixture.artifact.local_blob_name().unwrap()),
    )
    .unwrap();
    let store = fixture.reopen();
    let HeldLookup::Confirmed { held, confirmation } =
        lookup_held(&store, &mut destination, &load).unwrap()
    else {
        panic!("expected original durable receipt");
    };
    assert_eq!(held.intent, intent);
    assert_eq!(
        held.hold.summary.reason,
        HoldReason::CancelledAfterAdmission
    );
    assert_eq!(
        store.inspect_hold(&load).unwrap().as_ref(),
        Some(&held.hold)
    );
    assert_eq!(
        store
            .consumed_input(confirmation.scope(), &fixture.exact[0])
            .unwrap(),
        None
    );
    assert_eq!(store.pending_outcomes(10).unwrap(), ["capture-commit"]);
    let mut store = store;
    store.deactivate().unwrap();
    let copy = fixture.root.join("restored.sqlite");
    let mut staged =
        SqliteTaskStore::restore_inactive(&fixture.root.join("coord.sqlite"), &copy).unwrap();
    let expected = HeldLookup::Confirmed { held, confirmation };
    assert_eq!(
        lookup_held(&staged, &mut destination, &load).unwrap(),
        expected
    );
    staged.activate_restored().unwrap();
    assert!(lookup_held(&staged, &mut destination, &load).is_err());
    let live = SqliteTaskStore::open(&copy).unwrap();
    assert_eq!(
        lookup_held(&live, &mut destination, &load).unwrap(),
        expected
    );
    struct WrongOperation(Option<ConsumptionConfirmation>);
    impl DestinationLookup for WrongOperation {
        fn lookup_original(
            &mut self,
            _: &ProtectedConsumptionIntent,
            _: &WriteSet,
        ) -> Option<ConsumptionConfirmation> {
            self.0.take()
        }

        fn verify_confirmation(&mut self, _: &ConsumptionConfirmation) -> Result<(), Error> {
            panic!("misbound receipt reached verifier")
        }
    }
    let wrong = ConsumptionConfirmation::for_selection(
        &selection,
        &DestinationEvidence {
            scope: intent.scope(),
            operation: "not-original",
            selection_digest: intent.selection_digest(),
            receipt_digest: &blob_digest(b"wrong receipt"),
            applied: intent.inputs(),
            changed_rows: 0,
        },
    )
    .unwrap();
    assert!(matches!(
        lookup_held(&live, &mut WrongOperation(Some(wrong)), &load).unwrap(),
        HeldLookup::Unresolved(_)
    ));
    assert_eq!(destination.effects().len(), 1);
    assert_eq!(
        destination.calls,
        [
            ("apply", OPERATION.into()),
            ("lookup", OPERATION.into()),
            ("verify", OPERATION.into()),
            ("lookup", OPERATION.into()),
            ("verify", OPERATION.into()),
            ("lookup", OPERATION.into()),
            ("verify", OPERATION.into())
        ]
    );
}

#[test]
fn operator_reconciliation_requires_session_and_exact_scope_authority() {
    use flow_model::native_consumption::{ConsumptionReconciliationHistory, HeldConsumption};
    use flow_model::native_task::Deployment;
    use flow_runtime::operator_recovery::{
        OperatorAccess, OperatorRecoveryError as Refusal, ReconcileHeldSelection,
        reconcile_selected,
    };

    struct Session {
        actor: Option<StableKey>,
        inspect: bool,
        allowed_writes: Option<WriteSet>,
    }
    impl OperatorAccess for Session {
        fn authenticated_actor(&mut self) -> Option<StableKey> {
            self.actor.clone()
        }
        fn permits_inspection(&mut self, _: &StableKey, _: &Deployment, _: &InvocationId) -> bool {
            self.inspect
        }
        fn permits_reconciliation(
            &mut self,
            _: &StableKey,
            _: &ReconcileHeldSelection,
            held: &HeldConsumption,
        ) -> bool {
            self.allowed_writes.as_ref() == Some(&held.hold.writes)
        }
    }
    let (fixture, mut store) = Fixture::new();
    let load = fixture.submit(&mut store);
    let mut destination = Destination::new(&fixture, true);
    let plan = store.plan_capture_inputs(&fixture.request()).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
    let declaration = protected_admission(&plan, OPERATION, fixture.writes.clone()).unwrap();
    store
        .claim_protected(&load, &fixture.worker, LEASE, &declaration)
        .unwrap()
        .unwrap();
    destination.apply_once(&intent, &plan, &fixture.writes);
    store.cancel(&load).unwrap();
    let hold = store.inspect_hold(&load).unwrap().unwrap();
    let key = |value: &str| StableKey::new(value).unwrap();
    let selection = ReconcileHeldSelection {
        deployment: store.deployment().clone(),
        invocation: load.clone(),
        attempt: key(&hold.summary.attempt),
        hold_generation: hold.summary.generation,
        reason: key("original-receipt"),
        commit: key("operator-commit"),
    };
    let mut session = Session {
        actor: None,
        inspect: true,
        allowed_writes: Some(hold.writes.clone()),
    };
    let calls = destination.calls.len();
    assert_eq!(
        reconcile_selected(
            &mut store,
            &mut session,
            &mut destination,
            selection.clone()
        ),
        Err(Refusal::Denied)
    );
    session.actor = Some(key("authenticated-operator"));
    session.inspect = false;
    assert_eq!(
        reconcile_selected(
            &mut store,
            &mut session,
            &mut destination,
            selection.clone()
        ),
        Err(Refusal::Denied)
    );
    session.inspect = true;
    session.allowed_writes = Some(writes("different-target"));
    assert_eq!(
        reconcile_selected(
            &mut store,
            &mut session,
            &mut destination,
            selection.clone()
        ),
        Err(Refusal::Denied)
    );
    session.allowed_writes = Some(hold.writes.clone());
    let stale = ReconcileHeldSelection {
        hold_generation: selection.hold_generation + 1,
        ..selection.clone()
    };
    assert_eq!(
        reconcile_selected(&mut store, &mut session, &mut destination, stale),
        Err(Refusal::StaleSelection)
    );
    assert_eq!(destination.calls.len(), calls);
    assert_eq!(store.inspect_hold(&load).unwrap(), Some(hold));
    store.deactivate().unwrap();
    assert_eq!(
        reconcile_selected(
            &mut store,
            &mut session,
            &mut destination,
            selection.clone()
        ),
        Err(Refusal::StaleSelection)
    );
    assert_eq!(destination.calls.len(), calls);
    store.activate_restored().unwrap();
    let mut store = fixture.reopen();
    let selection = ReconcileHeldSelection {
        deployment: store.deployment().clone(),
        ..selection
    };
    destination.final_outcome = false;
    assert_eq!(
        reconcile_selected(
            &mut store,
            &mut session,
            &mut destination,
            selection.clone()
        ),
        Err(Refusal::UnresolvedDestination)
    );
    assert!(store.inspect_hold(&load).unwrap().is_some());
    assert!(
        store
            .lookup_consumption_reconciliation(&load)
            .unwrap()
            .is_none()
    );
    destination.final_outcome = true;
    use flow_runtime::operator_recovery::unix_peer::{PeerReconciliationGrant, UnixPeerAccess};
    let socket = fixture.root.join("operator.sock");
    let listener = std::os::unix::net::UnixListener::bind(&socket).unwrap();
    let _client = std::os::unix::net::UnixStream::connect(&socket).unwrap();
    let (server, _) = listener.accept().unwrap();
    let uid = rustix::process::geteuid().as_raw();
    let mut grant = PeerReconciliationGrant {
        uid: uid ^ 1,
        actor: key("kernel-peer-operator"),
        deployment: selection.deployment.clone(),
        invocation: load.clone(),
        writes: fixture.writes.clone(),
        destination_scope: blob_digest(b"different target incarnation"),
        reason: selection.reason.clone(),
    };
    assert!(UnixPeerAccess::authenticate(&server, &grant).is_none());
    grant.uid = uid;
    let calls = destination.calls.len();
    assert_eq!(
        reconcile_selected(
            &mut store,
            &mut UnixPeerAccess::authenticate(&server, &grant).unwrap(),
            &mut destination,
            selection.clone()
        ),
        Err(Refusal::Denied)
    );
    assert_eq!(destination.calls.len(), calls);
    assert!(store.inspect_hold(&load).unwrap().is_some());
    grant.destination_scope = intent.scope_digest();
    let mut session = UnixPeerAccess::authenticate(&server, &grant).unwrap();
    let result = reconcile_selected(
        &mut store,
        &mut session,
        &mut destination,
        selection.clone(),
    )
    .unwrap();
    let history = store
        .lookup_consumption_reconciliation(&load)
        .unwrap()
        .unwrap();
    assert_eq!(history.actor.as_str(), "kernel-peer-operator");
    assert_eq!(history.result, result);
    let calls = destination.calls.len();
    assert_eq!(
        reconcile_selected(&mut store, &mut session, &mut destination, selection),
        Err(Refusal::StaleSelection)
    );
    assert_eq!(destination.calls.len(), calls);
    assert_eq!(destination.effects().len(), 1);
}

#[test]
fn inbox_dispatch_accepts_only_the_retained_delivery() {
    use flow_runtime::destination_inbox::InboxWriter;
    use flow_store::destination_inbox::Inbox;

    let (fixture, mut store) = Fixture::new();
    let load = fixture.submit(&mut store);
    let plan = store.plan_capture_inputs(&fixture.request()).unwrap();
    let scope = plan.scope().digest();
    let path = fixture.root.join("inbox.sqlite");
    drop(Inbox::initialize(&path, &scope, &fixture.writes).unwrap());
    let mut writer = InboxWriter::open(&path, &scope, fixture.writes.clone()).unwrap();
    let DispatchResult::Accepted(receipt) = fixture
        .dispatch(&mut store, &mut writer, &load, LEASE)
        .unwrap()
    else {
        panic!("durable inbox delivery should be accepted");
    };
    let inbox = Inbox::open_reader(&path, &scope, &fixture.writes).unwrap();
    assert_eq!(inbox.effect_count().unwrap(), 1);
    assert_eq!(
        store
            .consumed_input(plan.scope(), &fixture.exact[0])
            .unwrap()
            .as_deref(),
        Some(receipt.completion.commit.as_str())
    );
}

/// A gated original never takes an assessed release. The stop adapter must
/// decide that before it writes the destination stop record, so a refusal is
/// definite and leaves the inbox able to report the original delivery later.
#[test]
fn assessed_inbox_stop_refuses_a_gated_original_before_any_write() {
    use flow_runtime::operator_recovery::{
        unix_inbox::InboxHoldSelector,
        unix_inbox_stop::{InboxStop, InboxStopError, InboxStopGrant, stop_and_release_selected},
    };
    use flow_store::destination_inbox::Inbox;

    let (fixture, mut store) = Fixture::new();
    let request = fixture.request();
    let plan = store.plan_capture_inputs(&request).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
    let load = invocation("gated-stop", plan.digest().into(), intent.contract_digest());
    let declaration = store
        .submit_gated_consumption(&load, &request, OPERATION, &fixture.writes)
        .unwrap();
    let fence = store
        .reserve_gated_consumption(&load.id, &fixture.worker, LEASE, &declaration, &intent)
        .unwrap()
        .unwrap();
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
    store.cancel(&load.id).unwrap();
    let hold = store.inspect_hold(&load.id).unwrap().unwrap();
    assert!(store.assessed_release_route_refused(&hold).unwrap());

    let path = fixture.root.join("gated-stop-inbox.sqlite");
    let scope = intent.scope_digest();
    let mut writer = Inbox::initialize(&path, &scope, &fixture.writes).unwrap();
    let mut destination = InboxStop::open(&path, &scope, fixture.writes.clone()).unwrap();
    let (server, _client) = std::os::unix::net::UnixStream::pair().unwrap();
    let selector = InboxHoldSelector {
        deployment: store.deployment().clone(),
        invocation: load.id.clone(),
        attempt: StableKey::new(&hold.summary.attempt).unwrap(),
        generation: hold.summary.generation,
    };
    let grant = InboxStopGrant {
        uid: rustix::process::geteuid().as_raw(),
        actor: StableKey::new("stop-operator").unwrap(),
        reason: StableKey::new("inbox-blocked").unwrap(),
        hold: selector.clone(),
        destination_scope: scope.clone(),
        writes: fixture.writes.clone(),
    };
    for _ in 0..2 {
        assert_eq!(
            stop_and_release_selected(&server, &grant, &mut store, &mut destination, &selector),
            Err(InboxStopError::ReleaseRefused)
        );
        assert_eq!(writer.terminal(&intent).unwrap(), None);
        assert_eq!(store.inspect_hold(&load.id).unwrap().as_ref(), Some(&hold));
        assert_eq!(store.lookup_hold_release(&load.id).unwrap(), None);
    }
    // Nothing stopped the operation: the original delivery still applies and
    // remains available to separate reconciliation.
    writer.apply(&intent, &fixture.writes).unwrap();
    assert_eq!(writer.effect_count().unwrap(), 1);
}

/// A gate that was authorized cannot prove non-start. The seal command
/// decides that before any write, so the service reports a definite refusal
/// (not an unconfirmed outcome) and the hold, its scopes and the gate stay.
#[test]
fn seal_refuses_an_authorized_gate_definitely_before_any_write() {
    use flow_model::native_dispatch_gate::{
        DispatchGateSealing, SealDecision, SealDispatchGate, SealRefusal,
    };
    use flow_runtime::operator_recovery::{
        unix_inbox::{InboxHoldSelector, serve_seal_once, submit_seal},
        unix_seal::{PeerSealGrant, SealGateError, SealGateSelection, seal_selected},
    };
    use std::os::unix::{fs::PermissionsExt, net::UnixListener};

    let (fixture, mut store) = Fixture::new();
    let request = fixture.request();
    let plan = store.plan_capture_inputs(&request).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
    let load = invocation(
        "authorized-seal",
        plan.digest().into(),
        intent.contract_digest(),
    );
    let declaration = store
        .submit_gated_consumption(&load, &request, OPERATION, &fixture.writes)
        .unwrap();
    let fence = store
        .reserve_gated_consumption(&load.id, &fixture.worker, LEASE, &declaration, &intent)
        .unwrap()
        .unwrap();
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
    store.cancel(&load.id).unwrap();
    let hold = store.inspect_hold(&load.id).unwrap().unwrap();
    let uid = rustix::process::geteuid().as_raw();
    let grant = PeerSealGrant {
        uid,
        decision: SealDispatchGate {
            authority: store.deployment().clone(),
            hold: hold.clone(),
            actor: StableKey::new("operator").unwrap(),
            reason: StableKey::new("non-start").unwrap(),
        },
    };
    let unchanged = |store: &SqliteTaskStore| {
        assert_eq!(store.inspect_hold(&load.id).unwrap().as_ref(), Some(&hold));
        assert_eq!(store.lookup_dispatch_gate_seal(&load.id).unwrap(), None);
    };
    assert_eq!(
        DispatchGateSealing::seal_dispatch_without_authorization(&mut store, &grant.decision)
            .unwrap(),
        SealDecision::Refused(SealRefusal::GateAuthorized)
    );
    unchanged(&store);
    let (server, _client) = std::os::unix::net::UnixStream::pair().unwrap();
    let selection = SealGateSelection {
        deployment: store.deployment().clone(),
        invocation: load.id.clone(),
        attempt: StableKey::new(&hold.summary.attempt).unwrap(),
        hold_generation: hold.summary.generation,
    };
    assert_eq!(
        seal_selected(&server, &grant, &mut store, &selection),
        Err(SealGateError::GateAuthorized)
    );
    unchanged(&store);

    let socket = fixture.root.join("authorized-seal.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).unwrap();
    let selector = InboxHoldSelector {
        deployment: selection.deployment.clone(),
        invocation: load.id.clone(),
        attempt: selection.attempt.clone(),
        generation: hold.summary.generation,
    };
    let replies = std::thread::scope(|scope| {
        scope.spawn(|| {
            for _ in 0..2 {
                serve_seal_once(listener.accept().unwrap().0, &grant, &mut store).unwrap();
            }
        });
        [
            submit_seal(&socket, uid, selector.clone()),
            submit_seal(&socket, uid, selector.clone()),
        ]
    });
    let refused = Err(Error("DISPATCH_SEAL_REFUSED_GATE_AUTHORIZED"));
    assert_eq!(replies, [refused, refused]);
    unchanged(&store);
}

/// A different retained seal is a definite refusal; the exact one replays.
#[test]
fn seal_reports_a_conflicting_retained_seal_as_refused() {
    use flow_runtime::operator_recovery::{
        unix_inbox::{InboxHoldSelector, serve_seal_once, submit_seal},
        unix_seal::PeerSealGrant,
    };
    use std::os::unix::{fs::PermissionsExt, net::UnixListener};

    let (fixture, mut store) = Fixture::new();
    let request = fixture.request();
    let plan = store.plan_capture_inputs(&request).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
    let load = invocation(
        "conflicting-seal",
        plan.digest().into(),
        intent.contract_digest(),
    );
    let declaration = store
        .submit_gated_consumption(&load, &request, OPERATION, &fixture.writes)
        .unwrap();
    store
        .reserve_gated_consumption(&load.id, &fixture.worker, LEASE, &declaration, &intent)
        .unwrap()
        .unwrap();
    store.cancel(&load.id).unwrap();
    let hold = store.inspect_hold(&load.id).unwrap().unwrap();
    let uid = rustix::process::geteuid().as_raw();
    let grant = |reason: &str| PeerSealGrant {
        uid,
        decision: flow_model::native_dispatch_gate::SealDispatchGate {
            authority: store.deployment().clone(),
            hold: hold.clone(),
            actor: StableKey::new("operator").unwrap(),
            reason: StableKey::new(reason).unwrap(),
        },
    };
    let (first, other) = (grant("non-start"), grant("different"));
    let socket = fixture.root.join("conflicting-seal.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600)).unwrap();
    let selector = InboxHoldSelector {
        deployment: store.deployment().clone(),
        invocation: load.id.clone(),
        attempt: StableKey::new(&hold.summary.attempt).unwrap(),
        generation: hold.summary.generation,
    };
    let replies = std::thread::scope(|scope| {
        scope.spawn(|| {
            for grant in [&first, &other, &first] {
                serve_seal_once(listener.accept().unwrap().0, grant, &mut store).unwrap();
            }
        });
        [
            submit_seal(&socket, uid, selector.clone()),
            submit_seal(&socket, uid, selector.clone()),
            submit_seal(&socket, uid, selector.clone()),
        ]
    });
    assert_eq!(
        replies,
        [Ok(()), Err(Error("DISPATCH_SEAL_REFUSED")), Ok(())]
    );
    let retained = store.lookup_dispatch_gate_seal(&load.id).unwrap().unwrap();
    assert_eq!(retained.reason.as_str(), "non-start");
    // A seal keeps the hold and its write scopes.
    assert_eq!(store.inspect_hold(&load.id).unwrap().as_ref(), Some(&hold));
}

#[test]
fn assessed_inbox_stop_releases_exclusion_without_granting_repeat() {
    use flow_runtime::operator_recovery::{
        unix_inbox::InboxHoldSelector,
        unix_inbox_stop::{InboxStop, InboxStopError, InboxStopGrant, stop_and_release_selected},
    };
    use flow_store::destination_inbox::{Inbox, InboxError, InboxTerminal};

    // Exercise both sides of terminal arbitration and reattach after a
    // durable stop whose native decision was not recorded.
    for (delivered, already_stopped) in [(false, false), (false, true), (true, false)] {
        let (fixture, mut store) = Fixture::new();
        let load = fixture.submit(&mut store);
        let plan = store.plan_capture_inputs(&fixture.request()).unwrap();
        let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
        let admission = protected_admission(&plan, OPERATION, fixture.writes.clone()).unwrap();
        store
            .claim_protected(&load, &fixture.worker, LEASE, &admission)
            .unwrap()
            .unwrap();
        store.cancel(&load).unwrap();
        let hold = store.inspect_hold(&load).unwrap().unwrap();
        let path = fixture.root.join("assessed-inbox.sqlite");
        let scope = intent.scope_digest();
        let mut writer = Inbox::initialize(&path, &scope, &fixture.writes).unwrap();
        let mut destination = InboxStop::open(&path, &scope, fixture.writes.clone()).unwrap();
        let (server, _client) = std::os::unix::net::UnixStream::pair().unwrap();
        let uid = rustix::process::geteuid().as_raw();
        let selector = InboxHoldSelector {
            deployment: store.deployment().clone(),
            invocation: load.clone(),
            attempt: StableKey::new(&hold.summary.attempt).unwrap(),
            generation: hold.summary.generation,
        };
        let mut grant = InboxStopGrant {
            uid: uid ^ 1,
            actor: StableKey::new("stop-operator").unwrap(),
            reason: StableKey::new("inbox-blocked").unwrap(),
            hold: selector.clone(),
            destination_scope: scope.clone(),
            writes: fixture.writes.clone(),
        };
        assert_eq!(
            stop_and_release_selected(&server, &grant, &mut store, &mut destination, &selector),
            Err(InboxStopError::Denied)
        );
        grant.uid = uid;
        let stale = InboxHoldSelector {
            generation: selector.generation + 1,
            ..selector.clone()
        };
        grant.hold = stale.clone();
        assert_eq!(
            stop_and_release_selected(&server, &grant, &mut store, &mut destination, &stale),
            Err(InboxStopError::StaleSelection)
        );
        grant.hold = selector.clone();
        let other_path = fixture.root.join("other-inbox.sqlite");
        let other_writes = writes("different-target");
        let other_writer = Inbox::initialize(&other_path, &scope, &other_writes).unwrap();
        let mut other = InboxStop::open(&other_path, &scope, other_writes.clone()).unwrap();
        grant.writes = other_writes;
        assert_eq!(
            stop_and_release_selected(&server, &grant, &mut store, &mut other, &selector),
            Err(InboxStopError::Denied)
        );
        assert_eq!(other_writer.terminal(&intent).unwrap(), None);
        grant.writes = fixture.writes.clone();
        assert_eq!(writer.terminal(&intent).unwrap(), None);
        assert_eq!(store.inspect_hold(&load).unwrap().as_ref(), Some(&hold));

        if delivered {
            writer.apply(&intent, &fixture.writes).unwrap();
        } else if already_stopped {
            writer
                .stop_if_undelivered(&intent, &fixture.writes)
                .unwrap();
        }
        let decision =
            stop_and_release_selected(&server, &grant, &mut store, &mut destination, &selector);
        if delivered {
            assert_eq!(decision, Err(InboxStopError::DeliveryWon));
            assert_eq!(store.inspect_hold(&load).unwrap(), Some(hold));
            assert_eq!(store.lookup_hold_release(&load).unwrap(), None);
            assert_eq!(writer.effect_count().unwrap(), 1);
        } else {
            let receipt = decision.unwrap();
            assert_eq!(receipt.hold_generation, hold.summary.generation);
            assert!(receipt.release_generation > receipt.hold_generation);
            assert_eq!(store.inspect_hold(&load).unwrap(), None);
            let audit = store.lookup_hold_release(&load).unwrap().unwrap();
            assert_eq!(audit.actor, grant.actor);
            assert_eq!(audit.reason, grant.reason);
            assert_eq!(audit.hold, hold);
            assert_eq!(
                writer.terminal(&intent).unwrap(),
                Some(InboxTerminal::Stopped {
                    assessment_digest: audit.evidence
                })
            );
            assert_eq!(
                writer.apply(&intent, &fixture.writes),
                Err(InboxError::OperationStopped)
            );
            assert_eq!(writer.effect_count().unwrap(), 0);
            let regrouped = invocation(
                "regrouped",
                plan.digest().into(),
                contract_digest(&plan, "regrouped").unwrap(),
            );
            let repeat = store
                .submit_protected_consumption(
                    &regrouped,
                    &fixture.request(),
                    "regrouped",
                    &fixture.writes,
                )
                .unwrap();
            assert!(
                store
                    .claim_protected(&regrouped.id, &fixture.worker, LEASE, &repeat)
                    .unwrap()
                    .is_none()
            );
            let distinct = invocation("distinct", blob_digest(b"distinct"), blob_digest(b"plain"));
            store.submit_scoped(&distinct, &fixture.writes).unwrap();
            assert!(
                store
                    .claim(&distinct.id, &fixture.worker, LEASE)
                    .unwrap()
                    .is_some()
            );
        }
        assert_eq!(
            store
                .consumed_input(plan.scope(), &fixture.exact[0])
                .unwrap(),
            None
        );
    }
}

#[test]
fn stopped_inbox_operation_keeps_the_native_hold_and_cannot_confirm_consumption() {
    use flow_runtime::destination_inbox::{InboxRecovery, InboxWriter};
    use flow_store::destination_inbox::{Inbox, InboxTerminal};

    let (fixture, mut store) = Fixture::new();
    let load = fixture.submit(&mut store);
    let plan = store.plan_capture_inputs(&fixture.request()).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
    let admission = protected_admission(&plan, OPERATION, fixture.writes.clone()).unwrap();
    store
        .claim_protected(&load, &fixture.worker, LEASE, &admission)
        .unwrap()
        .unwrap();
    store.cancel(&load).unwrap();
    let hold = store.inspect_hold(&load).unwrap().unwrap();
    let path = fixture.root.join("stopped-inbox.sqlite");
    let scope = intent.scope_digest();
    let mut stopper = Inbox::initialize(&path, &scope, &fixture.writes).unwrap();
    let mut delayed = InboxWriter::open(&path, &scope, fixture.writes.clone()).unwrap();
    assert!(matches!(
        stopper.stop_if_undelivered(&intent, &hold.writes).unwrap(),
        InboxTerminal::Stopped { .. }
    ));
    drop(stopper);
    assert!(
        delayed
            .apply_once(&intent, &plan, &fixture.writes)
            .is_none()
    );
    let mut recovery = InboxRecovery::open(&path, &scope, fixture.writes.clone()).unwrap();
    assert!(matches!(
        lookup_held(&store, &mut recovery, &load).unwrap(),
        HeldLookup::Unresolved(_)
    ));
    assert_eq!(store.inspect_hold(&load).unwrap(), Some(hold));
    assert_eq!(
        store
            .consumed_input(plan.scope(), &fixture.exact[0])
            .unwrap(),
        None
    );
    assert_eq!(
        Inbox::open_reader(&path, &scope, &fixture.writes)
            .unwrap()
            .effect_count()
            .unwrap(),
        0
    );
}

#[test]
fn inbox_dispatch_cannot_accept_a_fallback_receipt_for_different_writes() {
    use flow_runtime::destination_inbox::InboxWriter;
    use flow_store::destination_inbox::Inbox;

    let (fixture, mut store) = Fixture::new();
    let load = fixture.submit(&mut store);
    let plan = store.plan_capture_inputs(&fixture.request()).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
    let scope = intent.scope_digest();
    let other = writes("different-target");
    let path = fixture.root.join("other-inbox.sqlite");
    let mut inbox = Inbox::initialize(&path, &scope, &other).unwrap();
    let unrelated_receipt = inbox.apply(&intent, &other).unwrap();
    assert!(intent.matches_confirmation(&unrelated_receipt));
    let mut writer = InboxWriter::open(&path, &scope, other).unwrap();
    assert_eq!(
        fixture
            .dispatch(&mut store, &mut writer, &load, LEASE)
            .unwrap(),
        DispatchResult::Uncertain
    );
    store.cancel(&load).unwrap();
    assert!(matches!(
        lookup_held(&store, &mut writer, &load).unwrap(),
        HeldLookup::Unresolved(_)
    ));
    assert!(store.inspect_hold(&load).unwrap().is_some());
    assert_eq!(
        store
            .consumed_input(plan.scope(), &fixture.exact[0])
            .unwrap(),
        None
    );
    assert_eq!(inbox.effect_count().unwrap(), 1);
}

#[test]
fn inbox_commit_without_ack_reconciles_and_delayed_delivery_is_a_noop() {
    use flow_model::native_consumption::ConsumptionReconciliationHistory;
    use flow_runtime::destination_inbox::{InboxRecovery, InboxWriter};
    use flow_runtime::operator_recovery::{
        unix_inbox::serve_once, unix_peer::PeerReconciliationGrant,
    };
    use flow_store::destination_inbox::Inbox;
    use std::{
        io::{Read, Write},
        net::Shutdown,
        os::unix::net::{UnixListener, UnixStream},
    };

    struct LostAck(InboxWriter);
    impl DestinationLookup for LostAck {
        fn lookup_original(
            &mut self,
            _: &ProtectedConsumptionIntent,
            _: &WriteSet,
        ) -> Option<ConsumptionConfirmation> {
            None
        }
        fn verify_confirmation(&mut self, _: &ConsumptionConfirmation) -> Result<(), Error> {
            panic!("destination connection was lost")
        }
    }
    impl ProtectedDestination for LostAck {
        fn apply_once(
            &mut self,
            intent: &ProtectedConsumptionIntent,
            selection: &CaptureSelection,
            writes: &WriteSet,
        ) -> Option<ConsumptionConfirmation> {
            assert!(self.0.apply_once(intent, selection, writes).is_some());
            None
        }
    }

    let (fixture, mut store) = Fixture::new();
    let load = fixture.submit(&mut store);
    let plan = store.plan_capture_inputs(&fixture.request()).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, OPERATION).unwrap();
    let inbox_path = fixture.root.join("inbox.sqlite");
    let scope = intent.scope_digest();
    drop(Inbox::initialize(&inbox_path, &scope, &fixture.writes).unwrap());
    assert!(
        InboxRecovery::open(
            &inbox_path,
            &blob_digest(b"wrong scope"),
            fixture.writes.clone()
        )
        .is_err()
    );
    let mut destination =
        LostAck(InboxWriter::open(&inbox_path, &scope, fixture.writes.clone()).unwrap());
    assert_eq!(
        fixture
            .dispatch(&mut store, &mut destination, &load, LEASE)
            .unwrap(),
        DispatchResult::Uncertain
    );
    drop(destination);
    store.cancel(&load).unwrap();
    let mut reader = InboxRecovery::open(&inbox_path, &scope, fixture.writes.clone()).unwrap();
    let hold = store.inspect_hold(&load).unwrap().unwrap();
    let socket = fixture.root.join("inbox-operator.sock");
    let listener = UnixListener::bind(&socket).unwrap();
    let mut grant = PeerReconciliationGrant {
        uid: rustix::process::geteuid().as_raw(),
        deployment: store.deployment().clone(),
        invocation: load.clone(),
        writes: fixture.writes.clone(),
        destination_scope: scope.clone(),
        actor: StableKey::new("operator").unwrap(),
        reason: StableKey::new("inbox-terminal").unwrap(),
    };
    let request = serde_json::json!({
        "version": 1,
        "namespace": grant.deployment.namespace,
        "incarnation": grant.deployment.incarnation,
        "run": load.run,
        "revision": load.revision,
        "task": load.task,
        "attempt": hold.summary.attempt,
        "hold_generation": hold.summary.generation,
    });
    let mut send = |grant: &PeerReconciliationGrant, inbox: &mut InboxRecovery, bytes: &[u8]| {
        let mut client = UnixStream::connect(&socket).unwrap();
        client.write_all(bytes).unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        let (server, _) = listener.accept().unwrap();
        serve_once(server, grant, &mut store, inbox).unwrap();
        let mut result = [255];
        client.read_exact(&mut result).unwrap();
        result[0]
    };
    let exact = serde_json::to_vec(&request).unwrap();
    grant.uid ^= 1;
    assert_eq!(send(&grant, &mut reader, b""), 1);
    grant.uid ^= 1;
    assert_eq!(send(&grant, &mut reader, &[b' '; 1025]), 2);
    let mut forged = request.clone();
    forged["actor"] = serde_json::json!("forged");
    assert_eq!(
        send(&grant, &mut reader, &serde_json::to_vec(&forged).unwrap()),
        2
    );
    let mut stale = request;
    stale["hold_generation"] = serde_json::json!(hold.summary.generation + 1);
    assert_eq!(
        send(&grant, &mut reader, &serde_json::to_vec(&stale).unwrap()),
        3
    );
    let empty_path = fixture.root.join("fixture-without-terminal.sqlite");
    drop(Inbox::initialize(&empty_path, &scope, &fixture.writes).unwrap());
    let mut empty = InboxRecovery::open(&empty_path, &scope, fixture.writes.clone()).unwrap();
    assert_eq!(send(&grant, &mut empty, &exact), 4);
    assert_eq!(send(&grant, &mut reader, &exact), 0);
    assert_eq!(send(&grant, &mut reader, &exact), 3);
    let history = store
        .lookup_consumption_reconciliation(&load)
        .unwrap()
        .unwrap();
    assert_eq!(history.actor, grant.actor);
    assert_eq!(history.reason, grant.reason);
    let outcome = history.result;
    let confirmation = reader.lookup_original(&intent, &fixture.writes).unwrap();
    assert!(
        reader
            .lookup_original(&intent, &writes("different-target"))
            .is_none()
    );
    assert!(reader.verify_confirmation(&confirmation).is_err());
    assert_eq!(
        outcome.receipt.completion.outcome,
        confirmation.outcome_digest()
    );
    assert!(store.inspect_hold(&load).unwrap().is_none());
    assert_eq!(
        store
            .consumed_input(plan.scope(), &fixture.exact[0])
            .unwrap()
            .as_deref(),
        Some(outcome.receipt.completion.commit.as_str())
    );
    let mut delayed = InboxWriter::open(&inbox_path, &scope, fixture.writes.clone()).unwrap();
    assert!(
        delayed
            .apply_once(&intent, &plan, &writes("different-target"))
            .is_none()
    );
    assert_eq!(
        delayed.apply_once(&intent, &plan, &fixture.writes),
        Some(confirmation)
    );
    let regrouped = ProtectedConsumptionIntent::for_selection(&plan, "another-operation").unwrap();
    assert!(
        delayed
            .apply_once(&regrouped, &plan, &fixture.writes)
            .is_none()
    );
    let state = Inbox::open_reader(&inbox_path, &scope, &fixture.writes).unwrap();
    assert_eq!(state.effect_count().unwrap(), 1);
}

#[test]
fn held_receipt_reconciles_after_restore_without_new_dispatch() {
    let (fixture, mut store) = Fixture::new();
    let load = fixture.submit(&mut store);
    let mut destination = Destination::new(&fixture, true);
    let selection = store.plan_capture_inputs(&fixture.request()).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&selection, OPERATION).unwrap();
    let declaration = protected_admission(&selection, OPERATION, fixture.writes.clone()).unwrap();
    let historical = store
        .claim_protected(&load, &fixture.worker, LEASE, &declaration)
        .unwrap()
        .unwrap()
        .fence;
    destination.apply_once(&intent, &selection, &fixture.writes);
    store.cancel(&load).unwrap();
    store.deactivate().unwrap();
    let copy = fixture.root.join("reconciliation.sqlite");
    SqliteTaskStore::restore_inactive(&fixture.root.join("coord.sqlite"), &copy)
        .unwrap()
        .activate_restored()
        .unwrap();
    let mut live = SqliteTaskStore::open(&copy).unwrap();
    let HeldLookup::Confirmed { held, confirmation } =
        lookup_held(&live, &mut destination, &load).unwrap()
    else {
        panic!("missing original result");
    };
    let request = ReconcileConsumption {
        authority: live.deployment().clone(),
        held: *held,
        confirmation: *confirmation,
        actor: StableKey::new("operator").unwrap(),
        reason: StableKey::new("original-receipt").unwrap(),
        commit: StableKey::new("reconciled-load").unwrap(),
    };
    let stale = ReconcileConsumption {
        authority: historical.deployment.clone(),
        ..request.clone()
    };
    assert!(
        reconcile_held(&mut live, &mut destination, &stale, |_| panic!(
            "old authority"
        ))
        .is_err()
    );
    assert!(reconcile_held(&mut live, &mut destination, &request, |_| false).is_err());
    struct NotFinal;
    impl DestinationReconciliation for NotFinal {
        fn verify_final_outcome(&mut self, _: &ReconcileConsumption) -> Result<(), Error> {
            Err(Error("FIXTURE_DESTINATION_MAY_STILL_WRITE"))
        }
    }
    assert!(reconcile_held(&mut live, &mut NotFinal, &request, |_| true).is_err());
    assert_eq!(
        live.inspect_hold(&load).unwrap().as_ref(),
        Some(&request.held.hold)
    );
    let resolved =
        reconcile_held(&mut live, &mut destination, &request, |r| r == &request).unwrap();
    assert_eq!(resolved.receipt.completion.fence, historical);
    assert!(resolved.resolution_generation > request.held.hold.summary.generation);
    assert_eq!(live.inspect_hold(&load).unwrap(), None);
    assert_eq!(
        live.consumed_input(request.confirmation.scope(), &fixture.exact[0])
            .unwrap()
            .as_deref(),
        Some("reconciled-load")
    );
    let callbacks = destination.calls.len();
    assert_eq!(
        reconcile_held(&mut live, &mut destination, &request, |_| panic!(
            "exact replay must not reauthorize"
        ))
        .unwrap(),
        resolved
    );
    assert_eq!(destination.calls.len(), callbacks);
    assert_eq!(destination.effects().len(), 1);
    let competing = invocation(
        "repeat-after-reconcile",
        selection.digest().into(),
        contract_digest(&selection, "different-operation").unwrap(),
    );
    let repeated = live
        .submit_protected_consumption(
            &competing,
            &fixture.request(),
            "different-operation",
            &fixture.writes,
        )
        .unwrap();
    let worker = live.register_worker("new-worker").unwrap();
    assert!(
        live.claim_protected(&competing.id, &worker, LEASE, &repeated)
            .unwrap()
            .is_none()
    );
    let mut late = resolved.receipt.completion.clone();
    late.commit = "late-worker".into();
    assert!(live.complete(&late).is_err());
    assert!(live.lookup(&late.commit).unwrap().is_none());
    live.deactivate().unwrap();
    let verified =
        SqliteTaskStore::restore_inactive(&copy, &fixture.root.join("after-reconciliation.sqlite"))
            .unwrap();
    assert_eq!(
        verified.lookup("reconciled-load").unwrap(),
        Some(resolved.receipt)
    );
    assert_eq!(verified.inspect_hold(&load).unwrap(), None);
}

#[test]
fn lost_apply_ack_accepts_original_durable_receipt_once() {
    let (fixture, mut store) = Fixture::new();
    let load = fixture.submit(&mut store);
    let mut destination = Destination::new(&fixture, true);

    let DispatchResult::Accepted(accepted) = fixture
        .dispatch(&mut store, &mut destination, &load, LEASE)
        .unwrap()
    else {
        panic!("original destination receipt should be accepted");
    };
    let saved = destination.saved_receipt(OPERATION).unwrap();
    assert_eq!(saved.applied(), fixture.exact);
    assert_eq!(accepted.completion.fence.invocation, load);
    assert_eq!(accepted.completion.status, OutcomeStatus::Succeeded);
    assert_eq!(accepted.completion.outcome, saved.outcome_digest());
    drop(store);
    let mut store = fixture.reopen();
    let commit = &accepted.completion.commit;
    assert_eq!(store.list_holds(None, 10).unwrap().scanned, 0);
    assert_eq!(
        store.lookup(commit).unwrap().as_ref(),
        Some(accepted.as_ref())
    );
    assert_eq!(
        store
            .consumed_input(saved.scope(), &fixture.exact[0])
            .unwrap()
            .as_ref(),
        Some(commit)
    );
    assert_eq!(
        fixture
            .dispatch(&mut store, &mut destination, &load, LEASE)
            .unwrap(),
        DispatchResult::NotAdmitted
    );
    assert_eq!(
        destination.effects(),
        [(OPERATION.into(), Some(saved.canonical_json()))]
    );
    assert_eq!(
        destination.calls,
        [
            ("apply", OPERATION.into()),
            ("lookup", OPERATION.into()),
            ("verify", OPERATION.into())
        ]
    );
}

#[test]
fn lost_apply_ack_without_lookup_retains_scope_and_never_reapplies() {
    let (fixture, mut store) = Fixture::new();
    let load = fixture.submit(&mut store);
    let mut destination = Destination::new(&fixture, false);
    let selection = store.plan_capture_inputs(&fixture.request()).unwrap();
    assert_eq!(
        fixture
            .dispatch(&mut store, &mut destination, &load, 1)
            .unwrap(),
        DispatchResult::Uncertain
    );
    drop(store);

    let mut store = fixture.reopen();
    eprintln!("waiting with no time limit; a hang here means: dispatch lease did not expire");
    while !store.expired(10).unwrap().contains(&load) {
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(store.recover_expired(&load).unwrap(), Recovery::Held);
    let mut store = fixture.reopen();
    let hold = store.inspect_hold(&load).unwrap().unwrap();
    assert_eq!(hold.writes, fixture.writes);
    assert_eq!(hold.summary.reason, HoldReason::PriorDispatchUnresolved);
    assert_eq!(hold.summary.invocation, load);
    assert_eq!(store.pending_outcomes(10).unwrap(), ["capture-commit"]);
    assert!(
        store
            .consumed_input(selection.scope(), &fixture.exact[0])
            .unwrap()
            .is_none()
    );

    // An independent writer has no repeated input/operation key; only the
    // overlapping write reservation should block it.
    for (resource, can_claim) in [("warehouse", false), ("unrelated", true)] {
        let mut writer = invocation(
            resource,
            blob_digest(b"independent input"),
            blob_digest(b"ordinary return"),
        );
        writer.id.run = "later-run".into();
        store.submit_scoped(&writer, &writes(resource)).unwrap();
        assert_eq!(
            store
                .claim(&writer.id, &fixture.worker, LEASE)
                .unwrap()
                .is_some(),
            can_claim
        );
    }
    assert_eq!(
        fixture
            .dispatch(&mut store, &mut destination, &load, LEASE)
            .unwrap(),
        DispatchResult::NotAdmitted
    );
    assert_eq!(store.inspect_hold(&load).unwrap(), Some(hold));
    assert!(matches!(
        lookup_held(&store, &mut destination, &load).unwrap(),
        HeldLookup::Unresolved(_)
    ));
    assert_eq!(destination.effects(), [(OPERATION.into(), None)]);
    assert_eq!(
        destination.calls,
        [
            ("apply", OPERATION.into()),
            ("lookup", OPERATION.into()),
            ("lookup", OPERATION.into())
        ]
    );
}

#[test]
fn unavailable_accepted_artifact_prevents_dispatch() {
    let (fixture, mut store) = Fixture::new();
    let load = fixture.submit(&mut store);
    let mut destination = Destination::new(&fixture, true);
    fs::remove_file(
        fixture
            .root
            .join(WS)
            .join(fixture.artifact.local_blob_name().unwrap()),
    )
    .unwrap();

    assert!(matches!(
        fixture.dispatch(&mut store, &mut destination, &load, LEASE),
        Err(DispatchError::InputsUnavailable)
    ));
    assert!(destination.calls.is_empty());
    assert!(destination.effects().is_empty());
    assert_eq!(store.list_holds(None, 10).unwrap().scanned, 0);

    // Restoring the exact object lets the same invocation proceed; the failed
    // preflight did not consume its one admission.
    assert_eq!(
        fixture.artifacts.install(BATCH, BYTES, deadline()).unwrap(),
        fixture.artifact
    );
    assert!(matches!(
        fixture.dispatch(&mut store, &mut destination, &load, LEASE),
        Ok(DispatchResult::Accepted(_))
    ));
}

#[test]
fn plain_protected_invocation_is_not_destination_dispatch_authority() {
    let (fixture, mut store) = Fixture::new();
    let selection = store.plan_capture_inputs(&fixture.request()).unwrap();
    let load = invocation(
        "plain",
        selection.digest().into(),
        contract_digest(&selection, OPERATION).unwrap(),
    );
    let declaration = protected_admission(&selection, OPERATION, fixture.writes.clone()).unwrap();
    store.submit_protected(&load, &declaration).unwrap();
    let mut destination = Destination::new(&fixture, true);

    assert_eq!(
        fixture
            .dispatch(&mut store, &mut destination, &load.id, LEASE)
            .unwrap(),
        DispatchResult::NotAdmitted
    );
    assert!(destination.calls.is_empty());
    assert!(destination.effects().is_empty());
    assert!(
        store
            .claim_protected(&load.id, &fixture.worker, LEASE, &declaration)
            .unwrap()
            .is_some()
    );
}
