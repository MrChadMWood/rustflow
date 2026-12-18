use super::*;
use crate::test_scratch::Scratch;
use flow_model::{
    identity::blob_digest,
    preview_submission::PreviewSubmission,
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{ProposedOutcome, ReturnValue},
};
use std::{
    sync::{Barrier, mpsc},
    thread,
};

mod placement;
mod scale;

fn task(name: &str) -> Invocation {
    let revision = blob_digest(b"named cancellation test graph");
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: name.into(),
        },
        definition: revision,
        inputs: blob_digest(name.as_bytes()),
        output_contract: output_contract(),
        loss_policy: LossPolicy::Hold,
    }
}

fn state(store: &SqliteTaskStore, name: &str) -> TaskState {
    store
        .local_preview_snapshot()
        .unwrap()
        .into_iter()
        .find(|task| task.name == name)
        .unwrap()
        .state
}

fn success(fence: Fence) -> (Completion, ResultBundle) {
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let request = Completion {
        commit: format!("preview:{}", fence.attempt),
        fence,
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    (request, bundle)
}

#[test]
fn preview_artifact_is_only_a_bounded_local_return_without_evidence() {
    use flow_model::{
        check::{CheckSubject, Verdict},
        result_bundle::{Coverage, OutputEvidence, ProposedCheck},
    };

    let hash = blob_digest(b"");
    let reference = ArtifactRef::local(NAMESPACE, &hash, 0).unwrap();
    let bundle = |reference: &ArtifactRef, outputs, checks| {
        ResultBundle::new(
            reference.workspace_id(),
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Artifact(reference.clone())),
                outputs,
                checks,
            },
        )
        .unwrap()
    };
    assert_ne!(artifact_output_contract(), output_contract());
    assert_eq!(
        preview_artifact(&bundle(&reference, vec![], vec![])),
        Some(&reference)
    );
    let id = |domain| format!("{domain}:sha256:{:064x}", 1);
    let output = OutputEvidence {
        binding: id("asset_binding"),
        coordinate: id("asset_coordinate"),
        coverage: Coverage::CompletedEmpty,
    };
    let check = ProposedCheck {
        contract: id("contract"),
        subject: CheckSubject {
            materialization_id: id("materialization"),
            result_id: id("result"),
        },
        verdict: Verdict::Fail,
    };
    let oversized = ArtifactRef::local(NAMESPACE, &hash, MAX_ARTIFACT_BYTES + 1).unwrap();
    let foreign =
        ArtifactRef::local("workspace:r128:0123456789abcdef0123456789abcdef", &hash, 0).unwrap();
    let s3 = ArtifactRef::s3(NAMESPACE, &hash, 0, "preview-bucket", "version").unwrap();
    for invalid in [
        bundle(&oversized, vec![], vec![]),
        bundle(&foreign, vec![], vec![]),
        bundle(&s3, vec![], vec![]),
        bundle(&reference, vec![output], vec![]),
        bundle(&reference, vec![], vec![check]),
    ] {
        assert!(preview_artifact(&invalid).is_none());
    }
}

#[test]
fn preview_artifact_acceptance_enforces_contract_and_size_inside_the_fence() {
    use crate::native_artifacts::LocalArtifacts;
    use std::time::{Duration, Instant};

    for (contract, size) in [
        (output_contract(), 1),
        (artifact_output_contract(), MAX_ARTIFACT_BYTES + 1),
    ] {
        let scratch = Scratch::new("preview-artifact-refusal");
        let mut store =
            SqliteTaskStore::initialize(&scratch.path().join("tasks.db"), NAMESPACE).unwrap();
        let cas = LocalArtifacts::initialize(scratch.path(), NAMESPACE).unwrap();
        let mut target = task("target");
        target.output_contract = contract;
        store.submit_preview_retry(&target, &[], None).unwrap();
        let worker = store.register_worker("worker").unwrap();
        let (mut request, _) = success(
            store
                .claim(&target.id, &worker, MAX_LEASE_MS)
                .unwrap()
                .unwrap()
                .fence,
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        let bytes = vec![7; size as usize];
        let reference = cas.install(bytes.as_slice(), size, deadline).unwrap();
        let bundle = ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Artifact(reference)),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        request.outcome = bundle.outcome_digest();
        assert!(matches!(
            store.complete_local_bundle(&request, &bundle, &cas, size, deadline),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
        assert!(store.lookup(&request.commit).unwrap().is_none());
        assert!(store.pending_outcomes(READY_PAGE).unwrap().is_empty());
        assert!(matches!(state(&store, "target"), TaskState::InFlight));
    }
}

#[test]
fn atomic_plan_rolls_back_when_a_later_insert_aborts() {
    let scratch = Scratch::new("preview-plan-rollback");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let root = task("root");
    let child = task("child");
    let plan = [
        PreviewSubmission {
            invocation: &root,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &child,
            predecessors: std::slice::from_ref(&root.id.task),
            retry: Some(RetryPolicy::fixed(100)),
        },
    ];
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER abort_child BEFORE INSERT ON main.invocation
         WHEN NEW.task = 'child' AND EXISTS (SELECT 1 FROM invocation WHERE task = 'root')
         BEGIN SELECT RAISE(ABORT, 'later insert deliberately aborted'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.submit_local_preview_plan(&plan),
        Err(CommandError::Sqlite(rusqlite::Error::SqliteFailure(_, Some(message))))
            if message == "later insert deliberately aborted"
    ));
    assert_eq!(reader.ready(None, READY_PAGE).unwrap().scanned, 0);
    assert!(matches!(
        reader.local_preview_snapshot(),
        Err(CommandError::Format)
    ));
    assert!(matches!(
        reader.verify_preview_retry(&root, &[], None),
        Err(CommandError::Rejected(Rejection::Stale))
    ));

    // Native callers can retry creation of a still-empty initialized database.
    // This is not public resume, which only verifies retained rows.
    store
        .conn
        .execute_batch("DROP TRIGGER abort_child")
        .unwrap();
    store.submit_local_preview_plan(&plan).unwrap();
    for submission in &plan {
        reader
            .verify_preview_retry(
                submission.invocation,
                submission.predecessors,
                submission.retry,
            )
            .unwrap();
    }
    assert_eq!(reader.local_preview_snapshot().unwrap().len(), 2);
    assert_eq!(reader.ready(None, READY_PAGE).unwrap().ready, [root.id]);
}

#[test]
fn atomic_plan_hides_partial_graph_and_serializes_competing_writers() {
    let scratch = Scratch::new("preview-plan-race");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let root = task("root");
    let child = task("child");
    let independent = task("independent");
    let plan = [
        PreviewSubmission {
            invocation: &root,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &child,
            predecessors: std::slice::from_ref(&root.id.task),
            retry: Some(RetryPolicy::fixed(100)),
        },
        PreviewSubmission {
            invocation: &independent,
            predecessors: &[],
            retry: None,
        },
    ];
    let intruder = task("intruder");
    let competing = [PreviewSubmission {
        invocation: &intruder,
        predecessors: &[],
        retry: None,
    }];
    let (inserted, observed) = mpsc::channel();
    let (release, proceed) = mpsc::channel();
    let timeout = Duration::from_secs(10);
    // invocation is WITHOUT ROWID; use a test-only rowid table for the hook.
    store
        .conn
        .execute_batch(
            "CREATE TEMP TABLE staged_root (seen INTEGER);
         CREATE TEMP TRIGGER signal_root AFTER INSERT ON main.invocation
         WHEN NEW.task = 'root' BEGIN INSERT INTO staged_root VALUES (1); END;",
        )
        .unwrap();
    store
        .conn
        .update_hook(Some(move |_, _db: &str, table: &str, _| {
            if table == "staged_root" && inserted.send(()).is_ok() {
                let _ = proceed.recv_timeout(timeout);
            }
        }))
        .unwrap();
    peer.conn.busy_timeout(Duration::ZERO).unwrap();
    let is_busy = |result: CommandError| {
        matches!(result,
            CommandError::Sqlite(rusqlite::Error::SqliteFailure(error, _))
                if error.code == rusqlite::ErrorCode::DatabaseBusy
        )
    };
    thread::scope(|scope| {
        let submit = scope.spawn(|| store.submit_local_preview_plan(&plan));
        // Dropping the sender on unwind releases the hook before joining.
        let unlock = release;
        observed.recv_timeout(timeout).unwrap();
        let ready = reader.ready(None, READY_PAGE).unwrap();
        assert_eq!(ready.scanned, 0);
        assert!(ready.ready.is_empty());
        assert!(matches!(
            reader.local_preview_snapshot(),
            Err(CommandError::Format)
        ));
        assert!(is_busy(
            peer.submit_local_preview_plan(&competing).unwrap_err()
        ));
        assert!(is_busy(peer.cancel_local_preview_task("root").unwrap_err()));
        unlock.send(()).unwrap();
        submit.join().unwrap().unwrap();
    });
    for replay in [&plan[..], &competing[..]] {
        assert!(matches!(
            peer.submit_local_preview_plan(replay),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    assert_eq!(reader.local_preview_snapshot().unwrap().len(), 3);
    assert_eq!(
        reader.ready(None, READY_PAGE).unwrap().ready,
        [independent.id.clone(), root.id.clone()]
    );
    assert_eq!(
        peer.cancel_local_preview_task("root").unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    assert_eq!(
        reader.ready(None, READY_PAGE).unwrap().ready,
        std::slice::from_ref(&independent.id)
    );

    store.deactivate().unwrap();
    let copy = scratch.path().join("restored.db");
    let mut restored = SqliteTaskStore::restore_inactive(&path, &copy).unwrap();
    assert!(matches!(
        restored.submit_local_preview_plan(&plan),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    assert!(matches!(state(&restored, "root"), TaskState::Cancelled));
    let active = restored.activate_restored().unwrap();
    assert_ne!(restored.deployment(), &active);
    assert!(matches!(
        restored.submit_local_preview_plan(&plan),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let mut reopened = SqliteTaskStore::open(&copy).unwrap();
    assert!(matches!(
        reopened.submit_local_preview_plan(&plan),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    for submission in &plan {
        reopened
            .verify_preview_retry(
                submission.invocation,
                submission.predecessors,
                submission.retry,
            )
            .unwrap();
    }
    assert!(matches!(state(&reopened, "root"), TaskState::Cancelled));
    assert!(matches!(state(&reopened, "child"), TaskState::Queued));
}

#[test]
fn atomic_plan_requires_preview_pins_and_unconfigured_empty_storage() {
    let scratch = Scratch::new("preview-plan-authority");
    let target = task("target");
    let root = |invocation| PreviewSubmission {
        invocation,
        predecessors: &[],
        retry: None,
    };
    let mut general =
        SqliteTaskStore::initialize(&scratch.path().join("general.db"), "general").unwrap();
    assert!(matches!(
        general.submit_local_preview_plan(&[root(&target)]),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert_eq!(general.ready(None, READY_PAGE).unwrap().scanned, 0);
    general.submit(&target).unwrap();

    let mut store =
        SqliteTaskStore::initialize(&scratch.path().join("preview.db"), NAMESPACE).unwrap();
    let mut other_run = target.clone();
    other_run.id.run = "other".into();
    let mut other_output = target.clone();
    other_output.output_contract = blob_digest(b"other contract");
    for invalid in [&other_run, &other_output] {
        assert!(matches!(
            store.submit_local_preview_plan(&[root(invalid)]),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    assert_eq!(store.ready(None, READY_PAGE).unwrap().scanned, 0);
    store.submit(&other_run).unwrap();
    assert!(matches!(
        store.submit_local_preview_plan(&[root(&target)]),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        store.ready(None, READY_PAGE).unwrap().ready,
        std::slice::from_ref(&other_run.id)
    );

    let mut placed =
        SqliteTaskStore::initialize(&scratch.path().join("placed.db"), NAMESPACE).unwrap();
    let policy = PolicySnapshot {
        tasks: [target.id.task.clone()].into(),
        ..PolicySnapshot::default()
    };
    placed.activate_placement(None, &policy).unwrap();
    assert!(matches!(
        placed.submit_local_preview_plan(&[root(&target)]),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(placed.ready(None, READY_PAGE).unwrap().scanned, 0);
}

#[test]
fn named_cancel_before_dispatch_is_passive_on_reopen_and_does_not_cascade() {
    let scratch = Scratch::new("preview-cancel-before-dispatch");
    let path = scratch.path().join("tasks.db");
    let mut worker_store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut control = SqliteTaskStore::open(&path).unwrap();
    let root = task("root");
    let child = task("child");
    let other = task("other");
    worker_store.submit_preview_retry(&root, &[], None).unwrap();
    worker_store
        .submit_preview_retry(&child, std::slice::from_ref(&root.id.task), None)
        .unwrap();
    worker_store
        .submit_preview_retry(&other, &[], None)
        .unwrap();
    assert_eq!(
        control.cancel_local_preview_task("Root").unwrap(),
        Cancellation::NotFound
    );
    for _ in 0..2 {
        assert_eq!(
            control.cancel_local_preview_task("root").unwrap(),
            Cancellation::CancelledBeforeDispatch
        );
    }
    let worker = worker_store.register_worker("worker").unwrap();
    assert_eq!(
        worker_store.ready(None, READY_PAGE).unwrap().ready,
        std::slice::from_ref(&other.id)
    );
    for id in [&root.id, &child.id] {
        assert!(
            worker_store
                .claim(id, &worker, MAX_LEASE_MS)
                .unwrap()
                .is_none()
        );
    }
    assert!(
        worker_store
            .pending_outcomes(READY_PAGE)
            .unwrap()
            .is_empty()
    );
    drop(control);
    drop(worker_store);
    let inspect = SqliteTaskStore::open_read_only(&path).unwrap();
    assert!(matches!(state(&inspect, "root"), TaskState::Cancelled));
    assert!(matches!(state(&inspect, "child"), TaskState::Queued));
    assert!(matches!(state(&inspect, "other"), TaskState::Queued));
}

#[test]
fn named_cancel_and_bundle_acceptance_arbitrate_across_connections() {
    let scratch = Scratch::new("preview-cancel-complete-race");
    let path = scratch.path().join("tasks.db");
    let mut worker_store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut control = SqliteTaskStore::open(&path).unwrap();
    let worker = worker_store.register_worker("worker").unwrap();
    let target = task("target");
    let other = task("other");
    for invocation in [&target, &other] {
        worker_store
            .submit_preview_retry(invocation, &[], None)
            .unwrap();
    }
    let (request, bundle) = success(
        worker_store
            .claim(&target.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .unwrap()
            .fence,
    );
    assert!(matches!(state(&control, "target"), TaskState::InFlight));
    let gate = Barrier::new(2);
    let (cancelled, completed) = thread::scope(|scope| {
        let cancel = scope.spawn(|| {
            gate.wait();
            control.cancel_local_preview_task("target").unwrap()
        });
        gate.wait();
        let completed = worker_store.complete_bundle(&request, &bundle);
        (cancel.join().unwrap(), completed)
    });
    assert_eq!(
        control.cancel_local_preview_task("target").unwrap(),
        cancelled
    );
    match (cancelled, completed) {
        (Cancellation::AlreadyAccepted, Ok(receipt)) => {
            assert_eq!(
                worker_store.complete_bundle(&request, &bundle).unwrap(),
                receipt
            );
            assert_eq!(control.lookup(&request.commit).unwrap(), Some(receipt));
            assert!(
                matches!(state(&control, "target"), TaskState::Succeeded { bundle: retained, .. } if retained.canonical_bytes() == bundle.canonical_bytes())
            );
        }
        (Cancellation::HeldForRecovery, Err(CommandError::Rejected(Rejection::Stale))) => {
            assert!(matches!(state(&control, "target"), TaskState::Held));
            assert!(control.lookup(&request.commit).unwrap().is_none());
            assert!(control.pending_outcomes(READY_PAGE).unwrap().is_empty());
        }
        actual => panic!("invalid arbitration: {actual:?}"),
    }
    assert!(
        worker_store
            .claim(&target.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let (request, bundle) = success(
        worker_store
            .claim(&other.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .unwrap()
            .fence,
    );
    let accepted = worker_store.complete_bundle(&request, &bundle).unwrap();
    assert_eq!(
        control.cancel_local_preview_task("other").unwrap(),
        Cancellation::AlreadyAccepted
    );
    assert_eq!(control.lookup(&request.commit).unwrap(), Some(accepted));
}

#[test]
fn expiry_after_scan_keeps_runner_alive_until_hold_is_durable() {
    let scratch = Scratch::new("preview-expiry-after-scan");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let target = task("target");
    store.submit_preview_retry(&target, &[], None).unwrap();
    let worker = store.register_worker("worker").unwrap();
    store
        .claim(&target.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert!(store.expired(READY_PAGE).unwrap().is_empty());
    store
        .conn
        .execute("UPDATE attempt SET deadline = 1", [])
        .unwrap();
    assert!(store.local_preview_has_work().unwrap());
    assert_eq!(
        store.expired(READY_PAGE).unwrap().as_slice(),
        std::slice::from_ref(&target.id)
    );
    assert_eq!(store.recover_expired(&target.id).unwrap(), Recovery::Held);
    assert!(!store.local_preview_has_work().unwrap());
    assert_eq!(
        store
            .conn
            .query_row("SELECT state FROM attempt", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "held"
    );
}

#[test]
fn named_cancel_fences_an_acknowledged_dispatch_and_preserves_held_state() {
    let scratch = Scratch::new("preview-cancel-live-dispatch");
    let path = scratch.path().join("tasks.db");
    let mut worker_store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut control = SqliteTaskStore::open(&path).unwrap();
    let target = task("target");
    worker_store
        .submit_preview_retry(&target, &[], None)
        .unwrap();
    let worker = worker_store.register_worker("worker").unwrap();
    let (request, bundle) = success(
        worker_store
            .claim(&target.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .unwrap()
            .fence,
    );
    assert_eq!(
        control.cancel_local_preview_task("target").unwrap(),
        Cancellation::HeldForRecovery
    );
    assert!(matches!(
        worker_store.complete_bundle(&request, &bundle),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        worker_store.recover_expired(&target.id).unwrap(),
        Recovery::Held
    );
    assert!(!control.local_preview_has_work().unwrap());
    drop(control);
    let inspect = SqliteTaskStore::open_read_only(&path).unwrap();
    assert!(matches!(state(&inspect, "target"), TaskState::Held));
}

#[test]
fn named_cancel_keeps_scheduled_retry_evidence_after_eligibility() {
    let scratch = Scratch::new("preview-named-cancel-retry");
    let path = scratch.path().join("tasks.db");
    let mut worker_store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut control = SqliteTaskStore::open(&path).unwrap();
    let target = task("target");
    worker_store
        .submit_preview_retry(&target, &[], Some(RetryPolicy::fixed(50)))
        .unwrap();
    let worker = worker_store.register_worker("worker").unwrap();
    let fence = worker_store
        .claim(&target.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap()
        .fence;
    assert!(worker_store.record_preview_retry(&fence).unwrap());
    let evidence = |store: &SqliteTaskStore| -> (i64, i64, String) {
        store
            .conn
            .query_row(
                "SELECT f.failed_at_ms, f.eligible_at_ms, a.state FROM preview_retry_failure f
             JOIN attempt a USING (run, revision, task, epoch)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap()
    };
    let retained = evidence(&control);
    assert!(
        matches!(state(&control, "target"), TaskState::RetryWaiting { eligible_at_ms } if eligible_at_ms == retained.1)
    );
    assert_eq!(
        control.cancel_local_preview_task("target").unwrap(),
        Cancellation::HeldForRecovery
    );
    drop(control);
    let until = std::time::Instant::now() + Duration::from_secs(3);
    while now(&worker_store.conn).unwrap() < retained.1 {
        assert!(std::time::Instant::now() < until);
        thread::sleep(Duration::from_millis(5));
    }
    assert!(
        worker_store.record_preview_retry(&fence).unwrap(),
        "exact retry history still replays"
    );
    assert!(
        worker_store
            .claim(&target.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(
        worker_store
            .ready(None, READY_PAGE)
            .unwrap()
            .ready
            .is_empty()
    );
    assert!(
        worker_store
            .pending_outcomes(READY_PAGE)
            .unwrap()
            .is_empty()
    );
    let inspect = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(evidence(&inspect), retained);
    assert!(matches!(state(&inspect, "target"), TaskState::Held));
}

#[test]
fn named_cancel_refuses_non_preview_storage_and_protected_rows() {
    let scratch = Scratch::new("preview-cancel-refusal");
    let target = task("target");
    let mut general =
        SqliteTaskStore::initialize(&scratch.path().join("general.db"), "general").unwrap();
    general.submit(&target).unwrap();
    assert!(matches!(
        general.cancel_local_preview_task("target"),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert_eq!(
        general.ready(None, 1).unwrap().ready,
        std::slice::from_ref(&target.id)
    );

    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    store.submit_preview_retry(&target, &[], None).unwrap();
    let writes = WriteSet::new(
        StableKey::new(NAMESPACE).unwrap(),
        &[WriteScope::Asset {
            asset: StableKey::new("asset").unwrap(),
            partition: None,
        }],
    )
    .unwrap();
    let protected = task("protected");
    store.submit_gated_once(&protected, &writes).unwrap();
    let mut control = SqliteTaskStore::open(&path).unwrap();
    for name in ["protected", "target"] {
        assert!(matches!(
            control.cancel_local_preview_task(name),
            Err(CommandError::Format)
        ));
    }
    assert_eq!(
        store.ready_gated_once(None, READY_PAGE).unwrap().ready,
        [protected.id]
    );
    assert_eq!(store.ready(None, READY_PAGE).unwrap().ready, [target.id]);
}

#[test]
fn named_cancel_refuses_multiple_revisions_and_requires_active_authority() {
    let scratch = Scratch::new("preview-cancel-ambiguous");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut control = SqliteTaskStore::open(&path).unwrap();
    let target = task("target");
    let mut other_revision = target.clone();
    other_revision.id.revision = blob_digest(b"other revision");
    other_revision
        .definition
        .clone_from(&other_revision.id.revision);
    for invocation in [&target, &other_revision] {
        store.submit_preview_retry(invocation, &[], None).unwrap();
    }
    assert!(matches!(
        control.cancel_local_preview_task("target"),
        Err(CommandError::Format)
    ));
    assert_eq!(store.ready(None, READY_PAGE).unwrap().ready.len(), 2);
    store.deactivate().unwrap();
    assert!(matches!(
        control.cancel_local_preview_task("target"),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
}

/// One fresh store with an accepted root, a dispatched `target`, a
/// never-started dependent `child` and an independent never-started `other`.
fn run_cancel_fixture(
    scratch: &Scratch,
    name: &str,
) -> (
    std::path::PathBuf,
    SqliteTaskStore,
    SqliteTaskStore,
    String,
    Completion,
    ResultBundle,
) {
    let path = scratch.path().join(name);
    let mut worker_store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let control = SqliteTaskStore::open(&path).unwrap();
    let worker = worker_store.register_worker("worker").unwrap();
    let done = task("done");
    let target = task("target");
    let child = task("child");
    let other = task("other");
    worker_store.submit_preview_retry(&done, &[], None).unwrap();
    worker_store
        .submit_preview_retry(&target, std::slice::from_ref(&done.id.task), None)
        .unwrap();
    worker_store
        .submit_preview_retry(&child, std::slice::from_ref(&target.id.task), None)
        .unwrap();
    worker_store
        .submit_preview_retry(&other, std::slice::from_ref(&done.id.task), None)
        .unwrap();
    let (request, bundle) = success(
        worker_store
            .claim(&done.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .unwrap()
            .fence,
    );
    worker_store.complete_bundle(&request, &bundle).unwrap();
    let (request, bundle) = success(
        worker_store
            .claim(&target.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .unwrap()
            .fence,
    );
    (path, worker_store, control, worker, request, bundle)
}

fn resolutions(cancellation: &RunCancellation) -> Vec<(&str, Cancellation)> {
    cancellation
        .tasks
        .iter()
        .map(|(task, outcome)| (task.as_str(), *outcome))
        .collect()
}

/// The run-wide intent prevents every never-started task, keeps the per-task
/// winner for the dispatched one, and is never a completed cancellation
/// once any completion won or a dispatched result is unresolved.
#[allow(clippy::too_many_arguments)]
fn check_run_cancellation(
    path: &std::path::Path,
    worker_store: &mut SqliteTaskStore,
    control: &mut SqliteTaskStore,
    worker: &str,
    cancellation: &RunCancellation,
    completed: &Result<Receipt>,
    request: &Completion,
    bundle: &ResultBundle,
) -> Cancellation {
    use flow_model::native_task::RunCancellationOutcome;
    let target = cancellation.tasks["target"];
    assert_eq!(
        resolutions(cancellation),
        [
            ("child", Cancellation::CancelledBeforeDispatch),
            ("done", Cancellation::AlreadyAccepted),
            ("other", Cancellation::CancelledBeforeDispatch),
            ("target", target),
        ]
    );
    match (target, completed) {
        (Cancellation::AlreadyAccepted, Ok(receipt)) => {
            assert_eq!(
                cancellation.outcome(),
                RunCancellationOutcome::PartiallyCompleted
            );
            assert_eq!(
                control.lookup(&request.commit).unwrap(),
                Some(receipt.clone())
            );
            assert_eq!(
                worker_store.complete_bundle(request, bundle).unwrap(),
                *receipt
            );
            assert!(matches!(
                state(control, "target"),
                TaskState::Succeeded { .. }
            ));
        }
        (Cancellation::HeldForRecovery, Err(CommandError::Rejected(Rejection::Stale))) => {
            assert_eq!(cancellation.outcome(), RunCancellationOutcome::Unresolved);
            assert!(control.lookup(&request.commit).unwrap().is_none());
            assert!(matches!(
                worker_store.complete_bundle(request, bundle),
                Err(CommandError::Rejected(Rejection::Stale))
            ));
            assert!(matches!(state(control, "target"), TaskState::Held));
        }
        actual => panic!("invalid run cancellation arbitration: {actual:?}"),
    }
    assert_ne!(cancellation.outcome(), RunCancellationOutcome::Cancelled);
    assert!(matches!(state(control, "child"), TaskState::Cancelled));
    assert!(matches!(state(control, "other"), TaskState::Cancelled));
    // Nothing of the cancelled run can start or be re-armed afterwards.
    assert!(
        worker_store
            .ready(None, READY_PAGE)
            .unwrap()
            .ready
            .is_empty()
    );
    for name in ["child", "other", "target", "done"] {
        assert!(
            worker_store
                .claim(&task(name).id, worker, MAX_LEASE_MS)
                .unwrap()
                .is_none()
        );
    }
    let raw = Connection::open(path).unwrap();
    for (name, next) in [
        ("child", "ready"),
        ("target", "ready"),
        ("other", "claimed"),
    ] {
        assert!(
            raw.execute(
                "UPDATE invocation SET state = ?2 WHERE task = ?1",
                params![name, next],
            )
            .is_err()
        );
    }
    assert!(
        raw.execute("DELETE FROM preview_run_cancellation", [])
            .is_err()
    );
    // Idempotent: the same intent, the same per-task winners, no change.
    let snapshot = control.local_preview_snapshot().unwrap();
    assert_eq!(control.cancel_local_preview_run().unwrap(), *cancellation);
    assert_eq!(control.cancel_local_preview_task("target").unwrap(), target);
    assert!(control.local_preview_snapshot().unwrap() == snapshot);
    let inspect = SqliteTaskStore::open_read_only(path).unwrap();
    assert_eq!(
        inspect.local_preview_run_cancellation().unwrap().as_ref(),
        Some(cancellation)
    );
    target
}

#[test]
fn run_cancellation_records_intent_and_keeps_each_task_winner() {
    let scratch = Scratch::new("preview-run-cancel");
    // Deterministic: cancellation first, then the late completion.
    let (path, mut worker_store, mut control, worker, request, bundle) =
        run_cancel_fixture(&scratch, "cancel-first.db");
    assert_eq!(control.local_preview_run_cancellation().unwrap(), None);
    let cancellation = control.cancel_local_preview_run().unwrap();
    let completed = worker_store.complete_bundle(&request, &bundle);
    assert_eq!(
        check_run_cancellation(
            &path,
            &mut worker_store,
            &mut control,
            &worker,
            &cancellation,
            &completed,
            &request,
            &bundle,
        ),
        Cancellation::HeldForRecovery
    );
    // Deterministic: completion first, then the intent.
    let (path, mut worker_store, mut control, worker, request, bundle) =
        run_cancel_fixture(&scratch, "complete-first.db");
    let completed = worker_store.complete_bundle(&request, &bundle);
    let cancellation = control.cancel_local_preview_run().unwrap();
    assert_eq!(
        check_run_cancellation(
            &path,
            &mut worker_store,
            &mut control,
            &worker,
            &cancellation,
            &completed,
            &request,
            &bundle,
        ),
        Cancellation::AlreadyAccepted
    );
    // Concurrent connections: each iteration has exactly one defined winner.
    for index in 0..12 {
        let (path, mut worker_store, mut control, worker, request, bundle) =
            run_cancel_fixture(&scratch, &format!("race-{index}.db"));
        let gate = Barrier::new(2);
        let (cancellation, completed) = thread::scope(|scope| {
            let cancel = scope.spawn(|| {
                gate.wait();
                control.cancel_local_preview_run().unwrap()
            });
            gate.wait();
            let completed = worker_store.complete_bundle(&request, &bundle);
            (cancel.join().unwrap(), completed)
        });
        check_run_cancellation(
            &path,
            &mut worker_store,
            &mut control,
            &worker,
            &cancellation,
            &completed,
            &request,
            &bundle,
        );
    }
}

#[test]
fn run_cancellation_before_any_dispatch_is_a_completed_cancellation() {
    use flow_model::native_task::RunCancellationOutcome;
    let scratch = Scratch::new("preview-run-cancel-unstarted");
    let path = scratch.path().join("tasks.db");
    let mut worker_store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut control = SqliteTaskStore::open(&path).unwrap();
    let root = task("root");
    let child = task("child");
    worker_store.submit_preview_retry(&root, &[], None).unwrap();
    worker_store
        .submit_preview_retry(&child, std::slice::from_ref(&root.id.task), None)
        .unwrap();
    let cancellation = control.cancel_local_preview_run().unwrap();
    assert_eq!(cancellation.outcome(), RunCancellationOutcome::Cancelled);
    assert_eq!(
        resolutions(&cancellation),
        [
            ("child", Cancellation::CancelledBeforeDispatch),
            ("root", Cancellation::CancelledBeforeDispatch),
        ]
    );
    let worker = worker_store.register_worker("worker").unwrap();
    assert!(
        worker_store
            .ready(None, READY_PAGE)
            .unwrap()
            .ready
            .is_empty()
    );
    assert!(
        worker_store
            .claim(&root.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert_eq!(control.cancel_local_preview_run().unwrap(), cancellation);
    assert_eq!(
        SqliteTaskStore::open_read_only(&path)
            .unwrap()
            .local_preview_run_cancellation()
            .unwrap(),
        Some(cancellation)
    );
}
