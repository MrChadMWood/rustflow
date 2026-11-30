use super::*;
use crate::test_scratch::Scratch;
use flow_model::{
    identity::blob_digest,
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{ProposedOutcome, ReturnValue},
};
use std::{sync::Barrier, thread};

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
        worker_store.ready(None, MAX_TASKS).unwrap().ready,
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
    assert!(worker_store.pending_outcomes(MAX_TASKS).unwrap().is_empty());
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
            assert!(control.pending_outcomes(MAX_TASKS).unwrap().is_empty());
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
        .submit_preview_retry(&target, &[], Some(RetryPolicy { delay_ms: 50 }))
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
            .ready(None, MAX_TASKS)
            .unwrap()
            .ready
            .is_empty()
    );
    assert!(worker_store.pending_outcomes(MAX_TASKS).unwrap().is_empty());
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
        store.ready_gated_once(None, MAX_TASKS).unwrap().ready,
        [protected.id]
    );
    assert_eq!(store.ready(None, MAX_TASKS).unwrap().ready, [target.id]);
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
    assert_eq!(store.ready(None, MAX_TASKS).unwrap().ready.len(), 2);
    store.deactivate().unwrap();
    assert!(matches!(
        control.cancel_local_preview_task("target"),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
}
