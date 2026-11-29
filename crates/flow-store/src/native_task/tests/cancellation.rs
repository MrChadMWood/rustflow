use super::*;
use flow_model::native_task::Cancellation;
use std::sync::Barrier;

#[test]
fn cancellation_and_completion_arbitrate_across_connections() {
    let scratch = Scratch::new("cancel-race");
    let path = scratch.path().join("tasks.db");
    let mut owner = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let task = submit(&mut owner, "racing", LossPolicy::Hold);
    let other = submit(&mut owner, "unrelated", LossPolicy::Hold);
    let worker = owner.register_worker("worker").unwrap();
    let request = completion(
        owner.claim(&task.id, &worker, 60_000).unwrap().unwrap(),
        "racing-commit",
    );
    let gate = Barrier::new(2);
    let (cancelled, completed) = std::thread::scope(|scope| {
        let cancel = scope.spawn(|| {
            let mut control = SqliteTaskStore::open(&path).unwrap();
            gate.wait();
            control.cancel(&task.id).unwrap()
        });
        gate.wait();
        let result = owner.complete(&request);
        (cancel.join().unwrap(), result)
    });
    let mut reopened = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(reopened.cancel(&task.id).unwrap(), cancelled);
    match (cancelled, completed) {
        (Cancellation::AlreadyAccepted, Ok(receipt)) => {
            assert_eq!(
                reopened.lookup(&request.commit).unwrap(),
                Some(receipt.clone())
            );
            assert_eq!(reopened.complete(&request).unwrap(), receipt);
            assert_eq!(
                reopened.pending_outcomes(1).unwrap(),
                std::slice::from_ref(&request.commit)
            );
        }
        (Cancellation::HeldForRecovery, Err(CommandError::Rejected(Rejection::Stale))) => {
            assert!(reopened.lookup(&request.commit).unwrap().is_none());
            assert!(reopened.pending_outcomes(1).unwrap().is_empty());
            assert_eq!(reopened.recover_expired(&task.id).unwrap(), Recovery::Held);
            assert!(matches!(
                reopened.renew(&request.fence, 60_000),
                Err(CommandError::Rejected(Rejection::Stale))
            ));
        }
        actual => panic!("invalid arbitration: {actual:?}"),
    }
    assert!(reopened.claim(&task.id, &worker, 60_000).unwrap().is_none());
    assert!(
        reopened
            .claim(&other.id, &worker, 60_000)
            .unwrap()
            .is_some()
    );
}

#[test]
fn cancellation_never_relabels_prior_dispatch_as_never_started() {
    let scratch = Scratch::new("cancel-states");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let queued = submit(&mut store, "queued", LossPolicy::Hold);
    let active = submit(&mut store, "active", LossPolicy::RetrySafe);
    let retry = submit(&mut store, "retry", LossPolicy::RetrySafe);
    let accepted = submit(&mut store, "accepted", LossPolicy::Hold);
    let mut dependent = queued.clone();
    dependent.id.task = "dependent".into();
    store
        .submit_after(&dependent, None, std::slice::from_ref(&queued.id.task))
        .unwrap();
    let mut missing = queued.id.clone();
    missing.task = "missing".into();
    assert_eq!(store.cancel(&missing).unwrap(), Cancellation::NotFound);
    assert_eq!(
        store.cancel(&queued.id).unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    store.submit(&queued).unwrap();
    let worker = store.register_worker("worker").unwrap();
    assert!(store.claim(&queued.id, &worker, 60_000).unwrap().is_none());
    let retry_attempt = store.claim(&retry.id, &worker, 60_000).unwrap().unwrap();
    store
        .conn
        .execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&retry_attempt.fence.attempt],
        )
        .unwrap();
    assert_eq!(store.recover_expired(&retry.id).unwrap(), Recovery::Ready);
    assert_eq!(
        store.cancel(&retry.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    assert_eq!(store.recover_expired(&retry.id).unwrap(), Recovery::Held);

    let active_attempt = store.claim(&active.id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(
        store.cancel(&active.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    assert!(matches!(
        store.complete(&completion(active_attempt, "too-late")),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let mut request = completion(
        store.claim(&accepted.id, &worker, 60_000).unwrap().unwrap(),
        "accepted-failure",
    );
    request.status = OutcomeStatus::Failed;
    let receipt = store.complete(&request).unwrap();
    assert_eq!(
        store.cancel(&accepted.id).unwrap(),
        Cancellation::AlreadyAccepted
    );
    assert_eq!(store.complete(&request).unwrap(), receipt);
    drop(store);
    let mut reopened = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(
        reopened.cancel(&queued.id).unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    assert_eq!(
        reopened.cancel(&active.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let pending = reopened.ready(None, 10).unwrap();
    assert_eq!(pending.scanned, 1);
    assert!(pending.ready.is_empty());
    assert!(
        reopened
            .claim(&dependent.id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    assert_eq!(reopened.pending_outcomes(10).unwrap(), [request.commit]);
}
