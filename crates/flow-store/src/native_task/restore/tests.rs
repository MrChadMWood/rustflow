use super::*;
use crate::test_scratch::Scratch;
use flow_model::identity::blob_digest;

fn task(name: &str, policy: LossPolicy) -> Invocation {
    Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: name.into(),
        },
        definition: blob_digest(name.as_bytes()),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"output"),
        loss_policy: policy,
    }
}

#[test]
fn inactive_copy_and_activation_preserve_metadata_and_fence_old_workers() {
    let scratch = Scratch::new("native-restore");
    let (source, target) = (scratch.path().join("source"), scratch.path().join("target"));
    let mut writer = SqliteTaskStore::initialize(&source, "namespace").unwrap();
    let initial = writer.deployment().clone();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&source, &target),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(!target.exists());
    let accepted = task("accepted", LossPolicy::Hold);
    let running = task("running", LossPolicy::RetrySafe);
    let queued = task("queued", LossPolicy::Hold);
    let held = task("held", LossPolicy::Hold);
    let retry = task("retry", LossPolicy::RetrySafe);
    for work in [&accepted, &running, &queued, &held, &retry] {
        writer.submit(work).unwrap();
    }
    let old = writer.register_worker("worker").unwrap();
    let prior = writer.claim(&retry.id, &old, 60_000).unwrap().unwrap();
    writer
        .conn
        .execute(
            "UPDATE attempt SET deadline = 0 WHERE id = ?1",
            [&prior.fence.attempt],
        )
        .unwrap();
    assert_eq!(writer.recover_expired(&retry.id).unwrap(), Recovery::Ready);
    let admit = writer.claim(&accepted.id, &old, 60_000).unwrap().unwrap();
    let result = Completion {
        fence: admit.fence,
        commit: "accepted".into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"false"),
    };
    let receipt = writer.complete(&result).unwrap();
    let admit = writer.claim(&running.id, &old, 60_000).unwrap().unwrap();
    let late = Completion {
        fence: admit.fence,
        commit: "late".into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"false"),
    };
    writer.claim(&held.id, &old, 60_000).unwrap().unwrap();
    assert_eq!(
        writer.cancel(&held.id).unwrap(),
        flow_model::native_task::Cancellation::HeldForRecovery
    );
    writer.deactivate().unwrap();
    assert!(matches!(
        writer.complete(&late),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));

    let mut restored = SqliteTaskStore::restore_inactive(&source, &target).unwrap();
    assert!(SqliteTaskStore::restore_inactive(&source, &target).is_err());
    assert_eq!(restored.lookup("accepted").unwrap(), Some(receipt.clone()));
    assert!(matches!(
        restored.register_worker("worker"),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let mut stale_handle = SqliteTaskStore::open(&target).unwrap();
    let fresh = restored.activate_restored().unwrap();
    assert_ne!(fresh.incarnation, initial.incarnation);
    assert!(matches!(
        stale_handle.activate_restored(),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        stale_handle.register_worker("worker"),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let mut live = SqliteTaskStore::open(&target).unwrap();
    assert_eq!(live.deployment(), &fresh);
    assert_eq!(live.complete(&result).unwrap(), receipt);
    assert_eq!(live.pending_outcomes(1).unwrap(), ["accepted"]);
    assert!(matches!(
        live.complete(&late),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(live.recover_expired(&running.id).unwrap(), Recovery::Held);
    assert_eq!(live.recover_expired(&held.id).unwrap(), Recovery::Held);
    assert_eq!(live.recover_expired(&retry.id).unwrap(), Recovery::Held);
    let retained: String = live
        .conn
        .query_row(
            "SELECT state FROM attempt WHERE id = ?1",
            [&prior.fence.attempt],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(retained, "expired");
    assert_eq!(
        read_invocation(&live.conn, &running.id)
            .unwrap()
            .unwrap()
            .epoch,
        late.fence.epoch
    );
    assert!(matches!(
        live.claim(&queued.id, &old, 60_000),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let new_worker = live.register_worker("worker").unwrap();
    assert!(
        live.claim(&running.id, &new_worker, 60_000)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        live.claim(&queued.id, &new_worker, 60_000)
            .unwrap()
            .unwrap()
            .fence
            .epoch,
        1
    );
}

#[test]
fn inconsistent_history_is_not_published() {
    let scratch = Scratch::new("native-restore-invalid");
    let (source, target) = (scratch.path().join("source"), scratch.path().join("target"));
    let mut writer = SqliteTaskStore::initialize(&source, "namespace").unwrap();
    writer.submit(&task("broken", LossPolicy::Hold)).unwrap();
    writer
        .conn
        .execute("UPDATE invocation SET epoch = 2", [])
        .unwrap();
    writer.deactivate().unwrap();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&source, &target),
        Err(CommandError::Format)
    ));
    assert!(!target.exists());
}

#[test]
fn missing_acceptance_references_are_not_published() {
    let scratch = Scratch::new("native-restore-references");
    let (source, target) = (scratch.path().join("source"), scratch.path().join("target"));
    let mut writer = SqliteTaskStore::initialize(&source, "namespace").unwrap();
    let work = task("accepted", LossPolicy::Hold);
    writer.submit(&work).unwrap();
    let worker = writer.register_worker("worker").unwrap();
    let permit = writer.claim(&work.id, &worker, 60_000).unwrap().unwrap();
    writer
        .complete(&Completion {
            fence: permit.fence,
            commit: "accepted".into(),
            status: OutcomeStatus::Succeeded,
            outcome: blob_digest(b"result"),
        })
        .unwrap();
    writer.deactivate().unwrap();
    writer
        .conn
        .execute_batch("PRAGMA foreign_keys = OFF; DELETE FROM attempt;")
        .unwrap();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&source, &target),
        Err(CommandError::Format)
    ));
    assert!(!target.exists());
}
