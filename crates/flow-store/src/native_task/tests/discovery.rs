use super::*;
use flow_model::native_task::Cancellation;

#[test]
fn ready_sweep_claims_past_a_held_frontier_and_revisits_without_hint() {
    const PAGE: u32 = 2;
    let scratch = Scratch::new("ready-sweep-held-frontier");
    let path = scratch.path().join("tasks.db");
    let mut writer = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let producer = writer.register_worker("producer").unwrap();
    let held = submit(&mut writer, "held-parent", LossPolicy::Hold);
    let parent = submit(&mut writer, "live-parent", LossPolicy::Hold);
    let held_result = completion(
        writer
            .claim(&held.id, &producer, MAX_LEASE_MS)
            .unwrap()
            .unwrap(),
        "held-late",
    );
    assert_eq!(
        writer.cancel(&held.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let parent_result = completion(
        writer
            .claim(&parent.id, &producer, MAX_LEASE_MS)
            .unwrap()
            .unwrap(),
        "parent-success",
    );

    let dependent = |store: &mut SqliteTaskStore, task: &str, parent: &Invocation| {
        let mut child = parent.clone();
        child.id.task = task.into();
        child.definition = blob_digest(task.as_bytes());
        store
            .submit_after(&child, None, std::slice::from_ref(&parent.id.task))
            .unwrap();
        child.id
    };
    let revisit = dependent(&mut writer, "a-revisit", &parent);
    let first_boundary = dependent(&mut writer, "b-blocked", &held);
    dependent(&mut writer, "c-blocked", &held);
    let second_boundary = dependent(&mut writer, "d-blocked", &held);
    let first = submit(&mut writer, "e-independent", LossPolicy::Hold);
    let mixed_boundary = dependent(&mut writer, "f-blocked", &held);
    let tail = submit(&mut writer, "g-independent", LossPolicy::Hold);

    let mut scanner = SqliteTaskStore::open(&path).unwrap();
    let consumer = scanner.register_worker("consumer").unwrap();
    for limit in [0, MAX_DISCOVERY_PAGE + 1] {
        assert!(matches!(
            scanner.ready(None, limit),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    let mut after = None;
    for boundary in [first_boundary.clone(), second_boundary] {
        let page = scanner.ready(after.as_ref(), PAGE).unwrap();
        assert_eq!(page.scanned, PAGE);
        assert!(page.ready.is_empty());
        assert_eq!(page.next.as_ref(), Some(&boundary));
        after = page.next;
    }
    assert!(
        scanner
            .claim(&revisit, &consumer, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let mixed = scanner.ready(after.as_ref(), PAGE).unwrap();
    assert_eq!(mixed.scanned, PAGE);
    assert_eq!(mixed.next.as_ref(), Some(&mixed_boundary));
    assert_eq!(mixed.ready, [first.id]);

    let accept =
        |store: &mut SqliteTaskStore, id: &InvocationId, evidence: &[PredecessorEvidence]| {
            let admission = store.claim(id, &consumer, MAX_LEASE_MS).unwrap().unwrap();
            assert_eq!(&admission.fence.invocation, id);
            assert_eq!(admission.fence.epoch, 1);
            assert_eq!(admission.predecessors, evidence);
            let request = completion(admission, &format!("success-{}", id.task));
            let receipt = store.complete(&request).unwrap();
            assert_eq!(receipt.completion, request);
            assert!(store.claim(id, &consumer, MAX_LEASE_MS).unwrap().is_none());
            receipt
        };
    let first_receipt = accept(&mut scanner, &mixed.ready[0], &[]);

    // The producer commits behind the cursor. The scanner does not consume any
    // wake hint: finish the current sweep, then start a fresh pass from None.
    writer.complete(&parent_result).unwrap();
    let last = scanner.ready(mixed.next.as_ref(), PAGE).unwrap();
    assert_eq!(last.scanned, 1);
    assert_eq!(last.next, None);
    assert_eq!(last.ready, [tail.id]);
    let tail_receipt = accept(&mut scanner, &last.ready[0], &[]);

    drop(scanner);
    let mut reopened = SqliteTaskStore::open(&path).unwrap();
    let fresh = reopened.ready(None, PAGE).unwrap();
    assert_eq!(fresh.scanned, PAGE);
    assert_eq!(fresh.next.as_ref(), Some(&first_boundary));
    assert_eq!(fresh.ready, [revisit]);
    let revisited_receipt = accept(
        &mut reopened,
        &fresh.ready[0],
        &[PredecessorEvidence {
            task: parent.id.task,
            commit: parent_result.commit,
            outcome: parent_result.outcome,
        }],
    );
    for receipt in [first_receipt, tail_receipt, revisited_receipt] {
        assert_eq!(
            writer.lookup(&receipt.completion.commit).unwrap(),
            Some(receipt)
        );
    }

    assert!(
        reopened
            .claim(&first_boundary, &consumer, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(
        reopened
            .claim(&held.id, &consumer, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert_eq!(reopened.recover_expired(&held.id).unwrap(), Recovery::Held);
    assert!(matches!(
        reopened.complete(&held_result),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(writer.lookup(&held_result.commit).unwrap(), None);
    // Only the two parents and the three accepted discoveries were admitted.
    let attempts: i64 = reopened
        .conn
        .query_row("SELECT count(*) FROM attempt", [], |row| row.get(0))
        .unwrap();
    assert_eq!(attempts, 5);
}
