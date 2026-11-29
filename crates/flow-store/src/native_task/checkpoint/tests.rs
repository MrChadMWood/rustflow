use super::*;
use crate::test_scratch::Scratch;
use flow_model::identity::blob_digest;
use std::sync::Barrier;

fn evidence() -> EmptyCapture {
    EmptyCapture {
        source: "orders".into(),
        expected_revision: 0,
        next_cursor: blob_digest(b"next"),
        window: blob_digest(b"window"),
        schema: blob_digest(b"schema"),
    }
}

fn prepare(store: &mut SqliteTaskStore, key: &str, capture: &EmptyCapture) -> Completion {
    let id = InvocationId {
        run: "run".into(),
        revision: "v1".into(),
        task: key.into(),
    };
    store
        .submit(&Invocation {
            id: id.clone(),
            definition: blob_digest(b"extract"),
            inputs: blob_digest(b"input"),
            output_contract: EmptyCapture::contract_for(&capture.source, capture.expected_revision)
                .unwrap(),
            loss_policy: LossPolicy::Hold,
        })
        .unwrap();
    let worker = store.register_worker(key).unwrap();
    let admitted = store.claim(&id, &worker, 60_000).unwrap().unwrap();
    Completion {
        fence: admitted.fence,
        commit: key.into(),
        status: OutcomeStatus::Succeeded,
        outcome: capture.outcome_digest().unwrap(),
    }
}

#[test]
fn checkpoint_and_receipt_share_one_winner_and_exact_replay() {
    let scratch = Scratch::new("capture-race");
    let path = scratch.path().join("coord");
    let mut store = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let capture = evidence();
    let a = prepare(&mut store, "a", &capture);
    let b = prepare(&mut store, "b", &capture);
    let gate = Barrier::new(2);
    let (ra, rb) = std::thread::scope(|scope| {
        let racer = scope.spawn(|| {
            let mut peer = SqliteTaskStore::open(&path).unwrap();
            gate.wait();
            peer.complete_empty_capture(&b, &capture)
        });
        gate.wait();
        (
            store.complete_empty_capture(&a, &capture),
            racer.join().unwrap(),
        )
    });
    let (winner, receipt, loser) = match (ra, rb) {
        (Ok(r), Err(CommandError::Rejected(Rejection::Stale))) => (a, r, b),
        (Err(CommandError::Rejected(Rejection::Stale)), Ok(r)) => (b, r, a),
        results => panic!("expected one winner: {results:?}"),
    };
    let mut fresh = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(
        fresh.checkpoint("orders").unwrap(),
        Checkpoint {
            revision: 1,
            cursor: Some(capture.next_cursor.clone())
        }
    );
    assert_eq!(
        fresh.complete_empty_capture(&winner, &capture).unwrap(),
        receipt
    );
    assert!(matches!(
        fresh.complete(&winner),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(fresh.lookup(&loser.commit).unwrap().is_none());
    assert_eq!(
        fresh.pending_outcomes(10).unwrap(),
        [winner.commit.as_str()]
    );
    let next = EmptyCapture {
        expected_revision: 1,
        next_cursor: blob_digest(b"next at two"),
        ..capture.clone()
    };
    let request = prepare(&mut fresh, "next", &next);
    fresh.complete_empty_capture(&request, &next).unwrap();
    assert_eq!(
        fresh.complete_empty_capture(&winner, &capture).unwrap(),
        receipt
    );
    assert_eq!(fresh.checkpoint("orders").unwrap().revision, 2);
}

#[test]
fn restore_retains_capture_and_rejects_missing_or_altered_evidence() {
    let scratch = Scratch::new("capture-restore");
    let source = scratch.path().join("source");
    let mut store = SqliteTaskStore::initialize(&source, "deployment").unwrap();
    let capture = evidence();
    let request = prepare(&mut store, "capture", &capture);
    let receipt = store.complete_empty_capture(&request, &capture).unwrap();
    store.deactivate().unwrap();

    let target = scratch.path().join("target");
    let mut restored = SqliteTaskStore::restore_inactive(&source, &target).unwrap();
    assert_eq!(restored.checkpoint("orders").unwrap().revision, 1);
    restored.activate_restored().unwrap();
    let mut live = SqliteTaskStore::open(&target).unwrap();
    assert_eq!(
        live.complete_empty_capture(&request, &capture).unwrap(),
        receipt
    );

    let invalid = scratch.path().join("invalid");
    store
        .conn
        .execute(
            "UPDATE source_capture SET window = ?1",
            [blob_digest(b"different window")],
        )
        .unwrap();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&source, &invalid),
        Err(CommandError::Format)
    ));
    store
        .conn
        .execute("DELETE FROM source_capture", [])
        .unwrap();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&source, &invalid),
        Err(CommandError::Format)
    ));
    assert!(!invalid.exists());
}

#[test]
fn rejected_capture_does_not_advance_or_enqueue() {
    let scratch = Scratch::new("capture-rollback");
    let mut store =
        SqliteTaskStore::initialize(&scratch.path().join("coord"), "deployment").unwrap();
    let capture = evidence();
    let request = prepare(&mut store, "capture", &capture);
    let mut stale = request.clone();
    stale.fence.epoch += 1;
    assert!(matches!(
        store.complete_empty_capture(&stale, &capture),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let mut wrong = capture.clone();
    wrong.source = "other".into();
    let mut forged = request.clone();
    forged.outcome = wrong.outcome_digest().unwrap();
    assert!(matches!(
        store.complete_empty_capture(&forged, &wrong),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    store.conn.execute_batch("CREATE TEMP TRIGGER capture_fail AFTER INSERT ON source_capture BEGIN SELECT RAISE(ABORT, 'fixture rollback'); END;").unwrap();
    assert!(store.complete_empty_capture(&request, &capture).is_err());
    assert_eq!(store.checkpoint("orders").unwrap(), Checkpoint::default());
    assert!(store.lookup(&request.commit).unwrap().is_none());
    assert!(store.pending_outcomes(10).unwrap().is_empty());
    store
        .conn
        .execute_batch("DROP TRIGGER capture_fail")
        .unwrap();
    assert!(store.complete_empty_capture(&request, &capture).is_ok());
    assert_eq!(store.checkpoint("orders").unwrap().revision, 1);
}

#[test]
fn ordinary_receipt_cannot_be_replayed_as_capture_evidence() {
    let scratch = Scratch::new("capture-ordinary-replay");
    let mut store =
        SqliteTaskStore::initialize(&scratch.path().join("coord"), "deployment").unwrap();
    let capture = evidence();
    let request = prepare(&mut store, "ordinary", &capture);
    let receipt = store.complete(&request).unwrap();
    assert!(matches!(
        store.complete_empty_capture(&request, &capture),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(store.checkpoint("orders").unwrap(), Checkpoint::default());
    assert_eq!(store.complete(&request).unwrap(), receipt);
    assert_eq!(store.pending_outcomes(10).unwrap(), [request.commit]);
}
