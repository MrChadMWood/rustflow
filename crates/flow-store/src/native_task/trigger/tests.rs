use super::*;
use crate::test_scratch::Scratch;
use std::{sync::Barrier, thread};

fn request(key: &str, payload: &[u8]) -> TriggerRequest {
    TriggerRequest {
        key: key.into(),
        payload: payload.into(),
    }
}

fn evaluation(
    id: &str,
    expected_revision: i64,
    requests: Vec<TriggerRequest>,
) -> TriggerEvaluation {
    TriggerEvaluation {
        trigger: "sensor-a".into(),
        id: id.into(),
        expected_revision,
        next_cursor: id.as_bytes().into(),
        requests,
    }
}

#[test]
fn competing_connections_advance_one_revision_once() {
    let scratch = Scratch::new("trigger-compete");
    let path = scratch.path().join("tasks.db");
    let observer = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let left = SqliteTaskStore::open(&path).unwrap();
    let right = SqliteTaskStore::open(&path).unwrap();
    let left_revision = left.trigger_cursor("sensor-a").unwrap().revision;
    let right_revision = right.trigger_cursor("sensor-a").unwrap().revision;
    assert_eq!((left_revision, right_revision), (0, 0));
    let proposals = [
        evaluation("left", left_revision, vec![request("left-work", b"a")]),
        evaluation("right", right_revision, vec![request("right-work", b"b")]),
    ];

    let barrier = Barrier::new(2);
    let results = thread::scope(|scope| {
        let start = |mut store: SqliteTaskStore, index| {
            scope.spawn({
                let barrier = &barrier;
                let proposals = &proposals;
                move || {
                    barrier.wait();
                    store.accept_trigger_evaluation(&proposals[index])
                }
            })
        };
        let a = start(left, 0);
        let b = start(right, 1);
        [a.join().unwrap(), b.join().unwrap()]
    });

    let (winner, loser, accepted) = match results {
        [Ok(accepted), Err(CommandError::Rejected(Rejection::Stale))] => (0, 1, accepted),
        [Err(CommandError::Rejected(Rejection::Stale)), Ok(accepted)] => (1, 0, accepted),
        unexpected => panic!("expected one acceptance and one stale revision: {unexpected:?}"),
    };
    assert_eq!(accepted.revision, 1);
    assert_eq!(accepted.value, proposals[winner].next_cursor);
    assert_eq!(observer.trigger_cursor("sensor-a").unwrap(), accepted);
    assert_eq!(
        observer
            .lookup_trigger_evaluation("sensor-a", &proposals[winner].id)
            .unwrap()
            .as_ref(),
        Some(&proposals[winner])
    );
    assert_eq!(
        observer
            .lookup_trigger_evaluation("sensor-a", &proposals[loser].id)
            .unwrap(),
        None
    );
    let discovered = observer.discover_trigger_requests(0, 10).unwrap();
    assert_eq!(discovered.len(), 1);
    assert_eq!(discovered[0].request, proposals[winner].requests[0]);
}

#[test]
fn failure_after_writes_rolls_back_and_commit_survives_reopen() {
    let scratch = Scratch::new("trigger-rollback");
    let path = scratch.path().join("tasks.db");
    let mut writer = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let first = evaluation("initial", 0, vec![request("previous", b"prior")]);
    let prior = writer.accept_trigger_evaluation(&first).unwrap();
    let proposed = evaluation(
        "poll",
        1,
        vec![request("b", b"first"), request("a", b"second")],
    );
    // The evaluation/cursor, both intents and the first link have been inserted
    // when the final link fails. Statement-level ABORT requires transaction rollback.
    writer
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER fail_last_link BEFORE INSERT ON trigger_evaluation_request
         WHEN new.ordinal = 1 BEGIN SELECT RAISE(ABORT, 'injected failure'); END;",
        )
        .unwrap();
    assert!(matches!(
        writer.accept_trigger_evaluation(&proposed),
        Err(CommandError::Sqlite(_))
    ));
    drop(writer);

    let mut retry = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(retry.trigger_cursor("sensor-a").unwrap(), prior);
    assert_eq!(
        retry.lookup_trigger_evaluation("sensor-a", "poll").unwrap(),
        None
    );
    let initial_page = retry.discover_trigger_requests(0, 10).unwrap();
    assert_eq!(initial_page.len(), 1);
    assert_eq!(initial_page[0].request, first.requests[0]);
    // Simulated lost acknowledgement: reopen without keeping the response or
    // running a dispatcher. Both committed intents must remain discoverable.
    let _ = retry.accept_trigger_evaluation(&proposed).unwrap();
    drop(retry);

    let mut reopened = SqliteTaskStore::open(&path).unwrap();
    let accepted = reopened.trigger_cursor("sensor-a").unwrap();
    assert_eq!(accepted.revision, 2);
    assert_eq!(accepted.value, proposed.next_cursor);
    assert_eq!(
        reopened
            .lookup_trigger_evaluation("sensor-a", "poll")
            .unwrap()
            .as_ref(),
        Some(&proposed)
    );
    let page1 = reopened
        .discover_trigger_requests(initial_page[0].position, 1)
        .unwrap();
    assert_eq!(page1.len(), 1);
    assert_eq!(page1[0].trigger, proposed.trigger);
    assert_eq!(page1[0].request, proposed.requests[0]);
    let page2 = reopened
        .discover_trigger_requests(page1[0].position, 1)
        .unwrap();
    assert_eq!(page2.len(), 1);
    assert_eq!(page2[0].request, proposed.requests[1]);
    assert!(
        reopened
            .discover_trigger_requests(page2[0].position, 1)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        reopened.accept_trigger_evaluation(&proposed).unwrap(),
        accepted
    );
    assert_eq!(reopened.discover_trigger_requests(0, 10).unwrap().len(), 3);
}

#[test]
fn exact_evaluation_replay_and_namespaced_request_conflict() {
    let scratch = Scratch::new("trigger-replay");
    let mut store =
        SqliteTaskStore::initialize(&scratch.path().join("tasks.db"), "deployment").unwrap();
    let first = evaluation(
        "first",
        0,
        vec![request("shared", b"first"), request("other", b"second")],
    );
    let receipt = store.accept_trigger_evaluation(&first).unwrap();
    let old_page = store.discover_trigger_requests(0, 10).unwrap();

    let next = evaluation("next", 1, vec![first.requests[0].clone()]);
    let latest = store.accept_trigger_evaluation(&next).unwrap();
    assert_eq!(latest.revision, 2);
    assert_eq!(store.accept_trigger_evaluation(&first).unwrap(), receipt);
    assert_eq!(store.trigger_cursor("sensor-a").unwrap(), latest);
    assert_eq!(store.discover_trigger_requests(0, 10).unwrap(), old_page);
    assert_eq!(
        store.lookup_trigger_evaluation("sensor-a", "next").unwrap(),
        Some(next)
    );

    let mut changed = first.clone();
    changed.next_cursor.push(0);
    assert!(matches!(
        store.accept_trigger_evaluation(&changed),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    changed = first;
    changed.requests.reverse();
    assert!(matches!(
        store.accept_trigger_evaluation(&changed),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    let conflict = evaluation(
        "conflict",
        2,
        vec![
            request("new", b"must roll back"),
            request("shared", b"different"),
        ],
    );
    assert!(matches!(
        store.accept_trigger_evaluation(&conflict),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        store
            .lookup_trigger_evaluation("sensor-a", "conflict")
            .unwrap(),
        None
    );
    assert_eq!(store.trigger_cursor("sensor-a").unwrap(), latest);
    assert_eq!(store.discover_trigger_requests(0, 10).unwrap(), old_page);

    let mut independent = evaluation("next", 0, vec![request("shared", b"different")]);
    independent.trigger = "sensor-b".into();
    store.accept_trigger_evaluation(&independent).unwrap();
    let later = store
        .discover_trigger_requests(old_page[1].position, 1)
        .unwrap();
    assert_eq!(later.len(), 1);
    assert_eq!(later[0].trigger, "sensor-b");
    assert_eq!(later[0].request, independent.requests[0]);

    let mut empty = evaluation("empty", 2, vec![]);
    empty.next_cursor.clear();
    let empty_cursor = store.accept_trigger_evaluation(&empty).unwrap();
    assert_eq!(empty_cursor.revision, 3);
    assert!(empty_cursor.value.is_empty());
    assert_eq!(store.discover_trigger_requests(0, 10).unwrap().len(), 3);
}

#[test]
fn bounded_batch_and_discovery_and_inactive_guard() {
    let scratch = Scratch::new("trigger-bounds");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    let mut full = evaluation(
        "full",
        0,
        (0..MAX_TRIGGER_REQUESTS)
            .map(|i| request(&format!("item-{i}"), &vec![0; MAX_TRIGGER_REQUEST_BYTES]))
            .collect(),
    );
    full.next_cursor = vec![0; MAX_TRIGGER_CURSOR_BYTES];

    for invalid in [
        TriggerEvaluation {
            expected_revision: -1,
            ..full.clone()
        },
        TriggerEvaluation {
            expected_revision: i64::MAX,
            ..full.clone()
        },
        TriggerEvaluation {
            trigger: "invalid key".into(),
            ..full.clone()
        },
        TriggerEvaluation {
            next_cursor: vec![0; MAX_TRIGGER_CURSOR_BYTES + 1],
            ..full.clone()
        },
        evaluation(
            "oversize-request",
            0,
            vec![request("oversize", &vec![0; MAX_TRIGGER_REQUEST_BYTES + 1])],
        ),
        evaluation(
            "oversize-batch",
            0,
            (0..=MAX_TRIGGER_REQUESTS)
                .map(|i| request(&format!("item-{i}"), b"x"))
                .collect(),
        ),
        evaluation(
            "duplicate-key",
            0,
            vec![request("dup", b"x"), request("dup", b"x")],
        ),
        evaluation("empty-payload", 0, vec![request("item", b"")]),
    ] {
        assert!(matches!(
            store.accept_trigger_evaluation(&invalid),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    assert_eq!(
        store.trigger_cursor("sensor-a").unwrap(),
        TriggerCursor::default()
    );
    assert!(
        store
            .discover_trigger_requests(0, MAX_DISCOVERY_PAGE)
            .unwrap()
            .is_empty()
    );
    for (after, limit) in [(-1, 1), (0, 0), (0, MAX_DISCOVERY_PAGE + 1)] {
        assert!(matches!(
            store.discover_trigger_requests(after, limit),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    store.accept_trigger_evaluation(&full).unwrap();
    assert_eq!(
        store.lookup_trigger_evaluation("sensor-a", "full").unwrap(),
        Some(full)
    );
    assert_eq!(
        store
            .discover_trigger_requests(0, MAX_DISCOVERY_PAGE)
            .unwrap()
            .len(),
        MAX_TRIGGER_REQUESTS
    );

    let other_connection = SqliteTaskStore::open(&path).unwrap();
    other_connection
        .conn
        .execute("UPDATE deployment SET active = 0", [])
        .unwrap();
    assert!(matches!(
        store.accept_trigger_evaluation(&evaluation("inactive", 1, vec![])),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    assert_eq!(store.trigger_cursor("sensor-a").unwrap().revision, 1);
}
