use std::{
    thread,
    time::{Duration, Instant},
};

use flow_model::native_task::{Deployment, MAX_DISCOVERY_PAGE, Rejection};
use flow_store_postgres::{
    Error, MAX_TRIGGER_CURSOR_BYTES, MAX_TRIGGER_REQUEST_BYTES, MAX_TRIGGER_REQUESTS,
    PostgresTasks, TriggerCursor, TriggerEvaluation, TriggerRequest,
};
use postgres::{Client, Config, NoTls};

fn deployment() -> Deployment {
    Deployment {
        namespace: "trigger-test".into(),
        incarnation: "trigger-fixture-v1".into(),
    }
}

fn session() -> Client {
    let mut profile: Config = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("fresh disposable PostgreSQL database required")
        .parse()
        .expect("PostgreSQL fixture profile");
    profile.connect_timeout(Duration::from_secs(5));
    profile.options("-c statement_timeout=15000 -c idle_in_transaction_session_timeout=20000");
    profile.connect(NoTls).expect("connect to fixture")
}

fn backend_pid(client: &mut Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0)
}

fn observed_wait(client: &mut Client, pid: i32, blocker: i32) {
    let start = Instant::now();
    loop {
        if client
            .query_one("SELECT $2 = ANY (pg_blocking_pids($1))", &[&pid, &blocker])
            .unwrap()
            .get(0)
        {
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "no lock wait observed for {pid} on {blocker}"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn attach() -> PostgresTasks {
    PostgresTasks::attach(session(), deployment()).unwrap()
}

fn start_acceptance(
    evaluation: TriggerEvaluation,
) -> (i32, thread::JoinHandle<Result<TriggerCursor, Error>>) {
    let mut client = session();
    let pid = backend_pid(&mut client);
    let store = PostgresTasks::attach(client, deployment()).unwrap();
    (
        pid,
        thread::spawn(move || store.accept_trigger_evaluation(&evaluation)),
    )
}

fn request(key: &str, payload: &[u8]) -> TriggerRequest {
    TriggerRequest {
        key: key.into(),
        payload: payload.into(),
    }
}

fn proposal(trigger: &str, id: &str, expected_revision: i64) -> TriggerEvaluation {
    TriggerEvaluation {
        trigger: trigger.into(),
        id: id.into(),
        expected_revision,
        next_cursor: Vec::new(),
        requests: Vec::new(),
    }
}

fn first_proposal() -> TriggerEvaluation {
    TriggerEvaluation {
        next_cursor: vec![0, 255, 2],
        // Order differs from request discovery order and payloads are binary.
        requests: vec![request("z", &[0, 255]), request("a", &[1])],
        ..proposal("A-slow", "first", 0)
    }
}

#[test]
#[ignore = "requires a fresh local PostgreSQL database; see native-task-postgres.md"]
fn trigger_races_discovery_and_rollback() {
    let mut admin = session();
    PostgresTasks::initialize(&mut admin, &deployment()).unwrap();
    let admin_pid = backend_pid(&mut admin);
    let mut observer = session();
    let store = attach();
    let first = first_proposal();
    assert_eq!(
        store.trigger_cursor(&first.trigger).unwrap(),
        TriggerCursor::default()
    );

    // Gate after the production cursor UPDATE, so the evaluation, links and
    // intents have all been written but are still uncommitted.
    admin.batch_execute(
        "CREATE FUNCTION flow_native_v1.test_gate_trigger() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF NEW.trigger_key = 'A-slow' THEN
                 PERFORM pg_advisory_xact_lock(48124);
             ELSIF NEW.trigger_key = 'rollback' THEN
                 RAISE EXCEPTION 'fixture rollback after trigger writes';
             END IF;
             RETURN NULL;
         END;
         $$;
         CREATE TRIGGER test_gate_trigger AFTER UPDATE OF revision ON flow_native_v1.trigger_head
           FOR EACH ROW EXECUTE FUNCTION flow_native_v1.test_gate_trigger();",
    ).unwrap();

    let mut gate = admin.transaction().unwrap();
    gate.query_one("SELECT pg_advisory_xact_lock(48124)", &[])
        .unwrap();
    let (winner_pid, winner) = start_acceptance(first.clone());
    observed_wait(&mut observer, winner_pid, admin_pid);
    let (loser_pid, loser) = start_acceptance(proposal(&first.trigger, "loser", 0));
    observed_wait(&mut observer, loser_pid, winner_pid);

    assert_eq!(
        store.trigger_cursor(&first.trigger).unwrap(),
        TriggerCursor::default()
    );
    assert_eq!(
        store
            .lookup_trigger_evaluation(&first.trigger, &first.id)
            .unwrap(),
        None
    );
    assert!(store.discover_trigger_requests(None, 1).unwrap().is_empty());
    let independent = TriggerEvaluation {
        requests: vec![request("a", &[99])],
        ..proposal("z-independent", &first.id, 0)
    };
    store.accept_trigger_evaluation(&independent).unwrap();
    let page = store.discover_trigger_requests(None, 1).unwrap();
    assert_eq!(page.len(), 1);
    assert_eq!(page[0].trigger, independent.trigger);
    assert_eq!(page[0].request, independent.requests[0]);
    let token = Some((page[0].trigger.as_str(), page[0].request.key.as_str()));
    observed_wait(&mut observer, winner_pid, admin_pid);

    gate.commit().unwrap();
    let original = winner.join().unwrap().unwrap();
    assert_eq!(
        original,
        TriggerCursor {
            revision: 1,
            value: first.next_cursor.clone()
        }
    );
    assert!(matches!(
        loser.join().unwrap(),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        store
            .lookup_trigger_evaluation(&first.trigger, "loser")
            .unwrap(),
        None
    );

    // A continuation alone misses an earlier key that committed late. A new
    // sweep still finds it after reopening and needs no process-local hint.
    drop(store);
    let store = attach();
    assert!(
        store
            .discover_trigger_requests(token, 1)
            .unwrap()
            .is_empty()
    );
    let mut token = None;
    let expected = [
        (&first.trigger, &first.requests[1]),
        (&first.trigger, &first.requests[0]),
        (&independent.trigger, &independent.requests[0]),
    ];
    for (trigger, req) in expected {
        let page = store
            .discover_trigger_requests(
                token
                    .as_ref()
                    .map(|(t, k): &(String, String)| (t.as_str(), k.as_str())),
                1,
            )
            .unwrap();
        assert_eq!(page.len(), 1);
        assert_eq!((&page[0].trigger, &page[0].request), (trigger, req));
        token = Some((page[0].trigger.clone(), page[0].request.key.clone()));
    }

    // Exercise a lock wait on an existing head and exact replay in the
    // waiting writer's new statement snapshot. This also clears the cursor
    // and reuses a logical intent without adding a discovery row.
    let second = TriggerEvaluation {
        requests: vec![first.requests[0].clone()],
        ..proposal(&first.trigger, "second", 1)
    };
    let mut gate = admin.transaction().unwrap();
    gate.query_one("SELECT pg_advisory_xact_lock(48124)", &[])
        .unwrap();
    let (winner_pid, winner) = start_acceptance(second.clone());
    observed_wait(&mut observer, winner_pid, admin_pid);
    let (replay_pid, replay) = start_acceptance(second.clone());
    observed_wait(&mut observer, replay_pid, winner_pid);
    assert_eq!(store.trigger_cursor(&first.trigger).unwrap(), original);
    gate.commit().unwrap();
    // Deliberately discard the initial successful response.
    winner.join().unwrap().unwrap();
    let advanced = replay.join().unwrap().unwrap();
    assert_eq!(
        advanced,
        TriggerCursor {
            revision: 2,
            value: Vec::new()
        }
    );
    assert_eq!(store.accept_trigger_evaluation(&first).unwrap(), original);
    assert_eq!(
        store
            .lookup_trigger_evaluation(&first.trigger, &first.id)
            .unwrap(),
        Some(first.clone())
    );
    let mut reordered = first.clone();
    reordered.requests.reverse();
    assert!(matches!(
        store.accept_trigger_evaluation(&reordered),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let mut changed_revision = first.clone();
    changed_revision.expected_revision = 2;
    assert!(matches!(
        store.accept_trigger_evaluation(&changed_revision),
        Err(Error::Rejected(Rejection::Conflict))
    ));

    // A changed payload for a retained key invalidates the full transaction,
    // including a different new intent already inserted by the batch.
    let conflict = TriggerEvaluation {
        next_cursor: vec![3],
        requests: vec![request("new", &[8]), request("z", &[9])],
        ..proposal(&first.trigger, "conflict", 2)
    };
    assert!(matches!(
        store.accept_trigger_evaluation(&conflict),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(store.trigger_cursor(&first.trigger).unwrap(), advanced);
    assert_eq!(
        store
            .lookup_trigger_evaluation(&first.trigger, &conflict.id)
            .unwrap(),
        None
    );

    let rollback = TriggerEvaluation {
        requests: vec![request("uncommitted", &[1])],
        ..proposal("rollback", "injected", 0)
    };
    assert!(
        matches!(store.accept_trigger_evaluation(&rollback), Err(Error::Database(error))
        if error.as_db_error().is_some_and(|db| db.message() == "fixture rollback after trigger writes"))
    );
    assert_eq!(
        store.trigger_cursor(&rollback.trigger).unwrap(),
        TriggerCursor::default()
    );
    assert_eq!(
        store
            .lookup_trigger_evaluation(&rollback.trigger, &rollback.id)
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .discover_trigger_requests(None, MAX_DISCOVERY_PAGE)
            .unwrap()
            .len(),
        3
    );
    admin
        .batch_execute("DROP TRIGGER test_gate_trigger ON flow_native_v1.trigger_head")
        .unwrap();
    store.accept_trigger_evaluation(&rollback).unwrap();

    // Invalid cardinalities, keys, lengths and revisions must fail before
    // leaving any durable evaluation or cursor progress.
    let duplicate = vec![request("same", &[1]); 2];
    let oversized = (0..=MAX_TRIGGER_REQUESTS)
        .map(|i| request(&format!("r{i}"), &[1]))
        .collect();
    for invalid in [
        TriggerEvaluation {
            id: "spaces not allowed".into(),
            ..proposal("invalid", "x", 0)
        },
        proposal("invalid", "x", -1),
        proposal("invalid", "x", i64::MAX),
        TriggerEvaluation {
            next_cursor: vec![0; MAX_TRIGGER_CURSOR_BYTES + 1],
            ..proposal("invalid", "x", 0)
        },
        TriggerEvaluation {
            requests: duplicate,
            ..proposal("invalid", "x", 0)
        },
        TriggerEvaluation {
            requests: oversized,
            ..proposal("invalid", "x", 0)
        },
        TriggerEvaluation {
            requests: vec![request("empty", &[])],
            ..proposal("invalid", "x", 0)
        },
        TriggerEvaluation {
            requests: vec![request("big", &vec![0; MAX_TRIGGER_REQUEST_BYTES + 1])],
            ..proposal("invalid", "x", 0)
        },
    ] {
        assert!(matches!(
            store.accept_trigger_evaluation(&invalid),
            Err(Error::Rejected(Rejection::Invalid))
        ));
    }
    assert_eq!(
        store.trigger_cursor("invalid").unwrap(),
        TriggerCursor::default()
    );
    for limit in [0, MAX_DISCOVERY_PAGE + 1] {
        assert!(matches!(
            store.discover_trigger_requests(None, limit),
            Err(Error::Rejected(Rejection::Invalid))
        ));
    }
    assert!(matches!(
        store.discover_trigger_requests(Some(("A-slow", "")), 1),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    let empty = proposal("empty", "no-requests", 0);
    assert_eq!(
        store.accept_trigger_evaluation(&empty).unwrap(),
        TriggerCursor {
            revision: 1,
            value: Vec::new()
        }
    );
    assert_eq!(
        store
            .lookup_trigger_evaluation(&empty.trigger, &empty.id)
            .unwrap(),
        Some(empty)
    );
}

#[test]
#[ignore = "run after trigger_races_discovery_and_rollback and PostgreSQL restart"]
fn acknowledged_trigger_intents_after_restart() {
    let store = attach();
    let first = first_proposal();
    assert_eq!(
        store.trigger_cursor(&first.trigger).unwrap(),
        TriggerCursor {
            revision: 2,
            value: Vec::new()
        }
    );
    assert_eq!(
        store
            .lookup_trigger_evaluation(&first.trigger, &first.id)
            .unwrap(),
        Some(first.clone())
    );
    assert_eq!(
        store.accept_trigger_evaluation(&first).unwrap(),
        TriggerCursor {
            revision: 1,
            value: first.next_cursor
        }
    );
    let requests = store
        .discover_trigger_requests(None, MAX_DISCOVERY_PAGE)
        .unwrap();
    assert_eq!(
        requests
            .iter()
            .map(|intent| (intent.trigger.as_str(), intent.request.key.as_str()))
            .collect::<Vec<_>>(),
        [
            ("A-slow", "a"),
            ("A-slow", "z"),
            ("rollback", "uncommitted"),
            ("z-independent", "a")
        ]
    );
}
