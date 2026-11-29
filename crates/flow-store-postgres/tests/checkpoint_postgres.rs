use std::{
    thread,
    time::{Duration, Instant},
};

use flow_model::native_task::{
    Checkpoint, Completion, Deployment, EmptyCapture, Invocation, InvocationId, LossPolicy,
    OutcomeStatus, Rejection, TaskCommands,
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};

fn deployment() -> Deployment {
    Deployment {
        namespace: "capture-test".into(),
        incarnation: "fixture".into(),
    }
}

fn session() -> Client {
    std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("fresh disposable PostgreSQL database required")
        .parse::<Config>()
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .options("-c statement_timeout=15000 -c idle_in_transaction_session_timeout=20000")
        .connect(NoTls)
        .unwrap()
}

fn pid(client: &mut Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0)
}

fn store() -> (i32, PostgresTasks) {
    let mut client = session();
    (
        pid(&mut client),
        PostgresTasks::attach(client, deployment()).unwrap(),
    )
}

fn wait_blocked(observer: &mut Client, waiter: i32, blocker: i32) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !observer
        .query_one(
            "SELECT $2 = ANY(pg_blocking_pids($1))",
            &[&waiter, &blocker],
        )
        .unwrap()
        .get::<_, bool>(0)
    {
        assert!(
            Instant::now() < deadline,
            "backend {waiter} did not wait on {blocker}"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn digest(c: char) -> String {
    format!("sha256:{}", c.to_string().repeat(64))
}

fn capture(source: &str, expected_revision: i64, cursor: char) -> EmptyCapture {
    EmptyCapture {
        source: source.into(),
        expected_revision,
        next_cursor: digest(cursor),
        window: digest('a'),
        schema: digest('b'),
    }
}

fn dispatch(
    store: &mut PostgresTasks,
    worker: &str,
    task: &str,
    capture: &EmptyCapture,
    wrong_pin: bool,
) -> Completion {
    let invocation = Invocation {
        id: InvocationId {
            run: "shared-run".into(),
            revision: "exact-revision".into(),
            task: task.into(),
        },
        definition: digest('c'),
        inputs: digest('d'),
        output_contract: if wrong_pin {
            digest('e')
        } else {
            capture.contract_digest().unwrap()
        },
        loss_policy: LossPolicy::Hold,
    };
    store.submit(&invocation).unwrap();
    Completion {
        fence: store
            .claim(&invocation.id, worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        commit: task.into(),
        status: OutcomeStatus::Succeeded,
        outcome: capture.outcome_digest().unwrap(),
    }
}

fn unpublished(store: &PostgresTasks, observer: &mut Client, completion: &Completion) {
    assert_eq!(store.lookup(&completion.commit).unwrap(), None);
    assert!(
        !store
            .pending_outcomes(64)
            .unwrap()
            .contains(&completion.commit)
    );
    let row = observer
        .query_one(
            "SELECT i.state, a.state FROM flow_native_v1.invocation i
         JOIN flow_native_v1.attempt a USING (run, revision, task) WHERE a.id = $1",
            &[&completion.fence.attempt],
        )
        .unwrap();
    assert_eq!(row.get::<_, &str>(0), "active");
    assert_eq!(row.get::<_, &str>(1), "active");
}

#[test]
#[ignore = "disposable PostgreSQL database required; run tools/test-native-postgres.sh"]
fn checkpoint_races_rollback_and_exact_replay() {
    let mut admin = session();
    PostgresTasks::initialize(&mut admin, &deployment()).unwrap();
    let admin_pid = pid(&mut admin);
    let mut observer = session();
    let (_, mut work) = store();
    let worker = work.register_worker("worker").unwrap();
    admin.batch_execute(
        "CREATE FUNCTION flow_native_v1.test_capture_gate() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN
             IF NEW.task = 'fault' THEN RAISE EXCEPTION 'fixture rollback'; END IF;
             PERFORM pg_advisory_xact_lock(48314);
             RETURN NULL;
           END;
         $$;
         CREATE TRIGGER test_capture_gate AFTER UPDATE OF state ON flow_native_v1.invocation
           FOR EACH ROW WHEN (NEW.state = 'complete' AND NEW.task IN ('first', 'second', 'fault'))
           EXECUTE FUNCTION flow_native_v1.test_capture_gate();",
    ).unwrap();

    let mut history = Vec::new();
    for (revision, win_task, lose_task, win_cursor, lose_cursor, prior_cursor) in [
        (0, "first", "loser-first", '1', '2', None),
        (1, "second", "loser-second", '3', '4', Some(digest('1'))),
    ] {
        let winner = capture("hot", revision, win_cursor);
        let loser = capture("hot", revision, lose_cursor);
        let winning = dispatch(&mut work, &worker, win_task, &winner, false);
        let losing = dispatch(&mut work, &worker, lose_task, &loser, false);
        let (win_pid, mut win_store) = store();
        let (lose_pid, mut lose_store) = store();
        let mut gate = admin.transaction().unwrap();
        gate.query_one("SELECT pg_advisory_xact_lock(48314)", &[])
            .unwrap();
        let (c, e) = (winning.clone(), winner.clone());
        let win_thread = thread::spawn(move || win_store.complete_empty_capture(&c, &e));
        wait_blocked(&mut observer, win_pid, admin_pid);
        let c = losing.clone();
        let lose_thread = thread::spawn(move || lose_store.complete_empty_capture(&c, &loser));
        wait_blocked(&mut observer, lose_pid, win_pid);

        assert_eq!(
            work.checkpoint("hot").unwrap(),
            Checkpoint {
                revision,
                cursor: prior_cursor
            }
        );
        unpublished(&work, &mut observer, &winning);
        let independent = capture(win_task, 0, '5');
        let unrelated = dispatch(
            &mut work,
            &worker,
            &format!("independent-{win_task}"),
            &independent,
            false,
        );
        work.complete_empty_capture(&unrelated, &independent)
            .unwrap();
        gate.commit().unwrap();

        // Deliberately discard the original receipt; retry on a fresh session below.
        win_thread.join().unwrap().unwrap();
        assert!(matches!(
            lose_thread.join().unwrap(),
            Err(Error::Rejected(Rejection::Stale))
        ));
        unpublished(&work, &mut observer, &losing);
        assert_eq!(
            work.checkpoint("hot").unwrap(),
            Checkpoint {
                revision: revision + 1,
                cursor: Some(winner.next_cursor.clone())
            }
        );
        let row = observer
            .query_one(
                "SELECT source, revision, next_cursor, window_digest, schema_digest
             FROM flow_native_v1.source_capture WHERE commit_id = $1",
                &[&winning.commit],
            )
            .unwrap();
        assert_eq!(row.get::<_, &str>(0), winner.source);
        assert_eq!(row.get::<_, i64>(1), revision + 1);
        assert_eq!(row.get::<_, &str>(2), winner.next_cursor);
        assert_eq!(row.get::<_, &str>(3), winner.window);
        assert_eq!(row.get::<_, &str>(4), winner.schema);
        assert!(work.pending_outcomes(64).unwrap().contains(&winning.commit));
        assert!(work.acknowledge_outcome(&winning.commit).unwrap());
        history.push((winning, winner));
    }

    let (_, mut fresh) = store();
    for (completion, evidence) in history {
        let receipt = fresh.lookup(&completion.commit).unwrap().unwrap();
        assert_eq!(receipt.completion, completion);
        assert_eq!(
            fresh
                .complete_empty_capture(&completion, &evidence)
                .unwrap(),
            receipt
        );
        assert!(
            !fresh
                .pending_outcomes(64)
                .unwrap()
                .contains(&completion.commit)
        );
        assert!(matches!(
            fresh.complete(&completion),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        let amended = EmptyCapture {
            schema: digest('f'),
            ..evidence
        };
        let amended_completion = Completion {
            outcome: amended.outcome_digest().unwrap(),
            ..completion
        };
        assert!(matches!(
            fresh.complete_empty_capture(&amended_completion, &amended),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }

    let next = capture("hot", 2, '6');
    let fault = dispatch(&mut work, &worker, "fault", &next, false);
    assert!(matches!(
        fresh.complete_empty_capture(&fault, &next),
        Err(Error::Database(_))
    ));
    unpublished(&fresh, &mut observer, &fault);
    let base = Checkpoint {
        revision: 2,
        cursor: Some(digest('3')),
    };
    assert_eq!(fresh.checkpoint("hot").unwrap(), base);
    let wrong_pin = dispatch(&mut work, &worker, "unbound", &next, true);
    assert!(matches!(
        fresh.complete_empty_capture(&wrong_pin, &next),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    unpublished(&fresh, &mut observer, &wrong_pin);

    let plain = dispatch(&mut work, &worker, "plain", &next, false);
    for invalid in [
        Completion {
            status: OutcomeStatus::Failed,
            ..plain.clone()
        },
        Completion {
            outcome: digest('f'),
            ..plain.clone()
        },
    ] {
        assert!(matches!(
            fresh.complete_empty_capture(&invalid, &next),
            Err(Error::Rejected(Rejection::Invalid))
        ));
    }
    unpublished(&fresh, &mut observer, &plain);
    let receipt = fresh.complete(&plain).unwrap();
    assert!(matches!(
        fresh.complete_empty_capture(&plain, &next),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(fresh.complete(&plain).unwrap(), receipt);

    let expired = dispatch(&mut work, &worker, "expires-on-source", &next, false);
    let deadline: i64 = admin
        .query_one(
            "UPDATE flow_native_v1.attempt
         SET deadline_ms = floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint + 1500
         WHERE id = $1 RETURNING deadline_ms",
            &[&expired.fence.attempt],
        )
        .unwrap()
        .get(0);
    let (waiter_pid, mut waiter) = store();
    let mut gate = admin.transaction().unwrap();
    gate.query_one(
        "SELECT 1 FROM flow_native_v1.capture_source WHERE source = 'hot' FOR UPDATE",
        &[],
    )
    .unwrap();
    let (c, e) = (expired.clone(), next.clone());
    let waiter = thread::spawn(move || waiter.complete_empty_capture(&c, &e));
    wait_blocked(&mut observer, waiter_pid, admin_pid);
    gate.query_one(
        "SELECT pg_sleep(greatest(0, $1::bigint / 1000.0 - extract(epoch FROM clock_timestamp())))",
        &[&deadline],
    )
    .unwrap();
    gate.commit().unwrap();
    assert!(matches!(
        waiter.join().unwrap(),
        Err(Error::Rejected(Rejection::Stale))
    ));
    unpublished(&fresh, &mut observer, &expired);
    assert_eq!(fresh.checkpoint("hot").unwrap(), base);
    let final_write = dispatch(&mut work, &worker, "final", &next, false);
    fresh.complete_empty_capture(&final_write, &next).unwrap();
    assert_eq!(
        fresh.checkpoint("hot").unwrap(),
        Checkpoint {
            revision: 3,
            cursor: Some(next.next_cursor)
        }
    );
}
