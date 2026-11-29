use std::{
    thread,
    time::{Duration, Instant},
};

use flow_model::{
    identity::blob_digest,
    native_task::{
        Completion, Deployment, Invocation, InvocationId, LossPolicy, MAX_DISCOVERY_PAGE,
        OutcomeStatus, Rejection, TaskCommands,
    },
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};

fn session() -> Client {
    let mut profile: Config = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("fresh disposable PostgreSQL database required")
        .parse()
        .expect("PostgreSQL fixture profile");
    profile.connect_timeout(Duration::from_secs(5));
    profile.options("-c statement_timeout=15000 -c idle_in_transaction_session_timeout=20000");
    profile.connect(NoTls).expect("connect to fixture")
}

fn submit_and_claim(
    store: &mut PostgresTasks,
    worker: &str,
    task: &str,
    commit: &str,
) -> Completion {
    let id = InvocationId {
        run: "run".into(),
        revision: "revision".into(),
        task: task.into(),
    };
    store
        .submit(&Invocation {
            id: id.clone(),
            definition: blob_digest(b"definition"),
            inputs: blob_digest(b"inputs"),
            output_contract: blob_digest(b"ordinary return"),
            loss_policy: LossPolicy::Hold,
        })
        .unwrap();
    Completion {
        fence: store.claim(&id, worker, 60_000).unwrap().unwrap().fence,
        commit: commit.into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"false"),
    }
}

fn blocked(client: &mut Client, pid: i32, blocker: i32) -> bool {
    client
        .query_one("SELECT $2 = ANY (pg_blocking_pids($1))", &[&pid, &blocker])
        .unwrap()
        .get(0)
}

#[test]
#[ignore = "requires a fresh local PostgreSQL database; see native-task-postgres-outbox.md"]
fn outbox_commit_order_and_rollback() {
    let dep = Deployment {
        namespace: "outbox-test".into(),
        incarnation: "outbox-fixture-v1".into(),
    };
    let mut admin = session();
    PostgresTasks::initialize(&mut admin, &dep).unwrap();
    let mut writer = PostgresTasks::attach(session(), dep.clone()).unwrap();
    let mut sink = PostgresTasks::attach(session(), dep.clone()).unwrap();
    let worker = writer.register_worker("fixture").unwrap();
    let lower = submit_and_claim(&mut writer, &worker, "wait-for-gate", "A-lower");
    let higher = submit_and_claim(&mut writer, &worker, "independent", "z-higher");
    let rollback = submit_and_claim(&mut writer, &worker, "inject-rollback", "r-rollback");
    assert!(sink.pending_outcomes(1).unwrap().is_empty());
    for invalid_limit in [0, MAX_DISCOVERY_PAGE + 1] {
        assert!(matches!(
            sink.pending_outcomes(invalid_limit),
            Err(Error::Rejected(Rejection::Invalid))
        ));
    }
    assert!(matches!(
        sink.acknowledge_outcome("malformed commit"),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    assert!(!sink.acknowledge_outcome("never-accepted").unwrap());

    // Fixture-only gate after the production acceptance INSERT (and its enqueue
    // trigger), but before the end of the production completion transaction.
    admin.batch_execute(
        "CREATE FUNCTION flow_native_v1.test_gate_completion() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF NEW.task = 'wait-for-gate' THEN
                 PERFORM pg_advisory_xact_lock(48123);
             ELSIF NEW.task = 'inject-rollback' THEN
                 RAISE EXCEPTION 'fixture rollback after acceptance insert';
             END IF;
             RETURN NULL;
         END;
         $$;
         CREATE TRIGGER test_gate_completion AFTER UPDATE OF state ON flow_native_v1.invocation
           FOR EACH ROW WHEN (NEW.state = 'complete')
           EXECUTE FUNCTION flow_native_v1.test_gate_completion();",
    ).unwrap();
    let mut lower_session = session();
    let lower_pid: i32 = lower_session
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0);
    let admin_pid: i32 = admin
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0);
    let mut lower_store = PostgresTasks::attach(lower_session, dep.clone()).unwrap();
    let mut observer = session();
    let mut gate = admin.transaction().unwrap();
    gate.query_one("SELECT pg_advisory_xact_lock(48123)", &[])
        .unwrap();
    let request = lower.clone();
    let deferred = thread::spawn(move || lower_store.complete(&request).unwrap());
    let start = Instant::now();
    while !blocked(&mut observer, lower_pid, admin_pid) {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "lower completion did not reach the gate"
        );
        thread::sleep(Duration::from_millis(10));
    }
    assert!(sink.pending_outcomes(1).unwrap().is_empty());
    assert!(sink.lookup(&lower.commit).unwrap().is_none());
    assert!(!sink.acknowledge_outcome(&lower.commit).unwrap());

    let high_receipt = writer.complete(&higher).unwrap();
    assert_eq!(
        sink.pending_outcomes(1).unwrap(),
        std::slice::from_ref(&higher.commit)
    );
    assert_eq!(
        sink.lookup(&higher.commit).unwrap(),
        Some(high_receipt.clone())
    );
    assert!(sink.acknowledge_outcome(&higher.commit).unwrap());
    assert!(blocked(&mut observer, lower_pid, admin_pid));
    assert!(sink.pending_outcomes(1).unwrap().is_empty());
    drop(sink);

    gate.commit().unwrap();
    let low_receipt = deferred.join().unwrap();
    assert_eq!(low_receipt.completion, lower);
    let mut sink = PostgresTasks::attach(session(), dep).unwrap();
    assert!(sink.acknowledge_outcome(&higher.commit).unwrap());
    assert_eq!(
        sink.pending_outcomes(1).unwrap(),
        std::slice::from_ref(&lower.commit)
    );
    assert_eq!(
        sink.lookup(&lower.commit).unwrap(),
        Some(low_receipt.clone())
    );
    assert!(sink.acknowledge_outcome(&lower.commit).unwrap());
    assert_eq!(writer.complete(&higher).unwrap(), high_receipt);
    assert_eq!(writer.complete(&lower).unwrap(), low_receipt);
    assert!(
        sink.pending_outcomes(1).unwrap().is_empty(),
        "replay re-enqueued an acknowledged outcome"
    );

    // Fail after acceptance INSERT. Neither the receipt nor pending row may
    // survive, and replaying the same still-active fence must accept normally.
    assert!(
        matches!(writer.complete(&rollback), Err(Error::Database(error))
        if error.as_db_error().is_some_and(|db| db.message() == "fixture rollback after acceptance insert"))
    );
    assert!(sink.lookup(&rollback.commit).unwrap().is_none());
    assert!(
        sink.pending_outcomes(MAX_DISCOVERY_PAGE)
            .unwrap()
            .is_empty()
    );
    assert!(!sink.acknowledge_outcome(&rollback.commit).unwrap());
    admin
        .batch_execute("DROP TRIGGER test_gate_completion ON flow_native_v1.invocation")
        .unwrap();
    let accepted = writer.complete(&rollback).unwrap();
    assert_eq!(sink.lookup(&rollback.commit).unwrap(), Some(accepted));
    assert_eq!(sink.pending_outcomes(1).unwrap(), [rollback.commit]);
}
