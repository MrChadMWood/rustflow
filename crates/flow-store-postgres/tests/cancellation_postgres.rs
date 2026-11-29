use std::{
    thread,
    time::{Duration, Instant},
};

use flow_model::native_task::{
    Cancellation, Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus,
    Recovery, Rejection, TaskCommands,
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};

const LEASE_MS: u32 = 60_000;

fn deployment() -> Deployment {
    Deployment {
        namespace: "cancel-test".into(),
        incarnation: "cancel-fixture-v1".into(),
    }
}

fn session() -> Client {
    let mut config: Config = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("fresh disposable PostgreSQL database required")
        .parse()
        .unwrap();
    config.connect_timeout(Duration::from_secs(5));
    config.options("-c statement_timeout=15000 -c idle_in_transaction_session_timeout=20000");
    config.connect(NoTls).unwrap()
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
    loop {
        if observer
            .query_one(
                "SELECT $2 = ANY(pg_blocking_pids($1))",
                &[&waiter, &blocker],
            )
            .unwrap()
            .get(0)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "backend {waiter} did not wait on {blocker}"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn invocation(task: &str, loss_policy: LossPolicy) -> Invocation {
    Invocation {
        id: InvocationId {
            run: "shared-run".into(),
            revision: "exact-revision".into(),
            task: task.into(),
        },
        definition: digest('a'),
        inputs: digest('b'),
        output_contract: digest('c'),
        loss_policy,
    }
}

fn digest(ch: char) -> String {
    format!("sha256:{}", ch.to_string().repeat(64))
}

fn dispatch(store: &mut PostgresTasks, invocation: &Invocation, worker: &str) -> Completion {
    store.submit(invocation).unwrap();
    let admitted = store
        .claim(&invocation.id, worker, LEASE_MS)
        .unwrap()
        .unwrap();
    Completion {
        fence: admitted.fence,
        commit: invocation.id.task.clone(),
        status: OutcomeStatus::Succeeded,
        outcome: digest('d'),
    }
}

fn assert_state(observer: &mut Client, id: &InvocationId, expected: &str, epoch: i64) {
    let row = observer.query_one(
        "SELECT state, epoch FROM flow_native_v1.invocation WHERE (run, revision, task) = ($1, $2, $3)",
        &[&id.run, &id.revision, &id.task],
    ).unwrap();
    assert_eq!(row.get::<_, &str>(0), expected);
    assert_eq!(row.get::<_, i64>(1), epoch);
}

fn assert_retained_attempt(observer: &mut Client, completion: &Completion, expected: &str) {
    let fence = &completion.fence;
    let id = &fence.invocation;
    let row = observer.query_one(
        "SELECT id, epoch, worker, state FROM flow_native_v1.attempt WHERE (run, revision, task) = ($1, $2, $3)",
        &[&id.run, &id.revision, &id.task],
    ).unwrap();
    assert_eq!(row.get::<_, &str>(0), fence.attempt);
    assert_eq!(row.get::<_, i64>(1), fence.epoch);
    assert_eq!(row.get::<_, &str>(2), fence.worker_incarnation);
    assert_eq!(row.get::<_, &str>(3), expected);
}

fn assert_fenced(store: &mut PostgresTasks, completion: &Completion, worker: &str) {
    let id = &completion.fence.invocation;
    assert_eq!(store.recover_expired(id).unwrap(), Recovery::Held);
    assert!(store.claim(id, worker, LEASE_MS).unwrap().is_none());
    assert!(matches!(
        store.renew(&completion.fence, LEASE_MS),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        store.complete(completion),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(store.lookup(&completion.commit).unwrap().is_none());
    assert!(!store.ready(None, 32).unwrap().ready.contains(id));
    assert!(!store.expired(32).unwrap().contains(id));
}

#[test]
#[ignore = "disposable PostgreSQL database required; run tools/test-native-postgres.sh"]
fn cancellation_and_completion_arbitrate_on_the_invocation() {
    let mut admin = session();
    PostgresTasks::initialize(&mut admin, &deployment()).unwrap();
    let admin_pid = pid(&mut admin);
    let mut observer = session();
    let (_, mut work) = store();
    let worker = work.register_worker("worker").unwrap();

    let queued = invocation("queued", LossPolicy::RetrySafe);
    assert_eq!(work.cancel(&queued.id).unwrap(), Cancellation::NotFound);
    assert_eq!(work.cancel(&queued.id).unwrap(), Cancellation::NotFound);
    work.submit(&queued).unwrap();
    assert_eq!(work.ready(None, 32).unwrap().ready, vec![queued.id.clone()]);
    assert_eq!(
        work.cancel(&queued.id).unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    assert_eq!(
        work.cancel(&queued.id).unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    assert_state(&mut observer, &queued.id, "cancelled", 0);
    let attempts: i64 = observer
        .query_one("SELECT count(*) FROM flow_native_v1.attempt", &[])
        .unwrap()
        .get(0);
    assert_eq!(attempts, 0);
    work.submit(&queued).unwrap();
    assert!(work.ready(None, 32).unwrap().ready.is_empty());
    assert!(work.claim(&queued.id, &worker, LEASE_MS).unwrap().is_none());
    assert_eq!(
        work.recover_expired(&queued.id).unwrap(),
        Recovery::NotExpired
    );

    for (task, policy, recovered, old_state, attempt_state) in [
        (
            "expired-retry",
            LossPolicy::RetrySafe,
            Recovery::Ready,
            "ready",
            "expired",
        ),
        (
            "expired-hold",
            LossPolicy::Hold,
            Recovery::Held,
            "held",
            "held",
        ),
    ] {
        let invocation = invocation(task, policy);
        let completion = dispatch(&mut work, &invocation, &worker);
        admin
            .execute(
                "UPDATE flow_native_v1.attempt SET deadline_ms = 0 WHERE id = $1",
                &[&completion.fence.attempt],
            )
            .unwrap();
        assert_eq!(work.recover_expired(&invocation.id).unwrap(), recovered);
        assert_state(&mut observer, &invocation.id, old_state, 1);
        assert_eq!(
            work.cancel(&invocation.id).unwrap(),
            Cancellation::HeldForRecovery
        );
        assert_eq!(
            work.cancel(&invocation.id).unwrap(),
            Cancellation::HeldForRecovery
        );
        assert_state(&mut observer, &invocation.id, "cancel_held", 1);
        assert_retained_attempt(&mut observer, &completion, attempt_state);
        assert_fenced(&mut work, &completion, &worker);
    }

    // Pause the production winner after updating the invocation but before
    // commit. The loser must wait for that invocation, not the test gate.
    admin.batch_execute(
        "CREATE FUNCTION flow_native_v1.test_cancel_gate() RETURNS trigger LANGUAGE plpgsql AS $$
           BEGIN
             PERFORM pg_advisory_xact_lock(48313);
             RETURN NULL;
           END;
         $$;
         CREATE TRIGGER test_cancel_gate AFTER UPDATE OF state ON flow_native_v1.invocation
           FOR EACH ROW WHEN ((NEW.task = 'cancel-first' AND NEW.state = 'cancel_held')
                           OR (NEW.task = 'complete-first' AND NEW.state = 'complete'))
           EXECUTE FUNCTION flow_native_v1.test_cancel_gate();",
    ).unwrap();

    for (task, independent, cancel_first) in [
        ("cancel-first", "independent-during-cancel", true),
        ("complete-first", "independent-during-complete", false),
    ] {
        let hot = invocation(task, LossPolicy::RetrySafe);
        let mut completion = dispatch(&mut work, &hot, &worker);
        if !cancel_first {
            completion.status = OutcomeStatus::Failed;
        }
        let (cancel_pid, mut canceller) = store();
        let (complete_pid, mut completer) = store();
        let mut gate = admin.transaction().unwrap();
        gate.query_one("SELECT pg_advisory_xact_lock(48313)", &[])
            .unwrap();
        let cancel_id = hot.id.clone();
        let complete_envelope = completion.clone();
        let cancel = move || canceller.cancel(&cancel_id);
        let complete = move || completer.complete(&complete_envelope);
        let (cancel_thread, complete_thread) = if cancel_first {
            let winner = thread::spawn(cancel);
            wait_blocked(&mut observer, cancel_pid, admin_pid);
            let loser = thread::spawn(complete);
            wait_blocked(&mut observer, complete_pid, cancel_pid);
            (winner, loser)
        } else {
            let winner = thread::spawn(complete);
            wait_blocked(&mut observer, complete_pid, admin_pid);
            let loser = thread::spawn(cancel);
            wait_blocked(&mut observer, cancel_pid, complete_pid);
            (loser, winner)
        };

        assert_state(&mut observer, &hot.id, "active", 1);
        assert!(work.lookup(&completion.commit).unwrap().is_none());
        let other = dispatch(
            &mut work,
            &invocation(independent, LossPolicy::Hold),
            &worker,
        );
        let other_receipt = work.complete(&other).unwrap();
        assert_eq!(
            work.cancel(&other.fence.invocation).unwrap(),
            Cancellation::AlreadyAccepted
        );
        assert_eq!(work.lookup(&other.commit).unwrap(), Some(other_receipt));
        gate.commit().unwrap();

        let cancelled = cancel_thread.join().unwrap().unwrap();
        let completed = complete_thread.join().unwrap();
        let (_, mut fresh) = store();
        assert_eq!(fresh.cancel(&hot.id).unwrap(), cancelled);
        if cancel_first {
            assert_eq!(cancelled, Cancellation::HeldForRecovery);
            assert!(matches!(completed, Err(Error::Rejected(Rejection::Stale))));
            assert_state(&mut observer, &hot.id, "cancel_held", 1);
            assert_retained_attempt(&mut observer, &completion, "held");
            assert_fenced(&mut fresh, &completion, &worker);
        } else {
            assert_eq!(cancelled, Cancellation::AlreadyAccepted);
            let accepted = completed.unwrap();
            assert_eq!(accepted.completion, completion);
            assert_eq!(
                fresh.lookup(&completion.commit).unwrap(),
                Some(accepted.clone())
            );
            assert_eq!(fresh.complete(&completion).unwrap(), accepted);
            assert_state(&mut observer, &hot.id, "complete", 1);
            assert_retained_attempt(&mut observer, &completion, "complete");
        }
    }
}
