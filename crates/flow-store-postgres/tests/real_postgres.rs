use std::{
    sync::{Arc, Barrier},
    thread,
    time::{Duration, Instant},
};

use flow_model::native_task::{
    Admission, Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus,
    Recovery, Rejection, TaskCommands,
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};

fn client(url: &str) -> Client {
    let mut config = url.parse::<Config>().expect("fixture connection config");
    config.connect_timeout(Duration::from_secs(5));
    config.options("-c statement_timeout=10000 -c idle_in_transaction_session_timeout=15000");
    config.connect(NoTls).expect("fixture connection")
}

fn deployment() -> Deployment {
    Deployment {
        namespace: "fixture".into(),
        incarnation: "deployment-one".into(),
    }
}

fn worker(url: &str) -> (PostgresTasks, String, i32) {
    let mut client = client(url);
    let pid = client
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0);
    let mut store = PostgresTasks::attach(client, deployment()).unwrap();
    // Both instances intentionally reuse the logical worker name.
    let worker = store.register_worker("logical-worker").unwrap();
    (store, worker, pid)
}

fn digest(byte: char) -> String {
    format!("sha256:{}", byte.to_string().repeat(64))
}

fn invocation(name: &str, loss_policy: LossPolicy) -> Invocation {
    Invocation {
        id: InvocationId {
            run: "one-run".into(),
            revision: "fixed-revision".into(),
            task: name.into(),
        },
        definition: digest('a'),
        inputs: digest('b'),
        output_contract: digest('c'),
        loss_policy,
    }
}

fn completion(admission: &Admission, commit: &str) -> Completion {
    Completion {
        fence: admission.fence.clone(),
        commit: commit.into(),
        status: OutcomeStatus::Succeeded,
        outcome: digest('d'),
    }
}

fn wait_for_locks(observer: &mut Client, pids: &[i32]) {
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        let all: bool = observer.query_one(
            "SELECT bool_and(cardinality(pg_blocking_pids(pid)) > 0) FROM unnest($1::int[]) AS t(pid)",
            &[&pids],
        ).unwrap().get(0);
        if all {
            return;
        }
        assert!(
            Instant::now() < until,
            "commands did not contend on PostgreSQL locks"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn wait_until_expired(observer: &mut Client, deadline: i64) {
    let until = Instant::now() + Duration::from_secs(5);
    loop {
        let expired: bool = observer
            .query_one(
                "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint >= $1",
                &[&deadline],
            )
            .unwrap()
            .get(0);
        if expired {
            return;
        }
        assert!(
            Instant::now() < until,
            "lease did not expire on the database clock"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

const LOCK_INVOCATION: &str = "SELECT 1 FROM flow_native_v1.invocation
    WHERE (run, revision, task) = ('one-run', 'fixed-revision', $1) FOR UPDATE";

#[test]
#[ignore = "requires a fresh local PostgreSQL fixture; see native-task-postgres.md"]
fn races_recovery_and_replay_on_postgres() {
    let url = &std::env::var("RUSTFLOW_TEST_POSTGRES").expect("fresh disposable fixture URL");
    let mut locker = client(url);
    let mut observer = client(url);
    PostgresTasks::initialize(&mut locker, &deployment()).unwrap();
    assert!(matches!(
        PostgresTasks::attach(
            client(url),
            Deployment {
                incarnation: "wrong".into(),
                ..deployment()
            }
        ),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let (mut first, owner_a, pid_a) = worker(url);
    let (mut second, owner_b, pid_b) = worker(url);
    assert_ne!(owner_a, owner_b);
    let hot = invocation("race", LossPolicy::RetrySafe);
    let left = invocation("Left", LossPolicy::RetrySafe);
    let right = invocation("independent", LossPolicy::RetrySafe);
    for inv in [&hot, &left, &right] {
        first.submit(inv).unwrap();
    }
    second.submit(&hot).unwrap();
    let mut altered = hot.clone();
    altered.inputs = digest('e');
    assert!(matches!(
        second.submit(&altered),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        second.ready(None, 1).unwrap(),
        std::slice::from_ref(&left.id)
    );
    assert_eq!(
        second.ready(Some(&left.id), 2).unwrap(),
        [right.id.clone(), hot.id.clone()]
    );

    let mut hold = locker.transaction().unwrap();
    hold.query_one(LOCK_INVOCATION, &[&hot.id.task]).unwrap();
    let id_a = hot.id.clone();
    let id_b = hot.id.clone();
    let a = thread::spawn(move || first.claim(&id_a, &owner_a, 60_000).unwrap());
    let b = thread::spawn(move || second.claim(&id_b, &owner_b, 60_000).unwrap());
    wait_for_locks(&mut observer, &[pid_a, pid_b]);

    // Leave the hot row contended and leave the left worker's body unfinished.
    // Another connection can claim and finish the right branch of that same run.
    let (mut third, owner_c, pid_c) = worker(url);
    let (mut fourth, owner_d, _) = worker(url);
    let left_claim = third.claim(&left.id, &owner_c, 60_000).unwrap().unwrap();
    assert_eq!(
        observer
            .query_one(
                "SELECT state FROM pg_stat_activity WHERE pid = $1",
                &[&pid_c]
            )
            .unwrap()
            .get::<_, String>(0),
        "idle"
    );
    let right_claim = fourth.claim(&right.id, &owner_d, 60_000).unwrap().unwrap();
    assert_eq!(
        fourth
            .complete(&completion(&right_claim, "right-result"))
            .unwrap()
            .completion
            .fence,
        right_claim.fence
    );
    third
        .complete(&completion(&left_claim, "left-result"))
        .unwrap();
    hold.commit().unwrap();
    let winners: Vec<_> = [a.join().unwrap(), b.join().unwrap()]
        .into_iter()
        .flatten()
        .collect();
    assert_eq!(winners.len(), 1);
    let admitted = &winners[0];
    assert_eq!(admitted.fence.epoch, 1);
    assert_eq!(admitted.invocation, hot);
    assert_eq!(
        observer
            .query_one(
                "SELECT count(*) FROM flow_native_v1.attempt WHERE task = 'race'",
                &[]
            )
            .unwrap()
            .get::<_, i64>(0),
        1
    );
    assert_eq!(
        third.renew(&admitted.fence, 1).unwrap(),
        admitted.lease_until_ms
    );

    // Both completions miss the initial lookup and wait on the invocation lock.
    // Discard their acknowledgements; neither should get stale after the other wins.
    let request = completion(admitted, "same-commit");
    let (mut first, _, pid_a) = worker(url);
    let (mut second, _, pid_b) = worker(url);
    let mut hold = locker.transaction().unwrap();
    hold.query_one(LOCK_INVOCATION, &[&hot.id.task]).unwrap();
    let request_a = request.clone();
    let request_b = request.clone();
    let a = thread::spawn(move || {
        first.complete(&request_a).unwrap();
    });
    let b = thread::spawn(move || {
        second.complete(&request_b).unwrap();
    });
    wait_for_locks(&mut observer, &[pid_a, pid_b]);
    hold.commit().unwrap();
    a.join().unwrap();
    b.join().unwrap();
    let (mut reopened, _, _) = worker(url);
    let receipt = reopened.lookup(&request.commit).unwrap().unwrap();
    assert_eq!(receipt.completion, request);
    assert_eq!(reopened.complete(&request).unwrap(), receipt);
    let mut wrong_deployment = request.clone();
    wrong_deployment.fence.deployment.incarnation = "other-incarnation".into();
    assert!(matches!(
        reopened.complete(&wrong_deployment),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        reopened.complete(&Completion {
            outcome: digest('e'),
            ..request.clone()
        }),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        reopened.complete(&Completion {
            commit: "different-commit".into(),
            ..request
        }),
        Err(Error::Rejected(Rejection::Stale))
    ));

    // Same namespace commit ID concurrently proposed for two different tasks.
    let collision_a = invocation("collision-A", LossPolicy::RetrySafe);
    let collision_b = invocation("collision-B", LossPolicy::RetrySafe);
    third.submit(&collision_a).unwrap();
    fourth.submit(&collision_b).unwrap();
    let admitted_a = third
        .claim(&collision_a.id, &owner_c, 60_000)
        .unwrap()
        .unwrap();
    let admitted_b = fourth
        .claim(&collision_b.id, &owner_d, 60_000)
        .unwrap()
        .unwrap();
    let gate = Arc::new(Barrier::new(2));
    let gate_a = Arc::clone(&gate);
    let a = thread::spawn(move || {
        gate_a.wait();
        third.complete(&completion(&admitted_a, "global-collision"))
    });
    let b = thread::spawn(move || {
        gate.wait();
        fourth.complete(&completion(&admitted_b, "global-collision"))
    });
    let results = [a.join().unwrap(), b.join().unwrap()];
    assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
    assert_eq!(
        results
            .iter()
            .filter(|r| matches!(r, Err(Error::Rejected(Rejection::Conflict))))
            .count(),
        1
    );
    assert_eq!(
        reopened.lookup("global-collision").unwrap().as_ref(),
        results.iter().find_map(|r| r.as_ref().ok())
    );
    let still_active: i64 = observer.query_one("SELECT count(*) FROM flow_native_v1.attempt WHERE task LIKE 'collision-%' AND state = 'active'", &[]).unwrap().get(0);
    assert_eq!(still_active, 1);

    // Expire a retry-safe attempt while completion is waiting on the row lock.
    let retry = invocation("retry", LossPolicy::RetrySafe);
    reopened.submit(&retry).unwrap();
    let lost = reopened.claim(&retry.id, &owner_c, 2000).unwrap().unwrap();
    let (mut late, _, late_pid) = worker(url);
    let mut hold = locker.transaction().unwrap();
    hold.query_one(LOCK_INVOCATION, &[&retry.id.task]).unwrap();
    let expired = completion(&lost, "too-late");
    let late_thread = thread::spawn(move || late.complete(&expired));
    wait_for_locks(&mut observer, &[late_pid]);
    assert!(
        !observer
            .query_one(
                "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint >= $1",
                &[&lost.lease_until_ms]
            )
            .unwrap()
            .get::<_, bool>(0)
    );
    wait_until_expired(&mut observer, lost.lease_until_ms);
    hold.commit().unwrap();
    assert!(matches!(
        late_thread.join().unwrap(),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        reopened.recover_expired(&retry.id).unwrap(),
        Recovery::Ready
    );
    let replacement = reopened
        .claim(&retry.id, &owner_d, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(replacement.fence.epoch, lost.fence.epoch + 1);
    assert_ne!(replacement.fence.attempt, lost.fence.attempt);
    assert!(matches!(
        reopened.complete(&completion(&lost, "too-late")),
        Err(Error::Rejected(Rejection::Stale))
    ));
    reopened
        .complete(&completion(&replacement, "retry-result"))
        .unwrap();

    let held = invocation("held", LossPolicy::Hold);
    let ready = invocation("still-ready", LossPolicy::RetrySafe);
    reopened.submit(&held).unwrap();
    reopened.submit(&ready).unwrap();
    let hold_claim = reopened.claim(&held.id, &owner_c, 1).unwrap().unwrap();
    wait_until_expired(&mut observer, hold_claim.lease_until_ms);
    assert_eq!(reopened.recover_expired(&held.id).unwrap(), Recovery::Held);
    drop(reopened);
    let (mut worker, owner, pid) = worker(url);
    assert_eq!(
        worker.ready(None, 32).unwrap(),
        std::slice::from_ref(&ready.id)
    );
    assert_eq!(worker.recover_expired(&held.id).unwrap(), Recovery::Held);
    assert!(worker.claim(&held.id, &owner, 60_000).unwrap().is_none());
    let progress = worker.claim(&ready.id, &owner, 60_000).unwrap().unwrap();
    worker
        .complete(&completion(&progress, "unrelated-result"))
        .unwrap();

    // A lost session is a storage/transport error, never a domain rejection.
    assert!(
        observer
            .query_one("SELECT pg_terminate_backend($1, 2000)", &[&pid])
            .unwrap()
            .get::<_, bool>(0)
    );
    let unavailable = invocation("backend-unavailable", LossPolicy::RetrySafe);
    assert!(matches!(
        worker.submit(&unavailable),
        Err(Error::Database(_))
    ));
    let replacement_client = PostgresTasks::attach(client(url), deployment()).unwrap();
    assert!(replacement_client.ready(None, 32).unwrap().is_empty());
    assert_eq!(
        replacement_client
            .lookup("unrelated-result")
            .unwrap()
            .unwrap()
            .completion
            .fence,
        progress.fence
    );
}

#[test]
#[ignore = "run after crash-restarting the populated disposable fixture; see native-task-postgres.md"]
fn acknowledged_decisions_after_restart() {
    let url = &std::env::var("RUSTFLOW_TEST_POSTGRES").expect("populated disposable fixture URL");
    let (mut store, owner, _) = worker(url);
    for (commit, task, epoch) in [
        ("right-result", "independent", 1),
        ("same-commit", "race", 1),
        ("retry-result", "retry", 2),
    ] {
        let receipt = store.lookup(commit).unwrap().unwrap();
        assert_eq!(receipt.completion.fence.deployment, deployment());
        assert_eq!(receipt.completion.fence.invocation.task, task);
        assert_eq!(receipt.completion.fence.epoch, epoch);
        assert_eq!(receipt.completion.outcome, digest('d'));
        assert_eq!(store.complete(&receipt.completion).unwrap(), receipt);
    }
    let held = invocation("held", LossPolicy::Hold);
    assert_eq!(store.recover_expired(&held.id).unwrap(), Recovery::Held);
    assert!(store.claim(&held.id, &owner, 60_000).unwrap().is_none());
}
