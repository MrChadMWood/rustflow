use std::{
    sync::{Arc, Barrier},
    thread,
    time::{Duration, Instant},
};

use flow_model::native_task::{
    Admission, Completion, Deployment, Invocation, InvocationId, LossPolicy, MAX_DISCOVERY_PAGE,
    OutcomeStatus, PredecessorEvidence, ReadyPage, Recovery, Rejection, TaskCommands,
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
        second.ready(None, 1).unwrap().ready,
        std::slice::from_ref(&left.id)
    );
    assert_eq!(
        second.ready(Some(&left.id), 2).unwrap().ready,
        [right.id.clone(), hot.id.clone()]
    );

    let mut hold = locker.transaction().unwrap();
    hold.query_one(LOCK_INVOCATION, &[&hot.id.task]).unwrap();
    let id_a = hot.id.clone();
    let id_b = hot.id.clone();
    let a = thread::spawn(move || {
        let claim = first.claim(&id_a, &owner_a, 60_000).unwrap();
        (first, owner_a, claim)
    });
    let b = thread::spawn(move || {
        let claim = second.claim(&id_b, &owner_b, 60_000).unwrap();
        (second, owner_b, claim)
    });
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
    let (mut winners, mut losers) = (Vec::new(), Vec::new());
    for (store, owner, claim) in [a.join().unwrap(), b.join().unwrap()] {
        match claim {
            Some(admission) => winners.push(admission),
            None => losers.push((store, owner)),
        }
    }
    assert_eq!(winners.len(), 1);
    let admitted = &winners[0];
    // R32-P01: the loser refreshes. The admitted task is no longer offered and
    // a repeated claim from the same session still admits nothing.
    let (mut loser, loser_owner) = losers.pop().unwrap();
    assert!(losers.is_empty());
    assert!(
        !loser
            .ready(None, MAX_DISCOVERY_PAGE)
            .unwrap()
            .ready
            .contains(&hot.id)
    );
    assert!(
        loser
            .claim(&hot.id, &loser_owner, 60_000)
            .unwrap()
            .is_none()
    );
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
    let (mut interrupted, owner, pid) = worker(url);
    assert_eq!(
        interrupted.ready(None, 32).unwrap().ready,
        std::slice::from_ref(&ready.id)
    );
    assert_eq!(
        interrupted.recover_expired(&held.id).unwrap(),
        Recovery::Held
    );
    assert!(
        interrupted
            .claim(&held.id, &owner, 60_000)
            .unwrap()
            .is_none()
    );
    let progress = interrupted
        .claim(&ready.id, &owner, 60_000)
        .unwrap()
        .unwrap();
    interrupted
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
        interrupted.submit(&unavailable),
        Err(Error::Database(_))
    ));
    let (mut replacement_client, replacement_owner, _) = worker(url);
    assert!(replacement_client.ready(None, 32).unwrap().ready.is_empty());
    assert_eq!(
        replacement_client
            .lookup("unrelated-result")
            .unwrap()
            .unwrap()
            .completion
            .fence,
        progress.fence
    );

    // Leave a filtered key followed by a newly unblocked child at the crash
    // cut. Finish the old sweep before the parent commits, then abandon it
    // without subscribing to or passing a hint to the next process.
    let blocked = invocation("restart-a-blocked", LossPolicy::Hold);
    let child = invocation("restart-b-child", LossPolicy::Hold);
    let parent = invocation("restart-z-parent", LossPolicy::Hold);
    replacement_client.submit(&parent).unwrap();
    for (task, predecessor) in [(&blocked, &held), (&child, &parent)] {
        replacement_client
            .submit_after(task, None, std::slice::from_ref(&predecessor.id.task))
            .unwrap();
    }
    let parent_claim = replacement_client
        .claim(&parent.id, &replacement_owner, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(
        replacement_client.ready(None, 4).unwrap(),
        ReadyPage {
            ready: vec![],
            scanned: 2,
            next: None,
        }
    );
    assert!(
        replacement_client
            .claim(&child.id, &replacement_owner, 60_000)
            .unwrap()
            .is_none()
    );
    replacement_client
        .complete(&completion(&parent_claim, "restart-parent-result"))
        .unwrap();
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

    let blocked = invocation("restart-a-blocked", LossPolicy::Hold);
    let child = invocation("restart-b-child", LossPolicy::Hold);
    let first_page = store.ready(None, 1).unwrap();
    assert_eq!(
        first_page,
        ReadyPage {
            ready: vec![],
            scanned: 1,
            next: Some(blocked.id.clone()),
        }
    );
    assert!(store.claim(&blocked.id, &owner, 60_000).unwrap().is_none());
    let next = store.ready(first_page.next.as_ref(), 1).unwrap();
    assert_eq!(next.ready, std::slice::from_ref(&child.id));
    // A duplicate observation is the same advisory candidate, not a second
    // grant. The authoritative claim pins the original parent acceptance.
    let duplicate = store.ready(first_page.next.as_ref(), 1).unwrap();
    assert_eq!(duplicate, next);
    let claim = store
        .claim(&next.ready[0], &owner, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(claim.fence.epoch, 1);
    let parent = store.lookup("restart-parent-result").unwrap().unwrap();
    assert_eq!(parent.completion.fence.invocation.task, "restart-z-parent");
    assert_eq!(parent.completion.outcome, digest('d'));
    assert_eq!(
        claim.predecessors,
        [PredecessorEvidence {
            task: parent.completion.fence.invocation.task,
            commit: parent.completion.commit,
            outcome: parent.completion.outcome,
        }]
    );
    let (mut independent, owner, _) = worker(url);
    assert!(
        independent
            .claim(&duplicate.ready[0], &owner, 60_000)
            .unwrap()
            .is_none()
    );
    let accepted = store
        .complete(&completion(&claim, "restart-child-result"))
        .unwrap();
    assert_eq!(
        independent.lookup("restart-child-result").unwrap(),
        Some(accepted)
    );

    discover_expired_and_validate_pins(url);
}

fn discover_expired_and_validate_pins(url: &str) {
    let mut admin = client(url);
    let (mut issuing, owner, _) = worker(url);
    let prefix = "expiry-probe";
    for (name, policy) in [
        ("expiry-probe-z", LossPolicy::Hold),
        ("expiry-probe-a", LossPolicy::RetrySafe),
        ("expiry-probe-B", LossPolicy::Hold),
    ] {
        let task = invocation(name, policy);
        issuing.submit(&task).unwrap();
        issuing.claim(&task.id, &owner, 60_000).unwrap().unwrap();
    }
    drop(issuing);
    // Pin a deterministic tie and seed enough future dispatches to exercise the
    // bounded index selection under the normal planner settings.
    admin.batch_execute(
        "UPDATE flow_native_v1.attempt SET deadline_ms = CASE WHEN task = 'expiry-probe-z' THEN 0 ELSE 1 END
            WHERE task LIKE 'expiry-probe-%';
         WITH seeds AS (
            INSERT INTO flow_native_v1.invocation (run, revision, task, definition, inputs, output_contract, retry_safe, state, epoch)
            SELECT 'expiry-seed', 'r', n::text, 'sha256:' || repeat('a', 64), 'sha256:' || repeat('b', 64),
                   'sha256:' || repeat('c', 64), false, 'active', 1 FROM generate_series(1, 2048) AS t(n)
            RETURNING run, revision, task, epoch
         ) INSERT INTO flow_native_v1.attempt (run, revision, task, epoch, worker, deadline_ms)
           SELECT seeds.*, (SELECT incarnation FROM flow_native_v1.worker LIMIT 1), 9223372036854775807 FROM seeds;
         ANALYZE flow_native_v1.attempt;",
    ).unwrap();
    let explain = format!("EXPLAIN {}", include_str!("../src/expired.sql"));
    let plan = admin
        .query(&explain, &[&2i64])
        .unwrap()
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan.contains("attempt_expiry") && plan.contains("Index Cond: (deadline_ms <="),
        "{plan}"
    );

    // A fresh session has no dispatch hints. Earlier tests may leave an expired
    // collision loser, but its much later deadline cannot hide these first pages.
    let (mut recovering, owner, _) = worker(url);
    assert!(matches!(
        recovering.expired(0),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    assert!(matches!(
        recovering.expired(MAX_DISCOVERY_PAGE + 1),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    let batch = recovering.expired(2).unwrap();
    assert_eq!(
        batch.iter().map(|id| id.task.as_str()).collect::<Vec<_>>(),
        ["expiry-probe-z", "expiry-probe-B"]
    );
    for candidate in batch {
        assert_eq!(
            recovering.recover_expired(&candidate).unwrap(),
            Recovery::Held
        );
    }
    let last = recovering.expired(1).unwrap().remove(0);
    assert_eq!(last.task, "expiry-probe-a");
    assert_eq!(recovering.recover_expired(&last).unwrap(), Recovery::Ready);
    assert!(
        recovering
            .expired(MAX_DISCOVERY_PAGE)
            .unwrap()
            .iter()
            .all(|id| !id.task.starts_with(prefix))
    );

    let corrupt = invocation("malformed-pin", LossPolicy::RetrySafe);
    recovering.submit(&corrupt).unwrap();
    for (column, digest) in [
        ("definition", &corrupt.definition),
        ("inputs", &corrupt.inputs),
        ("output_contract", &corrupt.output_contract),
    ] {
        // The columns are fixed test inputs. Simulate corruption bypassing submit.
        admin
            .execute(
                &format!(
                    "UPDATE flow_native_v1.invocation SET {column} = 'invalid' WHERE task = $1"
                ),
                &[&corrupt.id.task],
            )
            .unwrap();
        assert!(matches!(
            recovering.claim(&corrupt.id, &owner, 60_000),
            Err(Error::Invariant)
        ));
        let state = admin
            .query_one(
                "SELECT state, epoch FROM flow_native_v1.invocation WHERE task = $1",
                &[&corrupt.id.task],
            )
            .unwrap();
        assert_eq!(state.get::<_, String>(0), "ready");
        assert_eq!(state.get::<_, i64>(1), 0);
        assert_eq!(
            admin
                .query_one(
                    "SELECT count(*) FROM flow_native_v1.attempt WHERE task = $1",
                    &[&corrupt.id.task]
                )
                .unwrap()
                .get::<_, i64>(0),
            0
        );
        admin
            .execute(
                &format!("UPDATE flow_native_v1.invocation SET {column} = $2 WHERE task = $1"),
                &[&corrupt.id.task, digest],
            )
            .unwrap();
    }
    let admitted = recovering
        .claim(&corrupt.id, &owner, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(admitted.fence.epoch, 1);
    assert_eq!(admitted.invocation, corrupt);
    recovering
        .complete(&completion(&admitted, "corrected-pins"))
        .unwrap();
}
