use std::{
    thread,
    time::{Duration, Instant},
};

use flow_model::identity::blob_digest;
use flow_model::native_task::{
    Admission, Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus,
    PredecessorEvidence, ReadyPage, Recovery, Rejection, TaskCommands,
};
use flow_model::result_bundle::{ProposedOutcome, ResultBundle, ReturnValue};
use flow_runtime::native_worker::run_ordinary;
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};

fn invocation(task: &str, revision: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: revision.into(),
            task: task.into(),
        },
        definition: blob_digest(task.as_bytes()),
        inputs: blob_digest(b"pinned static inputs"),
        output_contract: blob_digest(b"ordinary"),
        loss_policy: LossPolicy::Hold,
    }
}

#[test]
#[ignore = "disposable PostgreSQL database required; run tools/test-native-postgres.sh"]
fn required_success_uses_only_committed_same_revision_evidence() {
    let url = std::env::var("RUSTFLOW_TEST_POSTGRES").unwrap();
    let client = || Client::connect(&url, NoTls).unwrap();
    let deployment = Deployment {
        namespace: "predecessors".into(),
        incarnation: "first".into(),
    };
    PostgresTasks::initialize(&mut client(), &deployment).unwrap();
    let mut producer = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let mut consumer = PostgresTasks::attach(client(), deployment).unwrap();
    let writer = producer.register_worker("producer").unwrap();
    let reader = consumer.register_worker("consumer").unwrap();
    let parent = invocation("parent", "first");
    let child = invocation("child", "first");
    let sibling = invocation("sibling", "first");
    let other_revision = invocation("parent", "second");
    let edges = vec!["parent".to_owned()];
    producer.submit(&other_revision).unwrap();
    assert!(matches!(
        producer.submit_after(&child, None, &edges),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    producer.submit(&parent).unwrap();
    producer.submit_after(&child, None, &edges).unwrap();
    producer.submit_after(&child, None, &edges).unwrap();
    assert!(matches!(
        producer.submit(&child),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        producer.submit_after(&parent, None, &["parent".into()]),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    producer.submit(&sibling).unwrap();
    assert_eq!(
        consumer.ready(None, 1).unwrap(),
        ReadyPage {
            ready: vec![],
            scanned: 1,
            next: Some(child.id.clone()),
        }
    );
    assert_eq!(
        consumer.ready(Some(&child.id), 1).unwrap().ready,
        std::slice::from_ref(&parent.id)
    );
    assert!(
        consumer
            .claim(&child.id, &reader, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(
        consumer
            .claim(&sibling.id, &reader, 60_000)
            .unwrap()
            .is_some()
    );

    let wrong_parent = producer
        .claim(&other_revision.id, &writer, 60_000)
        .unwrap()
        .unwrap();
    producer
        .complete(&Completion {
            fence: wrong_parent.fence,
            commit: "wrong-revision".into(),
            status: OutcomeStatus::Succeeded,
            outcome: blob_digest(b"wrong"),
        })
        .unwrap();
    assert!(
        consumer
            .claim(&child.id, &reader, 60_000)
            .unwrap()
            .is_none()
    );

    let admission = producer
        .claim(&parent.id, &writer, 60_000)
        .unwrap()
        .unwrap();
    let request = Completion {
        fence: admission.fence,
        commit: "parent-commit".into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"right"),
    };
    // Keep an acceptance row uncommitted in another session. This deliberately
    // injects SQL at the transaction boundary, not a public fake completion.
    let mut conn = client();
    let mut staged = conn.transaction().unwrap();
    staged.execute("INSERT INTO flow_native_v1.acceptance (commit_id, run, revision, task, attempt, succeeded, outcome) VALUES ($1, $2, $3, $4, $5, true, $6)", &[&request.commit, &parent.id.run, &parent.id.revision, &parent.id.task, &request.fence.attempt, &request.outcome]).unwrap();
    assert!(consumer.ready(None, 1).unwrap().ready.is_empty());
    assert!(
        consumer
            .claim(&child.id, &reader, 60_000)
            .unwrap()
            .is_none()
    );
    staged.rollback().unwrap();
    assert!(consumer.lookup(&request.commit).unwrap().is_none());
    assert!(consumer.ready(None, 1).unwrap().ready.is_empty());

    producer.complete(&request).unwrap();
    assert_eq!(
        consumer.ready(None, 1).unwrap().ready,
        std::slice::from_ref(&child.id)
    );
    let admitted = consumer.claim(&child.id, &reader, 60_000).unwrap().unwrap();
    assert_eq!(admitted.fence.epoch, 1);
    assert_eq!(
        admitted.predecessors,
        [PredecessorEvidence {
            task: parent.id.task,
            commit: request.commit,
            outcome: request.outcome
        }]
    );

    let failed = invocation("failed", "first");
    let waits = invocation("waits", "first");
    producer.submit(&failed).unwrap();
    producer
        .submit_after(&waits, None, &["failed".into()])
        .unwrap();
    let failed = producer
        .claim(&failed.id, &writer, 60_000)
        .unwrap()
        .unwrap();
    producer
        .complete(&Completion {
            fence: failed.fence,
            commit: "failed-parent".into(),
            status: OutcomeStatus::Failed,
            outcome: blob_digest(b"failure"),
        })
        .unwrap();
    assert!(consumer.ready(None, 1).unwrap().ready.is_empty());
    assert!(
        consumer
            .claim(&waits.id, &reader, 60_000)
            .unwrap()
            .is_none()
    );
}

#[test]
#[ignore = "disposable PostgreSQL database required; run tools/test-native-postgres.sh"]
fn ordinary_scalar_bundles_feed_exact_predecessor_results() {
    let profile: Config = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("fresh disposable PostgreSQL database required")
        .parse()
        .unwrap();
    let client = || {
        let mut config = profile.clone();
        config
            .connect_timeout(Duration::from_secs(5))
            .options("-c statement_timeout=15000")
            .connect(NoTls)
            .unwrap()
    };
    let deployment = Deployment {
        namespace: "workspace:r128:0123456789abcdef0123456789abcdef".into(),
        incarnation: "ordinary-scalar-test".into(),
    };
    let inline = |value| {
        ResultBundle::new(
            &deployment.namespace,
            ProposedOutcome::Succeeded {
                returned: Some(value),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap()
    };
    PostgresTasks::initialize(&mut client(), &deployment).unwrap();
    let mut a = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let mut b = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let worker_a = a.register_worker("worker-a").unwrap();
    let worker_b = b.register_worker("worker-b").unwrap();

    let roots = [
        ("false", ReturnValue::Bool(false)),
        ("max", ReturnValue::Integer(i64::MAX)),
        ("min", ReturnValue::Integer(i64::MIN)),
        ("none", ReturnValue::Null),
    ];
    for (task, _) in &roots {
        a.submit(&invocation(task, "first")).unwrap();
    }
    let child = invocation("sum", "first");
    let edges = roots
        .iter()
        .map(|(name, _)| (*name).into())
        .collect::<Vec<_>>();
    a.submit_after(&child, None, &edges).unwrap();
    let mut proposals = Vec::new();
    // Both workers claim their work before either publishes a result. No run
    // lock serializes these independent tasks, and the join is still blocked.
    for (index, (task, value)) in roots.into_iter().enumerate() {
        let (store, worker) = if index % 2 == 0 {
            (&mut a, &worker_a)
        } else {
            (&mut b, &worker_b)
        };
        let id = invocation(task, "first").id;
        let admission = store.claim(&id, worker, 60_000).unwrap().unwrap();
        assert_eq!(&admission.fence.worker_incarnation, worker);
        assert!(admission.predecessors.is_empty());
        let bundle = inline(value);
        proposals.push((
            Completion {
                fence: admission.fence,
                commit: format!("commit-{task}"),
                status: OutcomeStatus::Succeeded,
                outcome: bundle.outcome_digest(),
            },
            bundle,
        ));
    }
    assert!(b.ready(None, 16).unwrap().ready.is_empty());
    for (index, (request, bundle)) in proposals.iter().enumerate() {
        assert!(b.claim(&child.id, &worker_b, 60_000).unwrap().is_none());
        let store = if index % 2 == 0 { &mut a } else { &mut b };
        let receipt = store.complete_bundle(request, bundle).unwrap();
        assert_eq!(&receipt.completion, request);
        assert_eq!(store.complete_bundle(request, bundle).unwrap(), receipt);
    }
    let (accepted, _) = &proposals[2];
    let changed = inline(ReturnValue::Integer(i64::MIN + 1));
    assert!(matches!(
        a.complete_bundle(
            &Completion {
                outcome: changed.outcome_digest(),
                ..accepted.clone()
            },
            &changed,
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    drop((a, b));

    let mut resumed = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let events = resumed.pending_outcomes(16).unwrap();
    assert_eq!(events.len(), proposals.len());
    for (event, (request, _)) in events.iter().zip(&proposals) {
        assert_eq!(event, &request.commit);
        assert_eq!(&resumed.lookup(event).unwrap().unwrap().completion, request);
    }
    assert_eq!(
        resumed.ready(None, 16).unwrap().ready,
        std::slice::from_ref(&child.id)
    );
    let admission = resumed
        .claim(&child.id, &worker_b, 60_000)
        .unwrap()
        .unwrap();
    let mut values = Vec::new();
    assert_eq!(admission.predecessors.len(), proposals.len());
    for (pin, (request, bundle)) in admission.predecessors.iter().zip(&proposals) {
        assert_eq!(pin.task, request.fence.invocation.task);
        assert_eq!(pin.commit, request.commit);
        assert_eq!(pin.outcome, request.outcome);
        let stored = resumed.lookup_bundle(&pin.commit).unwrap().unwrap();
        assert_eq!(stored.outcome_digest(), pin.outcome);
        assert_eq!(stored.canonical_bytes(), bundle.canonical_bytes());
        let ProposedOutcome::Succeeded {
            returned: Some(value),
            ..
        } = stored.proposal()
        else {
            panic!("expected a persisted inline value");
        };
        values.push(value.clone());
    }
    let [
        ReturnValue::Bool(false),
        ReturnValue::Integer(max),
        ReturnValue::Integer(min),
        ReturnValue::Null,
    ] = values.as_slice()
    else {
        panic!("dependent received wrong value types: {values:?}");
    };
    let joined = inline(ReturnValue::Integer(max.checked_add(*min).unwrap()));
    assert_eq!(joined, inline(ReturnValue::Integer(-1)));
    let completion = Completion {
        fence: admission.fence,
        commit: "joined".into(),
        status: OutcomeStatus::Succeeded,
        outcome: joined.outcome_digest(),
    };
    resumed.complete_bundle(&completion, &joined).unwrap();
    let observer = PostgresTasks::attach(client(), deployment).unwrap();
    assert_eq!(observer.lookup_bundle("joined").unwrap(), Some(joined));
}

#[test]
#[ignore = "disposable PostgreSQL database required; run tools/test-native-postgres.sh"]
fn bounded_ready_sweep_revisits_newly_unblocked_work() {
    const WINDOW: u32 = 64;
    const FRONTIER: u32 = 2048;

    let mut config: Config = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("fresh disposable PostgreSQL database required")
        .parse()
        .unwrap();
    config
        .connect_timeout(Duration::from_secs(5))
        .options("-c statement_timeout=15000");
    let client = || config.connect(NoTls).unwrap();
    let deployment = Deployment {
        namespace: "workspace:r128:fedcba9876543210fedcba9876543210".into(),
        incarnation: "first".into(),
    };
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &deployment).unwrap();
    let mut producer = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let mut consumer = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let writer = producer.register_worker("producer").unwrap();
    let reader = consumer.register_worker("consumer").unwrap();

    let parent = invocation("parent-early", "first");
    let held_parent = invocation("parent-held", "first");
    let child = invocation("blocked-0001", "first");
    let retry = Invocation {
        loss_policy: LossPolicy::RetrySafe,
        ..invocation("a-retry", "first")
    };
    let independent = invocation("blocked-2047-independent", "first");
    let mixed_end = invocation("blocked-2048", "first");
    // The next run reuses the held task's revision and task keys. Its success
    // must not satisfy a dependency on the held task in the original run.
    let next_run = Invocation {
        id: InvocationId {
            run: "run-next".into(),
            ..held_parent.id.clone()
        },
        ..held_parent.clone()
    };
    producer.submit(&parent).unwrap();
    producer.submit(&held_parent).unwrap();
    producer
        .submit_after(&child, None, std::slice::from_ref(&parent.id.task))
        .unwrap();
    producer.submit(&next_run).unwrap();
    let lost = producer
        .claim(&held_parent.id, &writer, 1)
        .unwrap()
        .unwrap();
    let bundle = |returned| {
        ResultBundle::new(
            &deployment.namespace,
            ProposedOutcome::Succeeded {
                returned: Some(returned),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap()
    };
    let request = |admission: Admission, result: &ResultBundle| Completion {
        commit: format!(
            "commit-{}-{}",
            admission.fence.invocation.run, admission.fence.invocation.task
        ),
        fence: admission.fence,
        status: result.status(),
        outcome: result.outcome_digest(),
    };
    let lost_bundle = bundle(ReturnValue::Null);
    let lost_request = request(lost, &lost_bundle);
    // Find the expired lease on the database clock without an expiry hint.
    let recover = |consumer: &mut PostgresTasks, id: &InvocationId, expected| {
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            let expired = consumer.expired(1).unwrap();
            if let Some(candidate) = expired.first() {
                assert_eq!(candidate, id);
                assert_eq!(consumer.recover_expired(candidate).unwrap(), expected);
                break;
            }
            assert!(
                Instant::now() < until,
                "lease did not expire on the database clock"
            );
            thread::sleep(Duration::from_millis(10));
        }
    };
    recover(&mut consumer, &held_parent.id, Recovery::Held);
    let held_state = |admin: &mut Client| {
        admin
            .query_one(
                "SELECT to_jsonb(i)::text, to_jsonb(a)::text
                 FROM flow_native_v1.invocation i
                 JOIN flow_native_v1.attempt a USING (run, revision, task)
                 WHERE (i.run, i.revision, i.task) = ($1, $2, $3)",
                &[
                    &held_parent.id.run,
                    &held_parent.id.revision,
                    &held_parent.id.task,
                ],
            )
            .map(|row| (row.get::<_, String>(0), row.get::<_, String>(1)))
            .unwrap()
    };
    let original_hold = held_state(&mut admin);

    // Preserve the large indexed continuation check. One independent task
    // sorts just before the final blocked key in the last full window.
    for n in 2..FRONTIER - 1 {
        producer
            .submit_after(
                &invocation(&format!("blocked-{n:04}"), "first"),
                None,
                std::slice::from_ref(&held_parent.id.task),
            )
            .unwrap();
    }
    producer.submit(&independent).unwrap();
    producer
        .submit_after(&mixed_end, None, std::slice::from_ref(&held_parent.id.task))
        .unwrap();
    admin
        .batch_execute("ANALYZE flow_native_v1.invocation")
        .unwrap();

    let accept = |store: &mut PostgresTasks,
                  worker: &str,
                  id: &InvocationId,
                  predecessors: &[PredecessorEvidence]| {
        let admitted = store.claim(id, worker, 60_000).unwrap().unwrap();
        assert_eq!(&admitted.fence.invocation, id);
        assert_eq!(admitted.fence.worker_incarnation, worker);
        assert_eq!(admitted.fence.epoch, 1);
        assert_eq!(admitted.predecessors, predecessors);
        let result = bundle(ReturnValue::Null);
        let completion = request(admitted, &result);
        let receipt = store.complete_bundle(&completion, &result).unwrap();
        assert_eq!(receipt.completion, completion);
        (receipt, result)
    };
    let parent_admission = producer
        .claim(&parent.id, &writer, 60_000)
        .unwrap()
        .unwrap();
    producer.submit(&retry).unwrap();
    let lost_retry = producer.claim(&retry.id, &writer, 1).unwrap().unwrap();
    let mut after = None;
    for end in (WINDOW..FRONTIER).step_by(WINDOW as usize) {
        let page = consumer.ready(after.as_ref(), WINDOW).unwrap();
        let last = invocation(&format!("blocked-{end:04}"), "first").id;
        assert_eq!(
            page,
            ReadyPage {
                ready: vec![],
                scanned: WINDOW,
                next: Some(last)
            }
        );
        if end == WINDOW {
            assert!(
                consumer
                    .claim(&child.id, &reader, 60_000)
                    .unwrap()
                    .is_none()
            );
            assert_indexed_candidate_window(&mut admin, page.next.as_ref().unwrap(), WINDOW);
            // Only recover after the scanner has crossed this lower key. Even
            // if the lease expired before the read, the dispatch was not READY.
            recover(&mut consumer, &retry.id, Recovery::Ready);
        }
        after = page.next;
    }
    let mixed = consumer.ready(after.as_ref(), WINDOW).unwrap();
    assert_eq!(
        mixed,
        ReadyPage {
            ready: vec![independent.id],
            scanned: WINDOW,
            next: Some(mixed_end.id.clone()),
        }
    );
    let duplicate = producer.ready(after.as_ref(), WINDOW).unwrap();
    assert_eq!(duplicate, mixed);
    let independent_result = accept(&mut consumer, &reader, &mixed.ready[0], &[]);
    // The producer retained the same candidate before acceptance. Its stale
    // discovery must not authorize another dispatch or acceptance event.
    assert!(
        producer
            .claim(&duplicate.ready[0], &writer, 60_000)
            .unwrap()
            .is_none()
    );

    // Continue from the last scanned (filtered) key into the next run while
    // the earlier run still has a live predecessor and a durable hold.
    let last = consumer.ready(mixed.next.as_ref(), WINDOW).unwrap();
    assert_eq!(
        last,
        ReadyPage {
            ready: vec![next_run.id],
            scanned: 1,
            next: None,
        }
    );
    let next_run_result = accept(&mut consumer, &reader, &last.ready[0], &[]);
    assert!(
        consumer
            .claim(&mixed_end.id, &reader, 60_000)
            .unwrap()
            .is_none()
    );
    assert_eq!(held_state(&mut admin), original_hold);

    // An ordinary acceptance unblocks an earlier key after the sweep has
    // ended. The reopened reader starts at the head without a wake hint.
    let parent_bundle = bundle(ReturnValue::Bool(false));
    let completion = request(parent_admission, &parent_bundle);
    let parent_receipt = producer
        .complete_bundle(&completion, &parent_bundle)
        .unwrap();

    drop(consumer);
    let mut reopened = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let replacement = reopened.register_worker("consumer").unwrap();
    assert_ne!(reader, replacement);
    let fresh = reopened.ready(None, WINDOW).unwrap();
    assert_eq!(
        fresh,
        ReadyPage {
            ready: vec![retry.id.clone(), child.id.clone()],
            scanned: WINDOW,
            next: Some(invocation("blocked-0063", "first").id),
        }
    );
    let retried = run_ordinary(
        &mut reopened,
        &fresh.ready[0],
        &replacement,
        60_000,
        |admitted| {
            assert_eq!(admitted.fence.invocation, retry.id);
            assert_eq!(admitted.fence.worker_incarnation, replacement);
            assert_eq!(admitted.fence.epoch, lost_retry.fence.epoch + 1);
            assert_ne!(admitted.fence.attempt, lost_retry.fence.attempt);
            false
        },
        serde_json::to_vec,
    )
    .unwrap()
    .expect("reopened worker claims the recovered retry");
    assert_eq!(retried.receipt.completion.status, OutcomeStatus::Succeeded);
    assert_eq!(retried.receipt.completion.outcome, blob_digest(b"false"));
    assert_eq!(
        producer.lookup(&retried.receipt.completion.commit).unwrap(),
        Some(retried.receipt.clone()),
    );
    assert!(matches!(
        producer.complete_bundle(&request(lost_retry, &lost_bundle), &lost_bundle),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let child_result = accept(
        &mut reopened,
        &replacement,
        &fresh.ready[1],
        &[PredecessorEvidence {
            task: parent.id.task,
            commit: completion.commit,
            outcome: completion.outcome,
        }],
    );
    assert_eq!(
        reopened.recover_expired(&held_parent.id).unwrap(),
        Recovery::Held
    );
    for never_ready in [&held_parent.id, &mixed_end.id] {
        assert!(
            reopened
                .claim(never_ready, &replacement, 60_000)
                .unwrap()
                .is_none()
        );
    }
    assert!(matches!(
        producer.complete_bundle(&lost_request, &lost_bundle),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(reopened.lookup(&lost_request.commit).unwrap(), None);
    assert_eq!(held_state(&mut admin), original_hold);
    let accepted = [
        child_result,
        independent_result,
        (parent_receipt, parent_bundle),
        next_run_result,
    ];
    let mut commits = vec![retried.receipt.completion.commit.as_str()];
    commits.extend(
        accepted
            .iter()
            .map(|(receipt, _)| receipt.completion.commit.as_str()),
    );
    commits.sort_unstable();
    assert_eq!(reopened.pending_outcomes(16).unwrap(), commits);
    for (receipt, result) in accepted {
        let commit = &receipt.completion.commit;
        assert_eq!(reopened.lookup_bundle(commit).unwrap(), Some(result));
        assert_eq!(reopened.lookup(commit).unwrap(), Some(receipt));
    }
    // Five acceptances, the expired retry-safe attempt and the untouched hold.
    assert_eq!(
        admin
            .query_one("SELECT count(*) FROM flow_native_v1.attempt", &[])
            .unwrap()
            .get::<_, i64>(0),
        7,
    );
}

fn assert_indexed_candidate_window(admin: &mut Client, after: &InvocationId, limit: u32) {
    let explain = format!(
        "EXPLAIN (ANALYZE, TIMING OFF) {}",
        include_str!("../src/ready.sql")
    );
    let plan = admin
        .query(
            &explain,
            &[&after.run, &after.revision, &after.task, &i64::from(limit)],
        )
        .unwrap()
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan.lines()
            .any(|line| line.contains("Index Scan using invocation_ready")
                && line.contains(&format!("actual rows={limit} loops=1"))),
        "{plan}"
    );
    assert!(
        plan.contains("Index Cond: (ROW(run, revision, task) > ROW("),
        "{plan}"
    );
}
