use flow_model::identity::blob_digest;
use flow_model::native_task::{
    Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus,
    PredecessorEvidence, ReadyPage, Rejection, TaskCommands,
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, NoTls};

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
fn bounded_ready_sweep_revisits_newly_unblocked_work() {
    const WINDOW: u32 = 64;
    const BLOCKED: u32 = 2048;

    let url = std::env::var("RUSTFLOW_TEST_POSTGRES").unwrap();
    let client = || Client::connect(&url, NoTls).unwrap();
    let deployment = Deployment {
        namespace: "ready-sweep".into(),
        incarnation: "first".into(),
    };
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &deployment).unwrap();
    let mut producer = PostgresTasks::attach(client(), deployment.clone()).unwrap();
    let mut consumer = PostgresTasks::attach(client(), deployment).unwrap();
    let writer = producer.register_worker("producer").unwrap();
    let reader = consumer.register_worker("consumer").unwrap();

    let parent = invocation("parent-early", "first");
    let waiting_parent = invocation("parent-pending", "first");
    let child = invocation("blocked-0001", "first");
    let tail = invocation("tail", "first");
    producer.submit(&parent).unwrap();
    producer.submit(&waiting_parent).unwrap();
    producer
        .submit_after(&child, None, std::slice::from_ref(&parent.id.task))
        .unwrap();
    producer.submit(&tail).unwrap();
    let parent_admission = producer
        .claim(&parent.id, &writer, 60_000)
        .unwrap()
        .unwrap();
    producer
        .claim(&waiting_parent.id, &writer, 60_000)
        .unwrap()
        .unwrap();
    let completion = Completion {
        fence: parent_admission.fence,
        commit: "parent-early-commit".into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"unblocks the first child"),
    };

    // Bulk-seed the remaining queued children against the still-active parent.
    assert_eq!(
        admin.execute(
            "INSERT INTO flow_native_v1.invocation (run, revision, task, definition, inputs, output_contract, retry_safe, predecessors)
             SELECT $1, $2, 'blocked-' || lpad(n::text, 4, '0'), $3, $4, $5, false, ARRAY[$6]::text[]
             FROM generate_series(2, $7) AS t(n)",
            &[&child.id.run, &child.id.revision, &child.definition, &child.inputs, &child.output_contract,
                &waiting_parent.id.task, &i32::try_from(BLOCKED).unwrap()],
        ).unwrap(),
        u64::from(BLOCKED - 1)
    );
    admin
        .batch_execute("ANALYZE flow_native_v1.invocation")
        .unwrap();

    let mut after = None;
    for end in (WINDOW..=BLOCKED).step_by(WINDOW as usize) {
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
            // This commit unblocks the first candidate behind the sweep cursor.
            producer.complete(&completion).unwrap();
            assert_indexed_candidate_window(&mut admin, page.next.as_ref().unwrap(), WINDOW);
        }
        after = page.next;
    }
    assert_eq!(
        consumer.ready(after.as_ref(), WINDOW).unwrap(),
        ReadyPage {
            ready: vec![tail.id],
            scanned: 1,
            next: None,
        }
    );

    let fresh = consumer.ready(None, WINDOW).unwrap();
    assert_eq!(
        fresh,
        ReadyPage {
            ready: vec![child.id.clone()],
            scanned: WINDOW,
            next: Some(invocation("blocked-0064", "first").id),
        }
    );
    let admitted = consumer.claim(&child.id, &reader, 60_000).unwrap().unwrap();
    assert_eq!(admitted.fence.epoch, 1);
    assert_eq!(
        admitted.predecessors,
        [PredecessorEvidence {
            task: parent.id.task,
            commit: completion.commit,
            outcome: completion.outcome,
        }]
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
