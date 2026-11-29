use flow_model::identity::blob_digest;
use flow_model::native_task::{
    Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus,
    PredecessorEvidence, Rejection, TaskCommands,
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
    assert!(consumer.ready(None, 1).unwrap().is_empty());
    assert!(
        consumer
            .claim(&child.id, &reader, 60_000)
            .unwrap()
            .is_none()
    );
    staged.rollback().unwrap();
    assert!(consumer.lookup(&request.commit).unwrap().is_none());
    assert!(consumer.ready(None, 1).unwrap().is_empty());

    producer.complete(&request).unwrap();
    assert_eq!(
        consumer.ready(None, 1).unwrap(),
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
    assert!(consumer.ready(None, 1).unwrap().is_empty());
    assert!(
        consumer
            .claim(&waits.id, &reader, 60_000)
            .unwrap()
            .is_none()
    );
}
