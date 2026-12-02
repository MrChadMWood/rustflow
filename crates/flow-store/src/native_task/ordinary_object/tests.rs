use super::*;
use crate::{native_artifacts::LocalArtifacts, test_scratch::Scratch};
use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    ordinary_object::CodecId,
    result_bundle::{ProposedOutcome, ReturnValue},
};
use std::{collections::BTreeMap, time::Instant};

fn plan(max_bytes: u64) -> ObjectPlan {
    ObjectPlan {
        outputs: BTreeMap::from([(
            "producer".into(),
            ObjectCodec {
                id: CodecId::Custom,
                version: 3,
                max_bytes,
                module: Some("worker.codec".into()),
            },
        )]),
    }
}

fn task(name: &str, plan: &ObjectPlan) -> Invocation {
    let revision = blob_digest(b"ordinary object graph");
    Invocation {
        id: InvocationId {
            run: local_preview::RUN.into(),
            revision: revision.clone(),
            task: name.into(),
        },
        definition: revision,
        inputs: blob_digest(name.as_bytes()),
        output_contract: plan.digest(),
        loss_policy: LossPolicy::Hold,
    }
}

fn submission<'a>(invocation: &'a Invocation, predecessors: &'a [String]) -> PreviewSubmission<'a> {
    PreviewSubmission {
        invocation,
        predecessors,
        retry: None,
    }
}

fn success(fence: &Fence, returned: ReturnValue) -> (Completion, ResultBundle) {
    let bundle = ResultBundle::new(
        local_preview::NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(returned),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = Completion {
        fence: fence.clone(),
        commit: format!("preview:{}", fence.attempt),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    (completion, bundle)
}

#[test]
fn object_descriptor_insert_and_invocations_commit_together() {
    let scratch = Scratch::new("ordinary-object-atomic-submit");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, local_preview::NAMESPACE).unwrap();
    let objects = plan(4);
    let producer = task("producer", &objects);
    let graph = [submission(&producer, &[])];
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER reject_plan BEFORE INSERT ON preview_object_plan
         BEGIN SELECT RAISE(ABORT, 'test refusal'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.submit_local_object_plan(&graph, &objects),
        Err(CommandError::Sqlite(_))
    ));
    assert!(store.ready(None, 64).unwrap().ready.is_empty());
    assert!(!predecessors::object_graph(&store.conn).unwrap());
    store
        .conn
        .execute_batch("DROP TRIGGER reject_plan")
        .unwrap();
    store.submit_local_object_plan(&graph, &objects).unwrap();
    assert_eq!(store.ready(None, 64).unwrap().ready, [producer.id]);
}

#[test]
fn object_and_scalar_share_native_acceptance_and_exact_resume() {
    let scratch = Scratch::new("ordinary-object-acceptance");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, local_preview::NAMESPACE).unwrap();
    let cas = LocalArtifacts::initialize(scratch.path(), local_preview::NAMESPACE).unwrap();
    let objects = plan(4096);
    let producer = task("producer", &objects);
    let consumer = task("consumer", &objects);
    let parents = [producer.id.task.clone()];
    let graph = [submission(&producer, &[]), submission(&consumer, &parents)];
    store.submit_local_object_plan(&graph, &objects).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let root = store
        .claim(&producer.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap()
        .fence;
    assert!(
        store
            .claim(&consumer.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );

    let (wrong, scalar) = success(&root, ReturnValue::Null);
    assert!(matches!(
        store.complete_bundle(&wrong, &scalar),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(matches!(
        store.complete(&wrong),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let deadline = Instant::now() + Duration::from_secs(5);
    let missing = ArtifactRef::local(local_preview::NAMESPACE, &blob_digest(b"absent"), 4).unwrap();
    let (wrong, bundle) = success(&root, ReturnValue::Artifact(missing));
    assert!(matches!(
        store.complete_local_bundle(&wrong, &bundle, &cas, 32, deadline),
        Err(CommandError::Artifact(_))
    ));
    let too_big = cas
        .install([b'x'; 4097].as_slice(), 4097, deadline)
        .unwrap();
    let (wrong, bundle) = success(&root, ReturnValue::Artifact(too_big));
    assert!(matches!(
        store.complete_local_bundle(&wrong, &bundle, &cas, 8192, deadline),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(store.pending_outcomes(64).unwrap().is_empty());

    let reference = cas
        .install([b'x'; 4096].as_slice(), 4096, deadline)
        .unwrap();
    let (request, bundle) = success(&root, ReturnValue::Artifact(reference.clone()));
    let receipt = store
        .complete_local_bundle(&request, &bundle, &cas, 8192, deadline)
        .unwrap();
    assert_eq!(
        store
            .complete_local_bundle(&request, &bundle, &cas, 0, Instant::now())
            .unwrap(),
        receipt
    );
    assert!(matches!(
        store.complete(&request),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        store.pending_outcomes(64).unwrap(),
        std::slice::from_ref(&request.commit)
    );

    let dependent = store
        .claim(&consumer.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(dependent.predecessors[0].commit, request.commit);
    assert_eq!(dependent.predecessors[0].outcome, request.outcome);
    let (wrong, bundle) = success(&dependent.fence, ReturnValue::Artifact(reference));
    assert!(matches!(
        store.complete_local_bundle(&wrong, &bundle, &cas, 32, deadline),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let (request, bundle) = success(&dependent.fence, ReturnValue::Bool(false));
    store.complete_bundle(&request, &bundle).unwrap();
    let read = SqliteTaskStore::open_read_only(&path).unwrap();
    read.verify_local_object_plan(&graph, &objects).unwrap();
    let changed = plan(4097);
    let changed_root = task("producer", &changed);
    let changed_child = task("consumer", &changed);
    let edited = [
        submission(&changed_root, &[]),
        submission(&changed_child, &parents),
    ];
    assert!(matches!(
        read.verify_local_object_plan(&edited, &changed),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let without_edge = [submission(&producer, &[]), submission(&consumer, &[])];
    assert!(matches!(
        read.verify_local_object_plan(&without_edge, &objects),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let snapshots = read.local_preview_snapshot().unwrap();
    assert!(matches!(
        &snapshots[0].state,
        local_preview::TaskState::Succeeded { .. }
    ));
    assert!(
        matches!(&snapshots[1].state, local_preview::TaskState::ObjectSucceeded { codec, .. }
            if codec == &objects.outputs["producer"])
    );
}

#[test]
fn object_failure_is_fixed_passive_and_graph_is_closed() {
    let scratch = Scratch::new("ordinary-object-failure");
    let path = scratch.path().join("tasks.db");
    let target = scratch.path().join("copy.db");
    let mut store = SqliteTaskStore::initialize(&path, local_preview::NAMESPACE).unwrap();
    let objects = plan(4);
    let producer = task("producer", &objects);
    let graph = [submission(&producer, &[])];
    store.submit_local_object_plan(&graph, &objects).unwrap();
    for extra in [&producer, &task("extra", &objects)] {
        assert!(matches!(
            store.submit(extra),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    assert!(
        store
            .conn
            .execute("UPDATE preview_object_plan SET digest = digest", [])
            .is_err()
    );
    assert!(
        store
            .conn
            .execute("DELETE FROM preview_object_plan", [])
            .is_err()
    );
    let worker = store.register_worker("worker").unwrap();
    let root = store
        .claim(&producer.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap()
        .fence;
    assert!(store.record_preview_retry(&root).is_err());
    let mut failure = Completion {
        fence: root,
        commit: "object-failure".into(),
        status: OutcomeStatus::Failed,
        outcome: blob_digest(b"unknown failure"),
    };
    assert!(matches!(
        store.complete(&failure),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    failure.outcome = ObjectFailure::Decode.digest();
    let receipt = store.complete(&failure).unwrap();
    assert_eq!(store.complete(&failure).unwrap(), receipt);
    store.deactivate().unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert!(matches!(&reader.local_preview_snapshot().unwrap()[0].state,
        local_preview::TaskState::ObjectFailed { worker: actual, stage: ObjectFailure::Decode } if *actual == worker));
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &target),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        SqliteTaskStore::copy_local_preview(&path, &target, &store.deployment.incarnation, None),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(!target.exists());
    assert!(matches!(
        store.activate_restored(),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.verify_local_object_plan(&graph, &objects),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
}
