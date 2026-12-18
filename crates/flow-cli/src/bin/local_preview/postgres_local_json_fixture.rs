//! Consumer fixture for the ordinary PostgreSQL local-CAS path.

use super::{PreviewStore, SocketEndpoint};
use crate::runner::{
    AttemptResult, Error, Graph, Launch, Mode, Preparation, Publication, child, execute, finish,
    object_reference, run, run_postgres_bound, wire::Plan,
};
use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{Completion, OutcomeStatus, TaskCommands},
    ordinary_object::{ObjectFailure, ObjectPlan},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::local_preview::{NAMESPACE, TaskSnapshot, TaskState},
};
use flow_store_postgres::{Error as PgError, PostgresTasks};
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Instant};

#[test]
#[ignore = "requires fresh socket-only PG databases and a stock Python with the source SDK"]
fn postgres_local_json_exact_consumer() {
    let base = SocketEndpoint::from_env().unwrap();
    let python = PathBuf::from(std::env::var_os("RF_PG_JSON_PYTHON").unwrap());
    let root = PathBuf::from(std::env::var_os("RF_PG_JSON_FIXTURE_ROOT").unwrap());
    assert!(python.is_absolute() && root.is_absolute());
    let source = r#"
from flow_sdk.local import task

@task(output_codec={"id":"json","version":1,"max_bytes":256})
def producer():
    return False

@task(inputs={"value":"producer"}, output_codec={"id":"json","version":1,"max_bytes":8192})
def consumer(value):
    assert value is False
    return {"from_producer": value, "null": None, "payload": "x" * 4096}
"#;
    let codec = serde_json::json!({"id":"json","version":1,"max_bytes":256});
    let plan = serde_json::json!({
        "version": 1, "source": source, "artifacts": true, "tasks": [
            {"name": "producer", "inputs": {}, "output_codec": codec},
            {"name": "consumer", "inputs": {"value": "producer"},
             "output_codec": {"id":"json","version":1,"max_bytes":8192}}
        ]
    })
    .to_string();
    let plan = Plan::read(plan.as_bytes()).unwrap();
    child::verify_declarations(&python, &plan).unwrap();
    let graph = Graph::new_postgres_local_json(&plan).unwrap();
    let objects = graph.objects.as_ref().unwrap();

    check_shared_provider(&base, &Graph::new(&plan).unwrap(), &graph, objects);
    fs::write(root.join("json_shared.py"), source).unwrap();

    let endpoint = base.for_target_database("json_run").unwrap();
    let run_path = root.join("json_run");
    fs::create_dir(&run_path).unwrap();
    fs::set_permissions(&run_path, fs::Permissions::from_mode(0o700)).unwrap();
    let cas = LocalArtifacts::initialize(&run_path, NAMESPACE).unwrap();
    assert_eq!(
        run(
            endpoint.initialize().unwrap(),
            Mode::Run,
            Launch::new(2, None, None),
            &graph,
            Some((&cas).into()),
            |store, workers| run_postgres_bound(
                &endpoint,
                store,
                &python,
                workers,
                &graph,
                None,
                Some((&cas).into()),
            ),
        )
        .unwrap(),
        0
    );
    fs::rename(&run_path, run_path.with_extension("offline")).unwrap();
    let mut reader = endpoint.connect(true).unwrap();
    let snapshot = flow_store_postgres::PostgresTasks::inspect_local_preview(&mut reader).unwrap();
    assert_snapshot(&snapshot.tasks, objects, "json_exact");

    for case in ["json_exact", "json_corrupt", "json_stale"] {
        let endpoint = base.for_target_database(case).unwrap();
        let path = root.join(case);
        fs::create_dir(&path).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
        let cas = LocalArtifacts::initialize(&path, NAMESPACE).unwrap();
        let mut store = endpoint.initialize().unwrap();
        // No native mutations for an invalid descriptor (trusted pickle has
        // only version 1), even with an otherwise well-formed graph and the
        // exact matching invocation output pins.
        let mut excluded = objects.clone();
        let producer = excluded.outputs.get_mut("producer").unwrap();
        producer.id = flow_model::ordinary_object::CodecId::Pickle;
        producer.version = 2;
        let mut excluded_invocations: Vec<_> = graph
            .entries
            .iter()
            .map(|entry| entry.invocation.clone())
            .collect();
        for invocation in &mut excluded_invocations {
            invocation.output_contract =
                flow_store_postgres::PostgresTasks::local_json_output_contract(&excluded);
        }
        let excluded_tasks: Vec<_> = graph
            .submissions()
            .into_iter()
            .zip(&excluded_invocations)
            .map(
                |(task, invocation)| flow_model::preview_submission::PreviewSubmission {
                    invocation,
                    ..task
                },
            )
            .collect();
        assert!(
            PreviewStore::submit_local_preview_plan(
                &mut store,
                &excluded_tasks,
                None,
                &Default::default(),
                &Default::default(),
                Some(&excluded),
                None,
            )
            .is_err()
        );
        PreviewStore::submit_local_preview_plan(
            &mut store,
            &graph.submissions(),
            None,
            &Default::default(),
            &Default::default(),
            Some(objects),
            None,
        )
        .unwrap();
        assert!(
            store
                .verify_shared_object_plan(&graph.submissions(), objects)
                .is_err()
        );
        let producer = graph
            .entries
            .iter()
            .find(|e| e.task.name == "producer")
            .unwrap();
        let consumer = graph
            .entries
            .iter()
            .find(|e| e.task.name == "consumer")
            .unwrap();
        let worker = store.register_worker("pg-json-producer").unwrap();
        let started = Instant::now();
        let claim = store
            .claim(&producer.invocation.id, &worker, child::LEASE_MS)
            .unwrap()
            .unwrap();
        let AttemptResult::Finished(value, limit) = execute(
            &store,
            child::Launch::Direct(&python),
            producer,
            &claim,
            Preparation::Legacy(started),
            Some((&cas).into()),
            Some(objects),
        )
        .unwrap() else {
            panic!("stock encoder did not return a staged object");
        };
        let ReturnValue::Artifact(reference) = &value else {
            panic!("not an object");
        };
        let blob = path
            .join(NAMESPACE)
            .join(reference.local_blob_name().unwrap());
        assert_bytes(reference, &blob, b"false");
        let producer_commit = format!("local:{}", claim.fence.attempt);
        if case == "json_stale" {
            let mut controller = endpoint.open_worker(store.deployment()).unwrap();
            controller.cancel(&claim.fence.invocation).unwrap();
            assert!(matches!(
                finish(
                    &mut store,
                    &claim,
                    Some(value),
                    None,
                    Some((&cas).into()),
                    limit,
                    Publication::Legacy(started)
                ),
                Err(Error::CompletionStale)
            ));
            assert!(store.lookup(&producer_commit).unwrap().is_none());
            assert!(
                store
                    .claim(&consumer.invocation.id, &worker, child::LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            continue;
        }
        finish(
            &mut store,
            &claim,
            Some(value),
            None,
            Some((&cas).into()),
            limit,
            Publication::Legacy(started),
        )
        .unwrap();
        let snapshot = store
            .verify_local_json_plan(&graph.submissions(), objects)
            .unwrap();
        assert!(snapshot.iter().any(|row| {
            row.name == "producer" && matches!(row.state, TaskState::ObjectSucceeded { .. })
        }));
        assert!(
            snapshot
                .iter()
                .any(|row| { row.name == "consumer" && matches!(row.state, TaskState::Queued) })
        );
        // Keep the provider, revision, canonical descriptor and task set all
        // identical. A changed per-invocation binding pin must still refuse.
        let mut changed = consumer.invocation.clone();
        changed.inputs = blob_digest(b"not-the-original-binding");
        let mut changed_tasks = graph.submissions();
        changed_tasks
            .iter_mut()
            .find(|task| task.invocation.id == changed.id)
            .unwrap()
            .invocation = &changed;
        assert!(matches!(
            store.verify_local_json_plan(&changed_tasks, objects),
            Err(PgError::Rejected(
                flow_model::native_task::Rejection::Conflict
            ))
        ));
        let mut consumer_store = endpoint.open_worker(store.deployment()).unwrap();
        let worker = consumer_store.register_worker("pg-json-consumer").unwrap();
        let started = Instant::now();
        let consumer_claim = consumer_store
            .claim(&consumer.invocation.id, &worker, child::LEASE_MS)
            .unwrap()
            .unwrap();
        let receipt = store.lookup(&producer_commit).unwrap().unwrap();
        let bundle = store.lookup_bundle(&producer_commit).unwrap().unwrap();
        assert_eq!(receipt.completion.fence, claim.fence);
        assert_eq!(receipt.completion.outcome, bundle.outcome_digest());
        assert_eq!(consumer_claim.predecessors.len(), 1);
        assert_eq!(consumer_claim.predecessors[0].commit, producer_commit);
        assert_eq!(
            consumer_claim.predecessors[0].outcome,
            receipt.completion.outcome
        );
        if case == "json_corrupt" {
            let mut admin = endpoint.connect(false).unwrap();
            let (digest, tagged) = retained_plan(&mut admin);
            let descriptor = serde_json::to_vec(objects).unwrap();
            assert_eq!(tagged, tagged_plan(&descriptor));
            assert_eq!(digest, blob_digest(&tagged));
            assert_ne!(digest, shared_digest(&descriptor));
            assert!(
                graph
                    .entries
                    .iter()
                    .all(|e| e.invocation.output_contract == digest)
            );
            let failed = Completion {
                fence: consumer_claim.fence.clone(),
                commit: format!("local:{}", consumer_claim.fence.attempt),
                outcome: ObjectFailure::InputRead.digest(),
                status: OutcomeStatus::Failed,
            };
            // Even a failure without provider-bearing result metadata must
            // not be accepted if the retained local tag is stripped.
            change_plan(&mut admin, &digest, &descriptor);
            assert!(matches!(
                consumer_store.complete(&failed),
                Err(PgError::Invariant)
            ));
            assert!(consumer_store.lookup(&failed.commit).unwrap().is_none());
            change_plan(&mut admin, &digest, &tagged);
            // Same length, valid JSON, wrong digest: no fallback to Python decoding.
            fs::set_permissions(&blob, fs::Permissions::from_mode(0o600)).unwrap();
            fs::write(&blob, b" true").unwrap();
        }
        let result = execute(
            &consumer_store,
            child::Launch::Direct(&python),
            consumer,
            &consumer_claim,
            Preparation::Legacy(started),
            Some((&cas).into()),
            Some(objects),
        )
        .unwrap();
        let (value, stage, limit) = match result {
            AttemptResult::Finished(value, limit) if case == "json_exact" => {
                (Some(value), None, limit)
            }
            AttemptResult::Failed(Some(stage))
                if case == "json_corrupt" && stage == ObjectFailure::InputRead.into() =>
            {
                (None, Some(stage), None)
            }
            _ => panic!("unexpected consumer result for {case}"),
        };
        finish(
            &mut consumer_store,
            &consumer_claim,
            value,
            stage,
            Some((&cas).into()),
            limit,
            Publication::Legacy(started),
        )
        .unwrap();
        let consumer_commit = format!("local:{}", consumer_claim.fence.attempt);
        let accepted = consumer_store.lookup(&consumer_commit).unwrap().unwrap();
        assert_eq!(accepted.completion.fence, consumer_claim.fence);
        if case == "json_exact" {
            assert_eq!(accepted.completion.status, OutcomeStatus::Succeeded);
            let observed = consumer_store
                .lookup_bundle(&consumer_commit)
                .unwrap()
                .unwrap();
            let reference = object_reference(&observed).unwrap();
            let path = path
                .join(NAMESPACE)
                .join(reference.local_blob_name().unwrap());
            let expected = format!(
                r#"{{"from_producer":false,"null":null,"payload":"{}"}}"#,
                "x".repeat(4096),
            );
            assert_bytes(reference, &path, expected.as_bytes());
        } else {
            assert_eq!(accepted.completion.status, OutcomeStatus::Failed);
            assert_eq!(
                accepted.completion.outcome,
                ObjectFailure::InputRead.digest()
            );
            assert!(
                consumer_store
                    .lookup_bundle(&consumer_commit)
                    .unwrap()
                    .is_none()
            );
        }

        drop(store);
        drop(consumer_store);
        // Enforce no running engine sessions before a separate passive inspection.
        let mut read_only = endpoint.connect(true).unwrap();
        assert_eq!(read_only.query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()",
            &[],
        ).unwrap().get::<_, i64>(0), 0);
        let away = path.with_extension("offline");
        fs::rename(&path, &away).unwrap();
        let view =
            flow_store_postgres::PostgresTasks::inspect_local_preview(&mut read_only).unwrap();
        assert_eq!(view.object_plan.as_ref(), Some(objects));
        assert!(view.link.is_none() && view.placement_revision.is_none());
        assert_snapshot(&view.tasks, objects, case);
        // Exact metadata replay without the object must not repeat storage I/O.
        let mut reopened = endpoint.open_worker(&claim.fence.deployment).unwrap();
        let absent_cas = LocalArtifacts::open(&away, NAMESPACE).unwrap();
        fs::remove_file(away.join(NAMESPACE).join(blob.file_name().unwrap())).unwrap();
        let replay = reopened
            .complete_local_bundle(
                &receipt.completion,
                &bundle,
                &absent_cas,
                256,
                Instant::now(), // no time or bytes are available to re-verify
            )
            .unwrap();
        assert_eq!(replay.completion, receipt.completion);
        if case == "json_corrupt" {
            assert_eq!(reopened.complete(&accepted.completion).unwrap(), accepted);
            let mut admin = endpoint.connect(false).unwrap();
            let (digest, tagged) = retained_plan(&mut admin);
            let descriptor = serde_json::to_vec(objects).unwrap();
            for substituted_digest in [digest.clone(), shared_digest(&descriptor)] {
                change_plan(&mut admin, &substituted_digest, &descriptor);
                assert!(matches!(
                    PostgresTasks::inspect_local_preview(&mut read_only),
                    Err(PgError::Invariant)
                ));
                assert!(matches!(
                    reopened.complete(&accepted.completion),
                    Err(PgError::Invariant)
                ));
                assert!(matches!(
                    reopened.complete_local_bundle(
                        &receipt.completion,
                        &bundle,
                        &absent_cas,
                        256,
                        Instant::now()
                    ),
                    Err(PgError::Invariant)
                ));
            }
            change_plan(&mut admin, &digest, &tagged);
            assert_eq!(reopened.complete(&accepted.completion).unwrap(), accepted);
        }
        let conflicting = ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Artifact(
                    ArtifactRef::local(NAMESPACE, &blob_digest(b"null"), 4).unwrap(),
                )),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        let mut changed = receipt.completion.clone();
        changed.outcome = conflicting.outcome_digest();
        assert!(matches!(
            reopened.complete_local_bundle(
                &changed,
                &conflicting,
                &absent_cas,
                256,
                Instant::now()
            ),
            Err(flow_store_postgres::Error::Rejected(
                flow_model::native_task::Rejection::Conflict
            ))
        ));
        let mut changed: Completion = receipt.completion.clone();
        changed.commit.push_str(":not-a-replay");
        assert!(
            reopened
                .complete_local_bundle(&changed, &bundle, &absent_cas, 256, Instant::now(),)
                .is_err()
        );
        assert!(reopened.lookup(&changed.commit).unwrap().is_none());
        assert_eq!(
            reopened
                .lookup(&producer_commit)
                .unwrap()
                .unwrap()
                .completion,
            receipt.completion
        );
        assert_snapshot(
            &flow_store_postgres::PostgresTasks::inspect_local_preview(&mut read_only)
                .unwrap()
                .tasks,
            objects,
            case,
        );
    }
}

fn tagged_plan(descriptor: &[u8]) -> Vec<u8> {
    [b"rustflow/pg-local-json/v1\0".as_slice(), descriptor].concat()
}

fn shared_digest(descriptor: &[u8]) -> String {
    blob_digest(
        &[
            b"rustflow/local-preview/object-plan/v1\0".as_slice(),
            descriptor,
        ]
        .concat(),
    )
}

fn retained_plan(client: &mut postgres::Client) -> (String, Vec<u8>) {
    let row = client
        .query_one(
            "SELECT digest, plan FROM flow_native_v1.preview_object_plan WHERE singleton",
            &[],
        )
        .unwrap();
    (row.get(0), row.get(1))
}

fn change_plan(admin: &mut postgres::Client, digest: &str, bytes: &[u8]) {
    // Fault injection into the private fixture only. Normal writers cannot
    // modify the retained row; do not add an application repair path.
    let mut tx = admin.transaction().unwrap();
    tx.batch_execute("SET LOCAL session_replication_role = replica")
        .unwrap();
    assert_eq!(
        tx.execute(
            "UPDATE flow_native_v1.preview_object_plan SET digest=$1, plan=$2 WHERE singleton",
            &[&digest, &bytes],
        )
        .unwrap(),
        1,
    );
    tx.commit().unwrap();
}

fn check_shared_provider(
    base: &SocketEndpoint,
    graph: &Graph<'_>,
    local_graph: &Graph<'_>,
    objects: &ObjectPlan,
) {
    let endpoint = base.for_target_database("json_shared").unwrap();
    let mut store = endpoint.initialize().unwrap();
    // The same codec descriptors but the S3 output pin must not submit
    // under the local-CAS authority even in an empty store.
    assert!(matches!(
        store.submit_local_json_plan(&graph.submissions(), objects),
        Err(PgError::Rejected(
            flow_model::native_task::Rejection::Invalid
        ))
    ));
    store
        .submit_shared_object_plan(&graph.submissions(), objects)
        .unwrap();
    store
        .verify_shared_object_plan(&graph.submissions(), objects)
        .unwrap();
    assert!(matches!(
        store.verify_local_json_plan(&local_graph.submissions(), objects),
        Err(PgError::Rejected(
            flow_model::native_task::Rejection::Conflict
        ))
    ));
    let mut admin = endpoint.connect(false).unwrap();
    let (digest, bytes) = retained_plan(&mut admin);
    assert_eq!(bytes, serde_json::to_vec(objects).unwrap());
    assert_eq!(digest, shared_digest(&bytes));
    let tagged = tagged_plan(&bytes);
    assert!(
        admin
            .execute(
                "UPDATE flow_native_v1.preview_object_plan SET plan=$1 WHERE singleton",
                &[&tagged]
            )
            .is_err()
    );
    let worker = store.register_worker("pg-json-shared").unwrap();
    let claim = store
        .claim(&graph.entries[0].invocation.id, &worker, child::LEASE_MS)
        .unwrap()
        .unwrap();
    let failure = Completion {
        fence: claim.fence,
        commit: "fixture-shared-failure".into(),
        outcome: ObjectFailure::Encode.digest(),
        status: OutcomeStatus::Failed,
    };
    let receipt = store.complete(&failure).unwrap();
    let mut reader = endpoint.connect(true).unwrap();
    assert_eq!(
        PostgresTasks::inspect_local_preview(&mut reader)
            .unwrap()
            .object_plan
            .as_ref(),
        Some(objects)
    );
    for substituted_digest in [digest.clone(), blob_digest(&tagged)] {
        change_plan(&mut admin, &substituted_digest, &tagged);
        assert!(matches!(
            PostgresTasks::inspect_local_preview(&mut reader),
            Err(PgError::Invariant)
        ));
        assert!(matches!(store.complete(&failure), Err(PgError::Invariant)));
    }
    change_plan(&mut admin, &digest, &bytes);
    assert_eq!(store.complete(&failure).unwrap(), receipt);
}

fn assert_bytes(reference: &ArtifactRef, path: &std::path::Path, expected: &[u8]) {
    let bytes = fs::read(path).unwrap();
    assert_eq!(bytes, expected);
    assert_eq!(reference.byte_count(), bytes.len() as u64);
    assert_eq!(reference.blob_digest(), blob_digest(&bytes));
}

fn assert_snapshot(tasks: &[TaskSnapshot], objects: &ObjectPlan, case: &str) {
    assert_eq!(tasks.len(), 2);
    for task in tasks {
        match &task.state {
            TaskState::ObjectSucceeded { codec, .. }
                if task.name == "producer" || case == "json_exact" =>
            {
                assert_eq!(codec, &objects.outputs[&task.name]);
            }
            TaskState::ObjectFailed {
                stage: ObjectFailure::InputRead,
                ..
            } if task.name == "consumer" && case == "json_corrupt" => (),
            _ => panic!("unexpected passive snapshot for {case}: {}", task.name),
        }
    }
}
