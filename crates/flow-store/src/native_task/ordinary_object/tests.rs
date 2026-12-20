use super::*;
use crate::{native_artifacts::LocalArtifacts, test_scratch::Scratch};
use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    ordinary_object::CodecId,
    result_bundle::{ProposedOutcome, ReturnValue},
};
use std::{collections::BTreeMap, sync::mpsc, thread, time::Instant};

mod checkpoint_reentry;
mod linked_retry;
mod process_loss;
mod schedule;

#[test]
fn checkpoint_admission_pins_rollback_and_reentry_keep_exact_object_authority() {
    use flow_core::worker_policy::{DefinitionRevision, WorkerFacts};
    use std::time::Duration;

    let scratch = Scratch::new("object-checkpoint-authority");
    let mut store =
        SqliteTaskStore::initialize(&scratch.path().join("tasks.db"), local_preview::NAMESPACE)
            .unwrap();
    let objects = plan(16);
    let mut producer = task("producer", &objects);
    let mut consumer = task("consumer", &objects);
    let args = BTreeMap::from([("value".into(), producer.id.task.clone())]);
    producer.inputs = local_preview::input_bindings_digest(&BTreeMap::new()).unwrap();
    consumer.inputs = local_preview::input_bindings_digest(&args).unwrap();
    let inputs = BTreeMap::from([
        (producer.id.task.clone(), BTreeMap::new()),
        (consumer.id.task.clone(), args),
    ]);
    let parents = [producer.id.task.clone()];
    let tasks = [submission(&producer, &[]), submission(&consumer, &parents)];
    let bindings = [&producer, &consumer]
        .into_iter()
        .map(|task| {
            (
                task.id.task.clone(),
                TaskPlacement {
                    runtime: None,
                    task: task.id.task.clone(),
                    capabilities: Default::default(),
                },
            )
        })
        .collect();
    let policy = |slot: &str| PolicySnapshot {
        tasks: [producer.id.task.clone(), consumer.id.task.clone()].into(),
        workers: BTreeMap::from([(
            slot.into(),
            WorkerFacts {
                slot: slot.into(),
                supported: [&producer, &consumer]
                    .into_iter()
                    .map(|task| DefinitionRevision {
                        task: task.id.task.clone(),
                        revision: task.definition.clone(),
                    })
                    .collect(),
                ..WorkerFacts::default()
            },
        )]),
        ..PolicySnapshot::default()
    };
    let pinned_graph = (&objects, &inputs, &consumer.id);
    let (revision, initial) = store
        .configure_local_object_checkpoint_placement(
            &tasks,
            &bindings,
            None,
            &policy("initial"),
            pinned_graph,
        )
        .unwrap();
    let worker = &initial["initial"];
    let admitted = store
        .claim(&producer.id, worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let bytes = b"object bytes";
    let cas = LocalArtifacts::initialize(scratch.path(), local_preview::NAMESPACE).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let reference = cas.install(bytes.as_slice(), 16, deadline).unwrap();
    let (original, bundle) = success(&admitted.fence, ReturnValue::Artifact(reference));
    store
        .complete_local_bundle(&original, &bundle, &cas, 16, deadline)
        .unwrap();

    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_input AFTER INSERT ON ordinary_deferral_input
         BEGIN SELECT RAISE(ABORT, 'pin write fault'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.claim(&consumer.id, worker, MAX_LEASE_MS),
        Err(CommandError::Sqlite(_))
    ));
    assert!(
        store
            .conn
            .query_row(
                "SELECT NOT EXISTS (SELECT 1 FROM ordinary_deferral_input)
            AND NOT EXISTS (SELECT 1 FROM attempt WHERE task = 'consumer')",
                [],
                |r| r.get::<_, bool>(0),
            )
            .unwrap()
    );
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_input")
        .unwrap();
    let first = store
        .claim(&consumer.id, worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(first.fence.epoch, 1);
    assert_eq!(first.predecessors[0].commit, original.commit);
    let pins: Vec<u8> = store
        .conn
        .query_row(
            "SELECT pins FROM ordinary_deferral_input WHERE attempt = ?1",
            [&first.fence.attempt],
            |r| r.get(0),
        )
        .unwrap();

    const CHECKPOINT: &[u8] = br#"{"done":false}"#;
    let mut wrong_owner = first.fence.clone();
    wrong_owner.worker_incarnation = store.register_worker("unenrolled").unwrap();
    assert!(
        store
            .defer_ordinary_preview(&wrong_owner, 1200, CHECKPOINT)
            .is_err()
    );
    assert!(
        store
            .conn
            .execute("UPDATE ordinary_deferral_input SET pins = pins", [])
            .is_err()
    );
    let mut crossed: serde_json::Value = serde_json::from_slice(&pins).unwrap();
    crossed[0]["artifact"]["blob_digest"] = blob_digest(b"different bytes").into();
    store
        .conn
        .execute_batch("DROP TRIGGER ordinary_deferral_input_no_update")
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE ordinary_deferral_input SET pins = ?1",
            [serde_json::to_vec(&crossed).unwrap()],
        )
        .unwrap();
    assert!(
        store
            .defer_ordinary_preview(&first.fence, 1200, CHECKPOINT)
            .is_err()
    );
    assert!(
        store
            .lookup_ordinary_deferral(&consumer.id)
            .unwrap()
            .is_none()
    );
    store
        .conn
        .execute("UPDATE ordinary_deferral_input SET pins = ?1", [&pins])
        .unwrap();

    let ack = store
        .defer_ordinary_preview(&first.fence, 1200, CHECKPOINT)
        .unwrap();
    assert_eq!(ack.writer, first.fence);
    assert!(
        store
            .claim_deferred_ordinary_preview(&consumer.id, worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let cut = store
        .verify_local_object_checkpoint_placement(
            &tasks,
            &bindings,
            revision,
            &objects,
            &consumer.id,
        )
        .unwrap();
    store
        .conn
        .execute_batch(
            "DROP TRIGGER ordinary_deferral_input_no_delete;
             DROP TRIGGER ordinary_deferral_input_first_claim;
             DELETE FROM ordinary_deferral_input;",
        )
        .unwrap();
    assert!(
        store
            .verify_local_object_checkpoint_placement(
                &tasks,
                &bindings,
                revision,
                &objects,
                &consumer.id,
            )
            .is_err()
    );
    assert!(
        store
            .configure_local_object_checkpoint_placement(
                &tasks,
                &bindings,
                Some((revision, &cut)),
                &policy("replacement"),
                pinned_graph,
            )
            .is_err()
    );
    assert_eq!(store.local_preview_placement_revision().unwrap(), Some(1));
    assert_eq!(
        store.lookup(&original.commit).unwrap().unwrap().completion,
        original
    );
    store
        .conn
        .execute(
            "INSERT INTO ordinary_deferral_input VALUES (?1, ?2)",
            params![first.fence.attempt, &pins],
        )
        .unwrap();

    let (replacement, workers) = store
        .configure_local_object_checkpoint_placement(
            &tasks,
            &bindings,
            Some((revision, &cut)),
            &policy("replacement"),
            pinned_graph,
        )
        .unwrap();
    assert_eq!((revision, replacement), (1, 2));
    assert!(
        store
            .claim_deferred_ordinary_preview(&consumer.id, &workers["replacement"], MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let stop = Instant::now() + Duration::from_secs(4);
    while now(&store.conn).unwrap() < ack.eligible_at_ms {
        assert!(Instant::now() < stop);
        thread::sleep(Duration::from_millis(2));
    }
    store
        .conn
        .execute("DELETE FROM ordinary_deferral_input", [])
        .unwrap();
    assert!(
        store
            .claim_deferred_ordinary_preview(&consumer.id, &workers["replacement"], MAX_LEASE_MS)
            .is_err()
    );
    assert_eq!(
        read_invocation(&store.conn, &consumer.id)
            .unwrap()
            .unwrap()
            .epoch,
        1
    );
    store
        .conn
        .execute(
            "INSERT INTO ordinary_deferral_input VALUES (?1, ?2)",
            params![first.fence.attempt, &pins],
        )
        .unwrap();
    assert!(
        store
            .claim_deferred_ordinary_preview(&consumer.id, worker, MAX_LEASE_MS)
            .is_err()
    );
    let (next, bytes) = store
        .claim_deferred_ordinary_preview(&consumer.id, &workers["replacement"], MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(next.fence.epoch, 2);
    assert_ne!(next.fence.attempt, first.fence.attempt);
    assert_eq!(next.predecessors, first.predecessors);
    assert_eq!(bytes, CHECKPOINT);
    assert_eq!(
        store.lookup(&original.commit).unwrap().unwrap().completion,
        original
    );
}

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
    let mut objects = plan(4);
    *objects.outputs.get_mut("producer").unwrap() = ObjectCodec {
        id: CodecId::Json,
        version: 1,
        max_bytes: 4,
        module: None,
    };
    let producer = task("producer", &objects);
    let mut graph = [submission(&producer, &[])];
    let retry = RetryPolicy::fixed(60_000);
    graph[0].retry = Some(retry);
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
    assert_eq!(
        store.ready(None, 64).unwrap().ready,
        std::slice::from_ref(&producer.id)
    );
    let worker = store.register_worker("worker").unwrap();
    let fence = store
        .claim(&producer.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap()
        .fence;
    assert!(store.record_preview_retry(&fence).unwrap());
    assert!(store.record_preview_retry(&fence).unwrap()); // exact acknowledgment replay
    assert!(store.ready(None, 64).unwrap().ready.is_empty());
    assert!(
        store
            .claim(&producer.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let read = SqliteTaskStore::open_read_only(&path).unwrap();
    read.verify_local_object_plan(&graph, &objects).unwrap();
    // A retried object graph can be a linked source, but a task waiting for
    // its retry has neither an accepted outcome nor a failure barrier.
    assert!(matches!(
        read.prepare_local_preview_selection(
            &graph,
            &["producer".into()],
            false,
            false,
            Some(&objects)
        ),
        Err(local_preview::PreviewRerunError::Uncertain(task)) if task == "producer"
    ));
    assert!(matches!(
        read.local_preview_snapshot().unwrap()[0].state,
        local_preview::TaskState::RetryWaiting { .. }
    ));
    for changed in [None, Some(RetryPolicy::fixed(1))] {
        graph[0].retry = changed;
        assert!(matches!(
            read.verify_local_object_plan(&graph, &objects),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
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
fn object_acceptance_resolves_lost_ack_on_the_original_fence() {
    let scratch = Scratch::new("ordinary-object-completion-faults");
    let path = scratch.path().join("tasks.db");
    let mut writer = SqliteTaskStore::initialize(&path, local_preview::NAMESPACE).unwrap();
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let cas = LocalArtifacts::initialize(scratch.path(), local_preview::NAMESPACE).unwrap();
    let objects = plan(4096);
    let producer = task("producer", &objects);
    let consumer = task("consumer", &objects);
    let parents = [producer.id.task.clone()];
    writer
        .submit_local_object_plan(
            &[submission(&producer, &[]), submission(&consumer, &parents)],
            &objects,
        )
        .unwrap();
    let worker = writer.register_worker("producer-worker").unwrap();
    let recovery_worker = peer.register_worker("recovery-worker").unwrap();
    let admitted = writer
        .claim(&producer.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let timeout = Duration::from_secs(15);
    let deadline = || Instant::now() + timeout;
    // Stand in for already-prepared body output. Below, recovery uses only
    // this exact metadata envelope; the store never executes the body.
    let reference = cas.install(&b"object"[..], 4096, deadline()).unwrap();
    let (request, bundle) = success(&admitted.fence, ReturnValue::Artifact(reference));
    let assert_unpublished = |peer: &SqliteTaskStore| {
        assert_eq!(peer.lookup(&request.commit).unwrap(), None);
        assert!(peer.lookup_bundle(&request.commit).unwrap().is_none());
        assert!(peer.pending_outcomes(64).unwrap().is_empty());
        assert!(peer.ready(None, 64).unwrap().ready.is_empty());
    };

    // Veto the real COMMIT after acceptance has staged its writes. The
    // SQLite commit-hook error establishes rollback, not the receipt miss.
    writer.conn.commit_hook(Some(|| true)).unwrap();
    assert!(matches!(
        writer.complete_local_bundle(&request, &bundle, &cas, 4096, deadline()),
        Err(CommandError::Sqlite(rusqlite::Error::SqliteFailure(error, _)))
            if error.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_COMMITHOOK
    ));
    writer.conn.commit_hook(None::<fn() -> bool>).unwrap();
    assert_unpublished(&peer);
    for id in [&producer.id, &consumer.id] {
        assert!(
            peer.claim(id, &recovery_worker, MAX_LEASE_MS)
                .unwrap()
                .is_none()
        );
    }

    let (at_commit, precommit) = mpsc::channel();
    let (allow_commit, commit_permitted) = mpsc::channel();
    let (committed, before_ack) = mpsc::channel();
    let (lose_ack, ack_lost) = mpsc::channel();
    writer
        .conn
        .commit_hook(Some(move || {
            at_commit.send(()).is_err() || commit_permitted.recv_timeout(timeout).is_err()
        }))
        .unwrap();
    peer.conn.busy_timeout(Duration::ZERO).unwrap();
    let expected = Receipt {
        completion: request.clone(),
    };
    thread::scope(|scope| {
        let (sent_request, sent_bundle, artifacts) = (&request, &bundle, &cas);
        let accept = scope.spawn(move || {
            // Test-only response wrapper: commit via production, then drop
            // the successful reply without delivering a receipt or a rejection.
            let _reply = writer
                .complete_local_bundle(sent_request, sent_bundle, artifacts, 4096, deadline())
                .unwrap();
            committed.send(()).unwrap();
            ack_lost.recv_timeout(timeout).unwrap();
        });
        // Release both waits on unwind, before the scope joins the writer.
        let (allow_commit, lose_ack) = (allow_commit, lose_ack);
        precommit.recv_timeout(timeout).unwrap();
        // The first call can still commit. Unlike the veto above, this miss
        // establishes neither rollback nor permission to rerun the producer.
        assert_unpublished(&peer);
        assert!(matches!(
            peer.complete_local_bundle(&request, &bundle, &cas, 4096, deadline()),
            Err(CommandError::Sqlite(rusqlite::Error::SqliteFailure(error, _)))
                if error.code == rusqlite::ErrorCode::DatabaseBusy
        ));
        allow_commit.send(()).unwrap();
        before_ack.recv_timeout(timeout).unwrap();

        // The outbox and downstream admission need the commit, not the
        // producer's acknowledgement of it.
        assert_eq!(
            peer.pending_outcomes(64).unwrap(),
            std::slice::from_ref(&request.commit)
        );
        let dependent = peer
            .claim(&consumer.id, &recovery_worker, MAX_LEASE_MS)
            .unwrap()
            .unwrap();
        assert_eq!(
            dependent.predecessors,
            [PredecessorEvidence {
                task: producer.id.task.clone(),
                commit: request.commit.clone(),
                outcome: request.outcome.clone(),
            }]
        );
        lose_ack.send(()).unwrap();
        accept.join().unwrap();
    });

    assert_eq!(
        peer.lookup(&request.commit).unwrap(),
        Some(expected.clone())
    );
    let retained = peer.lookup_bundle(&request.commit).unwrap().unwrap();
    assert_eq!(retained.canonical_bytes(), bundle.canonical_bytes());
    assert!(peer.acknowledge_outcome(&request.commit).unwrap());
    assert_eq!(
        peer.complete_local_bundle(&request, &bundle, &cas, 0, Instant::now())
            .unwrap(),
        expected
    );
    assert!(
        peer.pending_outcomes(64).unwrap().is_empty(),
        "replay must not re-enqueue delivery"
    );
    let mut changed = request.clone();
    changed.fence.worker_incarnation = recovery_worker.clone();
    assert!(matches!(
        peer.complete_local_bundle(&changed, &bundle, &cas, 0, Instant::now()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    // Historical replay is not renewed authority for the spent fence.
    let mut late = request.clone();
    late.commit = "late-object-commit".into();
    assert!(matches!(
        peer.complete_local_bundle(&late, &bundle, &cas, 4096, deadline()),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(peer.lookup(&late.commit).unwrap(), None);
    assert_eq!(peer.lookup(&request.commit).unwrap(), Some(expected));
    assert!(
        peer.claim(&producer.id, &recovery_worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let producer_attempts: u32 = peer
        .conn
        .query_row(
            "SELECT count(*) FROM attempt WHERE task = ?1",
            [&producer.id.task],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(producer_attempts, 1);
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
    assert!(!store.record_preview_retry(&root).unwrap());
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
    // The managed-object recovery route accepts only receipts committed by
    // the installed preview (`local:<attempt>`); this native commit is not one.
    assert!(
        SqliteTaskStore::copy_local_preview(&path, &target, &store.deployment.incarnation, None)
            .is_err()
    );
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
