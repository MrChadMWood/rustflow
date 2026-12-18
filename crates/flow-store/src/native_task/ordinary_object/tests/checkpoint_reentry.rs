//! A placed `RetrySafe` custom-object consumer re-enters its committed
//! checkpoint after losing a continuation, on a fresh fence and replacement.
use super::*;
use crate::native_task::local_preview::TaskState;
use flow_core::worker_policy::{DefinitionRevision, WorkerFacts};
use std::time::Duration;

fn wait(store: &SqliteTaskStore, at: i64) {
    let stop = Instant::now() + Duration::from_secs(8);
    while now(&store.conn).unwrap() <= at {
        assert!(Instant::now() < stop);
        thread::sleep(Duration::from_millis(2));
    }
}

fn attempts(store: &SqliteTaskStore) -> Vec<(i64, String, i64)> {
    store
        .conn
        .prepare(
            "SELECT epoch, state, placement_revision FROM attempt WHERE task = 'consumer'
             ORDER BY epoch",
        )
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

#[test]
fn lost_object_continuation_reenters_its_pinned_inputs_and_checkpoint() {
    let scratch = Scratch::new("object-checkpoint-reentry");
    let mut store =
        SqliteTaskStore::initialize(&scratch.path().join("tasks.db"), local_preview::NAMESPACE)
            .unwrap();
    let objects = plan(16);
    let mut producer = task("producer", &objects);
    let mut consumer = task("consumer", &objects);
    consumer.loss_policy = LossPolicy::RetrySafe;
    let args = BTreeMap::from([("value".into(), producer.id.task.clone())]);
    producer.inputs = local_preview::input_bindings_digest(&BTreeMap::new()).unwrap();
    consumer.inputs = local_preview::input_bindings_digest(&args).unwrap();
    let inputs = BTreeMap::from([
        (producer.id.task.clone(), BTreeMap::new()),
        (consumer.id.task.clone(), args),
    ]);
    let parents = [producer.id.task.clone()];
    let tasks = [submission(&producer, &[]), submission(&consumer, &parents)];
    let bindings: BTreeMap<_, _> = [&producer, &consumer]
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
    let graph = (&objects, &inputs, &consumer.id);
    // The producer cannot declare RetrySafe in the same plan.
    let mut unsafe_producer = producer.clone();
    unsafe_producer.loss_policy = LossPolicy::RetrySafe;
    assert!(
        store
            .configure_local_object_checkpoint_placement(
                &[
                    submission(&unsafe_producer, &[]),
                    submission(&consumer, &parents)
                ],
                &bindings,
                None,
                &policy("initial"),
                graph,
            )
            .is_err()
    );
    let (revision, initial) = store
        .configure_local_object_checkpoint_placement(
            &tasks,
            &bindings,
            None,
            &policy("initial"),
            graph,
        )
        .unwrap();
    let worker = initial["initial"].clone();
    let admitted = store
        .claim(&producer.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let cas = LocalArtifacts::initialize(scratch.path(), local_preview::NAMESPACE).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let reference = cas
        .install(b"object bytes".as_slice(), 16, deadline)
        .unwrap();
    let (original, bundle) = success(&admitted.fence, ReturnValue::Artifact(reference));
    store
        .complete_local_bundle(&original, &bundle, &cas, 16, deadline)
        .unwrap();
    let first = store
        .claim(&consumer.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    const CHECKPOINT: &[u8] = br#"{"done":false}"#;
    let ack = store
        .defer_ordinary_preview(&first.fence, 1, CHECKPOINT)
        .unwrap();
    wait(&store, ack.eligible_at_ms);

    // Each segment runs under a replacement newer than the previous attempt.
    let replace = |store: &mut SqliteTaskStore, revision: i64, slot: &str| {
        let cut = store
            .verify_local_object_checkpoint_placement(
                &tasks,
                &bindings,
                revision,
                &objects,
                &consumer.id,
            )
            .unwrap();
        let (next, workers) = store
            .configure_local_object_checkpoint_placement(
                &tasks,
                &bindings,
                Some((revision, &cut)),
                &policy(slot),
                graph,
            )
            .unwrap();
        (next, workers[slot].clone())
    };
    let (second, worker) = replace(&mut store, revision, "second");
    let (lost, bytes) = store
        .claim_deferred_ordinary_preview(&consumer.id, &worker, 1)
        .unwrap()
        .unwrap();
    assert_eq!((lost.fence.epoch, bytes.as_slice()), (2, CHECKPOINT));
    wait(&store, lost.lease_until_ms);
    assert_eq!(
        store.recover_expired(&consumer.id).unwrap(),
        Recovery::Ready
    );
    // Not due under the placement revision that lost the segment.
    assert!(
        !store
            .local_preview_deferral_work(&consumer.id)
            .unwrap()
            .continuation_due
    );
    assert!(
        store
            .claim_deferred_ordinary_preview(&consumer.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let (third, worker) = replace(&mut store, second, "third");
    assert_eq!((revision, second, third), (1, 2, 3));
    assert!(
        store
            .local_preview_deferral_work(&consumer.id)
            .unwrap()
            .continuation_due
    );
    let (reentered, bytes) = store
        .claim_deferred_ordinary_preview(&consumer.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!((reentered.fence.epoch, bytes.as_slice()), (3, CHECKPOINT));
    assert_eq!(reentered.predecessors, first.predecessors);
    assert_eq!(reentered.predecessors[0].commit, original.commit);

    let (late, late_bundle) = success(&lost.fence, ReturnValue::Integer(1));
    assert!(matches!(
        store.complete_bundle(&late, &late_bundle),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let (done, done_bundle) = success(&reentered.fence, ReturnValue::Integer(-7));
    store.complete_bundle(&done, &done_bundle).unwrap();
    assert!(matches!(
        store.complete_bundle(&late, &late_bundle),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        attempts(&store),
        [
            (1, "deferred".into(), 1),
            (2, "expired".into(), 2),
            (3, "accepted".into(), 3)
        ]
    );
    let accepted: i64 = store
        .conn
        .query_row(
            "SELECT count(*) FROM accepted WHERE task = 'consumer'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(accepted, 1);
    assert_eq!(
        store.lookup(&original.commit).unwrap().unwrap().completion,
        original
    );
    let snapshot = store.local_preview_deferral_snapshot(&consumer.id).unwrap();
    assert!(
        snapshot
            .iter()
            .any(|row| row.name == "consumer" && matches!(row.state, TaskState::Succeeded { .. }))
    );
}
