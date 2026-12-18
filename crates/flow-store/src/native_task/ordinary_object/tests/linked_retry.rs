//! Classified retries in a linked rerun of a retained object plan.

use super::*;
use flow_model::ordinary_retry::RetryBackoff;
use std::time::Duration;

fn json_objects() -> ObjectPlan {
    let codec = ObjectCodec {
        id: CodecId::Json,
        version: 1,
        max_bytes: 64,
        module: None,
    };
    ObjectPlan {
        outputs: BTreeMap::from([("a".into(), codec.clone()), ("b".into(), codec)]),
    }
}

fn accept(
    store: &mut SqliteTaskStore,
    cas: &LocalArtifacts,
    fence: &Fence,
    bytes: &[u8],
) -> Result<Receipt> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let reference = cas.install(bytes, 64, deadline).unwrap();
    let (completion, bundle) = success(fence, ReturnValue::Artifact(reference));
    store.complete_local_bundle(&completion, &bundle, cas, 64, deadline)
}

fn retried_claim(store: &mut SqliteTaskStore, id: &InvocationId, worker: &str) -> Admission {
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(claim) = store.claim(id, worker, MAX_LEASE_MS).unwrap() {
            return claim;
        }
        assert!(Instant::now() < until, "retry never became eligible");
        thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn linked_object_rerun_pins_accepted_epoch_and_retries_atomically() {
    let scratch = Scratch::new("linked-object-retry");
    let source_path = scratch.path().join("source.db");
    let target_path = scratch.path().join("target.db");
    let cas = LocalArtifacts::initialize(scratch.path(), local_preview::NAMESPACE).unwrap();
    let objects = json_objects();
    let a = task("a", &objects);
    let b = task("b", &objects);
    let parents = [a.id.task.clone()];
    let budget = RetryPolicy {
        delay_ms: 1,
        max_retries: 2,
        backoff: RetryBackoff::Fixed,
    };
    let mut graph = [submission(&a, &[]), submission(&b, &parents)];
    graph[0].retry = Some(RetryPolicy::fixed(1));
    graph[1].retry = Some(budget);

    // The source producer retries once; only its accepted second epoch is a
    // retainable result, and the stale first fence cannot commit.
    let mut source = SqliteTaskStore::initialize(&source_path, local_preview::NAMESPACE).unwrap();
    source.submit_local_object_plan(&graph, &objects).unwrap();
    let worker = source.register_worker("source-worker").unwrap();
    let first = source.claim(&a.id, &worker, MAX_LEASE_MS).unwrap().unwrap();
    assert!(source.record_preview_retry(&first.fence).unwrap());
    let second = retried_claim(&mut source, &a.id, &worker);
    assert_eq!(second.fence.epoch, 2);
    assert!(matches!(
        accept(&mut source, &cas, &first.fence, b"\"stale\""),
        Err(CommandError::Rejected(_))
    ));
    let retained = accept(&mut source, &cas, &second.fence, b"\"a\"").unwrap();
    let consumer = source.claim(&b.id, &worker, MAX_LEASE_MS).unwrap().unwrap();
    accept(&mut source, &cas, &consumer.fence, b"\"b1\"").unwrap();

    let read = SqliteTaskStore::open_read_only(&source_path).unwrap();
    let link = read
        .prepare_local_preview_selection(&graph, &["b".into()], false, false, Some(&objects))
        .unwrap();
    let [selected] = link.tasks.as_slice() else {
        panic!("expected one selected task");
    };
    assert_eq!(selected.retry, Some(budget));
    assert_eq!(selected.retained["a"].commit, retained.completion.commit);
    assert_eq!(selected.retained["a"].outcome, retained.completion.outcome);
    // Exact pins: a different retry policy on any source task is a mismatch.
    let mut drifted = graph;
    drifted[0].retry = None;
    assert!(matches!(
        read.prepare_local_preview_selection(&drifted, &["b".into()], false, false, Some(&objects)),
        Err(local_preview::PreviewRerunError::Mismatch)
    ));

    let mut target = SqliteTaskStore::initialize(&target_path, local_preview::NAMESPACE).unwrap();
    target.submit_local_preview_rerun(&link).unwrap();
    let target_b = &link.invocations().unwrap()[0];
    let worker = target.register_worker("target-worker").unwrap();
    let mut fences = Vec::new();
    for epoch in 1..=3 {
        let claim = retried_claim(&mut target, &target_b.id, &worker);
        assert_eq!(claim.fence.epoch, epoch);
        // Every attempt reads the same pinned source receipt from the link,
        // not a target predecessor.
        assert!(claim.predecessors.is_empty());
        if epoch < 3 {
            assert!(target.record_preview_retry(&claim.fence).unwrap());
            // An exact acknowledgment replay schedules nothing more.
            assert!(target.record_preview_retry(&claim.fence).unwrap());
        }
        fences.push(claim.fence);
    }
    // The bounded budget is spent: the third attempt has no further retry.
    assert!(!target.record_preview_retry(&fences[2]).unwrap());
    for stale in &fences[..2] {
        assert!(matches!(
            accept(&mut target, &cas, stale, b"\"old\""),
            Err(CommandError::Rejected(_))
        ));
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    let reference = cas.install(b"\"b2\"".as_slice(), 64, deadline).unwrap();
    let (completion, bundle) = success(&fences[2], ReturnValue::Artifact(reference));
    let receipt = target
        .complete_local_bundle(&completion, &bundle, &cas, 64, deadline)
        .unwrap();
    // Exact replay neither stages nor reads bytes: a zero budget and an
    // expired deadline still return the committed receipt.
    assert_eq!(
        target
            .complete_local_bundle(&completion, &bundle, &cas, 0, Instant::now())
            .unwrap(),
        receipt
    );
    let accepted: Vec<(i64, String)> = target
        .conn
        .prepare("SELECT epoch, commit_id FROM accepted")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(accepted, [(3, receipt.completion.commit.clone())]);
    assert!(
        !target
            .local_preview_has_work_except(&Default::default())
            .unwrap()
    );

    // Passive inspection reads metadata only: the retained link and the
    // accepted object without decoding bytes or opening the source.
    drop(read);
    std::fs::remove_file(&source_path).unwrap();
    let passive = SqliteTaskStore::open_read_only(&target_path).unwrap();
    assert_eq!(
        passive.local_preview_rerun_link().unwrap(),
        Some(link.clone())
    );
    passive
        .verify_local_preview_linked_resume(&link.parent_revision)
        .unwrap();
    let snapshot = passive.local_preview_snapshot().unwrap();
    assert_eq!(snapshot.len(), 1);
    assert!(
        matches!(&snapshot[0].state, local_preview::TaskState::ObjectSucceeded { codec, .. }
            if codec == &objects.outputs["b"])
    );
    // The target refuses to become another rerun's source.
    assert!(matches!(
        passive.prepare_local_preview_selection(
            &graph,
            &["b".into()],
            false,
            false,
            Some(&objects)
        ),
        Err(local_preview::PreviewRerunError::LinkedSource)
    ));
}
