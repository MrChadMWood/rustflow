use super::*;
use crate::test_scratch::Scratch;
use flow_model::identity::blob_digest;

use super::super::local_preview::{NAMESPACE, RUN, failed_outcome, output_contract};

fn invocation(name: &str) -> Invocation {
    let revision = blob_digest(b"selected rerun graph");
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: name.into(),
        },
        definition: revision,
        inputs: blob_digest(name.as_bytes()),
        output_contract: output_contract(),
        loss_policy: LossPolicy::Hold,
    }
}

fn keys(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).into()).collect()
}

fn read_plan<'a>(
    invocations: &'a [Invocation],
    predecessors: &'a [Vec<String>],
    retries: &[Option<RetryPolicy>],
) -> Vec<PreviewSubmission<'a>> {
    invocations
        .iter()
        .zip(predecessors)
        .zip(retries)
        .map(|((invocation, predecessors), &retry)| PreviewSubmission {
            invocation,
            predecessors,
            retry,
        })
        .collect()
}

fn admit(store: &mut SqliteTaskStore, invocation: &Invocation, worker: &str) -> Fence {
    store
        .claim(&invocation.id, worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap()
        .fence
}

#[test]
fn exact_selected_plan_preserves_scalar_receipts_and_the_source() {
    let scratch = Scratch::new("preview-rerun-snapshot");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    // Nonalphabetical topological order; caller's selection order is different
    // again. All three omitted direct edges need a success, including a null.
    let invocations = ["int", "bool", "null", "fail", "next", "last", "other"].map(invocation);
    let predecessors = [
        keys(&[]),
        keys(&[]),
        keys(&[]),
        keys(&["bool", "int", "null"]),
        keys(&["fail"]),
        keys(&["next"]),
        keys(&[]),
    ];
    let retry = RetryPolicy { delay_ms: 20 };
    let mut retries = [None; 7];
    retries[4] = Some(retry);
    let source = read_plan(&invocations, &predecessors, &retries);
    store.submit_local_preview_plan(&source).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let mut receipts = Vec::new();
    for (index, scalar) in [
        ReturnValue::Integer(i64::MIN),
        ReturnValue::Bool(false),
        ReturnValue::Null,
    ]
    .into_iter()
    .enumerate()
    {
        let original = &invocations[index];
        let bundle = ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(scalar),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        let completion = Completion {
            fence: admit(&mut store, original, &worker),
            commit: format!("custom-commit-{index}"),
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        };
        store.complete_bundle(&completion, &bundle).unwrap();
        receipts.push(completion);
    }
    let failed = Completion {
        fence: admit(&mut store, &invocations[3], &worker),
        commit: "custom-failure".into(),
        status: OutcomeStatus::Failed,
        outcome: failed_outcome(),
    };
    store.complete(&failed).unwrap();
    // Unrelated uncertainty must neither prevent this plan nor be copied into it.
    let _ = admit(&mut store, &invocations[6], &worker);
    assert_eq!(
        store.cancel_local_preview_task("other").unwrap(),
        Cancellation::HeldForRecovery
    );
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let prepared = reader
        .prepare_local_preview_rerun(&source, &keys(&["last", "fail", "next"]))
        .unwrap();
    assert_eq!(&prepared.parent, store.deployment());
    assert_eq!(prepared.parent_revision, invocations[0].id.revision);
    assert_eq!(
        prepared
            .tasks
            .iter()
            .map(|t| t.name.as_str())
            .collect::<Vec<_>>(),
        ["fail", "next", "last"]
    );
    assert!(prepared.tasks[0].predecessors.is_empty());
    for (index, expected) in [Value::from(i64::MIN), Value::Bool(false), Value::Null]
        .into_iter()
        .enumerate()
    {
        let retained = &prepared.tasks[0].retained[&invocations[index].id.task];
        assert_eq!(retained.commit, receipts[index].commit);
        assert_eq!(retained.outcome, receipts[index].outcome);
        assert_eq!(retained.value, expected);
    }
    assert_eq!(prepared.tasks[0].retained.len(), 3);
    assert_eq!(prepared.tasks[1].source_inputs, invocations[4].inputs);
    assert_eq!(prepared.tasks[1].retry, Some(retry));
    assert_eq!(prepared.tasks[1].predecessors, ["fail"]);
    assert_eq!(prepared.tasks[2].predecessors, ["next"]);
    assert!(
        prepared.tasks[1..]
            .iter()
            .all(|task| task.retained.is_empty())
    );
    assert!(matches!(
        reader.prepare_local_preview_rerun(&source, &keys(&["next", "last"])),
        Err(PreviewRerunError::MissingSuccess(name)) if name == "fail"
    ));
    assert!(matches!(
        reader.prepare_local_preview_rerun(&source, &keys(&["other"])),
        Err(PreviewRerunError::Uncertain(name)) if name == "other"
    ));
    let successful = reader
        .prepare_local_preview_rerun(&source, &keys(&["int"]))
        .unwrap();
    assert_eq!(successful.tasks.len(), 1);
    assert_eq!(successful.tasks[0].name, "int");

    let mut changed = invocations.clone();
    changed[6].inputs = blob_digest(b"unselected input drift");
    let drifted = read_plan(&changed, &predecessors, &retries);
    assert!(matches!(
        reader.prepare_local_preview_rerun(&drifted, &keys(&["fail"])),
        Err(PreviewRerunError::Mismatch)
    ));
    assert_eq!(
        reader.lookup(&failed.commit).unwrap().unwrap().completion,
        failed
    );
    let rows = reader.local_preview_snapshot().unwrap();
    assert_eq!(rows.len(), invocations.len());
    let state = |name| &rows.iter().find(|row| row.name == name).unwrap().state;
    for task in ["next", "last"] {
        assert!(matches!(state(task), TaskState::Queued));
    }
    assert!(matches!(state("other"), TaskState::Held));

    // A still-present success receipt with the wrong digest must not be pinned.
    store
        .conn
        .execute(
            "UPDATE accepted SET digest = ?1 WHERE commit_id = ?2",
            params![blob_digest(b"changed outcome"), receipts[0].commit],
        )
        .unwrap();
    assert!(matches!(
        reader.prepare_local_preview_rerun(&source, &keys(&["fail"])),
        Err(PreviewRerunError::Native(CommandError::Format))
    ));
}

#[test]
fn refuses_pending_and_unsettled_selection_without_treating_them_as_failure() {
    let scratch = Scratch::new("preview-rerun-uncertainty");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let invocations = ["cancelled", "retry", "inflight", "pending"].map(invocation);
    let predecessors = [
        keys(&[]),
        keys(&[]),
        keys(&[]),
        keys(&["cancelled", "retry"]),
    ];
    let retries = [None, Some(RetryPolicy { delay_ms: 60_000 }), None, None];
    let source = read_plan(&invocations, &predecessors, &retries);
    store.submit_local_preview_plan(&source).unwrap();
    assert_eq!(
        store.cancel_local_preview_task("cancelled").unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    let worker = store.register_worker("worker").unwrap();
    let retry = admit(&mut store, &invocations[1], &worker);
    assert!(store.record_preview_retry(&retry).unwrap());
    let _ = admit(&mut store, &invocations[2], &worker);
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    for original in &invocations {
        let name = &original.id.task;
        assert!(matches!(
            reader.prepare_local_preview_rerun(&source, std::slice::from_ref(name)),
            Err(PreviewRerunError::Uncertain(key)) if key == *name
        ));
    }
    for invalid in [
        keys(&[]),
        keys(&["cancelled", "cancelled"]),
        keys(&["unknown"]),
    ] {
        assert!(matches!(
            reader.prepare_local_preview_rerun(&source, &invalid),
            Err(PreviewRerunError::InvalidSelection)
        ));
    }
}
