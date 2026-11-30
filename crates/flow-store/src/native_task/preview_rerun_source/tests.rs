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

fn accept_success(store: &mut SqliteTaskStore, original: &Invocation, worker: &str) -> Completion {
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = Completion {
        fence: admit(store, original, worker),
        commit: format!("accepted-{}", original.id.task),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    store.complete_bundle(&completion, &bundle).unwrap();
    completion
}

fn accept_failure(store: &mut SqliteTaskStore, original: &Invocation, worker: &str) {
    let completion = Completion {
        fence: admit(store, original, worker),
        commit: format!("accepted-{}", original.id.task),
        status: OutcomeStatus::Failed,
        outcome: failed_outcome(),
    };
    store.complete(&completion).unwrap();
}

#[test]
fn selected_rerun_pins_an_exact_local_artifact_without_reading_its_bytes() {
    use crate::native_artifacts::LocalArtifacts;
    use crate::native_task::local_preview::{MAX_ARTIFACT_BYTES, preview_value_artifact};
    use std::time::{Duration, Instant};

    let scratch = Scratch::new("preview-rerun-local-artifact");
    let path = scratch.path().join("source.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let cas = LocalArtifacts::initialize(scratch.path(), NAMESPACE).unwrap();
    let invocations = ["seed", "producer", "consumer"].map(|name| Invocation {
        output_contract: artifact_output_contract(),
        ..invocation(name)
    });
    let predecessors = [keys(&[]), keys(&["seed"]), keys(&["producer"])];
    let source = read_plan(&invocations, &predecessors, &[None; 3]);
    store.submit_local_preview_plan(&source).unwrap();
    let worker = store.register_worker("worker").unwrap();
    accept_success(&mut store, &invocations[0], &worker);
    let deadline = Instant::now() + Duration::from_secs(10);
    let reference = cas
        .install(
            &[0xAB; MAX_ARTIFACT_BYTES as usize][..],
            MAX_ARTIFACT_BYTES,
            deadline,
        )
        .unwrap();
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference.clone())),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let request = Completion {
        fence: admit(&mut store, &invocations[1], &worker),
        commit: "accepted-artifact".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    store
        .complete_local_bundle(&request, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline)
        .unwrap();
    accept_success(&mut store, &invocations[2], &worker);
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let plan_selected =
        || reader.prepare_local_preview_rerun(&source, &keys(&["consumer", "seed", "producer"]));
    let present = plan_selected().unwrap();
    drop(cas);
    std::fs::remove_file(
        scratch
            .path()
            .join(NAMESPACE)
            .join(reference.local_blob_name().unwrap()),
    )
    .unwrap();

    reader.verify_local_preview_plan(&source).unwrap();
    let missing = plan_selected().unwrap();
    assert_eq!(missing, present);
    assert_eq!(missing.recomputed.len(), 1);
    let replaced = &missing.recomputed["producer"];
    assert_eq!(replaced.commit, request.commit);
    assert_eq!(replaced.outcome, request.outcome);
    assert_eq!(replaced.value, reference.to_value());
    assert_eq!(missing.tasks[2].predecessors, ["producer"]);
    assert!(missing.tasks.iter().all(|task| task.retained.is_empty()));
    assert!(missing.validate().is_ok());
    assert_eq!(
        reader
            .prepare_local_preview_rerun_with_selection(&source, &keys(&["seed"]), true, false)
            .unwrap(),
        missing,
    );
    assert_eq!(
        reader.lookup(&request.commit).unwrap().unwrap().completion,
        request
    );

    let linked = reader
        .prepare_local_preview_rerun(&source, &keys(&["consumer"]))
        .unwrap();
    assert!(linked.artifacts);
    assert!(linked.recomputed.is_empty());
    let retained = &linked.tasks[0].retained["producer"];
    assert_eq!(retained.commit, request.commit);
    assert_eq!(retained.outcome, request.outcome);
    assert_eq!(retained.value, reference.to_value());
    assert_eq!(preview_value_artifact(&retained.value), Some(reference));
    let target = linked.invocations().unwrap();
    assert_eq!(target.len(), 1);
    assert_eq!(target[0].id.task, "consumer");
    assert_eq!(target[0].output_contract, artifact_output_contract());

    // Selection does not make a corrupt historical receipt eligible.
    store
        .conn
        .execute(
            "UPDATE accepted SET digest = ?1 WHERE commit_id = ?2",
            params![blob_digest(b"changed outcome"), request.commit],
        )
        .unwrap();
    assert!(matches!(
        plan_selected(),
        Err(PreviewRerunError::Native(CommandError::Format))
    ));
    store
        .conn
        .execute(
            "UPDATE accepted SET digest = ?1 WHERE commit_id = ?2",
            params![request.outcome, request.commit],
        )
        .unwrap();

    // The same canonical receipt and bundle are not eligible under the scalar contract.
    store
        .conn
        .execute(
            "UPDATE invocation SET output_contract = ?1",
            [output_contract()],
        )
        .unwrap();
    assert!(matches!(
        reader.local_preview_snapshot(),
        Err(CommandError::Format)
    ));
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
    assert_eq!(prepared.repair, None);
    assert_eq!(
        reader
            .prepare_local_preview_rerun_with_selection(&source, &keys(&["fail"]), true, false)
            .unwrap(),
        prepared,
    );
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
fn missing_upstream_expands_through_failure_but_combined_selection_excludes_its_sibling() {
    let scratch = Scratch::new("preview-rerun-expand");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let invocations = [
        "base", "retain", "seed", "fail", "middle", "join", "end", "sibling",
    ]
    .map(invocation);
    let predecessors = [
        keys(&[]),
        keys(&["base"]),
        keys(&["retain"]),
        keys(&["retain"]),
        keys(&["fail"]),
        keys(&["middle", "seed"]),
        keys(&["join"]),
        keys(&["fail"]),
    ];
    let source = read_plan(&invocations, &predecessors, &[None; 8]);
    store.submit_local_preview_plan(&source).unwrap();
    let worker = store.register_worker("worker").unwrap();
    accept_success(&mut store, &invocations[0], &worker);
    let retained = accept_success(&mut store, &invocations[1], &worker);
    let seed = accept_success(&mut store, &invocations[2], &worker);
    accept_failure(&mut store, &invocations[3], &worker);

    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert!(matches!(
        reader.prepare_local_preview_rerun_with_selection(&source, &keys(&["seed"]), true, false),
        Err(PreviewRerunError::MissingSuccess(name)) if name == "middle"
    ));
    let exact = reader
        .prepare_local_preview_rerun(&source, &keys(&["fail", "middle", "join"]))
        .unwrap();
    let upstream = reader
        .prepare_local_preview_rerun_with_selection(&source, &keys(&["join"]), false, true)
        .unwrap();
    assert_eq!(upstream, exact);
    assert_eq!(upstream.tasks[2].predecessors, ["middle"]);
    assert_eq!(upstream.tasks[2].retained["seed"].commit, seed.commit);

    let combined = reader
        .prepare_local_preview_rerun_with_selection(&source, &keys(&["seed"]), true, true)
        .unwrap();
    assert_eq!(
        combined,
        reader
            .prepare_local_preview_rerun(&source, &keys(&["end", "join", "middle", "fail", "seed"]))
            .unwrap(),
    );
    assert_eq!(
        combined
            .tasks
            .iter()
            .map(|t| t.name.as_str())
            .collect::<Vec<_>>(),
        ["seed", "fail", "middle", "join", "end"],
    );
    for task in &combined.tasks[..2] {
        assert!(task.predecessors.is_empty());
        assert_eq!(task.retained.len(), 1);
        assert_eq!(task.retained["retain"].commit, retained.commit);
        assert_eq!(task.retained["retain"].outcome, retained.outcome);
        assert_eq!(task.retained["retain"].value, Value::Bool(false));
    }
    assert_eq!(combined.tasks[3].predecessors, ["middle", "seed"]);
    assert!(combined.tasks[3].retained.is_empty());

    // Corrupt accepted evidence is not missing work that can be recomputed.
    store
        .conn
        .execute(
            "UPDATE accepted SET digest = ?1 WHERE commit_id = ?2",
            params![blob_digest(b"changed outcome"), retained.commit],
        )
        .unwrap();
    assert!(matches!(
        reader.prepare_local_preview_rerun_with_selection(&source, &keys(&["seed"]), true, true),
        Err(PreviewRerunError::Native(CommandError::Format))
    ));
}

#[test]
fn expansion_rechecks_the_status_of_each_added_task() {
    for disposition in ["queued", "retry", "cancelled", "held", "inflight"] {
        let scratch = Scratch::new("preview-rerun-unsafe-expand");
        let path = scratch.path().join("tasks.db");
        let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        let invocations = ["root", "unsafe", "fail", "join"].map(invocation);
        let predecessors = [
            keys(&[]),
            keys(&["root"]),
            keys(&[]),
            keys(&["fail", "unsafe"]),
        ];
        let retries = [None, Some(RetryPolicy { delay_ms: 60_000 }), None, None];
        let source = read_plan(&invocations, &predecessors, &retries);
        store.submit_local_preview_plan(&source).unwrap();
        let worker = store.register_worker("worker").unwrap();
        accept_success(&mut store, &invocations[0], &worker);
        accept_failure(&mut store, &invocations[2], &worker);
        match disposition {
            "queued" => {}
            "retry" => {
                let fence = admit(&mut store, &invocations[1], &worker);
                assert!(store.record_preview_retry(&fence).unwrap());
            }
            "cancelled" => assert_eq!(
                store.cancel_local_preview_task("unsafe").unwrap(),
                Cancellation::CancelledBeforeDispatch,
            ),
            "held" => {
                admit(&mut store, &invocations[1], &worker);
                assert_eq!(
                    store.cancel_local_preview_task("unsafe").unwrap(),
                    Cancellation::HeldForRecovery,
                );
            }
            "inflight" => {
                admit(&mut store, &invocations[1], &worker);
            }
            _ => unreachable!(),
        }

        let reader = SqliteTaskStore::open_read_only(&path).unwrap();
        // Both seeds are eligible on their own: root succeeded and join
        // is permanently blocked by fail, independently of unsafe.
        for (seed, downstream, upstream) in [("root", true, false), ("join", false, true)] {
            let result = reader.prepare_local_preview_rerun_with_selection(
                &source,
                &keys(&[seed]),
                downstream,
                upstream,
            );
            assert!(
                matches!(&result, Err(PreviewRerunError::Uncertain(name)) if name == "unsafe"),
                "{disposition} from {seed}: {result:?}",
            );
        }
    }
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
