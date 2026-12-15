use super::*;
#[cfg(target_os = "linux")]
use crate::native_artifacts::LocalArtifacts;
use crate::test_scratch::Scratch;
use flow_model::{
    identity::blob_digest,
    native_task::{
        Checkpoint, Completion, EmptyCapture, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        TaskCommands,
    },
    native_trigger::CatalogTaskCut,
};
#[cfg(target_os = "linux")]
use flow_model::{
    native_task::{Deployment, Receipt},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
#[cfg(target_os = "linux")]
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::Path,
    process::{self, Command},
    time::{Duration, Instant},
};
#[cfg(target_os = "linux")]
mod atomic;
#[cfg(target_os = "linux")]
pub(super) mod selected;
#[cfg(target_os = "linux")]
mod stock_sensor;

// Use the same name for the sensor and source: the two revisions are still
// independent. The fixture is a trusted in-process evaluator, not a runner.
const ORDERS: &str = "orders";
const FIRST_CURSOR: &[u8] = b"seen-order-1";

fn ordinary_claim(
    store: &mut SqliteTaskStore,
    worker: &str,
    task: &str,
    inputs: String,
    output_contract: String,
) -> flow_model::native_task::Fence {
    let invocation = Invocation {
        id: InvocationId {
            run: "orders-automation-fixture".into(),
            revision: "v1".into(),
            task: task.into(),
        },
        definition: blob_digest(task.as_bytes()),
        inputs,
        output_contract,
        loss_policy: LossPolicy::Hold,
    };
    store.submit(&invocation).unwrap();
    assert_eq!(
        store.ready(None, 8).unwrap().ready,
        std::slice::from_ref(&invocation.id)
    );
    let admitted = store
        .claim(&invocation.id, worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(admitted.invocation, invocation);
    admitted.fence
}

fn evaluate(
    store: &mut SqliteTaskStore,
    worker: &str,
    occurrence: &str,
    cut: &CatalogTaskCut,
) -> TriggerEvaluation {
    let cursor = store.trigger_cursor(ORDERS).unwrap();
    let fence = ordinary_claim(
        store,
        worker,
        occurrence,
        blob_digest(&cursor.value),
        blob_digest(b"fixture trigger evaluator result"),
    );
    // The same finite input has one new order at the initial cursor and no
    // new orders when the evaluator sees the persisted cursor on restart.
    let (next_cursor, requests) = match cursor.value.as_slice() {
        b"" => (
            FIRST_CURSOR.to_vec(),
            vec![TriggerRequest::for_catalog_task("order-1", cut).unwrap()],
        ),
        FIRST_CURSOR => (cursor.value.clone(), vec![]),
        other => panic!("unexpected fixture cursor: {other:?}"),
    };
    store
        .complete(&Completion {
            fence,
            commit: occurrence.into(),
            status: OutcomeStatus::Succeeded,
            outcome: blob_digest(&next_cursor),
        })
        .unwrap();
    // An ordinary task receipt is not trigger (or source) acceptance.
    assert_eq!(store.trigger_cursor(ORDERS).unwrap(), cursor);
    TriggerEvaluation {
        trigger: ORDERS.into(),
        id: occurrence.into(),
        expected_revision: cursor.revision,
        next_cursor,
        requests,
    }
}

#[test]
fn resumed_evaluator_keeps_pending_request_and_source_progress_independent() {
    let scratch = Scratch::new("trigger-progress-journey");
    let path = scratch.path().join("tasks.db");
    let cut = CatalogTaskCut {
        task: "process-order".into(),
        definition: blob_digest(b"process-order"),
        inputs: blob_digest(b"order-1"),
        output_contract: blob_digest(b"processed"),
    };
    let mut store = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    store.publish_catalog_task_cut(&cut).unwrap();
    let worker = store.register_worker("initial-worker").unwrap();
    let first = evaluate(&mut store, &worker, "poll-1", &cut);
    assert_eq!(first.expected_revision, 0);
    assert_eq!(first.requests.len(), 1);
    assert!(store.pending_trigger_requests(8).unwrap().is_empty());
    // Discard the acknowledgement and stop before any delivery work.
    store.accept_trigger_evaluation(&first).unwrap();
    drop(store);

    let mut store = SqliteTaskStore::open(&path).unwrap();
    let accepted_first = store
        .lookup_trigger_evaluation(ORDERS, "poll-1")
        .unwrap()
        .unwrap();
    assert_eq!(accepted_first, first);
    assert_eq!(
        store.lookup("poll-1").unwrap().unwrap().completion.status,
        OutcomeStatus::Succeeded
    );
    let pending = store.pending_trigger_requests(8).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].trigger, ORDERS);
    assert_eq!(pending[0].request, accepted_first.requests[0]);
    let request = &pending[0].request;
    assert_eq!(
        store.lookup_trigger_run(ORDERS, &request.key).unwrap(),
        None
    );
    assert_eq!(store.checkpoint(ORDERS).unwrap(), Checkpoint::default());

    let worker = store.register_worker("resumed-worker").unwrap();
    let empty = evaluate(&mut store, &worker, "poll-2", &cut);
    assert_eq!(empty.expected_revision, 1);
    assert!(empty.requests.is_empty());
    let head = store.accept_trigger_evaluation(&empty).unwrap();
    assert_eq!(
        head,
        TriggerCursor {
            revision: 2,
            value: FIRST_CURSOR.to_vec(),
        }
    );
    assert_eq!(store.pending_trigger_requests(8).unwrap(), pending);
    assert_eq!(store.checkpoint(ORDERS).unwrap(), Checkpoint::default());

    // Real source completion is independently eligible with the old intent
    // pending. Unlike the empty evaluator poll it advances the source cursor.
    let capture = EmptyCapture {
        source: ORDERS.into(),
        expected_revision: 0,
        next_cursor: blob_digest(b"source-offset-1"),
        window: blob_digest(b"source-window"),
        schema: blob_digest(b"source-schema"),
    };
    let fence = ordinary_claim(
        &mut store,
        &worker,
        "capture-orders",
        blob_digest(b"source-input"),
        capture.contract_digest().unwrap(),
    );
    store
        .complete_empty_capture(
            &Completion {
                fence,
                commit: "capture-orders".into(),
                status: OutcomeStatus::Succeeded,
                outcome: capture.outcome_digest().unwrap(),
            },
            &capture,
        )
        .unwrap();
    drop(store);

    let mut store = SqliteTaskStore::open(&path).unwrap();
    let source_head = Checkpoint {
        revision: 1,
        cursor: Some(capture.next_cursor),
    };
    assert_eq!(store.checkpoint(ORDERS).unwrap(), source_head);
    assert_eq!(store.trigger_cursor(ORDERS).unwrap(), head);
    assert_eq!(
        store.lookup_trigger_evaluation(ORDERS, "poll-2").unwrap(),
        Some(empty.clone())
    );
    assert_eq!(
        store.accept_trigger_evaluation(&accepted_first).unwrap(),
        TriggerCursor {
            revision: 1,
            value: FIRST_CURSOR.to_vec(),
        }
    );
    assert_eq!(store.accept_trigger_evaluation(&empty).unwrap(), head);
    let changed = TriggerEvaluation {
        requests: accepted_first.requests.clone(),
        ..empty.clone()
    };
    assert!(matches!(
        store.accept_trigger_evaluation(&changed),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let stale = TriggerEvaluation {
        id: "stale-poll".into(),
        ..empty
    };
    assert!(matches!(
        store.accept_trigger_evaluation(&stale),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(store.trigger_cursor(ORDERS).unwrap(), head);
    assert_eq!(store.checkpoint(ORDERS).unwrap(), source_head);
    assert_eq!(store.pending_trigger_requests(8).unwrap(), pending);
    assert_eq!(store.discover_trigger_requests(0, 8).unwrap(), pending);

    // A fresh bounded scan (no notification or retained page token) can
    // deliver the original request, even after the newer empty evaluation.
    let run = store.create_or_get_trigger_run(ORDERS, request).unwrap();
    let root = store.plan_catalog_trigger_task(&run).unwrap().unwrap();
    assert_eq!(root, cut.invocation(&run.id).unwrap());
    store.acknowledge_trigger_request(&run).unwrap();
    drop(store);

    let mut store = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(
        store.create_or_get_trigger_run(ORDERS, request).unwrap(),
        run
    );
    assert_eq!(
        store.plan_catalog_trigger_task(&run).unwrap(),
        Some(root.clone())
    );
    assert!(store.pending_trigger_requests(8).unwrap().is_empty());
    assert_eq!(
        store.ready(None, 8).unwrap().ready,
        std::slice::from_ref(&root.id)
    );
    assert_eq!(
        store
            .claim(&root.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .invocation,
        root
    );
    assert_eq!(store.trigger_cursor(ORDERS).unwrap(), head);
    assert_eq!(store.checkpoint(ORDERS).unwrap(), source_head);
}

#[cfg(target_os = "linux")]
const RESTART_DB: &str = "RUSTFLOW_TEST_TRIGGER_RESTART_DB";
#[cfg(target_os = "linux")]
const RESTART_STAGE: &str = "RUSTFLOW_TEST_TRIGGER_RESTART_STAGE";
#[cfg(target_os = "linux")]
const RESTART_RECEIPT: &str = "RUSTFLOW_TEST_TRIGGER_RESTART_RECEIPT";
#[cfg(target_os = "linux")]
const RESTART_BUNDLE: &str = "RUSTFLOW_TEST_TRIGGER_RESTART_BUNDLE";
#[cfg(target_os = "linux")]
const RESTART_ATOMIC: &str = "RUSTFLOW_TEST_TRIGGER_RESTART_ATOMIC";
#[cfg(target_os = "linux")]
const EXIT_AT_WAL_COMMIT: i32 = 87;
#[cfg(target_os = "linux")]
const RESTART_TRIGGER: &str = "restart-sensor";
#[cfg(target_os = "linux")]
const RESTART_EVALUATION: &str = "poll-1";
#[cfg(target_os = "linux")]
const EVALUATOR_COMMIT: &str = "evaluator-original";
#[cfg(target_os = "linux")]
const RESTART_WORKSPACE: &str = "workspace:r128:00000000000000000000000000000001";
#[cfg(target_os = "linux")]
const RESTART_ITEMS: [&str; 2] = ["item-1", "item-2"];

#[cfg(target_os = "linux")]
#[derive(Clone, Copy)]
enum RestartMode {
    Detached,
    Atomic,
}

#[cfg(target_os = "linux")]
impl RestartMode {
    fn open(self, path: &Path) -> Result<SqliteTaskStore> {
        match self {
            Self::Detached => SqliteTaskStore::open(path),
            Self::Atomic => SqliteTaskStore::open_sensor_fixture(path, false),
        }
    }
}

#[cfg(target_os = "linux")]
fn restart_cut(item: &str) -> CatalogTaskCut {
    CatalogTaskCut {
        task: "process-item".into(),
        definition: blob_digest(b"process-item"),
        inputs: blob_digest(item.as_bytes()),
        output_contract: blob_digest(b"processed-item"),
    }
}

#[cfg(target_os = "linux")]
fn expected_restart_evaluation() -> TriggerEvaluation {
    TriggerEvaluation {
        trigger: RESTART_TRIGGER.into(),
        id: RESTART_EVALUATION.into(),
        expected_revision: 0,
        next_cursor: vec![2],
        requests: RESTART_ITEMS
            .iter()
            .map(|item| TriggerRequest::for_catalog_task(item, &restart_cut(item)).unwrap())
            .collect(),
    }
}

#[cfg(target_os = "linux")]
fn restart_bundle(value: ReturnValue) -> ResultBundle {
    ResultBundle::new(
        RESTART_WORKSPACE,
        ProposedOutcome::Succeeded {
            returned: Some(value),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap()
}

#[cfg(target_os = "linux")]
fn evaluator_origin<'a>(
    deployment: &'a Deployment,
    cursor: &'a TriggerCursor,
    source: &'a str,
) -> SensorEvaluationOrigin<'a> {
    SensorEvaluationOrigin {
        deployment,
        trigger: RESTART_TRIGGER,
        occurrence: RESTART_EVALUATION,
        cursor,
        source_input: source,
    }
}

#[cfg(target_os = "linux")]
fn evaluator_invocation(origin: &SensorEvaluationOrigin<'_>) -> Invocation {
    let id = InvocationId {
        run: "orders-automation-fixture".into(),
        revision: "v1".into(),
        task: "evaluate-sensor".into(),
    };
    Invocation {
        inputs: origin.input_digest(&id).unwrap(),
        id,
        definition: blob_digest(b"fixture evaluator definition"),
        output_contract: sensor_output_contract(),
        loss_policy: LossPolicy::Hold,
    }
}

#[cfg(target_os = "linux")]
fn evaluator_result() -> Vec<u8> {
    // The one ordinary fixture body emits the structured next cursor and exact
    // ordered requests, as would a bounded JSON-returning ordinary task.
    serde_json::to_vec(&serde_json::json!({
        "format": "sensor-evaluation-v1",
        "next_cursor": [2],
        "requests": RESTART_ITEMS.map(|item| serde_json::json!({
            "key": item, "catalog_cut": restart_cut(item).digest().unwrap()
        }))
    }))
    .unwrap()
}

#[cfg(target_os = "linux")]
fn prepare_restart_result(
    store: &mut SqliteTaskStore,
    invocation: &Invocation,
    cas: &LocalArtifacts,
) -> (Completion, ResultBundle) {
    let worker = store.register_worker("sensor-worker").unwrap();
    store.submit(invocation).unwrap();
    let admission = store
        .claim(&invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(&admission.invocation, invocation);
    let bound = 32 * 1024;
    let deadline = Instant::now() + Duration::from_secs(10);
    let result = evaluator_result();
    let reference = cas.install(result.as_slice(), bound, deadline).unwrap();
    let bundle = restart_bundle(ReturnValue::Artifact(reference));
    let completion = Completion {
        fence: admission.fence,
        commit: EVALUATOR_COMMIT.into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    (completion, bundle)
}

#[cfg(target_os = "linux")]
fn finish_restart_request(
    store: &mut SqliteTaskStore,
    intent: &DiscoveredTriggerRequest,
    run: &TriggerRun,
    worker: &str,
) -> (Invocation, Receipt) {
    assert_eq!(run.trigger, intent.trigger);
    assert_eq!(run.request, intent.request);
    let root = store.plan_catalog_trigger_task(run).unwrap().unwrap();
    assert_eq!(
        root,
        restart_cut(&intent.request.key)
            .invocation(&run.id)
            .unwrap()
    );
    store.acknowledge_trigger_request(run).unwrap();
    assert_eq!(store.ready(None, 1).unwrap().ready, vec![root.id.clone()]);
    let admission = store.claim(&root.id, worker, 60_000).unwrap().unwrap();
    assert_eq!(admission.invocation, root);
    let bundle = restart_bundle(ReturnValue::Null);
    let receipt = store
        .complete_bundle(
            &Completion {
                fence: admission.fence,
                commit: format!("processed-{}", intent.request.key),
                status: bundle.status(),
                outcome: bundle.outcome_digest(),
            },
            &bundle,
        )
        .unwrap();
    (root, receipt)
}

#[cfg(target_os = "linux")]
#[test]
fn subprocess_loses_reply_at_trigger_wal_commit() {
    let Some(path) = std::env::var_os(RESTART_DB) else {
        return;
    };
    let path = Path::new(&path);
    let mode = if std::env::var_os(RESTART_ATOMIC).is_some() {
        RestartMode::Atomic
    } else {
        RestartMode::Detached
    };
    let mut store = mode.open(path).unwrap();
    let stage = std::env::var(RESTART_STAGE).unwrap();
    let prepared = (stage == "accept" && matches!(mode, RestartMode::Detached)).then(|| {
        // No evaluator body here: recover the original proposal by its receipt.
        let receipt: Receipt =
            serde_json::from_str(&std::env::var(RESTART_RECEIPT).unwrap()).unwrap();
        let reader = SqliteTaskStore::open_read_only(path).unwrap();
        let cas = LocalArtifacts::open(path.parent().unwrap(), RESTART_WORKSPACE).unwrap();
        let cursor = TriggerCursor::default();
        let source = blob_digest(b"fixed input: item-1,item-2");
        let origin = evaluator_origin(&receipt.completion.fence.deployment, &cursor, &source);
        reader
            .read_sensor_evaluation(
                &origin,
                &evaluator_invocation(&origin),
                &receipt,
                &cas,
                Instant::now() + Duration::from_secs(10),
            )
            .unwrap()
    });
    // On this child connection only: SQLite invokes the hook after committing
    // the WAL write but before COMMIT returns to the native command. Exit
    // without closing SQLite, returning a reply, or doing another write.
    store.conn.wal_hook(Some(|_, pages| {
        if pages > 0 {
            process::exit(EXIT_AT_WAL_COMMIT);
        }
        Ok(())
    }));
    match (stage.as_str(), mode) {
        ("accept", RestartMode::Detached) => {
            store.accept_trigger_evaluation(&prepared.unwrap()).unwrap();
        }
        ("accept", RestartMode::Atomic) => {
            let completion: Completion =
                serde_json::from_str(&std::env::var(RESTART_RECEIPT).unwrap()).unwrap();
            let bundle =
                ResultBundle::parse(std::env::var(RESTART_BUNDLE).unwrap().as_bytes()).unwrap();
            let cas = LocalArtifacts::open(path.parent().unwrap(), RESTART_WORKSPACE).unwrap();
            let cursor = TriggerCursor::default();
            let source = blob_digest(b"fixed input: item-1,item-2");
            let origin = evaluator_origin(&completion.fence.deployment, &cursor, &source);
            // Finish the original live attempt using its exact CAS result;
            // neither this child nor the restarted consumer runs its body.
            store
                .complete_sensor_evaluation(
                    &origin,
                    &evaluator_invocation(&origin),
                    &completion,
                    &bundle,
                    &cas,
                    Instant::now() + Duration::from_secs(10),
                )
                .unwrap();
        }
        ("create", _) => {
            // This consumer is passed no request key, evaluator or scan token.
            let pending = store.pending_trigger_requests(1).unwrap();
            let [intent] = pending.as_slice() else {
                panic!("expected one accepted request on startup");
            };
            store
                .create_or_get_trigger_run(&intent.trigger, &intent.request)
                .unwrap();
        }
        _ => panic!("unexpected trigger restart stage: {stage}"),
    }
    panic!("native command returned before fault injection");
}

#[cfg(target_os = "linux")]
#[test]
fn catalog_trigger_recovers_after_accept_and_run_commit_without_reply() {
    let scratch = Scratch::new("trigger-wal-restart");
    let path = scratch.path().join("tasks.db");
    let alternate = CatalogTaskCut {
        inputs: blob_digest(b"different-item"),
        ..restart_cut(RESTART_ITEMS[1])
    };
    let mut store = SqliteTaskStore::initialize(&path, RESTART_WORKSPACE).unwrap();
    for item in RESTART_ITEMS {
        store.publish_catalog_task_cut(&restart_cut(item)).unwrap();
    }
    store.publish_catalog_task_cut(&alternate).unwrap();
    let cas = LocalArtifacts::initialize(scratch.path(), RESTART_WORKSPACE).unwrap();
    let deployment = store.deployment().clone();
    let original_cursor = store.trigger_cursor(RESTART_TRIGGER).unwrap();
    assert_eq!(original_cursor, TriggerCursor::default());
    let source = blob_digest(b"fixed input: item-1,item-2");
    let origin = evaluator_origin(&deployment, &original_cursor, &source);
    let invocation = evaluator_invocation(&origin);
    let (completion, evaluator_bundle) = prepare_restart_result(&mut store, &invocation, &cas);
    let evaluator_receipt = store
        .complete_local_bundle(
            &completion,
            &evaluator_bundle,
            &cas,
            32 * 1024,
            Instant::now() + Duration::from_secs(10),
        )
        .unwrap();
    assert!(store.pending_trigger_requests(1).unwrap().is_empty());
    drop(store);

    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let reopen =
        |origin: &SensorEvaluationOrigin<'_>, invocation: &Invocation, receipt: &Receipt| {
            reader.read_sensor_evaluation(
                origin,
                invocation,
                receipt,
                &cas,
                Instant::now() + Duration::from_secs(10),
            )
        };
    for changed in [
        SensorEvaluationOrigin {
            occurrence: "substituted-poll",
            ..origin
        },
        SensorEvaluationOrigin {
            trigger: "substituted-sensor",
            ..origin
        },
        SensorEvaluationOrigin {
            cursor: &TriggerCursor {
                value: vec![0],
                ..original_cursor.clone()
            },
            ..origin
        },
        SensorEvaluationOrigin {
            cursor: &TriggerCursor {
                revision: 1,
                ..original_cursor.clone()
            },
            ..origin
        },
        SensorEvaluationOrigin {
            deployment: &Deployment {
                incarnation: "foreign-incarnation".into(),
                ..deployment.clone()
            },
            ..origin
        },
    ] {
        assert!(matches!(
            reopen(&changed, &invocation, &evaluator_receipt),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    let mut wrong_invocation = invocation.clone();
    wrong_invocation.definition = blob_digest(b"different evaluator definition");
    assert!(matches!(
        reopen(&origin, &wrong_invocation, &evaluator_receipt),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut wrong_receipt = evaluator_receipt.clone();
    wrong_receipt.completion.fence.attempt = "different-attempt".into();
    assert!(matches!(
        reopen(&origin, &invocation, &wrong_receipt),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    // Replace the retained object at its original address with a correctly
    // shaped, same-length result. Only exact original bytes authorize decode.
    let reference = crate::native_task::bundle::artifact_return(&evaluator_bundle).unwrap();
    let object = scratch
        .path()
        .join(RESTART_WORKSPACE)
        .join(reference.local_blob_name().unwrap());
    let original_bytes = evaluator_result();
    let mut substitute: serde_json::Value = serde_json::from_slice(&original_bytes).unwrap();
    substitute["requests"][1]["key"] = serde_json::json!("item-9");
    let substitute = serde_json::to_vec(&substitute).unwrap();
    assert_eq!(substitute.len() as u64, reference.byte_count());
    let replace_fixture_bytes = |bytes: &[u8]| {
        fs::set_permissions(&object, fs::Permissions::from_mode(0o600)).unwrap();
        fs::write(&object, bytes).unwrap();
        fs::set_permissions(&object, fs::Permissions::from_mode(0o400)).unwrap();
    };
    replace_fixture_bytes(&substitute);
    assert!(matches!(
        reopen(&origin, &invocation, &evaluator_receipt),
        Err(CommandError::Artifact(flow_model::Error(
            "ARTIFACT_DIGEST_MISMATCH"
        )))
    ));
    assert_eq!(
        reader.trigger_cursor(RESTART_TRIGGER).unwrap(),
        original_cursor
    );
    assert_eq!(
        reader
            .lookup_trigger_evaluation(RESTART_TRIGGER, RESTART_EVALUATION)
            .unwrap(),
        None
    );
    assert!(reader.discover_trigger_requests(0, 3).unwrap().is_empty());
    replace_fixture_bytes(&original_bytes);
    assert_eq!(
        reopen(&origin, &invocation, &evaluator_receipt).unwrap(),
        expected_restart_evaluation()
    );
    drop(reader);

    lose_restart_reply(
        &path,
        RestartMode::Detached,
        Some((&evaluator_receipt, &evaluator_bundle)),
    );
    recover_restart_journey(
        &path,
        &cas,
        &evaluator_receipt,
        &evaluator_bundle,
        &alternate,
        RestartMode::Detached,
    );
}

#[cfg(target_os = "linux")]
fn lose_restart_reply(path: &Path, mode: RestartMode, accept: Option<(&Receipt, &ResultBundle)>) {
    let (_, module) = module_path!().split_once("::").unwrap();
    let mut command = Command::new(std::env::current_exe().unwrap());
    let stage = if accept.is_some() { "accept" } else { "create" };
    command
        .args([
            "--exact",
            &format!("{module}::subprocess_loses_reply_at_trigger_wal_commit"),
        ])
        .env(RESTART_DB, path)
        .env(RESTART_STAGE, stage)
        .env_remove(RESTART_ATOMIC)
        .env_remove(RESTART_RECEIPT)
        .env_remove(RESTART_BUNDLE);
    if matches!(mode, RestartMode::Atomic) {
        command.env(RESTART_ATOMIC, "1");
    }
    if let Some((receipt, bundle)) = accept {
        match mode {
            RestartMode::Detached => {
                command.env(RESTART_RECEIPT, serde_json::to_string(receipt).unwrap());
            }
            RestartMode::Atomic => {
                command.env(
                    RESTART_RECEIPT,
                    serde_json::to_string(&receipt.completion).unwrap(),
                );
                command.env(
                    RESTART_BUNDLE,
                    std::str::from_utf8(bundle.canonical_bytes()).unwrap(),
                );
            }
        }
    }
    let child = command.output().unwrap();
    assert_eq!(
        child.status.code(),
        Some(EXIT_AT_WAL_COMMIT),
        "{stage}: {child:?}"
    );
}

#[cfg(target_os = "linux")]
fn recover_restart_journey(
    path: &Path,
    cas: &LocalArtifacts,
    evaluator_receipt: &Receipt,
    evaluator_bundle: &ResultBundle,
    alternate: &CatalogTaskCut,
    mode: RestartMode,
) {
    let mut store = mode.open(path).unwrap();
    let original_cursor = TriggerCursor::default();
    let source = blob_digest(b"fixed input: item-1,item-2");
    let origin = evaluator_origin(
        &evaluator_receipt.completion.fence.deployment,
        &original_cursor,
        &source,
    );
    let invocation = evaluator_invocation(&origin);
    let accepted = store
        .lookup_trigger_evaluation(RESTART_TRIGGER, RESTART_EVALUATION)
        .unwrap()
        .unwrap();
    assert_eq!(accepted, expected_restart_evaluation());
    assert_eq!(
        store.lookup(EVALUATOR_COMMIT).unwrap(),
        Some(evaluator_receipt.clone())
    );
    assert_eq!(
        store.lookup_bundle(EVALUATOR_COMMIT).unwrap(),
        Some(evaluator_bundle.clone())
    );
    let cursor = TriggerCursor {
        revision: 1,
        value: vec![2],
    };
    assert_eq!(store.trigger_cursor(RESTART_TRIGGER).unwrap(), cursor);
    match mode {
        RestartMode::Detached => {
            assert_eq!(store.accept_trigger_evaluation(&accepted).unwrap(), cursor);
        }
        RestartMode::Atomic => {
            assert_eq!(store.pending_outcomes(4).unwrap(), [EVALUATOR_COMMIT]);
            atomic::assert_schedule_reclassification_refused(&mut store);
            assert_eq!(
                store
                    .replay_sensor_evaluation(
                        &origin,
                        &invocation,
                        &evaluator_receipt.completion,
                        evaluator_bundle
                    )
                    .unwrap(),
                *evaluator_receipt
            );
            assert!(matches!(
                store.accept_trigger_evaluation(&accepted),
                Err(CommandError::Rejected(Rejection::Conflict))
            ));
        }
    }
    let history = store.discover_trigger_requests(0, 3).unwrap();
    let [first, second] = history.as_slice() else {
        panic!("expected exactly two durable intents");
    };
    for (intent, request) in history.iter().zip(&accepted.requests) {
        assert_eq!(intent.trigger, RESTART_TRIGGER);
        assert_eq!(&intent.request, request);
        assert_eq!(
            store
                .lookup_trigger_run(&intent.trigger, &request.key)
                .unwrap(),
            None
        );
    }
    let worker = store.register_worker("first-consumer").unwrap();
    let first_page = store.pending_trigger_requests(1).unwrap();
    assert_eq!(first_page, std::slice::from_ref(first));
    let first = &first_page[0];
    let first_run = store
        .create_or_get_trigger_run(&first.trigger, &first.request)
        .unwrap();
    let (first_root, first_receipt) =
        finish_restart_request(&mut store, first, &first_run, &worker);
    assert_eq!(
        store.pending_trigger_requests(1).unwrap(),
        std::slice::from_ref(second)
    );
    assert_eq!(
        store
            .lookup_trigger_run(&second.trigger, &second.request.key)
            .unwrap(),
        None
    );
    drop(store);
    // Only the database path and stage are passed. The new dispatcher has
    // neither a wake hint nor a request or run ID from the accept process.
    lose_restart_reply(path, mode, None);

    let mut store = mode.open(path).unwrap();
    assert_eq!(
        store.lookup(&first_receipt.completion.commit).unwrap(),
        Some(first_receipt.clone())
    );
    assert_eq!(store.trigger_cursor(RESTART_TRIGGER).unwrap(), cursor);
    let recovered_page = store.pending_trigger_requests(1).unwrap();
    assert_eq!(recovered_page, std::slice::from_ref(second));
    let intent = &recovered_page[0]; // Only the durable scan drives this consumer.
    let second_run = store
        .lookup_trigger_run(&intent.trigger, &intent.request.key)
        .unwrap()
        .expect("run must already exist, before replaying creation");
    assert_ne!(first_run.id, second_run.id);
    assert_eq!(
        store
            .create_or_get_trigger_run(&intent.trigger, &intent.request)
            .unwrap(),
        second_run
    );
    let worker = store.register_worker("restarted-worker").unwrap();
    let (second_root, second_receipt) =
        finish_restart_request(&mut store, intent, &second_run, &worker);
    drop(store);

    let mut store = mode.open(path).unwrap();
    // Retry the original evaluator reply and both delivery commands without
    // calling the evaluator again or minting a new occurrence.
    match mode {
        RestartMode::Detached => {
            let from_original_receipt = store
                .read_sensor_evaluation(
                    &origin,
                    &invocation,
                    evaluator_receipt,
                    cas,
                    Instant::now() + Duration::from_secs(10),
                )
                .unwrap();
            assert_eq!(from_original_receipt, accepted);
            assert_eq!(
                store
                    .accept_trigger_evaluation(&from_original_receipt)
                    .unwrap(),
                cursor
            );
        }
        RestartMode::Atomic => atomic::check_metadata_replay(
            &mut store,
            &origin,
            &invocation,
            evaluator_receipt,
            evaluator_bundle,
            cas,
            path.parent().unwrap(),
        ),
    }
    let changed = TriggerRequest::for_catalog_task(&second.request.key, alternate).unwrap();
    let mut conflicting = accepted.clone();
    conflicting.requests[1] = changed.clone();
    assert!(matches!(
        store.accept_trigger_evaluation(&conflicting),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    // Also reach the request-key comparison in a new evaluation at the live
    // cursor revision. The tentative evaluation and request link roll back.
    conflicting.id = "conflicting-poll".into();
    conflicting.expected_revision = cursor.revision;
    assert!(matches!(
        store.accept_trigger_evaluation(&conflicting),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        store
            .lookup_trigger_evaluation(RESTART_TRIGGER, &conflicting.id)
            .unwrap(),
        None
    );
    assert!(matches!(
        store.create_or_get_trigger_run(RESTART_TRIGGER, &changed),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    for (run, root, receipt) in [
        (first_run, first_root, first_receipt),
        (second_run, second_root, second_receipt),
    ] {
        assert_eq!(
            store
                .create_or_get_trigger_run(&run.trigger, &run.request)
                .unwrap(),
            run
        );
        assert_eq!(
            store.plan_catalog_trigger_task(&run).unwrap(),
            Some(root.clone())
        );
        store.acknowledge_trigger_request(&run).unwrap();
        assert!(store.claim(&root.id, &worker, 60_000).unwrap().is_none());
        assert_eq!(
            store.lookup(&receipt.completion.commit).unwrap(),
            Some(receipt.clone())
        );
        assert_eq!(
            store
                .complete_bundle(&receipt.completion, &restart_bundle(ReturnValue::Null))
                .unwrap(),
            receipt
        );
    }
    assert_eq!(store.trigger_cursor(RESTART_TRIGGER).unwrap(), cursor);
    assert_eq!(
        store
            .lookup_trigger_evaluation(RESTART_TRIGGER, RESTART_EVALUATION)
            .unwrap(),
        Some(accepted)
    );
    assert_eq!(
        store.lookup(EVALUATOR_COMMIT).unwrap(),
        Some(evaluator_receipt.clone())
    );
    assert!(
        store
            .claim(
                &evaluator_receipt.completion.fence.invocation,
                &worker,
                60_000
            )
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.lookup_bundle(EVALUATOR_COMMIT).unwrap(),
        Some(evaluator_bundle.clone())
    );
    assert!(store.pending_trigger_requests(1).unwrap().is_empty());
    assert_eq!(store.discover_trigger_requests(0, 3).unwrap(), history);
    assert!(store.ready(None, 8).unwrap().ready.is_empty());
    let counts: (i64, i64, i64, i64, i64) = store
        .conn
        .query_row(
            "SELECT (SELECT count(*) FROM trigger_evaluation),
                    (SELECT count(*) FROM trigger_logical_run),
                    (SELECT count(*) FROM attempt),
                    (SELECT count(*) FROM accepted),
                    (SELECT count(*) FROM outcome_outbox)",
            [],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .unwrap();
    // One sensor attempt/receipt plus one for each of its two requested roots.
    assert_eq!(counts, (1, 2, 3, 3, 3));
}
