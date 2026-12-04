use super::*;
use crate::test_scratch::Scratch;
use flow_model::{
    identity::blob_digest,
    native_task::{
        Checkpoint, Completion, EmptyCapture, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        Receipt, TaskCommands,
    },
    native_trigger::CatalogTaskCut,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use std::{
    path::Path,
    process::{self, Command},
};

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

const RESTART_DB: &str = "RUSTFLOW_TEST_TRIGGER_RESTART_DB";
const RESTART_STAGE: &str = "RUSTFLOW_TEST_TRIGGER_RESTART_STAGE";
const EXIT_AT_WAL_COMMIT: i32 = 87;
const RESTART_TRIGGER: &str = "restart-sensor";
const RESTART_EVALUATION: &str = "poll-1";
const RESTART_WORKSPACE: &str = "workspace:r128:00000000000000000000000000000001";
const RESTART_ITEMS: [&str; 2] = ["item-1", "item-2"];

fn restart_cut(item: &str) -> CatalogTaskCut {
    CatalogTaskCut {
        task: "process-item".into(),
        definition: blob_digest(b"process-item"),
        inputs: blob_digest(item.as_bytes()),
        output_contract: blob_digest(b"processed-item"),
    }
}

fn restart_evaluation(cursor: &TriggerCursor, through: i64) -> TriggerEvaluation {
    // Fixture-only adaptation of a scalar result over a fixed ordered input.
    // The worker reports the last observed offset, not arbitrary request bytes.
    let start = match cursor.value.as_slice() {
        b"" => 0,
        [offset] => usize::from(*offset),
        other => panic!("unexpected fixture cursor: {other:?}"),
    };
    let end = usize::try_from(through).unwrap();
    let items = &RESTART_ITEMS[start..end];
    TriggerEvaluation {
        trigger: RESTART_TRIGGER.into(),
        id: RESTART_EVALUATION.into(),
        expected_revision: cursor.revision,
        next_cursor: vec![u8::try_from(end).unwrap()],
        requests: items
            .iter()
            .map(|item| TriggerRequest::for_catalog_task(item, &restart_cut(item)).unwrap())
            .collect(),
    }
}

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

fn produce_restart_evaluation(path: &Path, store: &mut SqliteTaskStore) -> TriggerEvaluation {
    let cursor = store.trigger_cursor(RESTART_TRIGGER).unwrap();
    assert_eq!(cursor, TriggerCursor::default());
    let worker = store.register_worker("sensor-worker").unwrap();
    let fence = ordinary_claim(
        store,
        &worker,
        RESTART_EVALUATION,
        blob_digest(
            &[
                cursor.revision.to_be_bytes().as_slice(),
                &cursor.value,
                RESTART_ITEMS.join("\0").as_bytes(),
            ]
            .concat(),
        ),
        blob_digest(b"fixture sensor last observed offset"),
    );
    // The finite sensor body runs once, between ordinary claim and completion.
    let through = RESTART_ITEMS.len();
    let bundle = restart_bundle(ReturnValue::Integer(i64::try_from(through).unwrap()));
    let receipt = store
        .complete_bundle(
            &Completion {
                fence,
                commit: RESTART_EVALUATION.into(),
                status: bundle.status(),
                outcome: bundle.outcome_digest(),
            },
            &bundle,
        )
        .unwrap();

    // Read back the exact ordinary acceptance, not the worker's local return.
    let reader = SqliteTaskStore::open_read_only(path).unwrap();
    assert_eq!(reader.lookup(RESTART_EVALUATION).unwrap(), Some(receipt));
    let retained = reader.lookup_bundle(RESTART_EVALUATION).unwrap().unwrap();
    assert_eq!(retained, bundle);
    assert_eq!(reader.trigger_cursor(RESTART_TRIGGER).unwrap(), cursor);
    assert!(reader.pending_trigger_requests(1).unwrap().is_empty());
    let ProposedOutcome::Succeeded {
        returned: Some(ReturnValue::Integer(through)),
        ..
    } = retained.proposal()
    else {
        panic!("expected the retained scalar sensor offset");
    };
    restart_evaluation(&cursor, *through)
}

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

#[test]
fn subprocess_loses_reply_at_trigger_wal_commit() {
    let Some(path) = std::env::var_os(RESTART_DB) else {
        return;
    };
    let path = Path::new(&path);
    let mut store = SqliteTaskStore::open(path).unwrap();
    let stage = std::env::var(RESTART_STAGE).unwrap();
    let prepared = (stage == "accept").then(|| produce_restart_evaluation(path, &mut store));
    // On this child connection only: SQLite invokes the hook after committing
    // the WAL write but before COMMIT returns to the native command. Exit
    // without closing SQLite, returning a reply, or doing another write.
    store.conn.wal_hook(Some(|_, pages| {
        if pages > 0 {
            process::exit(EXIT_AT_WAL_COMMIT);
        }
        Ok(())
    }));
    match stage.as_str() {
        "accept" => {
            store.accept_trigger_evaluation(&prepared.unwrap()).unwrap();
        }
        "create" => {
            // This consumer is passed no request key, evaluator or scan token.
            let pending = store.pending_trigger_requests(1).unwrap();
            let [intent] = pending.as_slice() else {
                panic!("expected one accepted request on startup");
            };
            store
                .create_or_get_trigger_run(&intent.trigger, &intent.request)
                .unwrap();
        }
        other => panic!("unexpected trigger restart stage: {other}"),
    }
    panic!("native command returned before fault injection");
}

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
    assert!(store.pending_trigger_requests(1).unwrap().is_empty());
    drop(store);

    let (_, module) = module_path!().split_once("::").unwrap();
    let lose_reply = |stage: &str| {
        let child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("{module}::subprocess_loses_reply_at_trigger_wal_commit"),
            ])
            .env(RESTART_DB, &path)
            .env(RESTART_STAGE, stage)
            .output()
            .unwrap();
        assert_eq!(
            child.status.code(),
            Some(EXIT_AT_WAL_COMMIT),
            "{stage}: {child:?}"
        );
    };
    lose_reply("accept");

    let mut store = SqliteTaskStore::open(&path).unwrap();
    let accepted = store
        .lookup_trigger_evaluation(RESTART_TRIGGER, RESTART_EVALUATION)
        .unwrap()
        .unwrap();
    assert_eq!(accepted, restart_evaluation(&TriggerCursor::default(), 2));
    let evaluator_receipt = store.lookup(RESTART_EVALUATION).unwrap().unwrap();
    let evaluator_bundle = restart_bundle(ReturnValue::Integer(2));
    assert_eq!(
        evaluator_receipt.completion.outcome,
        evaluator_bundle.outcome_digest()
    );
    assert_eq!(
        store.lookup_bundle(RESTART_EVALUATION).unwrap(),
        Some(evaluator_bundle.clone())
    );
    let cursor = TriggerCursor {
        revision: 1,
        value: vec![2],
    };
    assert_eq!(store.trigger_cursor(RESTART_TRIGGER).unwrap(), cursor);
    assert_eq!(store.accept_trigger_evaluation(&accepted).unwrap(), cursor);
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
    lose_reply("create");

    let mut store = SqliteTaskStore::open(&path).unwrap();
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

    let mut store = SqliteTaskStore::open(&path).unwrap();
    // Retry the original evaluator reply and both delivery commands without
    // calling the evaluator again or minting a new occurrence.
    assert_eq!(store.accept_trigger_evaluation(&accepted).unwrap(), cursor);
    let changed = TriggerRequest::for_catalog_task(&second.request.key, &alternate).unwrap();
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
        store.lookup(RESTART_EVALUATION).unwrap(),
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
        store.lookup_bundle(RESTART_EVALUATION).unwrap(),
        Some(evaluator_bundle)
    );
    assert!(store.pending_trigger_requests(1).unwrap().is_empty());
    assert_eq!(store.discover_trigger_requests(0, 3).unwrap(), history);
    assert!(store.ready(None, 8).unwrap().ready.is_empty());
    let counts: (i64, i64, i64, i64) = store
        .conn
        .query_row(
            "SELECT (SELECT count(*) FROM trigger_evaluation),
                    (SELECT count(*) FROM trigger_logical_run),
                    (SELECT count(*) FROM attempt),
                    (SELECT count(*) FROM accepted)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    // One sensor attempt/receipt plus one for each of its two requested roots.
    assert_eq!(counts, (1, 2, 3, 3));
}
