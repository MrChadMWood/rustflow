use super::*;
use crate::test_scratch::Scratch;
use flow_model::{
    identity::blob_digest,
    native_task::{
        Checkpoint, Completion, EmptyCapture, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        TaskCommands,
    },
    native_trigger::CatalogTaskCut,
};
use std::process::{self, Command};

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

fn restart_cut() -> CatalogTaskCut {
    CatalogTaskCut {
        task: "process-item".into(),
        definition: blob_digest(b"process-item"),
        inputs: blob_digest(b"item-1"),
        output_contract: blob_digest(b"processed-item"),
    }
}

fn restart_evaluation() -> TriggerEvaluation {
    TriggerEvaluation {
        trigger: RESTART_TRIGGER.into(),
        id: RESTART_EVALUATION.into(),
        expected_revision: 0,
        next_cursor: b"seen-item-1".to_vec(),
        requests: vec![TriggerRequest::for_catalog_task("item-1", &restart_cut()).unwrap()],
    }
}

#[test]
fn subprocess_loses_reply_at_trigger_wal_commit() {
    let Some(path) = std::env::var_os(RESTART_DB) else {
        return;
    };
    let mut store = SqliteTaskStore::open(std::path::Path::new(&path)).unwrap();
    // On this child connection only: SQLite invokes the hook after committing
    // the WAL write but before COMMIT returns to the native command. Exit
    // without closing SQLite, returning a reply, or doing another write.
    store.conn.wal_hook(Some(|_, pages| {
        if pages > 0 {
            process::exit(EXIT_AT_WAL_COMMIT);
        }
        Ok(())
    }));
    match std::env::var(RESTART_STAGE).unwrap().as_str() {
        "accept" => {
            store
                .accept_trigger_evaluation(&restart_evaluation())
                .unwrap();
        }
        "create" => {
            let pending = store.pending_trigger_requests(8).unwrap();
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
    let cut = restart_cut();
    let alternate = CatalogTaskCut {
        inputs: blob_digest(b"different-item"),
        ..cut.clone()
    };
    let mut store = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    store.publish_catalog_task_cut(&cut).unwrap();
    store.publish_catalog_task_cut(&alternate).unwrap();
    assert!(store.pending_trigger_requests(8).unwrap().is_empty());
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

    let store = SqliteTaskStore::open(&path).unwrap();
    let accepted = store
        .lookup_trigger_evaluation(RESTART_TRIGGER, RESTART_EVALUATION)
        .unwrap()
        .unwrap();
    assert_eq!(accepted, restart_evaluation());
    let pending = store.pending_trigger_requests(8).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].trigger, RESTART_TRIGGER);
    assert_eq!(pending[0].request, accepted.requests[0]);
    let key = &pending[0].request.key;
    assert_eq!(
        store.lookup_trigger_run(RESTART_TRIGGER, key).unwrap(),
        None
    );
    drop(store);
    // Only the database path and stage are passed. The new dispatcher has
    // neither a wake hint nor a request or run ID from the accept process.
    lose_reply("create");

    let mut store = SqliteTaskStore::open(&path).unwrap();
    let recovered_page = store.pending_trigger_requests(8).unwrap();
    assert_eq!(recovered_page, pending);
    let intent = &recovered_page[0];
    let run = store
        .lookup_trigger_run(&intent.trigger, &intent.request.key)
        .unwrap()
        .expect("run must already exist, before replaying creation");
    assert_eq!(run.request, intent.request);
    assert_eq!(run.trigger, intent.trigger);
    assert_eq!(
        store
            .create_or_get_trigger_run(&intent.trigger, &intent.request)
            .unwrap(),
        run
    );

    let changed = TriggerRequest::for_catalog_task(key, &alternate).unwrap();
    assert!(matches!(
        store.create_or_get_trigger_run(RESTART_TRIGGER, &changed),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let root = store.plan_catalog_trigger_task(&run).unwrap().unwrap();
    assert_eq!(root, cut.invocation(&run.id).unwrap());
    store.acknowledge_trigger_request(&run).unwrap();
    let worker = store.register_worker("restarted-worker").unwrap();
    assert_eq!(store.ready(None, 8).unwrap().ready, vec![root.id.clone()]);
    let admission = store.claim(&root.id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(admission.invocation, root);
    let receipt = store
        .complete(&Completion {
            fence: admission.fence,
            commit: "processed-item-1".into(),
            status: OutcomeStatus::Succeeded,
            outcome: blob_digest(b"item-1-result"),
        })
        .unwrap();
    drop(store);

    let mut store = SqliteTaskStore::open(&path).unwrap();
    // A new evaluation may reuse the accepted bytes but cannot requeue
    // delivery or make the completed invocation claimable again.
    store
        .accept_trigger_evaluation(&TriggerEvaluation {
            id: "poll-2".into(),
            expected_revision: 1,
            ..accepted
        })
        .unwrap();
    assert!(matches!(
        store.create_or_get_trigger_run(RESTART_TRIGGER, &changed),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(store.pending_trigger_requests(8).unwrap().is_empty());
    assert_eq!(store.discover_trigger_requests(0, 8).unwrap(), pending);
    assert_eq!(
        store
            .create_or_get_trigger_run(RESTART_TRIGGER, &intent.request)
            .unwrap(),
        run
    );
    assert_eq!(
        store.plan_catalog_trigger_task(&run).unwrap(),
        Some(root.clone())
    );
    store.acknowledge_trigger_request(&run).unwrap();
    assert!(store.pending_trigger_requests(8).unwrap().is_empty());
    assert!(store.ready(None, 8).unwrap().ready.is_empty());
    assert!(store.claim(&root.id, &worker, 60_000).unwrap().is_none());
    assert_eq!(store.lookup("processed-item-1").unwrap(), Some(receipt));
}
