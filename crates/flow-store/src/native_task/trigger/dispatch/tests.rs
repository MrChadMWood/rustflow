use super::*;
use crate::{native_task::TriggerEvaluation, test_scratch::Scratch};
use flow_model::native_task::{Invocation, InvocationId, LossPolicy, TaskCommands};
use std::{path::Path, process::Command, sync::Barrier, thread};

fn request(key: &str, payload: &[u8]) -> TriggerRequest {
    TriggerRequest {
        key: key.into(),
        payload: payload.into(),
    }
}

fn accept(store: &mut SqliteTaskStore, expected_revision: i64, requests: Vec<TriggerRequest>) {
    store
        .accept_trigger_evaluation(&TriggerEvaluation {
            trigger: "sensor-a".into(),
            id: format!("evaluation-{expected_revision}"),
            expected_revision,
            next_cursor: vec![],
            requests,
        })
        .unwrap();
}

const CRASH_TEST_DB: &str = "RUSTFLOW_TEST_TRIGGER_DISPATCH_CHILD_DB";
const EXIT_AFTER_CREATE: i32 = 86;

#[test]
fn subprocess_exits_after_create_before_ack() {
    let Some(path) = std::env::var_os(CRASH_TEST_DB) else {
        return;
    };
    let mut store = SqliteTaskStore::open(Path::new(&path)).unwrap();
    store
        .create_or_get_trigger_run("sensor-a", &request("first", b"x\0y\xff"))
        .unwrap();
    // Skip destructors (including closing SQLite) without acknowledging or
    // communicating the run ID to the dispatcher that will recover.
    std::process::exit(EXIT_AFTER_CREATE);
}

#[test]
fn backend_reopen_recovers_same_run_after_dispatcher_exit() {
    let scratch = Scratch::new("trigger-dispatch-exit");
    let path = scratch.path().join("tasks.db");
    let first = request("first", b"x\0y\xff");
    let second = request("second", b"next");
    let mut store = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    accept(&mut store, 0, vec![first.clone(), second.clone()]);
    drop(store);

    let (_, module) = module_path!().split_once("::").unwrap();
    let child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            &format!("{module}::subprocess_exits_after_create_before_ack"),
        ])
        .env(CRASH_TEST_DB, &path)
        .output()
        .unwrap();
    assert_eq!(child.status.code(), Some(EXIT_AFTER_CREATE), "{child:?}");

    let mut store = SqliteTaskStore::open(&path).unwrap();
    let pending = store.pending_trigger_requests(1).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].request, first);
    let recovered = store
        .lookup_trigger_run("sensor-a", "first")
        .unwrap()
        .unwrap();
    assert_eq!(
        recovered.id,
        "trigger-run-v1:sha256:6c6138d5eca44249c2c8f117984b49521d19f06c3a323e9a00778817479ca428"
    );
    assert_eq!(recovered.trigger, "sensor-a");
    assert_eq!(recovered.request, first);
    assert_eq!(
        store
            .create_or_get_trigger_run(&pending[0].trigger, &pending[0].request)
            .unwrap(),
        recovered
    );
    assert_eq!(store.pending_trigger_requests(1).unwrap(), pending);
    assert_eq!(
        store.lookup_trigger_run("sensor-a", "second").unwrap(),
        None
    );
    let count: i64 = store
        .conn
        .query_row("SELECT count(*) FROM trigger_logical_run", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 1);
    assert_eq!(store.ready(None, 10).unwrap().scanned, 0);
    let count: i64 = store
        .conn
        .query_row("SELECT count(*) FROM invocation", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 0);

    // A later request can be acknowledged while the earlier request remains
    // visible. A cumulative delivery watermark would silently lose the first.
    let later = store
        .create_or_get_trigger_run("sensor-a", &second)
        .unwrap();
    store.acknowledge_trigger_request(&later).unwrap();
    assert_eq!(
        store.pending_trigger_requests(MAX_DISCOVERY_PAGE).unwrap(),
        pending
    );
    // Lose the acknowledgement response as well, and repeat after reopen.
    store.acknowledge_trigger_request(&recovered).unwrap();
    drop(store);

    let mut store = SqliteTaskStore::open(&path).unwrap();
    assert!(store.pending_trigger_requests(1).unwrap().is_empty());
    store.acknowledge_trigger_request(&recovered).unwrap();
    accept(&mut store, 1, vec![first.clone(), second]);
    assert_eq!(store.discover_trigger_requests(0, 10).unwrap().len(), 2);
    assert!(store.pending_trigger_requests(1).unwrap().is_empty());
    assert_eq!(
        store.lookup_trigger_run("sensor-a", "first").unwrap(),
        Some(recovered.clone())
    );
    assert_eq!(
        store.create_or_get_trigger_run("sensor-a", &first).unwrap(),
        recovered
    );
}

#[test]
fn concurrent_creates_converge_and_delivery_checks_exact_binding() {
    let scratch = Scratch::new("trigger-dispatch-race");
    let path = scratch.path().join("tasks.db");
    let intent = request("work", b"payload\0");
    let changed = request("work", b"payload\x01");
    let mut store = SqliteTaskStore::initialize(&path, "deployment").unwrap();
    assert!(matches!(
        store.create_or_get_trigger_run("sensor-a", &intent),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    accept(&mut store, 0, vec![intent.clone()]);
    let prediction = TriggerRun {
        id: trigger_run_id("deployment", "sensor-a", &intent.key).unwrap(),
        trigger: "sensor-a".into(),
        request: intent.clone(),
    };
    assert!(matches!(
        store.acknowledge_trigger_request(&prediction),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        store.create_or_get_trigger_run("sensor-a", &changed),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(store.lookup_trigger_run("sensor-a", "work").unwrap(), None);
    for limit in [0, MAX_DISCOVERY_PAGE + 1] {
        assert!(matches!(
            store.pending_trigger_requests(limit),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }

    let left = SqliteTaskStore::open(&path).unwrap();
    let right = SqliteTaskStore::open(&path).unwrap();
    let barrier = Barrier::new(2);
    thread::scope(|scope| {
        let create = |mut worker: SqliteTaskStore| {
            barrier.wait();
            worker
                .create_or_get_trigger_run("sensor-a", &intent)
                .unwrap()
        };
        let a = scope.spawn(move || create(left));
        let b = scope.spawn(move || create(right));
        assert_eq!(a.join().unwrap(), prediction);
        assert_eq!(b.join().unwrap(), prediction);
    });
    let count: i64 = store
        .conn
        .query_row("SELECT count(*) FROM trigger_logical_run", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 1);
    for wrong in [
        TriggerRun {
            id: "wrong".into(),
            ..prediction.clone()
        },
        TriggerRun {
            request: changed.clone(),
            ..prediction.clone()
        },
    ] {
        assert!(matches!(
            store.acknowledge_trigger_request(&wrong),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    assert_eq!(
        store.pending_trigger_requests(1).unwrap()[0].request,
        intent
    );
    store.acknowledge_trigger_request(&prediction).unwrap();
    assert!(matches!(
        store.create_or_get_trigger_run("sensor-a", &changed),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        store.lookup_trigger_run("sensor-a", "work").unwrap(),
        Some(prediction)
    );
    assert!(store.pending_trigger_requests(1).unwrap().is_empty());
}

#[test]
fn does_not_adopt_existing_tasks_under_derived_run_id() {
    let scratch = Scratch::new("trigger-dispatch-id-conflict");
    let mut store =
        SqliteTaskStore::initialize(&scratch.path().join("tasks.db"), "deployment").unwrap();
    let intent = request("work", b"payload");
    accept(&mut store, 0, vec![intent.clone()]);
    let digest = flow_model::identity::blob_digest(b"independent task");
    let id = InvocationId {
        run: trigger_run_id("deployment", "sensor-a", &intent.key).unwrap(),
        revision: "r1".into(),
        task: "independent".into(),
    };
    assert!(matches!(
        store.submit(&Invocation {
            id: id.clone(),
            definition: digest.clone(),
            inputs: digest.clone(),
            output_contract: digest,
            loss_policy: LossPolicy::Hold,
        }),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    // Inject the old collision directly. Even with existing unexpected rows,
    // dispatch must not adopt a task submitted by an unrelated path.
    store.conn.execute("INSERT INTO invocation (run, revision, task, definition, inputs, output_contract, retry_safe)
        VALUES (?1, ?2, ?3, ?4, ?4, ?4, 0)", rusqlite::params![id.run, id.revision, id.task, flow_model::identity::blob_digest(b"foreign")]).unwrap();
    assert!(matches!(
        store.create_or_get_trigger_run("sensor-a", &intent),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(store.lookup_trigger_run("sensor-a", "work").unwrap(), None);
    assert_eq!(
        store.pending_trigger_requests(1).unwrap()[0].request,
        intent
    );
    assert_eq!(store.ready(None, 10).unwrap().ready, vec![id]);
}

#[test]
fn run_id_is_scoped_and_unambiguously_encoded() {
    let id = trigger_run_id("a", "b:c", "d").unwrap();
    for (namespace, trigger, request) in [
        ("a:b", "c", "d"),
        ("a", "b", "c:d"),
        ("a", "b:c", "e"),
        ("other", "b:c", "d"),
    ] {
        assert_ne!(trigger_run_id(namespace, trigger, request).unwrap(), id);
    }
    assert!(valid_key(&id));
    for bad in ["", "invalid key", &"x".repeat(129)] {
        assert_eq!(trigger_run_id(bad, "b:c", "d"), None);
        assert_eq!(trigger_run_id("a", bad, "d"), None);
        assert_eq!(trigger_run_id("a", "b:c", bad), None);
    }
}
