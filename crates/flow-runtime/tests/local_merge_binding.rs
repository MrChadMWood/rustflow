#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_consumption::{
        ConsumptionConfirmation, ConsumptionReconciliationHistory, ProtectedConsumptionHistory,
        ProtectedConsumptionIntent,
    },
    native_selection::{CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{Cancellation, InvocationId, TaskCommands},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store::{
    destination_inbox::Inbox,
    native_artifacts::LocalArtifacts,
    native_task::{SqliteTaskStore, local_preview::NAMESPACE},
};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    net::Shutdown,
    num::NonZeroU64,
    os::unix::{
        fs::{DirBuilderExt, PermissionsExt},
        net::UnixStream,
    },
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
};

const STOCK_REFUSAL: &str = "__orders_merge_operator";
const ADAPTER: &str = "rustflow/private-orders-merge/v1";
const BODY: &str = r#"{"order":1}"#;

struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn write_config(path: &Path, descriptor: &Value) {
    fs::write(path, serde_json::to_vec(descriptor).unwrap()).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

fn json_reply(output: Output) -> Value {
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}

fn refused(output: Output, code: &str) {
    assert!(!output.status.success(), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(code),
        "{output:?}"
    );
}

fn expect_no_socket(mut server: Child, code: &str) {
    let mut first_line = String::new();
    BufReader::new(server.stdout.take().unwrap())
        .read_line(&mut first_line)
        .unwrap();
    if !first_line.is_empty() {
        server.kill().unwrap();
        server.wait().unwrap();
        panic!("unexpected receipt endpoint: {first_line}");
    }
    refused(server.wait_with_output().unwrap(), code);
}

#[test]
#[ignore = "requires the exact private sidecar and stock wheel engine installed separately"]
fn configured_merge_recovers_original_zero_row_receipt_after_lost_reply() {
    let installed = |name| {
        let path = PathBuf::from(std::env::var_os(name).expect(name));
        assert!(path.is_absolute() && fs::symlink_metadata(&path).unwrap().is_file());
        path
    };
    let merge = installed("RUSTFLOW_TEST_INSTALLED_MERGE_ENGINE");
    let stock = installed("RUSTFLOW_TEST_STOCK_LOCAL_ENGINE");
    assert!(stock.ends_with("flow_sdk/_bin/flow-local"));
    assert_ne!(merge.canonicalize().unwrap(), stock.canonicalize().unwrap());
    let root = Scratch(
        std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("rf-merge-{}", std::process::id())),
    );
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    let native = root.0.join("state.sqlite");
    let dest = root.0.join("orders.sqlite");
    let socket = root.0.join("original.sock");
    let cas = root.0.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
    LocalArtifacts::initialize(&cas, NAMESPACE).unwrap();
    let mut store = SqliteTaskStore::initialize(&native, NAMESPACE).unwrap();
    let deployment = store.deployment().clone();
    let schema = blob_digest(b"landing orders schema");
    let config = root.0.join("service.json");
    let stamp = |path: &Path| fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    stamp(&native);
    let command = |engine: &Path| {
        let mut command = Command::new(engine);
        command.current_dir(&root.0).env_remove("PYTHONPATH");
        command
    };
    let capture = |expected: i64, poll: Value| {
        write_config(
            &config,
            &json!({
                "version":1, "native_db":native, "namespace":deployment.namespace,
                "incarnation":deployment.incarnation, "source":"orders",
                "expected_revision":expected, "next_cursor":blob_digest(&expected.to_le_bytes()),
                "window":blob_digest(b"window"), "schema":schema, "poll":poll,
            }),
        );
        json_reply(
            command(&stock)
                .args(["operator-inbox-delivery", "capture"])
                .arg(&config)
                .output()
                .unwrap(),
        )
    };
    let batch = capture(0, json!({"kind":"batch", "artifact_root":cas, "utf8":BODY}));
    assert_eq!(batch["revision"], 1);
    let empty = capture(1, json!({"kind":"empty"}));
    assert_eq!(empty["revision"], 2);
    assert_eq!(empty["materializations"], json!([]));
    let commit = batch["commit"].as_str().unwrap();
    let inputs = store.materializations(commit).unwrap();
    let [input] = inputs.as_slice() else {
        panic!("singleton batch required")
    };
    assert_eq!(input.artifact.blob_digest(), blob_digest(BODY.as_bytes()));
    assert_eq!(batch["materializations"], json!([input.id]));
    let readers = [(schema, blob_digest(b"exact single order reader"))].into();
    let pending = CaptureSelectionRequest {
        consumer: "incremental-merge",
        target: "warehouse",
        target_incarnation: "warehouse-test-v1",
        generation: NonZeroU64::MIN,
        policy: &blob_digest(b"singleton merge"),
        source: "orders",
        cut: 2,
        after: 0,
        limit: 1,
        readers: &readers,
        exact_inputs: None,
    };
    let backlog = store.plan_pending_capture_inputs(&pending).unwrap();
    assert_eq!(backlog.batches()[0].batch.materializations, inputs);
    let exact_inputs = [input.id.clone()];
    let exact = CaptureSelectionRequest {
        exact_inputs: Some(&exact_inputs),
        ..pending
    };
    let selected = store.plan_capture_inputs(&exact).unwrap();
    let operation = selected.scope().application_digest(&input.id).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&selected, &operation).unwrap();
    let id = InvocationId {
        run: "orders-load".into(),
        revision: "original-cut".into(),
        task: "merge".into(),
    };
    let resource = "warehouse";
    let binding = json!({
        "version":1, "namespace":deployment.namespace, "incarnation":deployment.incarnation,
        "run":id.run, "revision":id.revision, "task":id.task, "intent":intent.canonical_json(),
        "destination":json!({
            "adapter":ADAPTER, "destination_scope":intent.scope_digest(), "resource":resource
        }).to_string(),
    });
    let identity = blob_digest(
        &serde_json::to_vec(&(ADAPTER, &deployment, &id, intent.canonical_json(), resource))
            .unwrap(),
    );
    let db = Connection::open(&dest).unwrap();
    stamp(&dest);
    db.execute_batch(
        "CREATE TABLE merge_binding (singleton INTEGER PRIMARY KEY CHECK(singleton = 1), identity TEXT NOT NULL) STRICT;
         CREATE TABLE orders (id INTEGER PRIMARY KEY, body BLOB NOT NULL) STRICT;
         CREATE TABLE receipts (operation TEXT PRIMARY KEY, confirmation TEXT NOT NULL) STRICT;",
    ).unwrap();
    db.execute("INSERT INTO merge_binding VALUES (1, ?1)", [&identity])
        .unwrap();
    db.execute("INSERT INTO orders VALUES (1, ?1)", [BODY.as_bytes()])
        .unwrap();
    let count = || {
        db.query_row::<i64, _, _>("SELECT count(*) FROM receipts", [], |r| r.get(0))
            .unwrap()
    };
    let read_saved = || {
        let raw: String = db
            .query_row(
                "SELECT confirmation FROM receipts WHERE operation = ?1",
                [&operation],
                |r| r.get(0),
            )
            .unwrap();
        ConsumptionConfirmation::parse_retained(&raw, NAMESPACE).unwrap()
    };
    assert_eq!(count(), 0);
    let dispatch = json!({
        "binding":binding, "native_db":native, "merge_db":dest, "artifact_root":cas,
        "receipt_socket":socket, "exact_selection":ExactCaptureRequest::from_request(&exact).unwrap().canonical_json(),
    });
    let invoke = |action: &str, descriptor: &Value| {
        write_config(&config, descriptor);
        command(&merge).arg(action).arg(&config).output().unwrap()
    };
    write_config(&config, &dispatch);
    let unknown = command(&stock)
        .args([STOCK_REFUSAL, "submit"])
        .arg(&config)
        .output()
        .unwrap();
    assert!(!unknown.status.success(), "{unknown:?}");
    assert!(unknown.stdout.is_empty(), "{unknown:?}");
    refused(
        command(&merge)
            .arg("submit")
            .arg(&config)
            .arg(root.0.join("caller-selected.sock"))
            .output()
            .unwrap(),
        "MERGE_BINDING_REFUSED",
    );
    let mut forged = dispatch.clone();
    forged["binding"]["incarnation"] = json!("different-incarnation");
    refused(invoke("submit", &forged), "MERGE_BINDING_REFUSED");
    forged = dispatch.clone();
    forged["binding"]["destination"] = json!(
        json!({"adapter":"rustflow/destination-inbox/receipt/v1",
            "destination_scope":intent.scope_digest(), "resource":resource})
        .to_string()
    );
    refused(invoke("submit", &forged), "MERGE_BINDING_REFUSED");
    write_config(&config, &dispatch);
    fs::set_permissions(&config, fs::Permissions::from_mode(0o644)).unwrap();
    refused(
        command(&merge).arg("submit").arg(&config).output().unwrap(),
        "MERGE_BINDING_REFUSED",
    );
    stamp(&config);
    assert_eq!(
        json_reply(invoke("submit", &dispatch))["status"],
        "submitted"
    );

    // There is no receipt listener during this attempt. The real writer
    // commits, but the native gated runner never receives confirmation.
    refused(invoke("run", &dispatch), "MERGE_UNCONFIRMED_CHECK_HISTORY");
    let saved = read_saved();
    assert_eq!(saved.changed_rows(), 0);
    assert_eq!(saved.applied(), exact_inputs);
    assert!(intent.matches_confirmation(&saved));
    assert_eq!(count(), 1);
    assert_eq!(
        store.consumed_input(intent.scope(), &input.id).unwrap(),
        None
    );
    assert_eq!(store.cancel(&id).unwrap(), Cancellation::HeldForRecovery);
    drop(store);
    let store = SqliteTaskStore::open_read_only(&native).unwrap();
    let held = store.inspect_held_consumption(&id).unwrap().unwrap();
    assert_eq!(held.intent, intent);
    assert_eq!(held.hold.summary.epoch, 1);
    assert_eq!(
        json_reply(invoke("run", &dispatch))["status"],
        "not_admitted"
    );
    let assert_held = || {
        assert_eq!(
            store.inspect_held_consumption(&id).unwrap().as_ref(),
            Some(&held)
        );
        assert_eq!(
            store.consumed_input(intent.scope(), &input.id).unwrap(),
            None
        );
        assert_eq!(store.lookup_consumption_reconciliation(&id).unwrap(), None);
        assert_eq!(count(), 1);
    };
    assert_held();
    fs::rename(&cas, root.0.join("removed-cas")).unwrap();
    let reader = json!({"binding":binding, "merge_db":dest, "receipt_socket":socket});
    let recovery = json!({
        "binding":binding, "native_db":native, "receipt_socket":socket,
        "attempt":held.hold.summary.attempt, "hold_generation":held.hold.summary.generation,
        "actor":"fixture-operator", "reason":"original-merge-receipt",
    });
    let serve = |desc: &Value| {
        write_config(&config, desc);
        command(&merge)
            .arg("serve-receipt")
            .arg(&config)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    };
    let ready = |mut server: Child| {
        let mut first_line = String::new();
        BufReader::new(server.stdout.as_mut().unwrap())
            .read_line(&mut first_line)
            .unwrap();
        assert_eq!(first_line, "ready\n", "{server:?}");
        server
    };
    let mut wrong = recovery.clone();
    wrong["hold_generation"] = json!(held.hold.summary.generation + 1);
    refused(invoke("reconcile", &wrong), "MERGE_BINDING_REFUSED");
    refused(
        invoke("reconcile", &recovery),
        "MERGE_UNCONFIRMED_CHECK_HISTORY",
    );
    let mut wrong_reader = reader.clone();
    wrong_reader["binding"]["task"] = json!("another-task");
    expect_no_socket(serve(&wrong_reader), "MERGE_BINDING_REFUSED");
    let key = |s| StableKey::new(s).unwrap();
    let writes = WriteSet::new(key(NAMESPACE), &[WriteScope::Resource(key(resource))]).unwrap();
    let inbox_path = root.0.join("not-a-merge.sqlite");
    let inbox = Inbox::initialize(&inbox_path, &intent.scope_digest(), &writes).unwrap();
    stamp(&inbox_path);
    wrong_reader = reader.clone();
    wrong_reader["merge_db"] = json!(inbox_path);
    expect_no_socket(serve(&wrong_reader), "MERGE_BINDING_REFUSED");
    assert_eq!(inbox.lookup(&intent).unwrap(), None);

    // A caller cannot choose an endpoint or submit proof to the read-only service.
    let mut server = ready(serve(&reader));
    let mut untrusted = UnixStream::connect(&socket).unwrap();
    untrusted
        .write_all(br#"{"endpoint":"other.sock"}"#)
        .unwrap();
    untrusted.shutdown(Shutdown::Write).unwrap();
    assert!(!server.wait().unwrap().success());
    let mut wrong = recovery.clone();
    wrong["merge_db"] = json!(inbox_path);
    refused(invoke("reconcile", &wrong), "MERGE_BINDING_REFUSED");
    assert_held();
    let durable_before = fs::read(&dest).unwrap();

    let server = ready(serve(&reader));
    let response = json_reply(invoke("reconcile", &recovery));
    assert_eq!(response["status"], "accepted");
    assert!(server.wait_with_output().unwrap().status.success());
    assert!(!socket.exists());
    drop(store);
    let store = SqliteTaskStore::open_read_only(&native).unwrap();
    let audit = store
        .lookup_consumption_reconciliation(&id)
        .unwrap()
        .unwrap();
    let receipt = audit.result.receipt;
    assert_eq!(receipt.completion.commit, response["commit"]);
    assert_eq!(audit.original, held);
    assert_eq!(audit.authority, deployment);
    assert_eq!(audit.confirmation, saved);
    assert_eq!(receipt.completion.fence.attempt, held.hold.summary.attempt);
    assert_eq!(receipt.completion.outcome, saved.outcome_digest());
    assert_eq!(
        store.lookup(&receipt.completion.commit).unwrap(),
        Some(receipt.clone())
    );
    assert_eq!(store.inspect_held_consumption(&id).unwrap(), None);
    assert_eq!(
        store
            .consumed_input(intent.scope(), &input.id)
            .unwrap()
            .as_deref(),
        Some(receipt.completion.commit.as_str())
    );
    assert!(
        store
            .materializations(&receipt.completion.commit)
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.checkpoint("orders").unwrap().revision, 2);
    assert_eq!(count(), 1);
    assert_eq!(fs::read(&dest).unwrap(), durable_before);
    let body: Vec<u8> = db
        .query_row("SELECT body FROM orders WHERE id = 1", params![], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(body, BODY.as_bytes());
    eprintln!(
        "capture={commit} applied={} changed_rows=0 receipts=1 attempt={} epoch=1 native_commit={} target_materializations=0",
        input.id, held.hold.summary.attempt, receipt.completion.commit
    );
}
