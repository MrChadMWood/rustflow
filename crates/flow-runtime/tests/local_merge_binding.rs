#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_consumption::{
        ConsumptionConfirmation, ConsumptionReconciliationHistory, ProtectedConsumptionHistory,
        ProtectedConsumptionIntent,
    },
    native_selection::{CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{
        Cancellation, Completion, EmptyCapture, Invocation, InvocationId, LossPolicy,
        OutcomeStatus, TaskCommands,
    },
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{SqliteTaskStore, local_preview::NAMESPACE},
};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::{
    fs,
    num::NonZeroU64,
    os::unix::{
        fs::{DirBuilderExt, PermissionsExt},
        net::UnixListener,
    },
    path::{Path, PathBuf},
    process::{Command, Output},
    time::{Duration, Instant},
};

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

fn capture(store: &mut SqliteTaskStore, artifacts: &LocalArtifacts, schema: &str) -> &'static str {
    let worker = store.register_worker("fixture-extract").unwrap();
    let window = blob_digest(b"window");
    let mut capture = EmptyCapture {
        source: "orders".into(),
        expected_revision: 0,
        next_cursor: blob_digest(b"first"),
        window,
        schema: schema.into(),
    };
    let slot = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:sha256:{}", "a".repeat(64)),
        binding: format!("asset_binding:sha256:{}", "b".repeat(64)),
        asset: "orders".into(),
    };
    let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let limit = BODY.len() as u64;
    let deadline = Instant::now() + Duration::from_secs(5);
    let artifact = artifacts.install(BODY.as_bytes(), limit, deadline).unwrap();
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: vec![OutputEvidence {
                coordinate: slot.coordinate,
                binding: slot.binding,
                coverage: Coverage::Materialized(artifact),
            }],
        },
    )
    .unwrap();
    let mut invocation = Invocation {
        id: InvocationId {
            run: "extract-first".into(),
            task: "poll".into(),
            revision: "r1".into(),
        },
        definition: blob_digest(b"fixture extraction"),
        inputs: blob_digest(b"first source window"),
        output_contract: contract.digest(),
        loss_policy: LossPolicy::Hold,
    };
    store
        .submit_capture_batch(&invocation, &contract, "orders", 0)
        .unwrap();
    let completion = Completion {
        commit: "original-capture".into(),
        status: OutcomeStatus::Succeeded,
        fence: store
            .claim(&invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        outcome: capture
            .batch_outcome_digest(&bundle.outcome_digest())
            .unwrap(),
    };
    store
        .complete_local_capture_batch(&completion, &bundle, &capture, artifacts, limit, deadline)
        .unwrap();
    invocation.id.run = "extract-empty".into();
    invocation.inputs = blob_digest(b"second source window");
    capture.expected_revision = 1;
    capture.next_cursor = blob_digest(b"second");
    invocation.output_contract = capture.contract_digest().unwrap();
    store.submit(&invocation).unwrap();
    let empty = Completion {
        commit: "empty-capture".into(),
        status: OutcomeStatus::Succeeded,
        fence: store
            .claim(&invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence,
        outcome: capture.outcome_digest().unwrap(),
    };
    store.complete_empty_capture(&empty, &capture).unwrap();
    assert!(store.materializations(&empty.commit).unwrap().is_empty());
    assert_eq!(store.checkpoint("orders").unwrap().revision, 2);
    "original-capture"
}

#[test]
#[ignore = "requires the exact private sidecar binary"]
fn writer_receipt_assertion_cannot_settle_the_original_hold() {
    let name = "RUSTFLOW_TEST_INSTALLED_MERGE_ENGINE";
    let merge = PathBuf::from(std::env::var_os(name).expect(name));
    assert!(merge.is_absolute() && fs::symlink_metadata(&merge).unwrap().is_file());
    let uid = rustix::process::geteuid().as_raw();
    assert_ne!(uid, 0, "the contract fixture runs without root");
    // An unprovisioned UID pin, not a claim that this test runs under that UID.
    let other_uid = if uid == 42_000 { 42_001 } else { 42_000 };
    let root = Scratch(
        std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("rf-merge-{}", std::process::id())),
    );
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    let native = root.0.join("state.sqlite");
    let target = root.0.join("target");
    let endpoint = root.0.join("endpoint");
    fs::DirBuilder::new().mode(0o700).create(&target).unwrap();
    fs::DirBuilder::new().mode(0o700).create(&endpoint).unwrap();
    fs::set_permissions(&target, fs::Permissions::from_mode(0o2750)).unwrap();
    fs::set_permissions(&endpoint, fs::Permissions::from_mode(0o2710)).unwrap();
    let dest = target.join("orders.sqlite");
    let socket = endpoint.join("original.sock");
    let cas = root.0.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
    let artifacts = LocalArtifacts::initialize(&cas, NAMESPACE).unwrap();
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
    let commit = capture(&mut store, &artifacts, &schema);
    let inputs = store.materializations(commit).unwrap();
    let [input] = inputs.as_slice() else {
        panic!("singleton batch required")
    };
    assert_eq!(input.artifact.blob_digest(), blob_digest(BODY.as_bytes()));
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
    #[derive(serde::Serialize)]
    struct Pins<'a> {
        operator_uid: u32,
        receipt_uid: u32,
        receipt_socket: &'a Path,
    }
    let roles = Pins {
        operator_uid: uid,
        receipt_uid: other_uid,
        receipt_socket: &socket,
    };
    let binding = json!({
        "version":2, "namespace":deployment.namespace, "incarnation":deployment.incarnation,
        "run":id.run, "revision":id.revision, "task":id.task, "intent":intent.canonical_json(),
        "destination":json!({
            "adapter":ADAPTER, "destination_scope":intent.scope_digest(), "resource":resource
        }).to_string(),
        "roles":roles,
    });
    let identity = blob_digest(
        &serde_json::to_vec(&(
            "rustflow/private-orders-merge-binding/v2",
            ADAPTER,
            &deployment,
            &id,
            intent.canonical_json(),
            resource,
            &roles,
        ))
        .unwrap(),
    );
    let db = Connection::open(&dest).unwrap();
    fs::set_permissions(&dest, fs::Permissions::from_mode(0o640)).unwrap();
    db.execute_batch(
        "CREATE TABLE merge_binding (singleton INTEGER PRIMARY KEY CHECK(singleton = 1), identity TEXT NOT NULL) STRICT;
         CREATE TABLE orders (id INTEGER PRIMARY KEY, body BLOB NOT NULL) STRICT;
         CREATE TABLE receipts (operation TEXT PRIMARY KEY, confirmation TEXT NOT NULL) STRICT;",
    ).unwrap();
    db.execute("INSERT INTO merge_binding VALUES (1, ?1)", [&identity])
        .unwrap();
    db.execute("INSERT INTO orders VALUES (1, ?1)", [BODY.as_bytes()])
        .unwrap();
    db.execute_batch(
        "CREATE TABLE apply_probe (n INTEGER NOT NULL);
         INSERT INTO apply_probe VALUES (0);
         CREATE TRIGGER observe_attempt BEFORE INSERT ON orders
         BEGIN UPDATE apply_probe SET n = n + 1; END;",
    )
    .unwrap();
    let applies = || {
        db.query_row("SELECT n FROM apply_probe", [], |row| row.get::<_, u32>(0))
            .unwrap()
    };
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
        "exact_selection":ExactCaptureRequest::from_request(&exact).unwrap().canonical_json(),
    });
    let invoke = |action: &str, descriptor: &Value| {
        write_config(&config, descriptor);
        command(&merge).arg(action).arg(&config).output().unwrap()
    };
    write_config(&config, &dispatch);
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
    let mut invalid_roles = dispatch.clone();
    invalid_roles["binding"]["roles"]["receipt_uid"] = json!(uid);
    refused(invoke("submit", &invalid_roles), "MERGE_BINDING_REFUSED");
    invalid_roles["binding"]["roles"]["receipt_uid"] = json!(0);
    refused(invoke("submit", &invalid_roles), "MERGE_BINDING_REFUSED");
    assert_eq!(count(), 0);
    assert_eq!(applies(), 0);
    assert_eq!(
        json_reply(invoke("submit", &dispatch))["status"],
        "submitted"
    );

    let mut wrong_run = dispatch.clone();
    wrong_run["binding"]["roles"]["receipt_uid"] = json!(other_uid + 2);
    refused(invoke("run", &wrong_run), "MERGE_BINDING_REFUSED");
    assert_eq!(count(), 0);
    assert_eq!(applies(), 0);

    // There is no receipt listener during this attempt. The real writer
    // commits, but the native gated runner never receives confirmation.
    refused(invoke("run", &dispatch), "MERGE_UNCONFIRMED_CHECK_HISTORY");
    let saved = read_saved();
    assert_eq!(saved.changed_rows(), 0);
    assert_eq!(saved.applied(), exact_inputs);
    assert!(intent.matches_confirmation(&saved));
    assert_eq!(count(), 1);
    assert_eq!(applies(), 1);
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
        assert!(
            store
                .read_catalog_invocation(&id)
                .unwrap()
                .unwrap()
                .accepted
                .is_none()
        );
        assert_eq!(count(), 1);
        assert_eq!(applies(), 1);
    };
    assert_held();
    fs::rename(&cas, root.0.join("removed-cas")).unwrap();
    let reader = json!({"binding":binding, "merge_db":dest});
    let recovery = json!({
        "binding":binding, "native_db":native,
        "attempt":held.hold.summary.attempt, "hold_generation":held.hold.summary.generation,
        "actor":"fixture-operator", "reason":"original-merge-receipt",
    });
    let durable_before = fs::read(&dest).unwrap();
    let mut wrong = recovery.clone();
    wrong["hold_generation"] = json!(held.hold.summary.generation + 1);
    refused(invoke("reconcile", &wrong), "MERGE_BINDING_REFUSED");
    refused(
        invoke("reconcile", &recovery),
        "MERGE_UNCONFIRMED_CHECK_HISTORY",
    );
    refused(invoke("serve-receipt", &reader), "MERGE_BINDING_REFUSED");
    assert!(!socket.exists());

    // The writer has the exact original bytes but is not the configured peer.
    let mut assertion = recovery.clone();
    assertion["confirmation"] = json!(saved.canonical_json());
    refused(invoke("reconcile", &assertion), "MERGE_BINDING_REFUSED");
    let listener = UnixListener::bind(&socket).unwrap();
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o660)).unwrap();
    listener.set_nonblocking(true).unwrap();
    refused(
        invoke("reconcile", &recovery),
        "MERGE_UNCONFIRMED_CHECK_HISTORY",
    );
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    let mut foreign = recovery.clone();
    foreign["binding"]["roles"]["receipt_uid"] = json!(other_uid + 2);
    refused(invoke("reconcile", &foreign), "MERGE_BINDING_REFUSED");
    foreign = recovery.clone();
    foreign["binding"]["roles"]["receipt_socket"] = json!(endpoint.join("other.sock"));
    refused(invoke("reconcile", &foreign), "MERGE_BINDING_REFUSED");
    foreign = recovery.clone();
    foreign["binding"]["roles"]["receipt_uid"] = json!(uid);
    refused(invoke("reconcile", &foreign), "MERGE_BINDING_REFUSED");
    assert_held();
    assert_eq!(store.checkpoint("orders").unwrap().revision, 2);
    assert_eq!(fs::read(&dest).unwrap(), durable_before);
    let body: Vec<u8> = db
        .query_row("SELECT body FROM orders WHERE id = 1", params![], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(body, BODY.as_bytes());
    eprintln!(
        "capture={commit} applied={} changed_rows=0 receipts=1 apply_calls=1 held_attempt={} epoch=1 native_commit=none target_materializations=0",
        input.id, held.hold.summary.attempt
    );
}
