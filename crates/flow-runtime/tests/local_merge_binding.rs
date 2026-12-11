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
        OutcomeStatus, Receipt, TaskCommands,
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
use rusqlite::{Connection, OpenFlags, params};
use rustix::process::{Gid, Uid};
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::Shutdown,
    num::NonZeroU64,
    os::unix::{
        fs::{DirBuilderExt, PermissionsExt},
        net::{UnixListener, UnixStream},
        process::CommandExt,
    },
    path::{Path, PathBuf},
    process::{Child, Command, Output, Stdio},
    time::{Duration, Instant},
};

#[path = "fixtures/local_merge_regroup.rs"]
mod regroup;
#[path = "fixtures/local_merge_sparse_sequence.rs"]
mod sparse_sequence;

const ADAPTER: &str = "rustflow/private-orders-merge/v1";
const BODY: &str = r#"{"order":1}"#;
// Match the isolated fixture's existing provider/caller UID and shared GID.
const READER: u32 = 1;
const OPERATOR: u32 = 2;
const GROUP: u32 = 1;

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

fn capture_batch(
    store: &mut SqliteTaskStore,
    artifacts: &LocalArtifacts,
    commit: &str,
    body: &str,
    capture: &EmptyCapture,
) -> Invocation {
    let slot = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:sha256:{}", "a".repeat(64)),
        binding: format!("asset_binding:sha256:{}", "b".repeat(64)),
        asset: "orders".into(),
    };
    capture_slot(store, artifacts, commit, body, capture, slot)
}

fn capture_slot(
    store: &mut SqliteTaskStore,
    artifacts: &LocalArtifacts,
    commit: &str,
    body: &str,
    capture: &EmptyCapture,
    slot: EmptyOutputSlot,
) -> Invocation {
    let worker = store.register_worker("fixture-extract").unwrap();
    let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let limit = body.len() as u64;
    let deadline = Instant::now() + Duration::from_secs(5);
    let artifact = artifacts.install(body.as_bytes(), limit, deadline).unwrap();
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
    let invocation = Invocation {
        id: InvocationId {
            run: commit.into(),
            task: "poll".into(),
            revision: "r1".into(),
        },
        definition: blob_digest(b"fixture extraction"),
        inputs: capture.window.clone(),
        output_contract: contract.digest(),
        loss_policy: LossPolicy::Hold,
    };
    store
        .submit_capture_batch(
            &invocation,
            &contract,
            &capture.source,
            capture.expected_revision,
        )
        .unwrap();
    let completion = Completion {
        commit: commit.into(),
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
        .complete_local_capture_batch(&completion, &bundle, capture, artifacts, limit, deadline)
        .unwrap();
    invocation
}

fn capture(store: &mut SqliteTaskStore, artifacts: &LocalArtifacts, schema: &str) -> &'static str {
    let commit = "original-capture";
    let mut capture = EmptyCapture {
        source: "orders".into(),
        expected_revision: 0,
        next_cursor: blob_digest(b"first"),
        window: blob_digest(b"first source window"),
        schema: schema.into(),
    };
    let invocation = capture_batch(store, artifacts, commit, BODY, &capture);
    capture.expected_revision = 1;
    capture.next_cursor = blob_digest(b"second");
    capture.window = blob_digest(b"second source window");
    finish_empty(store, invocation, &capture);
    assert_eq!(store.checkpoint("orders").unwrap().revision, 2);
    commit
}

fn finish_empty(
    store: &mut SqliteTaskStore,
    mut invocation: Invocation,
    capture: &EmptyCapture,
) -> Receipt {
    let worker = store.register_worker("fixture-extract").unwrap();
    invocation.id.run = "extract-empty".into();
    invocation.inputs = capture.window.clone();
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
    let receipt = store.complete_empty_capture(&empty, capture).unwrap();
    assert!(store.materializations(&empty.commit).unwrap().is_empty());
    receipt
}

#[test]
#[ignore = "requires the exact private sidecar binary"]
fn writer_receipt_assertion_cannot_settle_the_original_hold() {
    check_original_hold(false);
}

#[test]
#[ignore = "run with the isolated orders_merge_split_roles fixture launcher"]
fn distinct_uid_reader_recovers_the_original_hold() {
    require_split_roles();
    check_original_hold(true);
}

#[test]
#[ignore = "run with the isolated orders_merge_split_roles fixture launcher --sparse"]
fn sparse_same_target_successor_requires_destination_authority() {
    require_split_roles();
    sparse_sequence::check(false, None, true);
}

#[test]
#[ignore = "run with the isolated orders_merge_split_roles fixture launcher --sparse-associated"]
fn sparse_same_target_exact_owner_association() {
    require_split_roles();
    sparse_sequence::check(true, None, true);
    sparse_sequence::check(true, None, false);
}

#[test]
#[ignore = "run with the split-role launcher --sparse-associated --installed-capture"]
fn installed_capture_feeds_exact_ordered_owner_pair() {
    require_split_roles();
    let capture = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE").unwrap());
    assert!(capture.is_absolute() && fs::symlink_metadata(&capture).unwrap().is_file());
    sparse_sequence::check(true, Some(&capture), true);
    sparse_sequence::check(true, Some(&capture), false);
}

#[test]
#[ignore = "run with the split-role launcher --ordered-sensor"]
fn installed_scheduled_capture_wakes_ordered_sensor() {
    require_split_roles();
    let capture = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE").unwrap());
    assert!(capture.is_absolute() && fs::symlink_metadata(&capture).unwrap().is_file());
    sparse_sequence::check_sensor(&capture);
}

#[test]
#[ignore = "run with the split-role launcher --checked-ordered-sensor"]
fn installed_checked_capture_and_ordered_sensor_restore() {
    require_split_roles();
    let engine = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE").unwrap());
    assert!(engine.is_absolute() && fs::symlink_metadata(&engine).unwrap().is_file());
    sparse_sequence::check_checked_ordered_sensor(&engine);
}

#[test]
#[ignore = "run with the split-role launcher --exact-pass-sensor"]
fn installed_ordered_sensor_requires_the_owner_exact_pass() {
    require_split_roles();
    let engine = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE").unwrap());
    assert!(engine.is_absolute() && fs::symlink_metadata(&engine).unwrap().is_file());
    sparse_sequence::check_exact_pass_sensor(&engine);
}

#[test]
#[ignore = "run with the split-role launcher --two-ordered-consumers"]
fn installed_sparse_capture_delivers_to_two_ordered_consumers() {
    require_split_roles();
    let engine = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE").unwrap());
    assert!(engine.is_absolute() && fs::symlink_metadata(&engine).unwrap().is_file());
    sparse_sequence::two_consumers::check(&engine);
}

#[test]
#[ignore = "run with the split-role launcher --ordered-sensor-race"]
fn installed_ordered_sensor_and_daily_root_races() {
    require_split_roles();
    let capture = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE").unwrap());
    assert!(capture.is_absolute() && fs::symlink_metadata(&capture).unwrap().is_file());
    sparse_sequence::check_sensor_race(&capture);
}

#[test]
#[ignore = "run with the split-role launcher --ordered-daily-policy"]
fn installed_ordered_wake_checks_daily_predecessor_policy() {
    require_split_roles();
    let capture = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE").unwrap());
    assert!(capture.is_absolute() && fs::symlink_metadata(&capture).unwrap().is_file());
    sparse_sequence::check_daily_policy(&capture);
}

#[test]
#[ignore = "run with the split-role launcher --cross-run-hold"]
fn installed_scheduled_cross_run_confirmation_and_hold() {
    require_split_roles();
    let capture = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE").unwrap());
    assert!(capture.is_absolute() && fs::symlink_metadata(&capture).unwrap().is_file());
    sparse_sequence::check_cross_run(&capture);
}

#[test]
#[ignore = "run with the split-role launcher --cross-run-sensor-static"]
fn installed_sensor_cross_run_confirmation_and_hold() {
    require_split_roles();
    let capture = PathBuf::from(std::env::var_os("RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE").unwrap());
    assert!(capture.is_absolute() && fs::symlink_metadata(&capture).unwrap().is_file());
    sparse_sequence::check_sensor_cross_run(&capture);
}

fn require_split_roles() {
    assert_eq!(
        fs::read_to_string("/merge-fixture").unwrap(),
        "split roles\n"
    );
    assert_eq!(rustix::process::geteuid().as_raw(), 0);
}

fn assign_role(path: &Path, uid: u32) {
    rustix::fs::chown(path, Some(Uid::from_raw(uid)), Some(Gid::from_raw(GROUP))).unwrap();
}

fn assign_tree(path: &Path, uid: u32) {
    let meta = fs::symlink_metadata(path).unwrap();
    assert!(meta.is_file() || meta.is_dir(), "{path:?}");
    if meta.is_dir() {
        for entry in fs::read_dir(path).unwrap() {
            assign_tree(&entry.unwrap().path(), uid);
        }
    }
    assign_role(path, uid);
}

fn command_as(engine: &Path, cwd: &Path, role: Option<u32>) -> Command {
    let mut command = Command::new(engine);
    command.current_dir(cwd).env_remove("PYTHONPATH");
    if let Some(role) = role {
        command.uid(role).gid(GROUP);
    }
    command
}

#[derive(serde::Serialize)]
struct Pins<'a> {
    operator_uid: u32,
    receipt_uid: u32,
    receipt_socket: &'a Path,
}

fn merge_binding(
    deployment: &flow_model::native_task::Deployment,
    id: &InvocationId,
    intent: &ProtectedConsumptionIntent,
    resource: &str,
    roles: &Pins<'_>,
) -> (Value, String) {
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
            deployment,
            id,
            intent.canonical_json(),
            resource,
            roles,
        ))
        .unwrap(),
    );
    (binding, identity)
}

fn seed_destination(dest: &Path, identity: &str, owner: Option<u32>) {
    let db = Connection::open(dest).unwrap();
    if let Some(uid) = owner {
        assign_role(dest, uid);
    }
    fs::set_permissions(dest, fs::Permissions::from_mode(0o640)).unwrap();
    db.execute_batch(
        "CREATE TABLE merge_binding (singleton INTEGER PRIMARY KEY CHECK(singleton = 1), identity TEXT NOT NULL) STRICT;
         CREATE TABLE orders (id INTEGER PRIMARY KEY, body BLOB NOT NULL) STRICT;
         CREATE TABLE receipts (operation TEXT PRIMARY KEY, confirmation TEXT NOT NULL) STRICT;",
    ).unwrap();
    db.execute("INSERT INTO merge_binding VALUES (1, ?1)", [identity])
        .unwrap();
    db.execute("INSERT INTO orders VALUES (1, ?1)", [BODY.as_bytes()])
        .unwrap();
    install_apply_probe(&db);
}

fn install_apply_probe(db: &Connection) {
    db.execute_batch(
        "CREATE TABLE apply_probe (n INTEGER NOT NULL);
         INSERT INTO apply_probe VALUES (0);
         CREATE TRIGGER observe_attempt BEFORE INSERT ON orders
         BEGIN UPDATE apply_probe SET n = n + 1; END;",
    )
    .unwrap();
}

fn check_original_hold(split: bool) {
    let name = "RUSTFLOW_TEST_INSTALLED_MERGE_ENGINE";
    let merge = PathBuf::from(std::env::var_os(name).expect(name));
    assert!(merge.is_absolute() && fs::symlink_metadata(&merge).unwrap().is_file());
    let uid = if split {
        OPERATOR
    } else {
        rustix::process::geteuid().as_raw()
    };
    assert_ne!(uid, 0, "the contract fixture runs without root");
    let other_uid = if split {
        READER
    } else {
        // An unprovisioned UID pin for the standalone negative test.
        if uid == 42_000 { 42_001 } else { 42_000 }
    };
    let root = Scratch(
        std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("rf-merge-{}", std::process::id())),
    );
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    if split {
        fs::set_permissions(&root.0, fs::Permissions::from_mode(0o755)).unwrap();
    }
    let private = root.0.join("private");
    fs::DirBuilder::new().mode(0o700).create(&private).unwrap();
    let native = private.join("state.sqlite");
    let target = root.0.join("target");
    let endpoint = root.0.join("endpoint");
    fs::DirBuilder::new().mode(0o700).create(&target).unwrap();
    fs::DirBuilder::new().mode(0o700).create(&endpoint).unwrap();
    if split {
        assign_role(&target, uid);
        assign_role(&endpoint, other_uid);
    }
    fs::set_permissions(&target, fs::Permissions::from_mode(0o2750)).unwrap();
    fs::set_permissions(&endpoint, fs::Permissions::from_mode(0o2710)).unwrap();
    let dest = target.join("orders.sqlite");
    let socket = endpoint.join("original.sock");
    let cas = private.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
    let artifacts = LocalArtifacts::initialize(&cas, NAMESPACE).unwrap();
    let mut store = SqliteTaskStore::initialize(&native, NAMESPACE).unwrap();
    let deployment = store.deployment().clone();
    let schema = blob_digest(b"landing orders schema");
    let config = private.join("service.json");
    let stamp = |path: &Path| fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    stamp(&native);
    let command = |engine: &Path| command_as(engine, &root.0, split.then_some(uid));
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
    let later = split.then(|| {
        assert_eq!(
            artifacts
                .read_verified(
                    &input.artifact,
                    1024,
                    Instant::now() + Duration::from_secs(5)
                )
                .unwrap(),
            BODY.as_bytes()
        );
        regroup::capture_later(&mut store, &artifacts, exact.source)
    });
    let operation = selected.scope().application_digest(&input.id).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&selected, &operation).unwrap();
    let id = InvocationId {
        run: "orders-load".into(),
        revision: "original-cut".into(),
        task: "merge".into(),
    };
    let resource = "warehouse";
    let roles = Pins {
        operator_uid: uid,
        receipt_uid: other_uid,
        receipt_socket: &socket,
    };
    let (binding, identity) = merge_binding(&deployment, &id, &intent, resource, &roles);
    seed_destination(&dest, &identity, split.then_some(uid));
    let db = Connection::open_with_flags(&dest, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    if split {
        assign_tree(&private, uid);
    }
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
    let set_operator_config = |descriptor: &Value| {
        write_config(&config, descriptor);
        if split {
            assign_role(&config, uid);
        }
    };
    let invoke = |action: &str, descriptor: &Value| {
        set_operator_config(descriptor);
        command(&merge).arg(action).arg(&config).output().unwrap()
    };
    set_operator_config(&dispatch);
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
    set_operator_config(&dispatch);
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
    // The failed writer process is gone. Use the existing native cancellation
    // boundary to stop the unresolved attempt while retaining its hold.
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
    let durable_before = fs::read(&dest).unwrap();
    let recovery = json!({
        "binding":binding, "native_db":native,
        "attempt":held.hold.summary.attempt, "hold_generation":held.hold.summary.generation,
        "actor":"fixture-operator", "reason":"original-merge-receipt",
    });
    let independent = if let Some(later) = &later {
        let independent = regroup::while_held(regroup::Fixture {
            native: &native,
            verified: [input, later],
            cas: &cas,
            original: &intent,
            exact: &exact,
            merge: &merge,
            cwd: &root.0,
            endpoint: &endpoint,
            target: &target,
            dispatch: &dispatch,
            recovery: &recovery,
            held_writes: &held.hold.writes,
            invoke: &invoke,
        });
        assert_held();
        assert_eq!(read_saved(), saved);
        assert_eq!(fs::read(&dest).unwrap(), durable_before);
        Some(independent)
    } else {
        None
    };
    fs::remove_dir_all(&cas).unwrap();
    let reader = json!({"binding":binding, "merge_db":dest});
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
    if split {
        // Filesystem metadata is correct but this process (fixture supervisor,
        // not the receipt service) owns the listening FD and its SO_PEERCRED.
        assign_role(&socket, other_uid);
    }
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o660)).unwrap();
    listener.set_nonblocking(true).unwrap();
    refused(
        invoke("reconcile", &recovery),
        "MERGE_UNCONFIRMED_CHECK_HISTORY",
    );
    if split {
        let (mut stream, _) = listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(1)))
            .unwrap();
        assert_eq!(
            stream.read(&mut [0]).unwrap(),
            0,
            "request sent to wrong peer"
        );
    } else {
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
    drop(listener);
    fs::remove_file(&socket).unwrap();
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
    let native_commit = if split {
        let receipt_config = endpoint.join("receipt.json");
        write_config(&receipt_config, &reader);
        assign_role(&receipt_config, other_uid);
        // This is a separately started one-shot read service, not a child
        // of the writer. First exercise the real listener with a caller that
        // can connect and knows the binding but is not the operator.
        let wrong_peer = ReceiptService::start(&merge, &root.0, &receipt_config);
        let probe = command_as(Path::new("/fixture"), &root.0, Some(other_uid))
            .args([
                "--ignored",
                "--exact",
                "reader_permissions_and_wrong_caller",
                "--nocapture",
            ])
            .env("MERGE_TEST_DEST", &dest)
            .env("MERGE_TEST_NATIVE", &native)
            .env("MERGE_TEST_SOCKET", &socket)
            .env("MERGE_TEST_BINDING", &identity)
            .output()
            .unwrap();
        assert!(probe.status.success(), "{probe:?}");
        refused(wrong_peer.finish(), "MERGE_UNCONFIRMED_CHECK_HISTORY");
        assert!(!socket.exists());
        assert_held();
        assert_eq!(fs::read(&dest).unwrap(), durable_before);

        let server = ReceiptService::start(&merge, &root.0, &receipt_config);
        let response = json_reply(invoke("reconcile", &recovery));
        assert_eq!(response["status"], "accepted");
        assert_eq!(json_reply(server.finish())["status"], "served");
        assert!(!socket.exists());
        drop(store);
        let store = SqliteTaskStore::open_read_only(&native).unwrap();
        let audit = store
            .lookup_consumption_reconciliation(&id)
            .unwrap()
            .unwrap();
        let receipt = audit.result.receipt;
        let commit = &receipt.completion.commit;
        assert_eq!(*commit, response["commit"]);
        assert_eq!(audit.original, held);
        assert_eq!(audit.authority, deployment);
        assert_eq!(audit.actor.as_str(), "fixture-operator");
        assert_eq!(audit.reason.as_str(), "original-merge-receipt");
        assert_eq!(audit.confirmation.canonical_json(), saved.canonical_json());
        assert_eq!(receipt.completion.fence.attempt, held.hold.summary.attempt);
        assert_eq!(receipt.completion.fence.invocation, id);
        assert_eq!(receipt.completion.fence.epoch, held.hold.summary.epoch);
        assert_eq!(receipt.completion.outcome, saved.outcome_digest());
        assert_eq!(store.lookup(commit).unwrap().as_ref(), Some(&receipt));
        assert_eq!(store.inspect_held_consumption(&id).unwrap(), None);
        assert_eq!(
            store
                .consumed_input(intent.scope(), &input.id)
                .unwrap()
                .as_ref(),
            Some(commit)
        );
        assert!(store.materializations(commit).unwrap().is_empty());
        independent
            .as_ref()
            .unwrap()
            .assert_retained(&store, &intent);
        commit.clone()
    } else {
        "none".into()
    };
    assert_eq!(
        SqliteTaskStore::open_read_only(&native)
            .unwrap()
            .checkpoint("orders")
            .unwrap()
            .revision,
        if split { 3 } else { 2 }
    );
    assert_eq!(count(), 1);
    assert_eq!(applies(), 1);
    assert_eq!(fs::read(&dest).unwrap(), durable_before);
    let body: Vec<u8> = db
        .query_row("SELECT body FROM orders WHERE id = 1", params![], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(body, BODY.as_bytes());
    eprintln!(
        "split_roles={split} operator_uid={uid} receipt_uid={other_uid} capture={commit} applied={} changed_rows=0 receipts=1 apply_calls=1 held_attempt={} epoch=1 native_commit={native_commit} target_materializations=0",
        input.id, held.hold.summary.attempt
    );
}

struct ReceiptService(Child);

impl ReceiptService {
    fn start(engine: &Path, cwd: &Path, config: &Path) -> Self {
        let mut service = Self(
            command_as(engine, cwd, Some(READER))
                .arg("serve-receipt")
                .arg(config)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        let mut line = String::new();
        BufReader::new(service.0.stdout.as_mut().unwrap())
            .read_line(&mut line)
            .unwrap();
        if line != "ready\n" {
            panic!("receipt service failed readiness: {:?}", service.finish());
        }
        service
    }

    fn finish(mut self) -> Output {
        let status = self.0.wait().unwrap();
        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        self.0
            .stdout
            .take()
            .unwrap()
            .read_to_end(&mut stdout)
            .unwrap();
        self.0
            .stderr
            .take()
            .unwrap()
            .read_to_end(&mut stderr)
            .unwrap();
        Output {
            status,
            stdout,
            stderr,
        }
    }
}

impl Drop for ReceiptService {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
#[ignore = "subprocess of distinct_uid_reader_recovers_the_original_hold, under the receipt UID"]
fn reader_permissions_and_wrong_caller() {
    assert_eq!(rustix::process::geteuid().as_raw(), READER);
    assert_eq!(rustix::process::getegid().as_raw(), GROUP);
    let path = |name| PathBuf::from(std::env::var_os(name).unwrap());
    let db = path("MERGE_TEST_DEST");
    let denied = |result: std::io::Result<fs::File>| {
        assert_eq!(
            result.unwrap_err().kind(),
            std::io::ErrorKind::PermissionDenied
        );
    };
    assert!(!fs::read(&db).unwrap().is_empty());
    denied(fs::OpenOptions::new().write(true).open(&db));
    denied(
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(db.with_extension("probe")),
    );
    denied(fs::File::open(path("MERGE_TEST_NATIVE")));

    let mut stream = UnixStream::connect(path("MERGE_TEST_SOCKET")).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let binding = std::env::var("MERGE_TEST_BINDING").unwrap();
    // A close before the write or with a request still queued can also reset
    // the stream. What matters is that this successfully connected UID is
    // refused without receiving any receipt bytes.
    match stream.write_all(binding.as_bytes()) {
        Ok(()) => {
            let _ = stream.shutdown(Shutdown::Write);
        }
        Err(e) => assert!(matches!(
            e.kind(),
            std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
        )),
    }
    match stream.read(&mut [0]) {
        Ok(n) => assert_eq!(n, 0, "receipt leaked to wrong UID"),
        Err(e) => assert_eq!(e.kind(), std::io::ErrorKind::ConnectionReset),
    }
}
