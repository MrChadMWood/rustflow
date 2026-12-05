#![cfg(target_os = "linux")]

//! Private producer for the stopped-service R32-J point fixture. No catalog
//! option or new store interface: only this test controls all native writers.

use flow_model::{
    identity::blob_digest,
    native_consumption::{ConsumptionScope, ProtectedConsumptionIntent},
    native_selection::{CaptureSelectionRequest, ExactCaptureRequest, PendingCaptureSelection},
    native_task::{Deployment, EmptyCapture, OutcomeStatus, TaskCommands},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store::{
    destination_inbox::Inbox,
    native_artifacts::LocalArtifacts,
    native_task::{SqliteTaskStore, local_preview::NAMESPACE},
};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    fs,
    num::NonZeroU64,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Command,
};

const FORMAT: &str = "rustflow.fixture-capture-point/1";
const SOURCE: &str = "orders";

#[derive(Serialize)]
struct Capture {
    revision: i64,
    commit: String,
    window: String,
    source_schema: String,
}

#[derive(Serialize)]
struct Batch {
    capture: Capture,
    materialization: String,
    reader: String,
}

#[derive(Serialize)]
struct Backlog {
    source_cut: i64,
    pending_selection: String,
    includes_original: bool,
}

#[derive(Serialize)]
struct Confirmed {
    commit: String,
    operation: String,
    input_selection: String,
    destination_receipt: String,
    changed_rows: u64,
}

#[derive(Serialize)]
struct Point<'a> {
    format: &'static str,
    deployment: &'a Deployment,
    source: &'static str,
    scope: &'a ConsumptionScope,
    scope_digest: &'a str,
    batch: &'a Batch,
    completed_empty: &'a Capture,
    backlog: &'a Backlog,
    confirmation: Option<&'a Confirmed>,
}

fn backlog(selection: &PendingCaptureSelection, source_cut: i64, subject: &str) -> Backlog {
    assert!(selection.next_after().is_none());
    Backlog {
        source_cut,
        pending_selection: selection.digest().into(),
        includes_original: selection
            .batches()
            .iter()
            .flat_map(|entry| &entry.batch.materializations)
            .any(|m| m.id == subject),
    }
}

fn write_point(dir: &Path, point: &Point<'_>) -> Value {
    let bytes = serde_json::to_vec(point).unwrap();
    assert!(bytes.len() < 4096);
    let digest = blob_digest(&bytes);
    let path = format!("{}.json", digest.strip_prefix("sha256:").unwrap());
    fs::write(dir.join(&path), &bytes).unwrap();
    json!({"format":FORMAT,"read_cut":digest,"point":{"path":path,"size":bytes.len()}})
}

#[test]
#[ignore = "requires the installed private capture producer/consumer and a private output root"]
fn installed_capture_point_for_static_browser() {
    let work = PathBuf::from(std::env::var_os("CAPTURE_POINT_FIXTURE_ROOT").unwrap())
        .canonicalize()
        .unwrap();
    assert_eq!(fs::read_dir(&work).unwrap().count(), 0);
    let engine = PathBuf::from(std::env::var_os("CAPTURE_POINT_INSTALLED_ENGINE").unwrap());
    assert!(engine.is_absolute() && engine.ends_with("flow_sdk/_bin/flow-local"));
    let engine = engine.canonicalize().unwrap();

    let native = work.join("source");
    fs::DirBuilder::new().mode(0o700).create(&native).unwrap();
    let db = native.join("native.sqlite");
    let cas = native.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
    LocalArtifacts::initialize(&cas, NAMESPACE).unwrap();
    let store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let deployment = store.deployment().clone();
    drop(store);

    let run = |mode, descriptor: Value| -> Value {
        let config = native.join("operator.json");
        fs::write(&config, serde_json::to_vec(&descriptor).unwrap()).unwrap();
        fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).unwrap();
        let output = Command::new(&engine)
            .args(["operator-inbox-delivery", mode])
            .arg(config)
            .current_dir(&native)
            .env_remove("PYTHONPATH")
            .output()
            .unwrap();
        assert!(output.status.success(), "{mode}: {:?}", output.stderr);
        serde_json::from_slice(&output.stdout).unwrap()
    };
    let poll = |revision: i64, schema: &str, empty: bool| {
        let capture = EmptyCapture {
            source: SOURCE.into(),
            expected_revision: revision - 1,
            next_cursor: blob_digest(&revision.to_le_bytes()),
            window: blob_digest(format!("window-{revision}").as_bytes()),
            schema: schema.into(),
        };
        let result = run(
            "capture",
            json!({
                "version":1,"native_db":db,"namespace":NAMESPACE,"incarnation":deployment.incarnation,
                "source":SOURCE,"expected_revision":capture.expected_revision,
                "next_cursor":capture.next_cursor,"window":capture.window,"schema":schema,
                "poll":if empty {json!({"kind":"empty"})}
                    else {json!({"kind":"batch","artifact_root":cas,"utf8":"{}"})}
            }),
        );
        assert_eq!(result["status"], "accepted");
        assert_eq!(result["revision"], revision);
        (result["commit"].as_str().unwrap().to_owned(), capture)
    };
    let scope = ConsumptionScope::new(
        NAMESPACE,
        "loader",
        "warehouse",
        "warehouse-v1",
        NonZeroU64::MIN,
    )
    .unwrap();
    let first_schema = blob_digest(b"source schema v1");
    let later_schema = blob_digest(b"source schema v2");
    let empty_schema = blob_digest(b"source schema v3");
    let reader = blob_digest(b"reader contract v1");
    let readers = [
        (first_schema.clone(), reader.clone()),
        (later_schema.clone(), blob_digest(b"reader contract v2")),
    ]
    .into();
    let policy = blob_digest(b"processing policy");
    let request = |cut| CaptureSelectionRequest {
        consumer: "loader",
        target: "warehouse",
        target_incarnation: "warehouse-v1",
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: SOURCE,
        cut,
        after: 0,
        limit: 4,
        readers: &readers,
        exact_inputs: None,
    };
    let read = || {
        let store = SqliteTaskStore::open_read_only(&db).unwrap();
        assert_eq!(store.deployment(), &deployment);
        store
    };

    let (original_commit, original) = poll(1, &first_schema, false);
    let (later_commit, later) = poll(2, &later_schema, false);
    let prior = read().plan_pending_capture_inputs(&request(2)).unwrap();
    let [first, second] = prior.batches() else {
        panic!("expected two exact batches")
    };
    assert_eq!(first.batch.commit, original_commit);
    assert_eq!(first.batch.capture, original);
    assert_eq!(first.reader, reader);
    assert_eq!(second.batch.commit, later_commit);
    assert_eq!(second.batch.capture, later);
    let [subject] = first.batch.materializations.as_slice() else {
        panic!("expected one output")
    };
    let [different] = second.batch.materializations.as_slice() else {
        panic!("expected one output")
    };
    assert_eq!(subject.artifact, different.artifact);
    assert_ne!(subject.id, different.id);
    let batch = Batch {
        capture: Capture {
            revision: first.batch.capture.revision().unwrap(),
            commit: first.batch.commit.clone(),
            window: first.batch.capture.window.clone(),
            source_schema: first.batch.capture.schema.clone(),
        },
        materialization: subject.id.clone(),
        reader: first.reader.clone(),
    };

    let (empty_commit, empty) = poll(3, &empty_schema, true);
    let store = read();
    let pin = flow_core::capture_order::InitialBoundary {
        commit: &empty_commit,
        revision: 3,
    };
    let receipt = store
        .read_completed_empty_capture(SOURCE, pin, &empty.window)
        .unwrap()
        .unwrap();
    assert_eq!(receipt.completion.commit, empty_commit);
    assert_eq!(receipt.completion.status, OutcomeStatus::Succeeded);
    // The public reader returns the receipt, not the empty payload. Verify the
    // submitted envelope against its retained digest before projecting schema.
    assert_eq!(empty.outcome_digest(), Some(receipt.completion.outcome));
    assert!(store.materializations(&empty_commit).unwrap().is_empty());
    assert!(
        store
            .read_completed_empty_capture(SOURCE, pin, &original.window)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .read_completed_empty_capture(
                SOURCE,
                flow_core::capture_order::InitialBoundary {
                    commit: &original_commit,
                    revision: 1
                },
                &original.window
            )
            .unwrap()
            .is_none()
    );
    let completed_empty = Capture {
        revision: empty.revision().unwrap(),
        commit: empty_commit,
        window: empty.window,
        source_schema: empty.schema,
    };
    assert_eq!(
        store.plan_pending_capture_inputs(&request(2)).unwrap(),
        prior
    );
    let pending = store.plan_pending_capture_inputs(&request(3)).unwrap();
    assert_eq!(pending.batches(), prior.batches());
    assert_eq!(pending.scope(), &scope);
    assert!(store.consumed_input(&scope, &subject.id).unwrap().is_none());
    let before = backlog(&pending, 3, &subject.id);
    assert!(before.includes_original);

    let inputs = [subject.id.clone()];
    let exact = CaptureSelectionRequest {
        exact_inputs: Some(&inputs),
        ..request(3)
    };
    let selected = store.plan_capture_inputs(&exact).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(
        &selected,
        &scope.application_digest(&subject.id).unwrap(),
    )
    .unwrap();
    drop(store);

    let inbox = native.join("inbox.sqlite");
    let writes = WriteSet::new(
        StableKey::new(NAMESPACE).unwrap(),
        &[WriteScope::Resource(StableKey::new("warehouse").unwrap())],
    )
    .unwrap();
    drop(Inbox::initialize(&inbox, &scope.digest(), &writes).unwrap());
    let delivery = json!({
        "version":1,"native_db":db,"inbox_db":inbox,"artifact_root":cas,
        "namespace":NAMESPACE,"incarnation":deployment.incarnation,"revision":"load-v1","task":"deliver",
        "selection":ExactCaptureRequest::from_request(&exact).unwrap().canonical_json(),
        "destination_scope":scope.digest(),"resource":"warehouse","byte_limit":4096
    });
    assert_eq!(run("submit", delivery.clone())["status"], "submitted");
    let loaded = run("run", delivery);
    assert_eq!(loaded["status"], "accepted");
    let reader = Inbox::open_reader(&inbox, &scope.digest(), &writes).unwrap();
    let destination = reader.lookup(&intent).unwrap().unwrap();
    assert_eq!(reader.effect_count().unwrap(), 1);
    assert_eq!(destination.applied(), &inputs);
    assert_eq!(destination.changed_rows(), 1);
    drop(reader);

    let store = read();
    let commit = store.consumed_input(&scope, &subject.id).unwrap().unwrap();
    assert_eq!(loaded["commit"], commit);
    let accepted = store.lookup(&commit).unwrap().unwrap().completion;
    assert_eq!(accepted.status, OutcomeStatus::Succeeded);
    assert_eq!(accepted.outcome, destination.outcome_digest());
    assert!(
        store
            .consumed_input(&scope, &different.id)
            .unwrap()
            .is_none()
    );
    let remaining = store.plan_pending_capture_inputs(&request(3)).unwrap();
    assert_eq!(remaining.batches(), &prior.batches()[1..]);
    let after = backlog(&remaining, 3, &subject.id);
    assert!(!after.includes_original);
    let confirmed = Confirmed {
        commit,
        operation: destination.operation().into(),
        input_selection: destination.selection_digest().into(),
        destination_receipt: destination.receipt_digest().into(),
        changed_rows: destination.changed_rows(),
    };
    drop(store);

    // No database/CAS/config is served, or even present when publishing.
    fs::remove_dir_all(native).unwrap();
    let http = work.join("http");
    fs::create_dir(&http).unwrap();
    let scope_digest = scope.digest();
    let point = Point {
        format: FORMAT,
        deployment: &deployment,
        source: SOURCE,
        scope: &scope,
        scope_digest: &scope_digest,
        batch: &batch,
        completed_empty: &completed_empty,
        backlog: &before,
        confirmation: None,
    };
    let pending_root = write_point(&http, &point);
    let confirmed_root = write_point(
        &http,
        &Point {
            backlog: &after,
            confirmation: Some(&confirmed),
            ..point
        },
    );
    assert_ne!(pending_root["read_cut"], confirmed_root["read_cut"]);
    // Valid later page, deliberately misbound to the earlier read-cut digest.
    let mixed_root = json!({"format":FORMAT,"read_cut":pending_root["read_cut"],
        "point":confirmed_root["point"]});
    for (case, manifest) in [
        ("pending", pending_root),
        ("confirmed", confirmed_root),
        ("mixed", mixed_root),
        ("omitted", json!({"format":FORMAT,"read_cut":null})),
    ] {
        fs::write(
            http.join(format!("{case}.json")),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
    }
    println!(
        "CAPTURE_POINT_EXPECTATIONS {}",
        json!({
            "original":batch.capture.commit,"original_schema":batch.capture.source_schema,
            "reader":batch.reader,"materialization":batch.materialization,
            "different":different.id,"empty":completed_empty.commit,
            "empty_schema":completed_empty.source_schema,"scope":scope_digest,
            "confirmation":confirmed.commit,"receipt":confirmed.destination_receipt,
            "operation":confirmed.operation,"input_selection":confirmed.input_selection
        })
    );
}
