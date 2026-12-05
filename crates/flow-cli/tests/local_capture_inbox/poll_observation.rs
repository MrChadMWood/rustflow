//! A fixture-local source reader, not a stock worker completion attachment.
#[path = "poll_observation/capture_window.rs"]
mod capture_window;
#[path = "poll_observation/checkpoint_race.rs"]
mod checkpoint_race;
#[path = "poll_observation/ordinary_binding.rs"]
mod ordinary_binding;
#[path = "../fixtures/sample_orders.rs"]
mod sample_orders;
#[path = "poll_observation/schema_lineage.rs"]
mod schema_lineage;

use super::{Scratch, durable_database_bytes};
use flow_model::{
    identity::blob_digest,
    native_task::{Checkpoint, Deployment, EmptyCapture, TaskCommands},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{SqliteTaskStore, local_preview::NAMESPACE},
};
use sample_orders::{
    Completed, LIMIT, READER, Refusal, STREAM, V1, V2, cursor, input_pin, observe, schema, window,
};
use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    io,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

// These exports are source snapshots, not poll results: even the snapshot
// for the empty interval contains the earlier order. The change sequence,
// not the order ID, defines progress, so a correction can arrive later.
const ORIGINAL: &[u8] = br#"{"stream":"sample-orders-v1","sealed_through":1,
"columns":[["seq","uint64"],["order","string"],["quantity","uint32"]],
"changes":[{"seq":1,"order":"A-17","quantity":2}]}"#;
const SCHEMA_CHANGE: &[u8] = br#"{"stream":"sample-orders-v1","sealed_through":2,
"columns":[["seq","uint64"],["order","string"],["quantity","uint32"],["currency","nullable-string"]],
"changes":[{"seq":1,"order":"A-17","quantity":2}]}"#;
const CORRECTION: &[u8] = br#"{"stream":"sample-orders-v1","sealed_through":3,
"columns":[["seq","uint64"],["order","string"],["quantity","uint32"],["currency","nullable-string"]],
"changes":[{"seq":1,"order":"A-17","quantity":2},{"seq":3,"order":"A-17","quantity":3,"currency":"USD"}]}"#;

impl Completed {
    fn descriptor(&self, deployment: &Deployment, db: &Path, cas: &Path) -> Value {
        let capture = &self.capture;
        let poll = match &self.rows {
            Some(rows) => json!({"kind":"batch", "artifact_root":cas, "utf8":rows}),
            None => json!({"kind":"empty"}),
        };
        json!({
            "version":1, "native_db":db, "namespace":deployment.namespace,
            "incarnation":deployment.incarnation, "source":capture.source,
            "expected_revision":capture.expected_revision, "next_cursor":capture.next_cursor,
            "window":capture.window, "schema":capture.schema, "poll":poll
        })
    }
}

#[test]
fn observed_source_capture_and_backlog() {
    journey(Path::new(env!("CARGO_BIN_EXE_flow-local")), None);
}

#[test]
#[ignore = "requires the independently verified wheel-installed flow-local executable"]
fn wheel_installed_observed_source_capture_and_backlog() {
    let engine = PathBuf::from(
        std::env::var_os("RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE")
            .expect("verified installed engine required"),
    );
    assert!(engine.is_absolute() && engine.ends_with("flow_sdk/_bin/flow-local"));
    assert!(fs::symlink_metadata(&engine).unwrap().is_file());
    assert_ne!(
        engine.canonicalize().unwrap(),
        Path::new(env!("CARGO_BIN_EXE_flow-local"))
            .canonicalize()
            .unwrap()
    );
    journey(&engine, None);
}

fn journey(engine: &Path, inspect_schema_with: Option<&Path>) {
    let parent = std::env::temp_dir().canonicalize().unwrap();
    let root = Scratch(parent.join(format!("rf-source-observation-{}", std::process::id())));
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    let db = root.0.join("native.sqlite");
    let cas = root.0.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
    let artifacts = LocalArtifacts::initialize(&cas, NAMESPACE).unwrap();
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let deployment = store.deployment().clone();
    let config = root.0.join("operation.json");
    let call = |mode: &str, descriptor: &Value, expected| {
        use std::io::Write;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&config)
            .unwrap();
        file.write_all(&serde_json::to_vec(descriptor).unwrap())
            .unwrap();
        drop(file);
        let result = Command::new(engine)
            .args(["operator-inbox-delivery", mode])
            .arg(&config)
            .env_remove("PYTHONPATH")
            .current_dir(&root.0)
            .output()
            .unwrap();
        fs::remove_file(&config).unwrap();
        assert_eq!(
            result.status.code(),
            Some(expected),
            "{mode}: {}",
            String::from_utf8_lossy(&result.stderr)
        );
        if expected == 0 {
            serde_json::from_slice(&result.stdout).unwrap()
        } else {
            assert!(result.stdout.is_empty());
            Value::Null
        }
    };
    let deployed = |observation: &Completed| observation.descriptor(&deployment, &db, &cas);
    let source = root.0.join("source.json");
    let correction_source = root.0.join("later-source.json");
    let v1 = schema(&V1);
    let v2 = schema(&V2);
    let reader1 = blob_digest(b"sample-order-reader-v1");
    let reader2 = blob_digest(b"sample-order-reader-v2");
    let pending = |cut| {
        call(
            "pending",
            &json!({
                "version":1, "native_db":db, "namespace":NAMESPACE,
                "incarnation":deployment.incarnation, "source":STREAM, "cut":cut, "after":0,
                "limit":4, "consumer":"apply-orders", "target":"warehouse",
                "target_incarnation":"warehouse-v1", "generation":1, "policy":blob_digest(b"orders-policy"),
                "readers":[{"schema":v1,"reader":reader1},{"schema":v2,"reader":reader2}],
            }),
            0,
        )
    };

    fs::write(&source, ORIGINAL).unwrap();
    let initial = store.checkpoint(STREAM).unwrap();
    let first = observe(&source, &blob_digest(ORIGINAL), &initial, 0, 1).unwrap();
    let first_receipt = call("capture", &deployed(&first), 0);
    assert_eq!(first_receipt["revision"], 1);
    assert_eq!(first_receipt["schema"], v1);
    let cut1 = pending(1);
    assert_eq!(
        cut1["batches"],
        json!([{
            "revision":1, "schema":v1, "commit":first_receipt["commit"],
            "reader":reader1, "materializations":first_receipt["materializations"],
        }])
    );
    let head1 = store.checkpoint(STREAM).unwrap();
    assert_eq!(head1.cursor.as_deref(), Some(cursor(1).as_str()));
    let lineage = inspect_schema_with
        .map(|sqlite| schema_lineage::Original::retain(sqlite, &root.0, &db, &mut store, &reader1));

    let schema_change_pin = blob_digest(SCHEMA_CHANGE);
    let unchanged = durable_database_bytes(&db);
    // A readable, valid snapshot for a different cut is not evidence of empty.
    fs::write(&source, CORRECTION).unwrap();
    assert_eq!(
        observe(&source, &schema_change_pin, &head1, 1, 2).err(),
        Some(Refusal::SnapshotSubstitution)
    );
    fs::remove_file(&source).unwrap();
    assert_eq!(
        observe(&source, &schema_change_pin, &head1, 1, 2).err(),
        Some(Refusal::Read(io::ErrorKind::NotFound))
    );
    assert_eq!(store.checkpoint(STREAM).unwrap(), head1);
    assert_eq!(durable_database_bytes(&db), unchanged);

    // Read and hold a genuine larger window against head 1, then let the
    // smaller empty window win. The old proposal is not an exact replay.
    fs::write(&correction_source, CORRECTION).unwrap();
    let late_pin = blob_digest(CORRECTION);
    let loser = observe(&correction_source, &late_pin, &head1, 1, 3).unwrap();
    fs::write(&source, SCHEMA_CHANGE).unwrap();
    let gap = observe(&source, &schema_change_pin, &head1, 1, 2).unwrap();
    assert!(gap.rows.is_none());
    let gap_receipt = call("capture", &deployed(&gap), 0);
    assert_eq!(gap_receipt["revision"], 2);
    assert_eq!(gap_receipt["schema"], v2);
    assert_eq!(gap_receipt["materializations"], json!([]));
    let gap_commit = gap_receipt["commit"].as_str().unwrap();
    assert_eq!(
        store
            .lookup(gap_commit)
            .unwrap()
            .unwrap()
            .completion
            .outcome,
        gap.capture.outcome_digest().unwrap()
    );
    assert!(store.lookup_bundle(gap_commit).unwrap().is_none());
    let cut2 = pending(2);
    assert_eq!(cut2["batches"], cut1["batches"]);
    let head2 = store.checkpoint(STREAM).unwrap();
    assert_eq!(head2.cursor.as_deref(), Some(cursor(2).as_str()));
    let unchanged = durable_database_bytes(&db);
    assert_eq!(
        observe(&correction_source, &late_pin, &head2, 1, 3).err(),
        Some(Refusal::WrongPredecessor)
    );
    call("capture", &deployed(&loser), 2);
    assert_eq!(store.checkpoint(STREAM).unwrap(), head2);
    assert_eq!(durable_database_bytes(&db), unchanged);
    assert_eq!(pending(2), cut2);

    let corrected = observe(&correction_source, &late_pin, &head2, 2, 3).unwrap();
    let corrected_receipt = call("capture", &deployed(&corrected), 0);
    assert_eq!(corrected_receipt["revision"], 3);
    assert_eq!(corrected_receipt["schema"], v2);
    fs::remove_file(&source).unwrap();
    fs::remove_file(&correction_source).unwrap();
    drop(store);
    drop(artifacts);
    let store = SqliteTaskStore::open_read_only(&db).unwrap();
    let artifacts = LocalArtifacts::open(&cas, NAMESPACE).unwrap();
    assert_eq!(call("capture", &deployed(&gap), 0), gap_receipt);
    assert_eq!(
        store.checkpoint(STREAM).unwrap(),
        Checkpoint {
            revision: 3,
            cursor: Some(cursor(3))
        }
    );
    assert_eq!(pending(1), cut1);
    assert_eq!(pending(2), cut2);
    let page = pending(3);
    let batches = store.capture_batches(STREAM, 3, 0, 4).unwrap().batches;
    assert_eq!(batches.len(), 2);
    assert_ne!(
        first_receipt["materializations"],
        corrected_receipt["materializations"]
    );
    for (i, (batch, observation, receipt, reader, bytes)) in [
        (
            &batches[0],
            &first,
            &first_receipt,
            &reader1,
            br#"[{"seq":1,"order":"A-17","quantity":2}]"#.as_slice(),
        ),
        (
            &batches[1],
            &corrected,
            &corrected_receipt,
            &reader2,
            br#"[{"seq":3,"order":"A-17","quantity":3,"currency":"USD"}]"#.as_slice(),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(batch.capture, observation.capture);
        let [materialization] = batch.materializations.as_slice() else {
            panic!("expected exactly one materialization in observed batch");
        };
        assert_eq!(
            artifacts
                .read_verified(
                    &materialization.artifact,
                    LIMIT,
                    Instant::now() + Duration::from_secs(5)
                )
                .unwrap(),
            bytes
        );
        assert_eq!(
            page["batches"][i],
            json!({
                "revision":receipt["revision"], "schema":receipt["schema"], "commit":receipt["commit"],
                "reader":reader, "materializations":[materialization.id],
            })
        );
        assert_eq!(receipt["materializations"], json!([materialization.id]));
    }
    assert_eq!(page["batches"].as_array().unwrap().len(), 2);
    assert_eq!(page["next_after"], Value::Null);
    let unchanged = durable_database_bytes(&db);
    capture_window::check(
        &store,
        (&first, &first_receipt, &reader1),
        (&gap, &gap_receipt),
        (&corrected, &corrected_receipt, &reader2),
        &cut2,
    );
    assert_eq!(durable_database_bytes(&db), unchanged);
    if let Some(lineage) = lineage {
        let unchanged = durable_database_bytes(&db);
        lineage.check(&store, &artifacts, &corrected, &reader2);
        assert_eq!(store.checkpoint(STREAM).unwrap().revision, 3);
        assert_eq!(durable_database_bytes(&db), unchanged);
    }
}
