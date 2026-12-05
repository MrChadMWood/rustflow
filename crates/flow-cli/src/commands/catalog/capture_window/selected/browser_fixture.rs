use super::{UNAVAILABLE, export};
use crate::commands::catalog::{Details, NativeBackend, export_selected_with_invocations};
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    identity::blob_digest,
    native_selection::{CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{Deployment, EmptyCapture, TaskCommands},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        CatalogCaptureWindowSelection, RetentionDecision, SqliteTaskStore, local_preview::NAMESPACE,
    },
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    num::NonZeroU64,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::Command,
};

const SOURCE: &str = "sample-orders-window";

fn files(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    fn visit(root: &Path, dir: &Path, entries: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let kind = entry.file_type().unwrap();
            let bytes = if kind.is_dir() {
                visit(root, &path, entries);
                None
            } else {
                assert!(kind.is_file());
                Some(fs::read(&path).unwrap())
            };
            entries.insert(path.strip_prefix(root).unwrap().to_owned(), bytes);
        }
    }
    let mut entries = BTreeMap::new();
    visit(root, root, &mut entries);
    entries
}

#[test]
#[ignore = "requires a verified wheel-installed producer and an empty private fixture directory"]
fn capture_window_static_browser_fixture() {
    let work = PathBuf::from(std::env::var_os("CATALOG_TEST_CAPTURE_WINDOW_ROOT").unwrap())
        .canonicalize()
        .unwrap();
    let engine = PathBuf::from(std::env::var_os("CATALOG_TEST_CAPTURE_WINDOW_ENGINE").unwrap());
    assert!(engine.is_absolute() && engine.ends_with("flow_sdk/_bin/flow-local"));
    assert!(fs::symlink_metadata(&engine).unwrap().is_file());
    assert!(fs::read_dir(&work).unwrap().next().is_none());
    let source = work.join("sources");
    let db = source.join("native.sqlite");
    let cas = source.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&source).unwrap();
    fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
    LocalArtifacts::initialize(&cas, NAMESPACE).unwrap();
    let mut writer = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let deployment = writer.deployment().clone();
    let submit = |expected_revision: i64, schema: &str, rows: Option<&str>| {
        let revision = expected_revision + 1;
        let capture = EmptyCapture {
            source: SOURCE.into(),
            expected_revision,
            next_cursor: blob_digest(format!("source cursor {revision}").as_bytes()),
            window: blob_digest(format!("source window {revision}").as_bytes()),
            schema: schema.into(),
        };
        let poll = match rows {
            Some(rows) => json!({"kind":"batch","artifact_root":cas,"utf8":rows}),
            None => json!({"kind":"empty"}),
        };
        let config = source.join("poll.json");
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&config)
            .unwrap();
        file.write_all(
            &serde_json::to_vec(&json!({
                "version":1,"native_db":db,"namespace":deployment.namespace,
                "incarnation":deployment.incarnation,"source":SOURCE,
                "expected_revision":expected_revision,"next_cursor":capture.next_cursor,
                "window":capture.window,"schema":capture.schema,"poll":poll,
            }))
            .unwrap(),
        )
        .unwrap();
        drop(file);
        let output = Command::new(&engine)
            .args(["operator-inbox-delivery", "capture"])
            .arg(&config)
            .env_remove("PYTHONPATH")
            .current_dir(&source)
            .output()
            .unwrap();
        fs::remove_file(config).unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let result: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(result["revision"], revision);
        assert_eq!(result["schema"], capture.schema);
        let receipt = writer
            .lookup(result["commit"].as_str().unwrap())
            .unwrap()
            .unwrap();
        (capture, result, receipt)
    };
    let schema1 = blob_digest(b"fixture columns: order, quantity");
    let schema2 = blob_digest(b"fixture columns: order, quantity, currency");
    let (first, first_result, first_receipt) =
        submit(0, &schema1, Some(r#"[{"order":"A17","quantity":2}]"#));
    let (empty, empty_result, empty_receipt) = submit(1, &schema2, None);
    let (correction, correction_result, correction_receipt) = submit(
        2,
        &schema2,
        Some(r#"[{"order":"A17","quantity":3,"currency":"USD"}]"#),
    );
    let run = &first_receipt.completion.fence.invocation.run;
    assert_eq!(empty_result["materializations"], json!([]));
    assert_eq!(
        empty_receipt.completion.outcome,
        empty.outcome_digest().unwrap()
    );
    assert_eq!(writer.checkpoint(SOURCE).unwrap().revision, 3);
    assert!(
        writer
            .materializations(&empty_receipt.completion.commit)
            .unwrap()
            .is_empty()
    );
    let input = [first_result["materializations"][0]
        .as_str()
        .unwrap()
        .to_owned()];
    let correction_input = &correction_result["materializations"][0];
    assert_ne!(json!(input[0]), *correction_input);
    let readers = BTreeMap::from([
        (schema1.clone(), blob_digest(b"pending reader v1")),
        (schema2.clone(), blob_digest(b"pending reader v2")),
    ]);
    let original_readers = BTreeMap::from([(schema1, blob_digest(b"original catalog reader v1"))]);
    let policy = blob_digest(b"pending processing policy");
    let pending = CaptureSelectionRequest {
        consumer: "apply-orders",
        target: "warehouse",
        target_incarnation: "warehouse-v1",
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: SOURCE,
        cut: 2,
        after: 0,
        limit: 4,
        readers: &readers,
        exact_inputs: None,
    };
    let exact = |cut| {
        ExactCaptureRequest::from_request(&CaptureSelectionRequest {
            consumer: "catalog-original",
            readers: &original_readers,
            cut,
            exact_inputs: Some(&input),
            ..pending
        })
        .unwrap()
    };
    let at_2 = exact(2);
    let original_plan = writer.plan_capture_inputs(&at_2.as_request()).unwrap();
    let at_1 = exact(1);
    let earlier = writer.plan_capture_inputs(&at_1.as_request()).unwrap();
    assert_eq!(earlier.batches(), original_plan.batches());
    assert_ne!(earlier.digest(), original_plan.digest());
    let later = CaptureSelectionRequest { cut: 3, ..pending };
    assert_eq!(
        writer
            .pending_capture_page(&later)
            .unwrap()
            .selection
            .batches()
            .len(),
        2
    );
    let pending_without_gap = writer.pending_capture_page(&pending).unwrap();
    let gap = writer
        .record_retention_gap(
            &CaptureSelectionRequest {
                exact_inputs: Some(&input),
                ..pending
            },
            &RetentionDecision {
                actor: "fixture-retention-operator".into(),
                digest: blob_digest(b"fixture authorized expiry decision"),
            },
            |_, _, _| true,
        )
        .unwrap();
    let pending_with_gap = writer.pending_capture_page(&pending).unwrap();
    assert_eq!(pending_without_gap.selection, pending_with_gap.selection);
    assert_eq!(pending_with_gap.gaps, std::slice::from_ref(&gap));
    let independent = CaptureSelectionRequest {
        consumer: "independent-loader",
        ..pending
    };
    let independent_page = writer.pending_capture_page(&independent).unwrap();
    assert_eq!(
        independent_page.selection.batches(),
        pending_with_gap.selection.batches()
    );
    assert_ne!(
        independent_page.selection.digest(),
        pending_with_gap.selection.digest()
    );
    assert!(independent_page.gaps.is_empty());
    let after_original = CaptureSelectionRequest {
        after: 1,
        ..pending
    };
    let empty_page = writer.pending_capture_page(&after_original).unwrap();
    assert!(empty_page.selection.batches().is_empty() && empty_page.gaps.is_empty());
    drop(writer);
    fs::remove_dir_all(&cas).unwrap();
    let durable = fs::read(&db).unwrap();

    let pins = CatalogCaptureWindowSelection {
        deployment: &deployment,
        original: &at_2,
        producer_commit: &first_receipt.completion.commit,
        empty: InitialBoundary {
            commit: &empty_receipt.completion.commit,
            revision: 2,
        },
        empty_window: &empty.window,
    };
    let destination = |case: &str| {
        let directory = work.join("http").join(case).join("catalog");
        fs::create_dir_all(&directory).unwrap();
        directory
    };
    let selected = destination("selected");
    export(&db, &selected, run, &pins, &pending).unwrap();
    let published = files(&selected);
    let rejected = |pins: &CatalogCaptureWindowSelection<'_>,
                    pending: &CaptureSelectionRequest<'_>| {
        assert_eq!(
            export(&db, &selected, run, pins, pending).err(),
            Some(UNAVAILABLE)
        );
        assert_eq!(files(&selected), published);
    };
    rejected(
        &CatalogCaptureWindowSelection {
            original: &at_1,
            ..pins
        },
        &pending,
    );
    rejected(&pins, &later);
    rejected(
        &CatalogCaptureWindowSelection {
            empty_window: &correction.window,
            ..pins
        },
        &pending,
    );
    rejected(
        &CatalogCaptureWindowSelection {
            producer_commit: &correction_receipt.completion.commit,
            ..pins
        },
        &pending,
    );
    rejected(
        &CatalogCaptureWindowSelection {
            deployment: &Deployment {
                incarnation: "wrong-incarnation".into(),
                ..deployment.clone()
            },
            ..pins
        },
        &pending,
    );
    export(&db, &destination("independent"), run, &pins, &independent).unwrap();
    export(
        &db,
        &destination("bounded-miss"),
        run,
        &pins,
        &after_original,
    )
    .unwrap();

    let store = SqliteTaskStore::open_read_only(&db).unwrap();
    let (read, _) = store.read_catalog_export(run, &[], &[], &[]).unwrap();
    drop(store);
    export_selected_with_invocations(
        NativeBackend::Sqlite,
        &destination("unknown"),
        run,
        read,
        None,
        None,
        Details::default(),
    )
    .unwrap();
    assert_eq!(fs::read(&db).unwrap(), durable);
    fs::remove_dir_all(&source).unwrap();
    let mut receipts = [&first_receipt, &empty_receipt, &correction_receipt];
    receipts.sort_by_key(|r| {
        let invocation = &r.completion.fence.invocation;
        assert_eq!(&invocation.run, run);
        (&invocation.revision, &invocation.task)
    });
    let receipts = receipts.map(|r| {
        let c = &r.completion;
        let i = &c.fence.invocation;
        json!([i.revision, i.task, c.commit, c.outcome, c.status])
    });
    println!(
        "CAPTURE_WINDOW_EXPECTED {}",
        json!({
        "run":run,"deployment":deployment,"receipts":receipts,"source":SOURCE,"original":{
                "revision":"1","commit":first_receipt.completion.commit,"window":first.window,
                "source_schema":first.schema,"reader":original_readers[&first.schema],"materializations":input,
            },"original_outcome":first_receipt.completion.outcome,"original_selection":original_plan.digest(),
            "empty":{"status":"completed_empty","commit":empty_receipt.completion.commit,"window":empty.window,
                "source_schema":empty.schema,"outcome_digest":empty_receipt.completion.outcome,"landing_materialization":null},
            "correction":correction_input,"pending_reader":readers[&first.schema],"policy":policy,
        "pending_selection":pending_with_gap.selection.digest(),"pending_scope":pending_with_gap.selection.scope().digest(),
        "independent_selection":independent_page.selection.digest(),"independent_scope":independent_page.selection.scope().digest(),
        "bounded_miss_selection":empty_page.selection.digest(),
            "gap":{"materialization":gap.materialization,"capture_commit":gap.capture_commit,
                "actor":gap.decision.actor,"decision_digest":gap.decision.digest,"recorded_ms":gap.recorded_ms.to_string()},
        })
    );
}
