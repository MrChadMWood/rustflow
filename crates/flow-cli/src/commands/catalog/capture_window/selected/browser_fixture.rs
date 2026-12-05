use super::{Expected, UNAVAILABLE, execute, export};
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
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt, symlink},
    path::{Path, PathBuf},
    process::Command,
};

const SOURCE: &str = "sample-orders-window";
const FLAG: &str = "--exact-capture-window";
const INVALID: &str = "INVALID_CATALOG_CAPTURE_WINDOW_PINS";

fn selector(request: &CaptureSelectionRequest<'_>, digest: &str) -> Value {
    json!({
        "consumer":request.consumer,"target":request.target,
        "target_incarnation":request.target_incarnation,"generation":request.generation,
        "policy_digest":request.policy,"after":request.after,"limit":request.limit,
        "readers":request.readers.iter().collect::<Vec<_>>(),"selection_digest":digest,
    })
}

fn cli(
    flow: &Path,
    cwd: &Path,
    db: &Path,
    dest: &Path,
    run: &str,
    args: &[&Path],
) -> Option<String> {
    let output = Command::new(flow)
        .args(["catalog", "export-sqlite"])
        .arg(db)
        .arg(dest)
        .arg(run)
        .args(args)
        .arg("--json")
        .current_dir(cwd)
        .env_clear()
        .env("LC_ALL", "C")
        .output()
        .unwrap();
    assert!(output.stderr.is_empty(), "{output:?}");
    let frame: Value = serde_json::from_slice(&output.stdout).unwrap();
    if output.status.success() {
        assert!(frame["data"]["generation"].is_string(), "{frame}");
        None
    } else {
        Some(frame["error"]["code"].as_str().unwrap().to_owned())
    }
}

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
    let cli_path = std::env::var_os("CATALOG_TEST_CAPTURE_WINDOW_FLOW").map(PathBuf::from);
    if let Some(path) = &cli_path {
        assert!(path.is_absolute() && path.file_name().unwrap() == "flow");
    }
    let config = source.join("selection.json");
    let invoke = |dest: &Path, args: &[&Path]| {
        if let Some(path) = &cli_path {
            cli(path, &source, &db, dest, run, args)
        } else {
            let args: Vec<_> = args.iter().map(|p| p.as_os_str().to_owned()).collect();
            execute(&db, dest, run.as_ref(), &args)
                .err()
                .map(|error| error.0.to_owned())
        }
    };
    let command = |dest: &Path, path: &Path| invoke(dest, &[Path::new(FLAG), path]);
    let write = |pins: &Value| {
        let mut file = fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(&config)
            .unwrap();
        serde_json::to_writer(&mut file, pins).unwrap();
    };
    let selected_pins = json!({
        "format":"rustflow.catalog-capture-window-pins/1",
        "workspace":deployment.namespace,"incarnation":deployment.incarnation,"run":run,
        "source":SOURCE,"source_revision_cut":2,
        "producer_commit":pins.producer_commit,"materialization":input[0],
        "empty_commit":pins.empty.commit,"empty_window":pins.empty_window,
        "original":selector(&at_2.as_request(),original_plan.digest()),
        "pending":selector(&pending,pending_with_gap.selection.digest()),
    });
    write(&selected_pins);
    assert_eq!(command(&selected, &config), None);
    let published = files(&selected);
    let refuse = |actual: Option<String>, expected: &str| {
        assert_eq!(actual.as_deref(), Some(expected));
        assert_eq!(files(&selected), published);
        assert_eq!(fs::read(&db).unwrap(), durable);
    };
    let bad = |field: &str, value: Value, expected: &str| {
        let mut altered = selected_pins.clone();
        altered[field] = value;
        write(&altered);
        refuse(command(&selected, &config), expected);
    };
    bad("source_revision_cut", json!(1), UNAVAILABLE.0);
    bad(
        "producer_commit",
        json!(correction_receipt.completion.commit),
        UNAVAILABLE.0,
    );
    bad("empty_window", json!(correction.window), UNAVAILABLE.0);
    bad("incarnation", json!("wrong-incarnation"), UNAVAILABLE.0);
    bad("run", json!("another-run"), INVALID);
    bad(
        "pending",
        selector(&independent, pending_with_gap.selection.digest()),
        UNAVAILABLE.0,
    );
    bad(
        "original",
        selector(&at_2.as_request(), earlier.digest()),
        UNAVAILABLE.0,
    );
    let mut missing = selected_pins.clone();
    missing.as_object_mut().unwrap().remove("empty_commit");
    write(&missing);
    refuse(command(&selected, &config), INVALID);
    write(&selected_pins);
    let linked = source.join("symlink.json");
    symlink(&config, &linked).unwrap();
    refuse(command(&selected, &linked), INVALID);
    refuse(command(&selected, &source.join("missing.json")), INVALID);
    refuse(invoke(&selected, &[Path::new(FLAG)]), "INVALID_ARGUMENTS");
    refuse(
        invoke(&selected, &[Path::new("orders"), Path::new(FLAG), &config]),
        "INVALID_ARGUMENTS",
    );
    refuse(
        invoke(
            &selected,
            &[Path::new(FLAG), &config, Path::new("--exact-check")],
        ),
        "INVALID_ARGUMENTS",
    );
    fs::set_permissions(&config, fs::Permissions::from_mode(0o644)).unwrap();
    refuse(command(&selected, &config), INVALID);
    fs::set_permissions(&config, fs::Permissions::from_mode(0o600)).unwrap();

    let expected = Expected {
        original: original_plan.digest(),
        pending: pending_with_gap.selection.digest(),
    };
    let rejected = |pins: &CatalogCaptureWindowSelection<'_>,
                    pending: &CaptureSelectionRequest<'_>| {
        assert_eq!(
            export(
                &db,
                &selected,
                run,
                pins,
                pending,
                Expected { ..expected },
                None,
            )
            .err(),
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
    let mut pins = selected_pins;
    for (case, request, digest) in [
        (
            "independent",
            &independent,
            independent_page.selection.digest(),
        ),
        (
            "bounded-miss",
            &after_original,
            empty_page.selection.digest(),
        ),
    ] {
        pins["pending"] = selector(request, digest);
        write(&pins);
        assert_eq!(command(&destination(case), &config), None);
    }
    if let Some(path) = &cli_path {
        assert_eq!(
            cli(path, &source, &db, &destination("unknown"), run, &[]),
            None
        );
    } else {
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
    }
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
