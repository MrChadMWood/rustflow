use super::{BINDING, FORMAT, INVALID, MAX_BYTES, SqliteTaskStore, UNAVAILABLE};
use flow_model::{
    identity::blob_digest,
    native_consumption::{DestinationEvidence, ProtectedConsumptionIntent, contract_digest},
    native_selection::CaptureSelectionRequest,
    native_task::{
        Completion, EmptyCapture, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use flow_store::{destination_inbox::Inbox, native_artifacts::LocalArtifacts};
use rustix::fs::{CWD, Mode, mkfifoat};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    num::NonZeroU64,
    os::unix::fs::{DirBuilderExt, symlink},
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const RUN: &str = "static-consumption-run";
const SOURCE: &str = "orders";

fn invocation(task: &str, output_contract: String) -> Invocation {
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract,
        loss_policy: LossPolicy::Hold,
    }
}

fn tree(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    fn snapshot(root: &Path, dir: &Path, entries: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
        for entry in fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let kind = entry.file_type().unwrap();
            let data = if kind.is_dir() {
                snapshot(root, &path, entries);
                None
            } else {
                assert!(kind.is_file());
                Some(fs::read(&path).unwrap())
            };
            entries.insert(path.strip_prefix(root).unwrap().into(), data);
        }
    }
    let mut entries = BTreeMap::new();
    snapshot(root, root, &mut entries);
    entries
}

#[test]
#[ignore = "explicit disposable source-built fixture for the stopped catalog browser"]
fn exact_consumption_static_browser_fixture() {
    let work = PathBuf::from(std::env::var_os("CATALOG_TEST_CONSUMPTION_ROOT").unwrap())
        .canonicalize()
        .unwrap();
    assert!(fs::read_dir(&work).unwrap().next().is_none());
    let source = work.join("source");
    fs::DirBuilder::new().mode(0o700).create(&source).unwrap();
    let db = source.join("native.sqlite");
    let cas_dir = source.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas_dir).unwrap();
    let cas = LocalArtifacts::initialize(&cas_dir, WS).unwrap();
    let mut writer = SqliteTaskStore::initialize(&db, WS).unwrap();
    let deployment = writer.deployment().clone();
    let worker = writer.register_worker("worker").unwrap();
    let deadline = || Instant::now() + Duration::from_secs(10);
    let slot = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(b"orders coordinate")),
        binding: format!("asset_binding:{}", blob_digest(b"orders binding")),
        asset: SOURCE.into(),
    };
    let outputs = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let artifact = cas.install(&b"{}"[..], 2, deadline()).unwrap();
    let bundle = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: vec![OutputEvidence {
                coordinate: slot.coordinate.clone(),
                binding: slot.binding.clone(),
                coverage: Coverage::Materialized(artifact),
            }],
        },
    )
    .unwrap();
    let schema = blob_digest(b"capture schema");
    let mut capture = |expected_revision: i64, commit: &str| {
        let envelope = EmptyCapture {
            source: SOURCE.into(),
            expected_revision,
            next_cursor: blob_digest(&expected_revision.to_le_bytes()),
            window: blob_digest(format!("window-{expected_revision}").as_bytes()),
            schema: schema.clone(),
        };
        let task = invocation(commit, outputs.digest());
        writer
            .submit_capture_batch(&task, &outputs, SOURCE, expected_revision)
            .unwrap();
        let claim = writer.claim(&task.id, &worker, 60_000).unwrap().unwrap();
        writer
            .complete_local_capture_batch(
                &Completion {
                    fence: claim.fence,
                    commit: commit.into(),
                    status: OutcomeStatus::Succeeded,
                    outcome: envelope
                        .batch_outcome_digest(&bundle.outcome_digest())
                        .unwrap(),
                },
                &bundle,
                &envelope,
                &cas,
                2,
                deadline(),
            )
            .unwrap()
    };
    let original = capture(0, "capture-original");
    let sibling = capture(1, "capture-sibling");
    let original_output = writer
        .materializations(&original.completion.commit)
        .unwrap()
        .remove(0);
    let sibling_output = writer
        .materializations(&sibling.completion.commit)
        .unwrap()
        .remove(0);
    assert_eq!(original_output.artifact, sibling_output.artifact);
    assert_ne!(original_output.id, sibling_output.id);

    let readers = BTreeMap::from([(schema, blob_digest(b"reader"))]);
    let policy = blob_digest(b"policy");
    let inputs = [original_output.id];
    let sibling_inputs = [sibling_output.id];
    let request = CaptureSelectionRequest {
        consumer: "loader",
        target: "warehouse",
        target_incarnation: "warehouse-v1",
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: SOURCE,
        cut: 2,
        after: 0,
        limit: 2,
        readers: &readers,
        exact_inputs: Some(&inputs),
    };
    let operation = "apply-capture-original";
    let plan = writer.plan_capture_inputs(&request).unwrap();
    let intent = ProtectedConsumptionIntent::for_selection(&plan, operation).unwrap();
    let mut load = invocation("load", contract_digest(&plan, operation).unwrap());
    load.inputs = plan.digest().into();
    let pins = |request: &CaptureSelectionRequest<'_>, digest: &str, producer, materialization| {
        assert_eq!(request.readers.len(), 1);
        let (schema, reader) = request.readers.first_key_value().unwrap();
        json!({
            "format": FORMAT, "workspace": deployment.namespace, "incarnation": deployment.incarnation, "run": RUN,
            "source": request.source, "source_revision_cut": request.cut, "after": request.after, "limit": request.limit,
            "schema_digest": schema, "reader_digest": reader, "input_selection_digest": digest,
            "consumer": request.consumer, "target": request.target, "target_incarnation": request.target_incarnation,
            "generation": request.generation, "policy_digest": request.policy,
            "producer_commit": producer, "materialization": materialization, "binding": slot.binding, "coordinate": slot.coordinate,
            "consumer_run": load.id.run, "consumer_revision": load.id.revision, "consumer_task": load.id.task, "operation": operation,
        })
    };
    let selection = pins(
        &request,
        plan.digest(),
        &original.completion.commit,
        &inputs[0],
    );
    let sibling_request = CaptureSelectionRequest {
        exact_inputs: Some(&sibling_inputs),
        ..request
    };
    let sibling_plan = writer.plan_capture_inputs(&sibling_request).unwrap();
    let wrong_cut_request = CaptureSelectionRequest { cut: 1, ..request };
    // Deliberately select a valid earlier cut containing the very same input.
    let earlier = writer.plan_capture_inputs(&wrong_cut_request).unwrap();
    assert_eq!(earlier.batches(), plan.batches());
    assert_ne!(earlier.digest(), plan.digest());
    drop(writer);
    let http = work.join("http");
    let view = |case: &str| {
        let directory = http.join(case).join("catalog");
        fs::create_dir_all(&directory).unwrap();
        directory
    };
    let flow = std::env::var_os("CATALOG_TEST_FLOW").unwrap();
    let pin_file = work.join("selection.json");
    let command = |dir: &Path, run: &str, file: &Path, extra: &[&str]| {
        let output = Command::new(&flow)
            .args(["catalog", "export-sqlite"])
            .arg(&db)
            .arg(dir)
            .args([run, "--exact-consumption"])
            .arg(file)
            .args(extra)
            .arg("--json")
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
    };
    let export = |dir: &Path, pins: &Value| {
        fs::write(&pin_file, serde_json::to_vec(pins).unwrap()).unwrap();
        command(dir, RUN, &pin_file, &[])
    };
    let assert_code = |error: Option<String>, wanted: &str| {
        assert_eq!(error.as_deref(), Some(wanted));
    };
    let substituted = |field: &str, value: Value| {
        let mut new = selection.clone();
        new[field] = value;
        new
    };
    let wrong_cut = substituted("source_revision_cut", json!(1));
    let empty = work.join("refused");
    fs::create_dir(&empty).unwrap();
    let before = fs::read(&db).unwrap();
    assert_eq!(export(&view("before"), &selection), None);
    assert_code(export(&empty, &wrong_cut), UNAVAILABLE.0);
    assert!(tree(&empty).is_empty());
    assert_eq!(fs::read(&db).unwrap(), before);

    let mut writer = SqliteTaskStore::open(&db).unwrap();
    let key = |s| StableKey::new(s).unwrap();
    let writes = WriteSet::new(key(WS), &[WriteScope::Resource(key("warehouse"))]).unwrap();
    writer
        .submit_consumption(&load, &request, operation, &writes)
        .unwrap();
    let claim = writer.claim(&load.id, &worker, 60_000).unwrap().unwrap();
    let inbox_file = source.join("inbox.sqlite");
    let mut inbox = Inbox::initialize(&inbox_file, &intent.scope_digest(), &writes).unwrap();
    let confirmed = inbox.apply(&intent, &writes).unwrap();
    assert_eq!(inbox.effect_count().unwrap(), 1);
    let accepted = writer
        .complete_consumption(
            &Completion {
                fence: claim.fence,
                commit: "load-confirmed".into(),
                status: OutcomeStatus::Succeeded,
                outcome: confirmed.outcome_digest(),
            },
            &request,
            &DestinationEvidence {
                scope: confirmed.scope(),
                operation,
                selection_digest: plan.digest(),
                applied: &inputs,
                receipt_digest: confirmed.receipt_digest(),
                changed_rows: confirmed.changed_rows(),
            },
            |retained| {
                assert_eq!(inbox.lookup(&intent).unwrap().as_ref(), Some(retained));
                Ok(())
            },
        )
        .unwrap();
    drop(writer);
    drop(inbox);
    drop(cas);
    fs::remove_dir_all(&cas_dir).unwrap();
    fs::remove_file(&inbox_file).unwrap();
    assert_eq!(fs::read_dir(&source).unwrap().count(), 1);

    let sibling_selection = pins(
        &sibling_request,
        sibling_plan.digest(),
        &sibling.completion.commit,
        &sibling_inputs[0],
    );
    let confirmed_view = view("confirmed");
    let before = fs::read(&db).unwrap();
    assert_eq!(export(&confirmed_view, &selection), None);
    assert_eq!(export(&view("sibling"), &sibling_selection), None);

    let mut wrong_cut_with_digest = wrong_cut.clone();
    wrong_cut_with_digest["input_selection_digest"] = json!(earlier.digest());
    let mut missing = selection.clone();
    missing
        .as_object_mut()
        .unwrap()
        .remove("source_revision_cut");
    let link = work.join("symlink.json");
    symlink(&pin_file, &link).unwrap();
    let fifo = work.join("fifo.json");
    mkfifoat(CWD, &fifo, Mode::RUSR | Mode::WUSR).unwrap();
    for destination in [&empty, &confirmed_view] {
        let saved = tree(destination);
        for (wrong, code) in [
            (wrong_cut.clone(), UNAVAILABLE),
            (wrong_cut_with_digest.clone(), UNAVAILABLE),
            (
                substituted("operation", json!("substituted-operation")),
                UNAVAILABLE,
            ),
            (
                substituted("consumer_run", json!("different-consumer-run")),
                UNAVAILABLE,
            ),
            (
                substituted("producer_commit", json!(sibling.completion.commit)),
                UNAVAILABLE,
            ),
            (
                substituted("reader_digest", json!(blob_digest(b"wrong reader"))),
                UNAVAILABLE,
            ),
            (
                substituted("incarnation", json!("different-incarnation")),
                UNAVAILABLE,
            ),
            (
                substituted(
                    "binding",
                    json!(format!("asset_binding:{}", blob_digest(b"wrong binding"))),
                ),
                BINDING,
            ),
            (
                substituted("credential", json!("unexpected-field")),
                INVALID,
            ),
            (missing.clone(), INVALID),
            (substituted("source_revision_cut", json!("latest")), INVALID),
        ] {
            assert_code(export(destination, &wrong), code.0);
            assert_eq!(tree(destination), saved);
        }
        let raw = selection.to_string();
        for bad in [
            format!("{{\"operation\":\"duplicate\",{}", &raw[1..]),
            format!("{raw}{}", " ".repeat(MAX_BYTES)),
        ] {
            fs::write(&pin_file, bad).unwrap();
            assert_code(command(destination, RUN, &pin_file, &[]), INVALID.0);
            assert_eq!(tree(destination), saved);
        }
        fs::write(&pin_file, raw).unwrap();
        assert_code(command(destination, RUN, &link, &[]), INVALID.0);
        assert_eq!(tree(destination), saved);
        assert_code(command(destination, RUN, &fifo, &[]), INVALID.0);
        assert_eq!(tree(destination), saved);
        assert_code(
            command(destination, "another-run", &pin_file, &[]),
            BINDING.0,
        );
        assert_eq!(tree(destination), saved);
        assert_code(
            command(destination, RUN, &pin_file, &["--invocations", "rev/task"]),
            "INVALID_ARGUMENTS",
        );
        assert_eq!(tree(destination), saved);
    }
    assert_eq!(fs::read(&db).unwrap(), before);
    fs::remove_dir_all(source).unwrap();
    // Independent acceptance pins for the browser's check of published bytes.
    let receipts = [original, sibling, accepted].map(|receipt| {
        let c = receipt.completion;
        let id = c.fence.invocation;
        json!([id.revision, id.task, c.commit, c.outcome, c.status])
    });
    println!(
        "CATALOG_CONSUMPTION_PINS {}",
        json!({
            "deployment": deployment, "run": RUN, "source": SOURCE, "cut": request.cut.to_string(),
            "scope_digest": plan.scope().digest(), "selection_digest": plan.digest(),
            "sibling_selection_digest": sibling_plan.digest(),
            "binding": slot.binding, "coordinate": slot.coordinate,
            "original": inputs[0], "sibling": sibling_inputs[0],
            "operation": operation, "consumer": load.id,
            "receipts": receipts,
        })
    );
}
