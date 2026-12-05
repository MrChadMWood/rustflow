//! Disposable SQLite producer for the detached stopped-capture/check browser fixture.
#![cfg(target_os = "linux")]

use flow_core::{capture_order::InitialBoundary, check};
use flow_model::{
    Limits,
    check::{CONTRACT_KIND, CheckContract, Predicate, Verdict},
    identity::{blob_digest, canonical, content_id},
    native_selection::{CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{
        Completion, EmptyCapture, Invocation, InvocationId, LossPolicy, OutcomeStatus, Receipt,
        TaskCommands,
    },
    result_bundle::{
        CheckSlot, CheckedOutputContract, Coverage, EmptyOutputSlot, MaterializedOutputContract,
        NativeMaterialization, OutputEvidence, ProposedCheck, ProposedOutcome, ResultBundle,
    },
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        CatalogCaptureWindowSelection, CatalogExactCheckSelection, SqliteTaskStore,
        local_preview::NAMESPACE,
    },
};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, DirBuilder, OpenOptions},
    num::NonZeroU64,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant},
};

const SOURCE: &str = "sample-stopped-orders";
const CUT: i64 = 2;
const LANDED: &str = r#"{"order":"A17","quantity":2}"#;
const EVALUATION: &str = "evaluate-original";
const MISSING: &str = "missing-evaluation";
const LIMIT: u64 = 4096;
const LIMITS: Limits = Limits {
    bytes: LIMIT as usize,
    depth: 16,
    nodes: 256,
    integer_digits: 32,
};

fn private_json(path: &Path, value: &Value) {
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .unwrap();
    serde_json::to_writer(file, value).unwrap();
}

fn evaluate_original(
    store: &mut SqliteTaskStore,
    cas: &LocalArtifacts,
    run: &str,
    original: &NativeMaterialization,
    selection_digest: &str,
) -> (Receipt, ProposedCheck) {
    let contract = CheckContract {
        kind: CONTRACT_KIND.into(),
        revision: "sample-quantity-v1".into(),
        subjects: vec!["quantity".into()],
        predicate: Predicate::ValueEquals {
            subject: "quantity".into(),
            expected: json!({"tag":"int","decimal":"2"}),
        },
    };
    let slot = CheckSlot {
        contract: content_id(
            "contract",
            &serde_json::to_value(&contract).unwrap(),
            LIMITS,
        )
        .unwrap(),
        subject_commit: original.commit.clone(),
        subject: original.check_subject(),
    };
    let report = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(b"quality-report")),
        binding: format!("asset_binding:{}", blob_digest(b"quality-report")),
        asset: "quality-report".into(),
    };
    let outputs = MaterializedOutputContract::new(vec![report.clone()]).unwrap();
    let required = CheckedOutputContract::new(outputs, vec![slot.clone()]).unwrap();
    let implementation = check::implementation_id(LIMITS).unwrap();
    let invocation = Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "fixture-check-v1".into(),
            task: EVALUATION.into(),
        },
        definition: blob_digest(implementation.as_bytes()),
        inputs: selection_digest.into(),
        output_contract: required.digest(),
        loss_policy: LossPolicy::Hold,
    };
    let worker = store.register_worker("fixture-exact-check").unwrap();
    store
        .submit_checked_outputs(&invocation, &required)
        .unwrap();
    let claim = store
        .claim(&invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(claim.invocation, invocation);

    // The verdict is evaluated from the exact selected, verified landing, not
    // assigned by the exporter, the test oracle, or a latest-version lookup.
    let deadline = || Instant::now() + Duration::from_secs(5);
    let bytes = cas
        .read_verified(&original.artifact, LIMIT, deadline())
        .unwrap();
    let row: Value = serde_json::from_slice(&bytes).unwrap();
    let value = json!({"tag":"int","decimal":row["quantity"].as_u64().unwrap().to_string()});
    let payload = json!({
        "codec":"json","codec_version":"1","schema_id":null,"blob_digest":null,
        "byte_count":canonical(&value, LIMITS).unwrap().len().to_string(),"value":value,
    });
    let quantity = json!({
        "schema_version":1,"record_type":"result",
        "record_id":content_id("result", &payload, LIMITS).unwrap(),"payload":payload,
    });
    let verdict = check::evaluate(
        &contract,
        &BTreeMap::from([("quantity".into(), quantity)]),
        LIMITS,
    )
    .unwrap();
    assert_eq!(verdict, Verdict::Pass);
    let evidence = ProposedCheck {
        contract: slot.contract,
        subject: slot.subject,
        verdict,
    };
    let report_bytes = serde_json::to_vec(&json!({
        "implementation":implementation,"selection":selection_digest,
        "subject_commit":slot.subject_commit,"check":evidence,
    }))
    .unwrap();
    let artifact = cas
        .install(report_bytes.as_slice(), LIMIT, deadline())
        .unwrap();
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs: vec![OutputEvidence {
                coordinate: report.coordinate,
                binding: report.binding,
                coverage: Coverage::Materialized(artifact),
            }],
            checks: vec![evidence.clone()],
        },
    )
    .unwrap();
    let completion = Completion {
        fence: claim.fence,
        commit: EVALUATION.into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let receipt = store
        .complete_local_materializations(&completion, &bundle, cas, LIMIT, deadline())
        .unwrap();
    assert_eq!(receipt.completion, completion);
    (receipt, evidence)
}

fn selection_pins(request: &CaptureSelectionRequest<'_>, digest: &str) -> Value {
    json!({
        "consumer":request.consumer,"target":request.target,
        "target_incarnation":request.target_incarnation,"generation":request.generation,
        "policy_digest":request.policy,"after":request.after,"limit":request.limit,
        "readers":request.readers.iter().collect::<Vec<_>>(),"selection_digest":digest,
    })
}

#[test]
#[ignore = "requires a verified installed capture producer; run via the stopped browser fixture"]
fn seed_stopped_capture_check() {
    let work = PathBuf::from(std::env::var_os("STOPPED_CAPTURE_CHECK_ROOT").unwrap())
        .canonicalize()
        .unwrap();
    let engine = PathBuf::from(std::env::var_os("STOPPED_CAPTURE_CHECK_ENGINE").unwrap());
    assert!(engine.is_absolute() && engine.ends_with("flow_sdk/_bin/flow-local"));
    assert!(engine.is_file());
    assert!(work.read_dir().unwrap().next().is_none());
    let source_dir = work.join("native");
    let cas_dir = source_dir.join("cas");
    for dir in [&source_dir, &cas_dir] {
        DirBuilder::new().mode(0o700).create(dir).unwrap();
    }
    let db = source_dir.join("run.sqlite");
    let mut writer = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let cas = LocalArtifacts::initialize(&cas_dir, NAMESPACE).unwrap();
    let deployment = writer.deployment().clone();
    let original_schema = blob_digest(b"source columns: order, quantity");
    let newer_schema = blob_digest(b"source columns: order, quantity, currency");
    let poll = |store: &SqliteTaskStore, revision, schema: &str, batch: bool| {
        let capture = EmptyCapture {
            source: SOURCE.into(),
            expected_revision: revision - 1,
            next_cursor: blob_digest(format!("cursor {revision}").as_bytes()),
            window: blob_digest(format!("window {revision}").as_bytes()),
            schema: schema.into(),
        };
        let config = source_dir.join("poll.json");
        private_json(
            &config,
            &json!({
                "version":1,"native_db":db,"namespace":deployment.namespace,
                "incarnation":deployment.incarnation,"source":SOURCE,
                "expected_revision":capture.expected_revision,"next_cursor":capture.next_cursor,
                "window":capture.window,"schema":capture.schema,
                "poll":if batch { json!({"kind":"batch","artifact_root":cas_dir,"utf8":LANDED}) }
                    else { json!({"kind":"empty"}) },
            }),
        );
        let output = Command::new(&engine)
            .args(["operator-inbox-delivery", "capture"])
            .arg(&config)
            .current_dir(&source_dir)
            .env_clear()
            .env("LC_ALL", "C")
            .output()
            .unwrap();
        fs::remove_file(config).unwrap();
        assert!(output.status.success(), "{output:?}");
        let response: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(response["status"], "accepted");
        assert_eq!(response["revision"], revision);
        assert_eq!(response["schema"], schema);
        let commit = response["commit"].as_str().unwrap();
        let receipt = store.lookup(commit).unwrap().unwrap();
        assert_eq!(receipt.completion.status, OutcomeStatus::Succeeded);
        let landings = store.materializations(commit).unwrap();
        assert_eq!(
            response["materializations"],
            json!(landings.iter().map(|m| &m.id).collect::<Vec<_>>())
        );
        (capture, receipt, landings)
    };

    let (first, producer, landings) = poll(&writer, 1, &original_schema, true);
    let [original] = landings.as_slice() else {
        panic!("expected a single original materialization");
    };
    let run = &producer.completion.fence.invocation.run;
    let (empty, empty_receipt, landings) = poll(&writer, CUT, &newer_schema, false);
    assert!(landings.is_empty());
    assert_eq!(
        empty_receipt.completion.outcome,
        empty.outcome_digest().unwrap()
    );
    let policy = blob_digest(b"exact order verification");
    let pending_readers = BTreeMap::from([
        (original_schema.clone(), blob_digest(b"loader reader v1")),
        (newer_schema.clone(), blob_digest(b"loader reader v2")),
    ]);
    let original_readers =
        BTreeMap::from([(original_schema.clone(), blob_digest(b"check reader v1"))]);
    let pending = CaptureSelectionRequest {
        consumer: "apply-orders",
        target: "warehouse",
        target_incarnation: "warehouse-v1",
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: SOURCE,
        cut: CUT,
        after: 0,
        limit: 4,
        readers: &pending_readers,
        exact_inputs: None,
    };
    let exact = CaptureSelectionRequest {
        consumer: "verify-original",
        readers: &original_readers,
        exact_inputs: Some(std::slice::from_ref(&original.id)),
        ..pending
    };
    let original_plan = writer.plan_capture_inputs(&exact).unwrap();
    assert_eq!(
        original_plan.batches()[0].batch.materializations.as_slice(),
        std::slice::from_ref(original)
    );
    let (evaluation, evidence) =
        evaluate_original(&mut writer, &cas, run, original, original_plan.digest());
    let (_, correction, landings) = poll(&writer, 3, &newer_schema, true);
    let [corrected] = landings.as_slice() else {
        panic!("expected a single corrected materialization");
    };
    assert_eq!(writer.checkpoint(SOURCE).unwrap().revision, 3);
    assert_eq!(original.artifact, corrected.artifact);
    assert_eq!(original.binding, corrected.binding);
    assert_eq!(original.coordinate, corrected.coordinate);
    assert_ne!(original.id, corrected.id);
    assert_ne!(
        original.check_subject().result_id,
        corrected.check_subject().result_id
    );
    drop(writer);
    drop(cas);
    fs::remove_dir_all(cas_dir).unwrap();

    // All subsequent native reads (including both installed exports) use
    // this one frozen writer-free SQLite image. CUT is a source revision,
    // not the transaction/snapshot ID; revision 3 is already retained.
    let store = SqliteTaskStore::open_read_only(&db).unwrap();
    let exact_plan = ExactCaptureRequest::from_request(&exact).unwrap();
    let pins = CatalogCaptureWindowSelection {
        deployment: &deployment,
        original: &exact_plan,
        producer_commit: &original.commit,
        empty: InitialBoundary {
            commit: &empty_receipt.completion.commit,
            revision: CUT,
        },
        empty_window: &empty.window,
    };
    let (capture_read, capture) = store
        .read_catalog_export_with_capture_window(run, &pins, &pending)
        .unwrap();
    assert_eq!(capture.original, original_plan);
    assert_eq!(capture.producer_receipt, producer);
    assert_eq!(capture.empty_receipt, empty_receipt);
    assert_eq!(capture.completed_empty, empty);
    let page = &capture.pending;
    assert_eq!(page.selection.batches().len(), 1);
    assert_eq!(
        page.selection.batches()[0].batch,
        original_plan.batches()[0].batch
    );
    assert!(page.gaps.is_empty());
    assert_eq!(
        store
            .consumed_input(page.selection.scope(), &original.id)
            .unwrap(),
        None
    );
    let earlier = store
        .plan_capture_inputs(&CaptureSelectionRequest { cut: 1, ..exact })
        .unwrap();
    assert_eq!(earlier.batches(), original_plan.batches());
    assert_ne!(earlier.digest(), original_plan.digest());
    let later = store
        .pending_capture_page(&CaptureSelectionRequest { cut: 3, ..pending })
        .unwrap();
    assert_eq!(later.selection.batches().len(), 2);
    assert_ne!(later.selection.digest(), page.selection.digest());

    let mut receipts =
        [&producer, &empty_receipt, &correction, &evaluation].map(|r| r.completion.clone());
    receipts.sort_by(|a, b| a.fence.invocation.cmp(&b.fence.invocation));
    let receipt_rows = |read: &flow_store::native_task::CatalogAcceptedRun| {
        read.tasks
            .iter()
            .map(|task| task.receipt.completion.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(capture_read.deployment, deployment);
    assert_eq!(receipt_rows(&capture_read), receipts);
    for (materialization, eval, expected_eval) in [
        (
            original,
            EVALUATION,
            Some((evaluation.clone(), vec![evidence.clone()])),
        ),
        (corrected, EVALUATION, Some((evaluation.clone(), vec![]))),
        (original, MISSING, None),
    ] {
        let (read, _, point) = store
            .read_catalog_export_with_exact_check(
                run,
                &[],
                &[],
                &[],
                &CatalogExactCheckSelection {
                    subject_commit: materialization.commit.clone(),
                    materialization_id: materialization.id.clone(),
                    evaluation_commit: eval.into(),
                },
            )
            .unwrap();
        assert_eq!(read.deployment, deployment);
        assert_eq!(receipt_rows(&read), receipts);
        assert_eq!(point, Some((materialization.clone(), expected_eval)));
    }
    drop(store);

    let original_batch = json!({
        "revision":"1","commit":original.commit,"window":first.window,
        "source_schema":first.schema,"reader":original_readers[&first.schema],
        "materializations":[original.id],
    });
    let mut pending_batch = original_batch.clone();
    pending_batch["reader"] = json!(pending_readers[&first.schema]);
    // Expected identities only, kept outside the HTTP root. They are derived
    // from native acceptances/operations, not from either static publication.
    private_json(
        &source_dir.join("expected.json"),
        &json!({
            "run":run,"deployment":deployment,
            "receipts":receipts.iter().map(|c| {
                let i = &c.fence.invocation;
                json!([i.revision, i.task, c.commit, c.outcome, c.status])
            }).collect::<Vec<_>>(),
            "capture_pins":{
                "format":"rustflow.catalog-capture-window-pins/1",
                "workspace":deployment.namespace,"incarnation":deployment.incarnation,"run":run,
                "source":SOURCE,"source_revision_cut":CUT,
                "producer_commit":original.commit,"materialization":original.id,
                "empty_commit":pins.empty.commit,"empty_window":empty.window,
                "original":selection_pins(&exact, original_plan.digest()),
                "pending":selection_pins(&pending, page.selection.digest()),
            },
            "earlier_original_digest":earlier.digest(),"later_pending_digest":later.selection.digest(),
            "capture_point":{
                "format":"rustflow.catalog-capture-window/1","source":SOURCE,"source_revision_cut":CUT.to_string(),
                "original":{"batch":original_batch,"outcome_digest":capture.producer_receipt.completion.outcome,
                    "selection_digest":original_plan.digest()},
                "completed_empty":{"status":"completed_empty","commit":pins.empty.commit,"window":empty.window,
                    "source_schema":empty.schema,"outcome_digest":empty.outcome_digest().unwrap(),"landing_materialization":null},
                "pending":{
                    "scope":{"consumer":pending.consumer,"target":pending.target,
                        "target_incarnation":pending.target_incarnation,"generation":pending.generation.to_string(),
                        "digest":page.selection.scope().digest()},
                    "selection_digest":page.selection.digest(),"policy_digest":policy,"after":"0",
                    "limit":pending.limit,"next_after":null,"batches":[pending_batch],"gaps":[],
                },
            },
            "binding":original.binding,"coordinate":original.coordinate,
            "original":{"commit":original.commit,"subject":original.check_subject()},
            "corrected":{"commit":corrected.commit,"subject":corrected.check_subject()},
            "evaluation":evaluation.completion,"contract":evidence.contract,"missing":MISSING,
        }),
    );
}
