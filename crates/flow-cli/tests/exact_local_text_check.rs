#![cfg(target_os = "linux")]

#[path = "fixtures/executable.rs"]
mod executable;

use flow_model::{
    check::{CONTRACT_KIND, CheckContract, Predicate, Verdict},
    identity::blob_digest,
    native_task::{
        Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, Receipt, Rejection,
        TaskCommands,
    },
    protected_admission::StableKey,
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, NativeMaterialization,
        OutputEvidence, ProposedOutcome, ResultBundle,
    },
};
use flow_store::native_artifacts::unbounded_deadline;
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        CommandError, LocalTextCheck, PreviewTextCheckState, SqliteTaskStore,
        local_preview::NAMESPACE, preview_materialization::PreviewMaterialization,
    },
};
use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    io::Write,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Command,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root =
            std::env::temp_dir().join(format!("exact-local-check-{}-{nonce}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        Self(root)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn deadline() -> Instant {
    unbounded_deadline()
}

fn slot(name: &str) -> EmptyOutputSlot {
    EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(name.as_bytes())),
        binding: format!("asset_binding:{}", blob_digest(name.as_bytes())),
        asset: name.into(),
    }
}

fn materialize(
    store: &mut SqliteTaskStore,
    cas: &LocalArtifacts,
    invocation: &Invocation,
    commit: &str,
    bundle: &ResultBundle,
) -> NativeMaterialization {
    let worker = store.register_worker("producer").unwrap();
    let fence = store
        .claim(&invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    store
        .complete_local_materializations(
            &Completion {
                fence,
                commit: commit.into(),
                outcome: bundle.outcome_digest(),
                status: OutcomeStatus::Succeeded,
            },
            bundle,
            cas,
            64,
            deadline(),
        )
        .unwrap();
    store.materializations(commit).unwrap().pop().unwrap()
}

fn produce(
    store: &mut SqliteTaskStore,
    cas: &LocalArtifacts,
    commit: &str,
    bytes: &[u8],
) -> NativeMaterialization {
    let output = slot("orders");
    let contract = MaterializedOutputContract::new(vec![output.clone()]).unwrap();
    let invocation = Invocation {
        id: InvocationId {
            run: "orders".into(),
            revision: "v1".into(),
            task: commit.into(),
        },
        definition: blob_digest(b"orders"),
        inputs: blob_digest(bytes),
        output_contract: contract.digest(),
        loss_policy: LossPolicy::Hold,
    };
    store
        .submit_materialized_outputs(&invocation, &contract)
        .unwrap();
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs: vec![OutputEvidence {
                coordinate: output.coordinate,
                binding: output.binding,
                coverage: Coverage::Materialized(cas.install(bytes, 64, deadline()).unwrap()),
            }],
            checks: vec![],
        },
    )
    .unwrap();
    materialize(store, cas, &invocation, commit, &bundle)
}

fn request(materialization: &NativeMaterialization, commit: &str) -> LocalTextCheck {
    LocalTextCheck {
        evaluation_commit: StableKey::new(commit).unwrap(),
        subject_commit: StableKey::new(&materialization.commit).unwrap(),
        subject: materialization.check_subject(),
        definition: CheckContract {
            kind: CONTRACT_KIND.into(),
            revision: "local-artifact-utf8-v1".into(),
            subjects: vec!["payload".into()],
            predicate: Predicate::ValueEquals {
                subject: "payload".into(),
                expected: json!({"tag":"text","value":"approved"}),
            },
        },
        report_output: slot("quality-report"),
    }
}

fn inspect(db: &Path, commit: &str, version: &str, evaluation: &str) -> (bool, Value) {
    let output = Command::new(env!("CARGO_BIN_EXE_rflow"))
        .args(["catalog", "check-sqlite"])
        .arg(db)
        .args([commit, version, evaluation, "--json"])
        .output()
        .unwrap();
    (
        output.status.success(),
        serde_json::from_slice(&output.stdout).unwrap(),
    )
}

fn stage_check_operator(
    root: &Path,
    db: &Path,
    asset: &str,
    producer: &Receipt,
    check: &LocalTextCheck,
) -> PathBuf {
    let (command, bin) = match std::env::var_os("RF_M402_INSTALLED_FLOW") {
        Some(console) => {
            let console = PathBuf::from(console);
            let python = console.with_file_name("python");
            let location = Command::new(python)
                .args([
                    "-I",
                    "-c",
                    "from pathlib import Path; import rflow; print(Path(rflow.__file__).resolve().parent / '_bin')",
                ])
                .output()
                .unwrap();
            assert!(location.status.success(), "{location:?}");
            let bin = PathBuf::from(String::from_utf8(location.stdout).unwrap().trim());
            assert!(bin.join("flow-local").is_file());
            (console, bin)
        }
        None => {
            let bin = root.join("rflow/_bin");
            fs::create_dir_all(&bin).unwrap();
            let engine = bin.join("flow-local");
            executable::copy_executable(env!("CARGO_BIN_EXE_flow-local").as_ref(), &engine);
            (engine, bin)
        }
    };
    let config = bin.join(".check");
    fs::DirBuilder::new().mode(0o700).create(&config).unwrap();
    OpenOptions::new().create_new(true).write(true).mode(0o600)
        .open(config.join("reference.json")).unwrap()
        .write_all(&serde_json::to_vec(&json!({
            "version": 1, "name": "orders-quality", "owner_uid": rustix::process::getuid().as_raw(),
            "native_db": db, "artifact_root": root, "asset": asset,
            "producer": producer, "evaluation_commit": check.evaluation_commit.as_str(),
            "subject": check.subject, "definition": check.definition, "report_output": check.report_output,
        })).unwrap()).unwrap();
    command
}

#[test]
fn owner_pinned_local_text_check_is_exact_and_public_readback_is_passive() {
    let root = Scratch::new();
    let db = root.0.join("tasks");
    let cas = LocalArtifacts::initialize(&root.0, NAMESPACE).unwrap();
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let deployment = store.deployment().clone();
    let original = produce(&mut store, &cas, "original", b"approved");
    let correction = produce(&mut store, &cas, "correction", b"approved");
    let changed = produce(&mut store, &cas, "changed", b"not approved");
    assert_eq!(original.artifact, correction.artifact);
    assert_ne!(original.check_subject(), correction.check_subject());
    let check = request(&original, "evaluate-original");

    let mut crossed = request(&correction, "evaluate-original");
    crossed.subject.result_id = check.subject.result_id.clone();
    assert!(matches!(
        store.evaluate_local_text_check(&deployment, &crossed, &cas, deadline()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut unaccepted = request(&original, "evaluate-original");
    unaccepted.subject_commit = StableKey::new("never-accepted").unwrap();
    assert!(matches!(
        store.evaluate_local_text_check(&deployment, &unaccepted, &cas, deadline()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let blob = root
        .0
        .join(NAMESPACE)
        .join(original.artifact.local_blob_name().unwrap());
    let hidden = root.0.join("missing-subject");
    fs::rename(&blob, &hidden).unwrap();
    assert!(matches!(
        store.evaluate_local_text_check(&deployment, &check, &cas, deadline()),
        Err(CommandError::Artifact(_))
    ));
    assert_eq!(
        store.pending_outcomes(32).unwrap(),
        ["changed", "correction", "original"]
    );
    let (ok, pending) = inspect(&db, &original.commit, &original.id, "evaluate-original");
    assert!(ok, "{pending}");
    assert!(pending["data"]["checks"].is_null());
    assert!(pending["data"]["evaluation_materializations"].is_null());
    fs::rename(hidden, blob).unwrap();

    let pass = store
        .evaluate_local_text_check(&deployment, &check, &cas, deadline())
        .unwrap()
        .unwrap();
    assert_eq!(
        pass.completion.fence.invocation.run,
        format!("local-text-check-v1:{}", blob_digest(b"evaluate-original"))
    );
    let report = store
        .materializations("evaluate-original")
        .unwrap()
        .pop()
        .unwrap();
    let report_ref = report.artifact.to_value();
    let report_subject = report.check_subject();
    let report: Value = serde_json::from_slice(
        &cas.read_verified(&report.artifact, 4096, deadline())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(report["check"]["subject"], json!(original.check_subject()));
    assert_eq!(report["check"]["subject_commit"], original.commit);
    assert_eq!(report["verdict"], "PASS");
    let failure = request(&changed, "evaluate-changed");
    store
        .evaluate_local_text_check(&deployment, &failure, &cas, deadline())
        .unwrap()
        .unwrap();
    let changed_subject = request(&correction, "evaluate-original");
    assert!(matches!(
        store.evaluate_local_text_check(&deployment, &changed_subject, &cas, deadline()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut changed_definition = request(&original, "evaluate-original");
    changed_definition.definition.predicate = Predicate::ValueEquals {
        subject: "payload".into(),
        expected: json!({"tag":"text","value":"other"}),
    };
    assert!(matches!(
        store.evaluate_local_text_check(&deployment, &changed_definition, &cas, deadline()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    let outbox = store.pending_outcomes(32).unwrap();
    fs::remove_dir_all(root.0.join(NAMESPACE)).unwrap();
    drop(store);
    let mut store = SqliteTaskStore::open(&db).unwrap();
    assert_eq!(
        store
            .evaluate_local_text_check(&deployment, &check, &cas, deadline())
            .unwrap(),
        Some(pass.clone())
    );
    assert_eq!(store.pending_outcomes(32).unwrap(), outbox);
    drop(store);
    let before = fs::read(&db).unwrap();
    let (ok, detail) = inspect(&db, &original.commit, &original.id, "evaluate-original");
    assert!(ok, "{detail}");
    assert_eq!(detail["outcomes"]["execution"], "NOT_APPLICABLE");
    assert_eq!(detail["data"]["subject"], json!(original.check_subject()));
    assert_eq!(
        detail["data"]["evaluation_attempt"]["id"],
        pass.completion.fence.attempt
    );
    assert_eq!(
        detail["data"]["checks"],
        json!([{"contract": report["check"]["contract"], "verdict":"PASS"}])
    );
    assert_eq!(
        detail["data"]["evaluation_materializations"],
        json!([{"materialization_id":report_subject.materialization_id,
            "result_id":report_subject.result_id, "binding":check.report_output.binding,
            "coordinate":check.report_output.coordinate, "artifact":report_ref}])
    );
    let (ok, detail) = inspect(&db, &correction.commit, &correction.id, "evaluate-original");
    assert!(ok, "{detail}");
    assert_eq!(detail["data"]["checks"], json!([]));
    assert_eq!(detail["data"]["evaluation_materializations"], json!([]));
    let (ok, detail) = inspect(&db, &correction.commit, &original.id, "evaluate-original");
    assert!(!ok);
    assert_eq!(detail["error"]["code"], "CATALOG_VERSION_UNAVAILABLE");
    let (ok, detail) = inspect(&db, &changed.commit, &changed.id, "evaluate-changed");
    assert!(ok, "{detail}");
    assert_eq!(detail["data"]["checks"][0]["verdict"], "FAIL");
    assert_eq!(
        detail["data"]["evaluation_attempt"]["accepted_status"],
        json!(OutcomeStatus::Succeeded)
    );
    assert_eq!(fs::read(db).unwrap(), before);
}

#[test]
fn stock_graph_durably_admits_the_exact_check_without_dispatch() {
    const ASSET: &str = "warehouse:preview/orders";
    let root = Scratch::new();
    let db = root.0.join("tasks");
    let cas = LocalArtifacts::initialize(&root.0, NAMESPACE).unwrap();
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let deployment = store.deployment().clone();
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let plan = PreviewMaterialization::new("producer", &blob_digest(b"preview"), ASSET).unwrap();
    store.submit_preview_materialization(&plan).unwrap();
    let bundle = plan
        .bundle(cas.install(&b"approved"[..], 64, deadline()).unwrap())
        .unwrap();
    let approval = NativeMaterialization::from_accepted_bundle("preview-commit", &bundle)
        .pop()
        .unwrap();
    let check = request(&approval, "evaluate-preview");
    assert!(matches!(
        reader.prepare_preview_local_text_check(&deployment, ASSET, &check),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let accepted = materialize(
        &mut store,
        &cas,
        &plan.invocation,
        "preview-commit",
        &bundle,
    );
    assert_eq!(accepted, approval);
    assert!(matches!(
        store.evaluate_local_text_check(&deployment, &check, &cas, deadline()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    drop(cas);
    fs::rename(root.0.join(NAMESPACE), root.0.join("offline-cas")).unwrap();

    let prepare =
        |check: &LocalTextCheck| reader.prepare_preview_local_text_check(&deployment, ASSET, check);
    let binding = prepare(&check).unwrap();
    let original_report =
        serde_json::to_value(reader.inspect_preview_materialization(ASSET).unwrap()).unwrap();
    assert!(
        reader
            .read_preview_local_text_check(ASSET)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        binding.producer,
        store.lookup(&accepted.commit).unwrap().unwrap()
    );
    assert_eq!(binding.subject, accepted);
    assert_eq!(binding.evaluation_commit, check.evaluation_commit);
    assert_ne!(binding.evaluation.id, plan.invocation.id);
    assert_eq!(
        binding.evaluation.output_contract,
        binding.contract.digest()
    );
    let [pin] = binding.contract.check_slots() else {
        panic!("expected one check slot");
    };
    assert_eq!(pin.subject_commit, accepted.commit);
    assert_eq!(pin.subject, check.subject);
    let reread = prepare(&check).unwrap();
    assert_eq!(reread.evaluation, binding.evaluation);
    assert_eq!(
        reread.contract.canonical_json(),
        binding.contract.canonical_json()
    );

    let mut correction = request(&accepted, "evaluate-preview");
    correction.subject_commit = StableKey::new("correction").unwrap();
    assert!(matches!(
        prepare(&correction),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut other_result = request(&accepted, "evaluate-preview");
    other_result.subject.result_id = format!("result:{}", blob_digest(b"other result"));
    assert!(matches!(
        prepare(&other_result),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        prepare(&request(&accepted, &accepted.commit)),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut wrong_deployment = deployment.clone();
    wrong_deployment.incarnation = "other-incarnation".into();
    assert!(
        reader
            .prepare_preview_local_text_check(&wrong_deployment, ASSET, &check)
            .is_err()
    );
    assert!(store.submit(&binding.evaluation).is_err());
    let mut standalone = binding.evaluation.clone();
    standalone.id.run = "standalone-check".into();
    assert!(matches!(
        store.submit_checked_outputs(&standalone, &binding.contract),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut wrong_receipt = binding.producer.clone();
    wrong_receipt.completion.outcome = blob_digest(b"wrong producer receipt");
    assert!(matches!(
        store.admit_preview_local_text_check(&wrong_receipt, ASSET, &check),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let admitted = store
        .admit_preview_local_text_check(&binding.producer, ASSET, &check)
        .unwrap();
    assert_eq!(admitted.evaluation, binding.evaluation);
    drop(store);
    let mut store = SqliteTaskStore::open(&db).unwrap();
    let replay = store
        .admit_preview_local_text_check(&binding.producer, ASSET, &check)
        .unwrap();
    assert_eq!(replay.evaluation, binding.evaluation);
    assert_eq!(replay.producer, binding.producer);
    assert_eq!(
        reader
            .read_preview_local_text_check(ASSET)
            .unwrap()
            .unwrap()
            .evaluation,
        replay.evaluation
    );
    let mut changed = request(&accepted, "evaluate-preview");
    changed.definition.predicate = Predicate::ValueEquals {
        subject: "payload".into(),
        expected: json!({"tag":"text","value":"different"}),
    };
    for changed in [changed, request(&accepted, "other-evaluation"), correction] {
        assert!(matches!(
            store.admit_preview_local_text_check(&binding.producer, ASSET, &changed),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    assert!(store.ready(None, 32).unwrap().ready.is_empty());
    let worker = store.register_worker("generic").unwrap();
    assert!(
        store
            .claim(&binding.evaluation.id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(store.cancel(&binding.evaluation.id).is_err());
    assert!(store.expired(32).unwrap().is_empty());
    assert!(
        store
            .lookup(check.evaluation_commit.as_str())
            .unwrap()
            .is_none()
    );

    let output = Command::new(env!("CARGO_BIN_EXE_flow-local"))
        .args(["inspect-materialization", ASSET, "--db"])
        .arg(&db)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report, original_report);
    assert_eq!(
        reader
            .preview_materialization_restore_target(ASSET)
            .unwrap(),
        (
            plan.invocation.id.task,
            accepted.commit.clone(),
            accepted.artifact
        )
    );
    assert_eq!(store.pending_outcomes(32).unwrap(), ["preview-commit"]);
    let (ok, detail) = inspect(&db, &accepted.commit, &accepted.id, "evaluate-preview");
    assert!(ok, "{detail}");
    assert!(detail["data"]["checks"].is_null());

    store.deactivate().unwrap();
    assert!(prepare(&check).is_err());
    let inactive = reader
        .read_preview_local_text_check(ASSET)
        .unwrap()
        .unwrap();
    assert_eq!(inactive.producer, binding.producer);
    assert_eq!(inactive.evaluation, binding.evaluation);
    assert_eq!(
        reader
            .inspect_preview_materialization(ASSET)
            .unwrap()
            .status,
        "succeeded"
    );
    assert!(reader.preview_materialization_restore_target(ASSET).is_ok());
}

#[test]
fn approved_check_publishes_and_recovers_both_artifacts_without_repeating() {
    const ASSET: &str = "warehouse:preview/orders";
    let root = Scratch::new();
    let db = root.0.join("tasks");
    let cas = LocalArtifacts::initialize(&root.0, NAMESPACE).unwrap();
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let plan = PreviewMaterialization::new("producer", &blob_digest(b"preview"), ASSET).unwrap();
    store.submit_preview_materialization(&plan).unwrap();
    let bundle = plan
        .bundle(cas.install(&b"approved"[..], 64, deadline()).unwrap())
        .unwrap();
    let subject = materialize(
        &mut store,
        &cas,
        &plan.invocation,
        "preview-commit",
        &bundle,
    );
    let producer = store.lookup(&subject.commit).unwrap().unwrap();
    let check = request(&subject, "evaluate-preview");
    assert!(
        store
            .evaluate_preview_local_text_check(&producer, ASSET, &check, &cas, deadline())
            .is_err()
    );
    let engine = stage_check_operator(&root.0, &db, ASSET, &producer, &check);
    let run = |name: &str| {
        Command::new(&engine)
            .args(["check", "evaluate", name])
            .output()
            .unwrap()
    };
    assert!(!run("wrong-name").status.success());
    assert!(
        !Command::new(&engine)
            .args(["check", "evaluate", "orders-quality", "PASS"])
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(
        store
            .read_preview_local_text_check(ASSET)
            .unwrap()
            .is_none()
    );

    let subject_path = root
        .0
        .join(NAMESPACE)
        .join(subject.artifact.local_blob_name().unwrap());
    let hidden_subject = root.0.join("hidden-subject");
    fs::rename(&subject_path, &hidden_subject).unwrap();
    assert!(!run("orders-quality").status.success());
    assert!(matches!(
        store.evaluate_preview_local_text_check(&producer, ASSET, &check, &cas, deadline()),
        Err(CommandError::Artifact(_))
    ));
    fs::write(&subject_path, b"rejected").unwrap();
    fs::set_permissions(&subject_path, fs::Permissions::from_mode(0o400)).unwrap();
    assert!(matches!(
        store.evaluate_preview_local_text_check(&producer, ASSET, &check, &cas, deadline()),
        Err(CommandError::Artifact(_))
    ));
    assert_eq!(
        store
            .read_preview_local_text_check(ASSET)
            .unwrap()
            .unwrap()
            .state,
        PreviewTextCheckState::Pending
    );
    assert_eq!(store.pending_outcomes(32).unwrap(), ["preview-commit"]);
    let (ok, detail) = inspect(&db, &subject.commit, &subject.id, "evaluate-preview");
    assert!(ok, "{detail}");
    assert!(detail["data"]["checks"].is_null());
    fs::rename(&hidden_subject, &subject_path).unwrap();

    let before =
        serde_json::to_value(store.inspect_preview_materialization(ASSET).unwrap()).unwrap();
    let result = run("orders-quality");
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    let report: Value = serde_json::from_slice(&result.stdout).unwrap();
    let receipt: Receipt = serde_json::from_value(report["receipt"].clone()).unwrap();
    assert_ne!(
        receipt.completion.fence.attempt,
        producer.completion.fence.attempt
    );
    assert_eq!(receipt.completion.fence.epoch, 1);
    let binding = store.read_preview_local_text_check(ASSET).unwrap().unwrap();
    let PreviewTextCheckState::Accepted {
        receipt: retained,
        report,
        verdict,
    } = binding.state
    else {
        panic!("expected accepted check");
    };
    assert_eq!(receipt, *retained);
    assert_eq!(verdict, Verdict::Pass);
    let (ok, detail) = inspect(&db, &subject.commit, &subject.id, "evaluate-preview");
    assert!(ok, "{detail}");
    assert_eq!(detail["data"]["checks"][0]["verdict"], "PASS");
    assert_eq!(
        detail["data"]["evaluation_materializations"][0]["artifact"],
        report.to_value()
    );
    let output = Command::new(env!("CARGO_BIN_EXE_flow-local"))
        .args(["inspect-materialization", ASSET, "--db"])
        .arg(&db)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout).unwrap(),
        before
    );
    assert_eq!(
        store.pending_outcomes(32).unwrap(),
        ["evaluate-preview", "preview-commit"]
    );
    assert!(store.ready(None, 32).unwrap().ready.is_empty());
    assert!(matches!(
        store
            .cancel_preview_local_text_check(&producer, ASSET, &check)
            .unwrap(),
        flow_model::native_task::Cancellation::AlreadyAccepted
    ));

    let deployment = store.deployment().clone();
    store
        .deactivate_local_preview(&deployment.incarnation)
        .unwrap();
    let target = root.0.join("inactive-copy");
    let report_path = root
        .0
        .join(NAMESPACE)
        .join(report.local_blob_name().unwrap());
    let hidden_report = root.0.join("hidden-report");
    fs::rename(&report_path, &hidden_report).unwrap();
    assert!(matches!(
        SqliteTaskStore::copy_local_preview(&db, &target, &deployment.incarnation, Some(&cas)),
        Err(CommandError::Artifact(_))
    ));
    assert!(!target.exists());
    fs::rename(&hidden_report, &report_path).unwrap();
    SqliteTaskStore::copy_local_preview(&db, &target, &deployment.incarnation, Some(&cas)).unwrap();
    let mut copy = SqliteTaskStore::open(&target).unwrap();
    copy.validate_local_preview_restore(&deployment.incarnation, Some(&cas))
        .unwrap();
    assert!(
        copy.activate_local_preview_restore(&deployment.incarnation, Some(&cas))
            .is_err()
    );
    assert_eq!(
        copy.preview_materialization_restore_target(ASSET)
            .unwrap()
            .2,
        subject.artifact
    );

    fs::remove_file(&subject_path).unwrap();
    assert!(
        copy.validate_local_preview_restore(&deployment.incarnation, Some(&cas))
            .is_err()
    );
    fs::remove_file(&report_path).unwrap();
    fs::rename(root.0.join(NAMESPACE), root.0.join("offline-check-cas")).unwrap();
    let replay = run("orders-quality");
    assert!(
        replay.status.success(),
        "{}",
        String::from_utf8_lossy(&replay.stderr)
    );
    assert_eq!(replay.stdout, result.stdout);
    let outbox = copy.pending_outcomes(32).unwrap();
    assert_eq!(
        copy.evaluate_preview_local_text_check(&producer, ASSET, &check, &cas, Instant::now())
            .unwrap(),
        Some(receipt)
    );
    assert_eq!(copy.pending_outcomes(32).unwrap(), outbox);
    let (ok, copied_detail) = inspect(&target, &subject.commit, &subject.id, "evaluate-preview");
    assert!(ok, "{copied_detail}");
    assert_eq!(copied_detail["data"], detail["data"]);
    assert!(
        copy.validate_local_preview_restore(&deployment.incarnation, Some(&cas))
            .is_err()
    );
}
