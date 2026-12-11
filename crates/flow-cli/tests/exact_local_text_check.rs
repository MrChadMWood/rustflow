#![cfg(target_os = "linux")]

use flow_model::{
    check::{CONTRACT_KIND, CheckContract, Predicate},
    identity::blob_digest,
    native_task::{
        Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, Rejection, TaskCommands,
    },
    protected_admission::StableKey,
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, NativeMaterialization,
        OutputEvidence, ProposedOutcome, ResultBundle,
    },
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        CommandError, LocalTextCheck, SqliteTaskStore, local_preview::NAMESPACE,
        preview_materialization::PreviewMaterialization,
    },
};
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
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
    Instant::now() + Duration::from_secs(5)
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
    let output = Command::new(env!("CARGO_BIN_EXE_flow"))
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
    fs::rename(hidden, blob).unwrap();

    let pass = store
        .evaluate_local_text_check(&deployment, &check, &cas, deadline())
        .unwrap()
        .unwrap();
    let report = store
        .materializations("evaluate-original")
        .unwrap()
        .pop()
        .unwrap();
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
    let (ok, detail) = inspect(&db, &correction.commit, &correction.id, "evaluate-original");
    assert!(ok, "{detail}");
    assert_eq!(detail["data"]["checks"], json!([]));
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
fn local_text_check_refuses_to_append_to_the_stock_materialization_graph() {
    const ASSET: &str = "warehouse:preview/orders";
    let root = Scratch::new();
    let db = root.0.join("tasks");
    let cas = LocalArtifacts::initialize(&root.0, NAMESPACE).unwrap();
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let deployment = store.deployment().clone();
    let plan = PreviewMaterialization::new("producer", &blob_digest(b"preview"), ASSET).unwrap();
    store.submit_preview_materialization(&plan).unwrap();
    let bundle = plan
        .bundle(cas.install(&b"approved"[..], 64, deadline()).unwrap())
        .unwrap();
    let accepted = materialize(
        &mut store,
        &cas,
        &plan.invocation,
        "preview-commit",
        &bundle,
    );
    assert!(matches!(
        store.evaluate_local_text_check(
            &deployment,
            &request(&accepted, "evaluate-preview"),
            &cas,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        store.inspect_preview_materialization(ASSET).unwrap().status,
        "succeeded"
    );
    assert_eq!(store.pending_outcomes(32).unwrap(), ["preview-commit"]);
    assert!(store.lookup("evaluate-preview").unwrap().is_none());
}
