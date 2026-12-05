//! Seed disposable native evidence; the browser harness invokes the real exporter.
use flow_model::{
    check::Verdict,
    identity::blob_digest,
    native_task::{Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands},
    result_bundle::{
        CheckSlot, CheckedOutputContract, Coverage, EmptyOutputSlot, MaterializedOutputContract,
        NativeMaterialization, OutputEvidence, ProposedCheck, ProposedOutcome, ResultBundle,
    },
};
use flow_store::{native_artifacts::LocalArtifacts, native_task::SqliteTaskStore};
use serde_json::json;
use std::{fs, os::unix::fs::DirBuilderExt, path::Path, time::Duration, time::Instant};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const RUN: &str = "static-check-run";
const ASSET: &str = "orders";
const OLD: &str = "orders-v1";
const NEW: &str = "orders-v2";
const PASS: &str = "evaluate-v1";
const FAIL: &str = "evaluate-v2";
const OTHER_RUN: &str = "other-run";
const OTHER_SUBJECT: &str = "other-subject";
const OTHER_EVAL: &str = "other-evaluator";

fn slot(asset: &str) -> EmptyOutputSlot {
    // An explicit fixture declaration. The catalog shows the opaque IDs.
    EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(asset.as_bytes())),
        binding: format!("asset_binding:{}", blob_digest(asset.as_bytes())),
        asset: asset.into(),
    }
}

fn seed(db: &Path, cas_dir: &Path, subject: &EmptyOutputSlot) -> [NativeMaterialization; 3] {
    let cas = LocalArtifacts::initialize(cas_dir, WS).unwrap();
    let mut writer = SqliteTaskStore::initialize(db, WS).unwrap();
    let worker = writer.register_worker("worker").unwrap();
    let deadline = || Instant::now() + Duration::from_secs(10);
    let artifact = cas
        .install(&b"private identical output bytes"[..], 64, deadline())
        .unwrap();
    let report = slot("quality-report");
    let contract = format!("contract:{}", blob_digest(b"required-check"));
    let mut accept =
        |run: &str, key: &str, slot: &EmptyOutputSlot, check: Option<(CheckSlot, Verdict)>| {
            let output = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
            let checked = check.as_ref().map(|(check, _)| {
                CheckedOutputContract::new(output.clone(), vec![check.clone()]).unwrap()
            });
            let inv = Invocation {
                id: InvocationId {
                    run: run.into(),
                    revision: "rev".into(),
                    task: key.into(),
                },
                definition: blob_digest(b"definition"),
                inputs: blob_digest(b"inputs"),
                output_contract: checked
                    .as_ref()
                    .map_or_else(|| output.digest(), CheckedOutputContract::digest),
                loss_policy: LossPolicy::Hold,
            };
            if let Some(checked) = checked {
                writer.submit_checked_outputs(&inv, &checked).unwrap();
            } else {
                writer.submit_materialized_outputs(&inv, &output).unwrap();
            }
            let claim = writer.claim(&inv.id, &worker, 60_000).unwrap().unwrap();
            let bundle = ResultBundle::new(
                WS,
                ProposedOutcome::Succeeded {
                    returned: None,
                    outputs: vec![OutputEvidence {
                        coordinate: slot.coordinate.clone(),
                        binding: slot.binding.clone(),
                        coverage: Coverage::Materialized(artifact.clone()),
                    }],
                    checks: check
                        .map(|(check, verdict)| ProposedCheck {
                            contract: check.contract,
                            subject: check.subject,
                            verdict,
                        })
                        .into_iter()
                        .collect(),
                },
            )
            .unwrap();
            writer
                .complete_local_materializations(
                    &Completion {
                        fence: claim.fence,
                        commit: key.into(),
                        status: OutcomeStatus::Succeeded,
                        outcome: bundle.outcome_digest(),
                    },
                    &bundle,
                    &cas,
                    64,
                    deadline(),
                )
                .unwrap();
            let mut outputs = writer.materializations(key).unwrap();
            assert_eq!(outputs.len(), 1);
            outputs.pop().unwrap()
        };
    let pin = |m: &NativeMaterialization| CheckSlot {
        contract: contract.clone(),
        subject_commit: m.commit.clone(),
        subject: m.check_subject(),
    };
    let old = accept(RUN, OLD, subject, None);
    accept(RUN, PASS, &report, Some((pin(&old), Verdict::Pass)));
    let new = accept(RUN, NEW, subject, None);
    accept(RUN, FAIL, &report, Some((pin(&new), Verdict::Fail)));
    let other = accept(OTHER_RUN, OTHER_SUBJECT, subject, None);
    accept(
        OTHER_RUN,
        OTHER_EVAL,
        &report,
        Some((pin(&old), Verdict::Pass)),
    );
    assert_eq!(old.artifact, new.artifact);
    assert_ne!(old.check_subject(), new.check_subject());
    // Dropping the only writer closes the disposable fixture's final cut.
    [old, new, other]
}

#[test]
#[ignore = "disposable SQLite seed for the exact-check static browser integration"]
fn exact_check_static_browser_fixture() {
    let temp = std::env::var_os("CATALOG_TEST_EXACT_CHECK_ROOT").unwrap();
    let temp = Path::new(&temp);
    // Only provision new directories. Never reopen a caller-owned/native DB.
    let source = temp.join("source");
    fs::DirBuilder::new().mode(0o700).create(&source).unwrap();
    let db = source.join("native.sqlite");
    let cas = source.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
    let declared = slot(ASSET);
    let [old, new, other] = seed(&db, &cas, &declared);
    fs::remove_dir_all(&cas).unwrap();
    let store = SqliteTaskStore::open_read_only(&db).unwrap();
    let receipts: Vec<_> = [PASS, FAIL, OLD, NEW]
        .map(|key| store.lookup(key).unwrap().unwrap().completion)
        .into_iter()
        .collect();
    println!(
        "CATALOG_EXACT_CHECK_PINS {}",
        json!({"old":old.check_subject(),"new":new.check_subject(),"other":other.id,
            "binding":declared.binding,"coordinate":declared.coordinate,
            "contract":format!("contract:{}",blob_digest(b"required-check")),
            "deployment":store.deployment(),"receipts":receipts})
    );
}
