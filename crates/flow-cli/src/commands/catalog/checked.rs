//! Native check point read. The caller supplies both exact commit keys.
use super::{Error, catalog};
use flow_model::native_task::{valid_digest, valid_key};
use flow_store::native_task::{CatalogExactCheckSelection, SqliteTaskStore};
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path};

#[cfg(all(test, target_os = "linux"))]
mod static_fixture;

const SOURCE_FAILED: Error = Error("CATALOG_SOURCE_FAILED");
const INVALID: Error = Error("INVALID_ARGUMENTS");

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let [db, subject_commit, version, evaluation_commit] = args else {
        return Err(INVALID);
    };
    let subject_commit = subject_commit
        .to_str()
        .filter(|s| valid_key(s))
        .ok_or(INVALID)?;
    let evaluation_commit = evaluation_commit
        .to_str()
        .filter(|s| valid_key(s))
        .ok_or(INVALID)?;
    let version = version
        .to_str()
        .filter(|s| s.strip_prefix("materialization:").is_some_and(valid_digest))
        .ok_or(INVALID)?;
    let store = SqliteTaskStore::open_read_only(Path::new(db)).map_err(|_| SOURCE_FAILED)?;
    let point = store
        .read_exact_version_check_point(&CatalogExactCheckSelection {
            subject_commit: subject_commit.into(),
            materialization_id: version.into(),
            evaluation_commit: evaluation_commit.into(),
        })
        .map_err(|_| SOURCE_FAILED)?
        .ok_or(Error("CATALOG_VERSION_UNAVAILABLE"))?;
    let (materialization, evaluation) = point.evidence;
    let mut detail = catalog::version_check_detail(
        &materialization,
        evaluation_commit,
        evaluation
            .as_ref()
            .map(|(receipt, checks)| (receipt, checks.as_slice())),
    )?;
    if let Some((producer, asset)) = point.stock_capture {
        detail["stock_capture"] = json!({"producer": producer, "asset": asset});
    }
    #[cfg(target_os = "linux")]
    if let Some(state) = point.capture_evaluation_state {
        use flow_store::native_task::PreviewTextCheckState::*;
        detail["capture_evaluation_state"] = json!(match state {
            Pending => "PENDING",
            InFlight => "IN_FLIGHT",
            Held => "HELD",
            Cancelled => "CANCELLED",
            Accepted { .. } => "ACCEPTED",
        });
    }
    detail["evaluation_materializations"] = json!(evaluation.as_ref().map(|_| {
        point
            .evaluation_materializations
            .iter()
            .map(|output| {
                let version = output.check_subject();
                json!({
                    "materialization_id": version.materialization_id,
                    "result_id": version.result_id,
                    "binding": output.binding,
                    "coordinate": output.coordinate,
                    "artifact": output.artifact.to_value(),
                })
            })
            .collect::<Vec<_>>()
    }));
    Ok(detail)
}

#[cfg(test)]
#[test]
fn exact_version_check_uses_only_the_selected_acceptance() {
    use flow_model::identity;
    use flow_model::{
        check::Verdict,
        native_task::{
            Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands,
        },
        result_bundle::{
            CheckSlot, CheckedOutputContract, Coverage, EmptyOutputSlot,
            MaterializedOutputContract, OutputEvidence, ProposedCheck, ProposedOutcome,
            ResultBundle,
        },
    };
    use flow_store::native_artifacts::LocalArtifacts;
    use serde_json::json;
    use std::{
        fs::{self, DirBuilder, File},
        io::Read,
        os::unix::fs::DirBuilderExt,
        path::PathBuf,
        time::{Duration, Instant},
    };

    const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
    let mut nonce = [0; 16];
    File::open("/dev/urandom")
        .unwrap()
        .read_exact(&mut nonce)
        .unwrap();
    let root = std::env::temp_dir().join(format!("flow-catalog-check-{}", identity::hex(&nonce)));
    struct Scratch(PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    DirBuilder::new().mode(0o700).create(&root).unwrap();
    let scratch = Scratch(root);
    let db = scratch.0.join("native.sqlite");
    let cas_root = scratch.0.join("cas");
    DirBuilder::new().mode(0o700).create(&cas_root).unwrap();
    let cas = LocalArtifacts::initialize(&cas_root, WS).unwrap();
    let mut writer = SqliteTaskStore::initialize(&db, WS).unwrap();
    let worker = writer.register_worker("worker").unwrap();
    let deadline = || Instant::now() + Duration::from_secs(10);
    let invocation = |run: &str, output_contract| Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: "task".into(),
        },
        definition: identity::blob_digest(b"definition"),
        inputs: identity::blob_digest(b"inputs"),
        output_contract,
        loss_policy: LossPolicy::Hold,
    };
    let slot = |key: &str| EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", identity::blob_digest(key.as_bytes())),
        binding: format!("asset_binding:{}", identity::blob_digest(key.as_bytes())),
        asset: key.into(),
    };
    let bundle = |slot: &EmptyOutputSlot, checks| {
        ResultBundle::new(
            WS,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs: vec![OutputEvidence {
                    binding: slot.binding.clone(),
                    coordinate: slot.coordinate.clone(),
                    // Use identical bytes for both versions of the same asset.
                    coverage: Coverage::Materialized(
                        cas.install(&b"data"[..], 32, deadline()).unwrap(),
                    ),
                }],
                checks,
            },
        )
        .unwrap()
    };
    let completion =
        |writer: &mut SqliteTaskStore, inv: &Invocation, commit: &str, bundle: &ResultBundle| {
            let fence = writer
                .claim(&inv.id, &worker, 60_000)
                .unwrap()
                .unwrap()
                .fence;
            Completion {
                fence,
                commit: commit.into(),
                status: OutcomeStatus::Succeeded,
                outcome: bundle.outcome_digest(),
            }
        };
    let input = slot("input");
    let contract = MaterializedOutputContract::new(vec![input.clone()]).unwrap();
    let mut produce = |commit: &str| {
        let inv = invocation(commit, contract.digest());
        writer.submit_materialized_outputs(&inv, &contract).unwrap();
        let result = bundle(&input, vec![]);
        let request = completion(&mut writer, &inv, commit, &result);
        writer
            .complete_local_materializations(&request, &result, &cas, 32, deadline())
            .unwrap();
        writer.materializations(commit).unwrap().pop().unwrap()
    };
    let old = produce("old");
    let new = produce("new");
    assert_ne!(old.id, new.id);
    assert_eq!(old.artifact, new.artifact);

    let checked_output = slot("diagnostics");
    let check = ProposedCheck {
        contract: format!("contract:{}", identity::blob_digest(b"check")),
        subject: old.check_subject(),
        verdict: Verdict::Pass,
    };
    let pin = CheckedOutputContract::new(
        MaterializedOutputContract::new(vec![checked_output.clone()]).unwrap(),
        vec![CheckSlot {
            contract: check.contract.clone(),
            subject_commit: old.commit.clone(),
            subject: check.subject.clone(),
        }],
    )
    .unwrap();
    let inv = invocation("evaluate-old", pin.digest());
    writer.submit_checked_outputs(&inv, &pin).unwrap();
    let result = bundle(&checked_output, vec![check.clone()]);
    let request = completion(&mut writer, &inv, "evaluation", &result);

    let query = |commit: &str, version: &str, evaluation: &str| {
        crate::commands::execute(&[
            "catalog".into(),
            "check-sqlite".into(),
            db.as_os_str().into(),
            commit.into(),
            version.into(),
            evaluation.into(),
        ])
        .map(|result| result.success.data)
    };
    // A claimed but unaccepted evaluation cannot leak a verdict or look like
    // an accepted evaluation that did not report one.
    let pending = query(&old.commit, &old.id, &request.commit).unwrap();
    assert!(pending["evaluation_attempt"].is_null());
    assert!(pending["checks"].is_null());
    writer
        .complete_local_materializations(&request, &result, &cas, 32, deadline())
        .unwrap();
    drop(writer);
    drop(cas);
    fs::remove_dir_all(cas_root).unwrap();

    let old_read = query(&old.commit, &old.id, &request.commit).unwrap();
    assert_eq!(old_read["subject"], json!(old.check_subject()));
    assert_eq!(old_read["evaluation_attempt"]["id"], request.fence.attempt);
    assert_eq!(
        old_read["checks"],
        json!([{"contract": check.contract, "verdict": "PASS"}])
    );
    let new_read = query(&new.commit, &new.id, &request.commit).unwrap();
    assert_eq!(new_read["subject"], json!(new.check_subject()));
    assert_eq!(
        new_read["evaluation_attempt"],
        old_read["evaluation_attempt"]
    );
    assert_eq!(new_read["checks"], json!([]));
    // Even for the right version, a different accepted commit isn't a
    // discovery request for any verdict that happens to exist elsewhere.
    assert_eq!(
        query(&old.commit, &old.id, &new.commit).unwrap()["checks"],
        json!([])
    );
    assert!(query(&old.commit, &old.id, "absent").unwrap()["checks"].is_null());
    assert!(matches!(
        query(&new.commit, &old.id, &request.commit),
        Err(Error("CATALOG_VERSION_UNAVAILABLE"))
    ));
}
