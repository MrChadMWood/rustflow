//! Private frozen-store producer for the stopped-browser exact-point check.
//! No input database, user-supplied JSON, public selector, or live join.
use super::{Point, read_point};
use crate::commands::catalog::{
    CatalogAcceptedRun, Error, NativeBackend, PageKind, Projection, execute, prepare_root,
    project_with_invocations, ranges, seal, switch_root, sync_dir,
};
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
const ABSENT: &str = "missing-evaluation";
const BINDING: Error = Error("CATALOG_EXACT_ASSET_BINDING");

fn slot(asset: &str) -> EmptyOutputSlot {
    // An explicit fixture declaration. The opaque native coordinate does not
    // itself tell the catalog a partition or an asset ID.
    EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(asset.as_bytes())),
        binding: format!("asset_binding:{}", blob_digest(asset.as_bytes())),
        asset: asset.into(),
    }
}

fn seed(db: &Path, cas_dir: &Path, subject: &EmptyOutputSlot) -> [NativeMaterialization; 2] {
    let cas = LocalArtifacts::initialize(cas_dir, WS).unwrap();
    let mut writer = SqliteTaskStore::initialize(db, WS).unwrap();
    let worker = writer.register_worker("worker").unwrap();
    let deadline = || Instant::now() + Duration::from_secs(10);
    let artifact = cas
        .install(&b"private identical output bytes"[..], 64, deadline())
        .unwrap();
    let report = slot("quality-report");
    let contract = format!("contract:{}", blob_digest(b"required-check"));
    let mut accept = |key: &str, slot: &EmptyOutputSlot, check: Option<(CheckSlot, Verdict)>| {
        let output = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
        let checked = check.as_ref().map(|(check, _)| {
            CheckedOutputContract::new(output.clone(), vec![check.clone()]).unwrap()
        });
        let inv = Invocation {
            id: InvocationId {
                run: RUN.into(),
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
    let old = accept(OLD, subject, None);
    accept(PASS, &report, Some((pin(&old), Verdict::Pass)));
    let new = accept(NEW, subject, None);
    accept(FAIL, &report, Some((pin(&new), Verdict::Fail)));
    assert_eq!(old.artifact, new.artifact);
    assert_ne!(old.check_subject(), new.check_subject());
    // Dropping the only writer closes the disposable fixture's final cut.
    [old, new]
}

fn project_point(
    generation: &str,
    read: &CatalogAcceptedRun,
    declared: &EmptyOutputSlot,
    point: &Point<'_>,
) -> Result<Projection, Error> {
    let m = &point.materialization;
    let receipt = |commit| {
        read.tasks
            .iter()
            .map(|task| &task.receipt)
            .find(|r| r.completion.commit == commit)
    };
    if m.coordinate != declared.coordinate
        || m.binding != declared.binding
        || !receipt(m.commit.as_str())
            .is_some_and(|r| r.completion.status == OutcomeStatus::Succeeded)
        || receipt(point.evaluation_commit) != point.evaluation.as_ref().map(|(r, _)| r)
    {
        return Err(BINDING);
    }

    // Filter on the complete native subject, never on coordinates, byte
    // identity, acceptance status, name, or most recent evaluation.
    let subject = m.check_subject();
    let reports = point
        .evaluation
        .iter()
        .flat_map(|(_, checks)| checks)
        .filter(|check| check.subject == subject)
        .map(|check| {
            let verdict = match check.verdict {
                Verdict::Pass => "PASS",
                Verdict::Fail => "FAIL",
                Verdict::Error => "ERROR",
                Verdict::NotRun => "NOT_RUN",
            };
            format!(
                "{}: {verdict} (evaluation {})",
                check.contract, point.evaluation_commit
            )
        })
        .collect::<Vec<_>>();
    if reports.len() > 32 {
        return Err(Error("INVALID_CATALOG_PAGE"));
    }
    let detail = json!({
        "id":declared.asset,"label":declared.asset,"status":"Accepted native materialization (metadata only)",
        "source_url":null,"partitions":[{"key":"unpartitioned","version":m.id,"schema":null,
            "checks":(!reports.is_empty()).then_some(reports)}],"lineage":null
    });
    let mut view = project_with_invocations(
        NativeBackend::Sqlite,
        generation,
        RUN,
        read,
        vec![],
        None,
        None,
    )?;
    let selected = serde_json::to_vec(&json!([
        "rustflow.private-frozen-sqlite-exact-check/1",
        view.root["native"]["read_cut"],
        declared.coordinate,
        declared.binding,
        point.detail()?,
        detail
    ]))
    .unwrap();
    view.root["native"]["read_cut"] = json!(&blob_digest(&selected)["sha256:".len()..]);
    view.root["coverage"]["note"] = json!(
        "Private frozen SQLite fixture. Only explicitly selected native accepted check evidence for the exact materialization; absence is unknown. No schema, lineage, archive or observation join."
    );
    let reference = seal(&mut view.pages, generation, PageKind::AssetDetail, detail)?;
    view.root["indexes"]["asset"] = json!(ranges(
        &mut view.pages,
        generation,
        PageKind::AssetIndex,
        vec![json!({"id":declared.asset, "label":declared.asset, "detail":reference})],
    )?);
    Ok(view)
}

#[test]
#[ignore = "disposable frozen SQLite source for the exact-check static browser integration"]
fn exact_check_static_browser_fixture() {
    let temp = std::env::var_os("CATALOG_TEST_EXACT_CHECK_ROOT").unwrap();
    let temp = Path::new(&temp);
    // Only provision new directories. Never reopen a caller-owned/native DB.
    let source = temp.join("source");
    let http = temp.join("http");
    fs::DirBuilder::new().mode(0o700).create(&source).unwrap();
    fs::create_dir(&http).unwrap();
    let db = source.join("native.sqlite");
    let cas = source.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
    let declared = slot(ASSET);
    let [old, new] = seed(&db, &cas, &declared);
    fs::remove_dir_all(&cas).unwrap();
    // No WAL remains and no writer will touch these privately owned bytes.
    // This is one frozen cut even though the native APIs use separate reads.
    assert!(!source.join("native.sqlite-wal").exists());
    let before = fs::read(&db).unwrap();
    let store = SqliteTaskStore::open_read_only(&db).unwrap();
    let (read, _) = store.read_catalog_export(RUN, &[], &[], &[]).unwrap();
    assert_eq!(read.tasks.len(), 4);
    assert_eq!(read.deployment, *store.deployment());

    let positive = read_point(&store, OLD, &old.id, PASS).unwrap();
    let wrong_version = read_point(&store, OLD, &old.id, FAIL).unwrap();
    let missing = read_point(&store, OLD, &old.id, ABSENT).unwrap();
    let newer = read_point(&store, NEW, &new.id, FAIL).unwrap();
    assert_eq!(positive.detail().unwrap()["checks"][0]["verdict"], "PASS");
    assert_eq!(wrong_version.detail().unwrap()["checks"], json!([]));
    assert!(missing.detail().unwrap()["checks"].is_null());
    assert_eq!(newer.detail().unwrap()["checks"][0]["verdict"], "FAIL");
    assert!(matches!(
        read_point(&store, NEW, &old.id, PASS),
        Err(Error("CATALOG_VERSION_UNAVAILABLE"))
    ));
    assert!(matches!(
        project_point("wrong-slot", &read, &slot("other-orders"), &positive),
        Err(BINDING)
    ));
    let refused_dir = temp.join("refused");
    fs::create_dir(&refused_dir).unwrap();
    assert!(matches!(
        execute(&[
            "export-sqlite".into(),
            db.as_os_str().into(),
            refused_dir.as_os_str().into(),
            RUN.into(),
            ASSET.into(),
        ]),
        Err(Error("CATALOG_SELECTION_UNAVAILABLE"))
    ));
    assert!(fs::read_dir(&refused_dir).unwrap().next().is_none());

    // Capture every selection first; then remove the entire DB directory. Even
    // publication must use only the selected in-memory evidence and static UI.
    let views = [
        ("exact-old", &positive),
        ("wrong-version", &wrong_version),
        ("missing", &missing),
        ("exact-new", &newer),
    ]
    .map(|(generation, point)| {
        let view = project_point(generation, &read, &declared, point).unwrap();
        (generation, view)
    });
    drop(store);
    assert_eq!(fs::read(&db).unwrap(), before);
    fs::remove_dir_all(&source).unwrap();

    for (generation, view) in views {
        let destination = http.join(generation).join("catalog");
        fs::create_dir_all(&destination).unwrap();
        let prepared = prepare_root(
            &destination,
            generation,
            &view.pages,
            &view.manifests,
            &view.root,
        )
        .unwrap();
        switch_root(&prepared, None, sync_dir).unwrap();
    }
    println!(
        "CATALOG_EXACT_CHECK_PINS {}",
        json!({"old":old.id,"new":new.id,"contract":blob_digest(b"required-check")})
    );
}
