//! Private test consumer of the checked native display. No format-77 CLI.
use super::*;
use crate::private_operator_config::read_private_config;
use flow_model::{
    native_selection::ExactCaptureRequest,
    native_task::{Deployment, InvocationId, valid_key},
    result_bundle::CheckSlot,
};
use flow_store::native_task::{CatalogConsumptionSelection, settled_sensor_fixture as native};
use serde::Deserialize;

const INVALID: Error = Error("INVALID_RECONCILED_SENSOR_FIXTURE_PINS");
const UNAVAILABLE: Error = Error("RECONCILED_SENSOR_FIXTURE_UNAVAILABLE");
const DETAIL_FORMAT: &str = "rustflow.catalog-reconciled-sensor/1";
const CUT_DOMAIN: &str = "rustflow.sqlite-reconciled-sensor-catalog/1";
const MAX_PINS: u64 = 2 * ExactCaptureRequest::MAX_BYTES as u64 + 4096;

// These are only owner-selected operands. In particular, never accept a
// serialized Display or completion/confirmation assertions from a caller.
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Pins {
    workspace: String,
    incarnation: String,
    consumer_run: String,
    consumer_revision: String,
    consumer_task: String,
    operation: String,
    original_recipe: String,
    producer_commit: String,
    required_check: CheckSlot,
    evaluation_commit: String,
    confirmation_commit: String,
    correction_recipe: String,
    correction_commit: String,
    independent_consumer: String,
}

impl Pins {
    fn from_owner(path: &Path) -> Result<Self, Error> {
        let uid = rustix::process::geteuid().as_raw();
        read_private_config(path, uid, MAX_PINS).map_err(|_| INVALID)
    }

    fn read(&self, db: &Path) -> Result<native::Display, Error> {
        let original = CatalogConsumptionSelection {
            deployment: Deployment {
                namespace: self.workspace.clone(),
                incarnation: self.incarnation.clone(),
            },
            consumer_invocation: InvocationId {
                run: self.consumer_run.clone(),
                revision: self.consumer_revision.clone(),
                task: self.consumer_task.clone(),
            },
            capture: ExactCaptureRequest::parse_retained(&self.original_recipe)
                .map_err(|_| INVALID)?,
            operation: self.operation.clone(),
            producer_commit: self.producer_commit.clone(),
        };
        let correction =
            ExactCaptureRequest::parse_retained(&self.correction_recipe).map_err(|_| INVALID)?;
        native::read(
            db,
            &native::Selection {
                original: &original,
                required_check: &self.required_check,
                evaluation_commit: &self.evaluation_commit,
                confirmation_commit: &self.confirmation_commit,
                correction: &correction,
                correction_commit: &self.correction_commit,
                independent_consumer: &self.independent_consumer,
            },
        )
        .map_err(|_| UNAVAILABLE)
    }
}

fn capture(c: &native::Capture) -> Value {
    json!({
        "producer": c.producer, "commit": c.commit, "outcome_digest": c.outcome_digest,
        "source": c.source, "cut": c.cut.to_string(), "revision": c.revision.to_string(),
        "window": c.window, "source_schema": c.source_schema, "reader": c.reader,
        "selection_digest": c.selection_digest, "materialization": c.materialization,
        "result": c.result,
    })
}

fn project_checked(generation: &str, display: &native::Display) -> Result<Projection, Error> {
    let e = display.evidence();
    let (audit, pass, pending) = (&e.reconciliation, &e.attached_pass, &e.independent_pending);
    let run = &audit.invocation.run;
    let captured_at = e.captured_ms / 1000;
    // This projection is specifically the cross-run settled no-op shape; no
    // unrelated format-77 evidence or broader run coverage is inferred.
    if !(e.captured_ms > 0
        && captured_at <= 253_402_300_799
        && valid_key(&e.deployment.namespace)
        && valid_key(&e.deployment.incarnation)
        && audit.invocation.is_valid()
        && pass.evaluator.is_valid()
        && pass.evaluator.run != *run
        && pass.evaluator.run != e.original.producer.run
        && audit.changed_rows == 0)
    {
        return Err(Error("INVALID_CATALOG_PAGE"));
    }
    let run_detail = json!({
        "id": run, "label": run, "source_url": null, "attempts": null, "lineage": null,
        "status": "One selected reconciled load; overall run state not evaluated",
        "reconciled_sensor": {
            "format": DETAIL_FORMAT,
            "deployment": e.deployment,
            "captured_ms": e.captured_ms.to_string(),
            "original": capture(&e.original),
            "attached_pass": {
                "evaluator": pass.evaluator, "evaluation_commit": pass.evaluation_commit,
                "contract": pass.contract, "verdict": "pass",
            },
            "reconciliation": {
                "invocation": audit.invocation, "commit": audit.commit, "consumer": audit.consumer,
                "scope_digest": audit.scope_digest, "outcome_digest": audit.outcome_digest,
                "receipt_digest": audit.receipt_digest, "original_attempt": audit.original_attempt,
                "hold_generation": audit.hold_generation.to_string(),
                "resolution_generation": audit.resolution_generation.to_string(),
                "status": "reconciled_noop", "changed_rows": audit.changed_rows,
                "target_materialization": audit.target_materialization,
            },
            "independent_pending": {
                "consumer": pending.consumer, "scope_digest": pending.scope_digest,
                "policy_digest": pending.policy_digest, "selection_digest": pending.selection_digest,
                "materialization": pending.materialization, "after": pending.after.to_string(),
                "limit": pending.limit, "next_after": pending.next_after.map(|n| n.to_string()),
            },
            "correction": {
                "capture": capture(&e.correction.capture),
                "check": e.correction.check, "consumption": e.correction.consumption,
            },
            "completed_empty": e.completed_empty,
        }
    });
    // Value object keys are sorted, and the frontend validates this exact
    // bounded shape and recomputes the selected cut against its pinned root.
    let selected = serde_json::to_vec(&json!([CUT_DOMAIN, run_detail]))
        .map_err(|_| Error("INVALID_CATALOG_PAGE"))?;
    let digest = identity::blob_digest(&selected);
    let mut pages = Vec::new();
    let run_ranges = seal_run(&mut pages, generation, run, run_detail)?;
    Ok(Projection {
        pages,
        manifests: Vec::new(),
        root: json!({
            "format": FORMAT, "mode": "export", "generation": generation,
            "native": {
                "workspace": e.deployment.namespace, "incarnation": e.deployment.incarnation,
                "read_cut": &digest["sha256:".len()..], "cut_kind": "selected-native-sha256",
            },
            "freshness": {"captured_at": captured_at, "stale_after_seconds": null},
            "coverage": {
                "native": "partial", "archive": "unknown", "observed": "unknown",
                "archive_watermark": null, "observed_watermark": null,
                "note": "One exact SQLite capture, check and scoped reconciliation. No archive or observation join, general run state, or independent destination finality.",
            },
            "archives": [], "observation": null,
            "indexes": {"asset": [], "run": run_ranges, "observed": []},
        }),
    })
}

fn export(db: &Path, destination: &Path, pins: &Pins) -> Result<Success, Error> {
    let display = pins.read(db)?;
    let generation = new_generation()?;
    let projection = project_checked(&generation, &display)?;
    publish_projection(destination, &generation, projection, None)
}

fn fixture_path(key: &str) -> PathBuf {
    let path = PathBuf::from(std::env::var_os(key).expect("explicit private fixture input"));
    assert!(path.is_absolute());
    assert_eq!(path.canonicalize().unwrap(), path);
    path
}

#[test]
fn private_pins_refuse_missing_or_untrusted_input_before_publication() {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt, symlink};

    let scratch = std::env::temp_dir()
        .canonicalize()
        .unwrap()
        .join(new_generation().unwrap());
    fs::DirBuilder::new().mode(0o700).create(&scratch).unwrap();
    let destination = scratch.join("output");
    fs::create_dir(&destination).unwrap();
    let prior = destination.join("catalog-v1.json");
    fs::write(&prior, b"prior output").unwrap();
    let db = scratch.join("no-source.sqlite");
    let pins = scratch.join("pins.json");
    let assert_refused = |path: &Path| {
        assert!(matches!(
            Pins::from_owner(path).and_then(|p| export(&db, &destination, &p)),
            Err(INVALID),
        ));
        assert_eq!(fs::read(&prior).unwrap(), b"prior output");
        assert_eq!(fs::read_dir(&destination).unwrap().count(), 1);
        assert!(!db.exists());
    };
    assert_refused(&pins);
    // These operands intentionally have no valid recipe. Exercise the private
    // file parser separately so a schema error cannot hide behind recipe rejection.
    let input = json!({
        "workspace": "workspace", "incarnation": "incarnation", "consumer_run": "run",
        "consumer_revision": "rev", "consumer_task": "load", "operation": "apply",
        "original_recipe": "not-a-canonical-recipe", "producer_commit": "capture",
        "required_check": {
            "contract": "contract", "subject_commit": "capture",
            "subject": {"materialization_id": "materialization", "result_id": "result"},
        },
        "evaluation_commit": "evaluation", "confirmation_commit": "settled",
        "correction_recipe": "not-a-canonical-recipe", "correction_commit": "correction",
        "independent_consumer": "other",
    });
    let bytes = serde_json::to_vec(&input).unwrap();
    create_file(&pins, &bytes).unwrap();
    fs::set_permissions(&pins, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(Pins::from_owner(&pins).is_ok());
    assert_refused(&pins);
    let alias = scratch.join("linked.json");
    symlink(&pins, &alias).unwrap();
    assert!(matches!(Pins::from_owner(&alias), Err(INVALID)));
    assert_refused(&alias);
    fs::set_permissions(&pins, fs::Permissions::from_mode(0o640)).unwrap();
    assert!(matches!(Pins::from_owner(&pins), Err(INVALID)));
    assert_refused(&pins);
    fs::set_permissions(&pins, fs::Permissions::from_mode(0o600)).unwrap();
    for field in ["display", "receipt", "credential", "completed_empty"] {
        let mut mixed = input.clone();
        mixed[field] = Value::Null;
        fs::write(&pins, serde_json::to_vec(&mixed).unwrap()).unwrap();
        assert!(matches!(Pins::from_owner(&pins), Err(INVALID)));
        assert_refused(&pins);
    }
    let duplicate = [
        "{\"evaluation_commit\":\"crossed\",",
        &std::str::from_utf8(&bytes).unwrap()[1..],
    ]
    .concat();
    fs::write(&pins, duplicate).unwrap();
    assert!(matches!(Pins::from_owner(&pins), Err(INVALID)));
    assert_refused(&pins);
    let mut missing = input;
    missing.as_object_mut().unwrap().remove("evaluation_commit");
    fs::write(&pins, serde_json::to_vec(&missing).unwrap()).unwrap();
    assert!(matches!(Pins::from_owner(&pins), Err(INVALID)));
    assert_refused(&pins);
    fs::remove_dir_all(scratch).unwrap();
}

#[test]
#[ignore = "requires owner-provisioned stopped same-store reconciled sensor fixture"]
fn reconciled_sensor_static_browser_fixture() {
    use std::os::unix::fs::MetadataExt;

    let db = fixture_path("CATALOG_TEST_RECONCILED_DB");
    let file = fixture_path("CATALOG_TEST_RECONCILED_PINS");
    let destination = fixture_path("CATALOG_TEST_RECONCILED_OUTPUT");
    let source = db.parent().unwrap();
    assert!(!destination.starts_with(source) && !source.starts_with(&destination));
    assert_eq!(file.parent(), Some(source));
    let input = fs::symlink_metadata(&file).unwrap();
    assert!(input.is_file());
    assert_eq!(input.mode() & 0o7777, 0o600);
    assert_eq!(input.nlink(), 1);
    assert!(fs::read_dir(&destination).unwrap().next().is_none());

    let pins = Pins::from_owner(&file).unwrap();
    let before = fs::read(&db).unwrap();
    let accepted = export(&db, &destination, &pins).unwrap();
    let tree = |dir: &Path| {
        fn walk(dir: &Path, result: &mut Vec<(PathBuf, Option<Vec<u8>>)>) {
            let mut paths: Vec<_> = fs::read_dir(dir)
                .unwrap()
                .map(|e| e.unwrap().path())
                .collect();
            paths.sort();
            for path in paths {
                if path.is_dir() {
                    walk(&path, result);
                    result.push((path, None));
                } else {
                    result.push((path.clone(), Some(fs::read(path).unwrap())));
                }
            }
        }
        let mut result = Vec::new();
        walk(dir, &mut result);
        result
    };
    let frozen = tree(&destination);
    // An arbitrary new consumer may validly see backlog. Cross the pending
    // selector onto the actually consumed scope instead.
    let consumed = ExactCaptureRequest::parse_retained(&pins.original_recipe)
        .unwrap()
        .as_request()
        .consumer
        .to_owned();
    for invalid in [
        Pins {
            incarnation: "wrong-deployment".into(),
            ..pins.clone()
        },
        Pins {
            evaluation_commit: "missing-evaluator".into(),
            ..pins.clone()
        },
        Pins {
            confirmation_commit: "missing-confirmation".into(),
            ..pins.clone()
        },
        Pins {
            consumer_task: "wrong-consumer".into(),
            ..pins.clone()
        },
        Pins {
            correction_recipe: pins.original_recipe.clone(),
            ..pins.clone()
        },
        Pins {
            producer_commit: pins.correction_commit.clone(),
            ..pins.clone()
        },
        Pins {
            original_recipe: pins.correction_recipe.clone(),
            ..pins.clone()
        },
        Pins {
            independent_consumer: consumed,
            ..pins.clone()
        },
    ] {
        assert!(matches!(
            export(&db, &destination, &invalid),
            Err(UNAVAILABLE)
        ));
        assert_eq!(tree(&destination), frozen);
    }
    assert!(matches!(
        export(&db.with_file_name("absent.sqlite"), &destination, &pins),
        Err(UNAVAILABLE),
    ));
    assert_eq!(tree(&destination), frozen);
    assert_eq!(fs::read(&db).unwrap(), before);
    let mut wal = db.as_os_str().to_owned();
    wal.push("-wal");
    match fs::metadata(wal) {
        Ok(meta) => assert_eq!(meta.len(), 0),
        Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::NotFound),
    }
    println!("RECONCILED_SENSOR_STATIC_GENERATION {}", accepted.data);
}
