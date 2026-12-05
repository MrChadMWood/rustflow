//! Test-only inspection of one accepted batch. No destination operation is issued.
#[path = "schema_lineage/catalog.rs"]
mod catalog;

use super::{Completed, LIMIT, STREAM, durable_database_bytes, journey, observe, schema, window};
use flow_model::{
    identity::blob_digest,
    native_selection::{CaptureSelection, CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{Checkpoint, Deployment, Receipt, Rejection, TaskCommands},
    observation::{Budget, event::parse_standard},
    profile,
    result_bundle::ProposedOutcome,
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{CommandError, SqliteTaskStore},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, OpenOptions},
    num::NonZeroU64,
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::{Command, Output},
    time::{Duration, Instant},
};

const TARGET: &str = "sample-warehouse";
const INCARNATION: &str = "sample-warehouse-1";
const LANDING_DATASET: [&str; 2] = ["fixture-landing", "orders"];
const TARGET_DATASET: [&str; 2] = ["fixture-target", "orders"];
const NORMALIZATION: &str =
    "sample-orders/v1: order A-<canonical positive decimal i64> to order_id; quantity u32 to units";
const TRANSFORM: &[u8] = include_bytes!("schema_lineage/original_transform.json");
const LANDING_SHAPE: [[&str; 2]; 3] = [
    ["order", "string"],
    ["quantity", "integer"],
    ["seq", "integer"],
];

#[test]
#[ignore = "requires an explicit disposable sqlite3 fixture executable"]
fn exact_observed_schema_lineage_and_refusal() {
    let sqlite = PathBuf::from(
        std::env::var_os("RUSTFLOW_TEST_SCHEMA_SQLITE3").expect("absolute sqlite3 path required"),
    );
    assert!(sqlite.is_absolute() && sqlite.is_file());
    journey(Path::new(env!("CARGO_BIN_EXE_flow-local")), Some(&sqlite));
}

pub(super) struct Original {
    request: ExactCaptureRequest,
    native: NativePoint,
    source: PathBuf,
    source_version: String,
    sqlite: PathBuf,
    target: PathBuf,
    target_version: String,
}

#[derive(PartialEq, Eq)]
struct NativePoint {
    deployment: Deployment,
    cut: i64,
    plan: CaptureSelection,
    receipt: Receipt,
}

impl NativePoint {
    fn digest(&self) -> String {
        schema_id(
            "rustflow.fixture-catalog-capture-cut/1",
            &(
                &self.deployment,
                self.cut,
                self.plan.digest(),
                &self.receipt,
            ),
        )
    }
}

// Only the exact read path below can make this evidence. In particular the
// projector no longer accepts a caller-provided JSON observation/declaration.
struct Checked<'a> {
    native: &'a NativePoint,
    source: Completed,
    landing_schema: String,
    target: Option<(TargetObservation, DeclaredTransform)>,
    preview: Option<(i64, u32)>,
}

struct DeclaredTransform {
    digest: String,
    lineage: Value,
}

#[derive(Debug, PartialEq, Eq)]
enum Refusal {
    WrongSelection,
    WrongObservation,
    WrongTransform,
    UnavailableLanding,
    IncompatibleLanding,
    UnavailableTarget,
    WrongTargetVersion,
    IncompatibleTarget,
}

#[derive(Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Column {
    cid: i64,
    name: String,
    #[serde(rename = "type")]
    affinity: String,
    notnull: i64,
    dflt_value: Option<String>,
    pk: i64,
    hidden: i64,
}

struct TargetObservation {
    version: String,
    columns: Vec<Column>,
}

fn sqlite(executable: &Path, database: &Path, flags: &[&str], sql: &str) -> Output {
    Command::new(executable)
        .args(["-batch", "-bail", "-init", "/dev/null"])
        .args(flags)
        .arg(database)
        .arg(sql)
        .output()
        .unwrap()
}

fn schema_id<T: Serialize>(encoding: &str, description: &T) -> String {
    blob_digest(&serde_json::to_vec(&(encoding, description)).unwrap())
}

fn normalization_policy(declaration: &[u8]) -> String {
    schema_id(
        "sample-orders-normalization-policy-v1",
        &(NORMALIZATION, blob_digest(declaration)),
    )
}

fn request(
    cut: i64,
    after: i64,
    ids: &[String],
    schema_pin: &str,
    reader: &str,
) -> ExactCaptureRequest {
    ExactCaptureRequest::from_request(&CaptureSelectionRequest {
        consumer: "inspect-normalization",
        target: TARGET,
        target_incarnation: INCARNATION,
        generation: NonZeroU64::MIN,
        policy: &normalization_policy(TRANSFORM),
        source: STREAM,
        cut,
        after,
        limit: 1,
        readers: &BTreeMap::from([(schema_pin.into(), reader.into())]),
        exact_inputs: Some(ids),
    })
    .unwrap()
}

fn select(store: &SqliteTaskStore, request: &ExactCaptureRequest, commit: &str) -> NativePoint {
    let retained = store.lookup(commit).unwrap().unwrap();
    let (read, plan, receipt) = store
        .read_catalog_export_with_capture(
            &retained.completion.fence.invocation.run,
            store.deployment(),
            request,
            commit,
        )
        .unwrap();
    assert_eq!(receipt, retained);
    NativePoint {
        deployment: read.deployment,
        cut: request.as_request().cut,
        plan,
        receipt,
    }
}

/// Boundary probe, not a resolver: the inbox capture record attests landing,
/// not which transform declaration an inspector may attach to it.
fn check_unbound_policy(
    store: &SqliteTaskStore,
    request: &ExactCaptureRequest,
    selected: &NativePoint,
    substituted_declaration: &[u8],
) -> NativePoint {
    let completion = &selected.receipt.completion;
    let fence = &completion.fence;
    let producer = store
        .explain_retained_placement(&fence.invocation, &fence.worker_incarnation)
        .unwrap()
        .unwrap();
    assert_eq!(producer.deployment, selected.deployment);
    assert_eq!(producer.invocation, fence.invocation);
    // Read the original invocation's immutable definition digest, not a
    // placement policy head or a user-supplied definition.
    assert_eq!(
        producer.definition,
        blob_digest(b"local-preview-inbox-capture-v1")
    );
    let bundle = store.lookup_bundle(&completion.commit).unwrap().unwrap();
    let [batch] = selected.plan.batches() else {
        panic!("expected one accepted batch");
    };
    assert!(matches!(
        bundle.proposal(),
        ProposedOutcome::Succeeded {
            returned: None,
            checks,
            outputs,
        } if checks.is_empty() && outputs.len() == 1
    ));
    assert_eq!(
        batch
            .batch
            .capture
            .batch_outcome_digest(&bundle.outcome_digest())
            .as_deref(),
        Some(completion.outcome.as_str())
    );

    // Only the policy changes. The native read authenticates the *producer*
    // at the exact cut under both requests; it does not authenticate either
    // caller's transform claim. Even a content-addressed object for either
    // event would not supply the missing link.
    let original = request.as_request();
    let policy = normalization_policy(substituted_declaration);
    assert_ne!(original.policy, policy);
    let substituted = ExactCaptureRequest::from_request(&CaptureSelectionRequest {
        policy: &policy,
        ..original
    })
    .unwrap();
    let unbound = select(store, &substituted, &completion.commit);
    assert_eq!(unbound.cut, selected.cut);
    assert_eq!(unbound.deployment, selected.deployment);
    assert_eq!(unbound.receipt, selected.receipt);
    assert_eq!(unbound.plan.batches(), selected.plan.batches());
    assert_ne!(unbound.plan.digest(), selected.plan.digest());
    unbound
}

fn target_version(path: &Path) -> Result<String, Refusal> {
    let unavailable = |_| Refusal::UnavailableTarget;
    let file = OpenOptions::new()
        .read(true)
        .custom_flags((rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32)
        .open(path)
        .map_err(unavailable)?;
    if !file.metadata().map_err(unavailable)?.is_file() {
        return Err(Refusal::IncompatibleTarget);
    }
    let bytes = flow_inspect::header::read_bounded(file, 64 * 1024)
        .map_err(|_| Refusal::IncompatibleTarget)?;
    Ok(blob_digest(&bytes))
}

impl Original {
    pub(super) fn retain(sqlite3: &Path, root: &Path, db: &Path, reader: &str) -> Self {
        let store = SqliteTaskStore::open_read_only(db).unwrap();
        // Discovery just nominates keys. The checked catalog transaction
        // resolves them against the exact accepted producer and cut.
        let page = store.capture_batches(STREAM, 1, 0, 1).unwrap();
        let [batch] = page.batches.as_slice() else {
            panic!("expected one original capture");
        };
        let [landing] = batch.materializations.as_slice() else {
            panic!("expected one original landing materialization");
        };
        let request = request(
            1,
            0,
            std::slice::from_ref(&landing.id),
            &batch.capture.schema,
            reader,
        );
        let native = select(&store, &request, &batch.commit);
        // Fixture-local immutable source export, independent of moving source
        // metadata. At inspection this still has to match the native window.
        let source = root.join("original-source.json");
        fs::copy(root.join("source.json"), &source).unwrap();
        let source_version = blob_digest(super::ORIGINAL);

        // Independent fixture provisioning. The warehouse declares its own
        // shape (including an unpopulated field), without seeing source bytes
        // or the transform. Inspection below gets only a read-only connection.
        let target = root.join("warehouse.sqlite");
        let result = sqlite(
            sqlite3,
            &target,
            &[],
            "CREATE TABLE orders(\
             order_id INTEGER PRIMARY KEY, units INTEGER NOT NULL, warehouse_note TEXT\
             ) STRICT;",
        );
        assert!(result.status.success(), "{:?}", result.stderr);
        let target_version = target_version(&target).unwrap();
        Self {
            request,
            native,
            source,
            source_version,
            sqlite: sqlite3.into(),
            target,
            target_version,
        }
    }

    fn observe_target(&self, path: &Path) -> Result<TargetObservation, Refusal> {
        let version = target_version(path)?;
        if version != self.target_version {
            return Err(Refusal::WrongTargetVersion);
        }
        // This is a sealed, single-owner disposable file, not a moving
        // deployment database. No writers or WAL participate in the read.
        let result = sqlite(
            &self.sqlite,
            path,
            &["-readonly", "-json"],
            "PRAGMA main.table_xinfo('orders');",
        );
        if !result.status.success() {
            return Err(Refusal::UnavailableTarget);
        }
        if target_version(path)? != version {
            return Err(Refusal::WrongTargetVersion);
        }
        let columns =
            serde_json::from_slice(&result.stdout).map_err(|_| Refusal::IncompatibleTarget)?;
        Ok(TargetObservation { version, columns })
    }

    fn inspect<'a>(
        &self,
        native: &'a NativePoint,
        source_path: &Path,
        artifacts: &LocalArtifacts,
        target_path: &Path,
        transform: &[u8],
    ) -> Result<Checked<'a>, Refusal> {
        // This local handoff deliberately covers only the original accepted
        // occurrence. Reader compatibility alone cannot attest another one.
        if native != &self.native {
            return Err(Refusal::WrongSelection);
        }
        let [selected] = native.plan.batches() else {
            return Err(Refusal::WrongSelection);
        };
        let [landing] = selected.batch.materializations.as_slice() else {
            return Err(Refusal::WrongSelection);
        };
        let source = observe(
            source_path,
            &self.source_version,
            &Checkpoint::default(),
            0,
            1,
        )
        .map_err(|_| Refusal::WrongObservation)?;
        if selected.batch.capture != source.capture
            || selected.batch.capture.schema != schema(&source.columns)
            || selected.batch.capture.window != window(0, 1, &source.snapshot_pin)
        {
            return Err(Refusal::WrongObservation);
        }
        let bytes = artifacts
            .read_verified(
                &landing.artifact,
                LIMIT,
                Instant::now() + Duration::from_secs(10),
            )
            .map_err(|_| Refusal::UnavailableLanding)?;
        if source.rows.as_deref().map(str::as_bytes) != Some(bytes.as_slice()) {
            return Err(Refusal::WrongObservation);
        }
        let rows: [BTreeMap<String, Value>; 1] =
            serde_json::from_slice(&bytes).map_err(|_| Refusal::IncompatibleLanding)?;
        let [row] = rows;
        // Inspect the actual JSON representation; integer widths are not
        // present in it. Do not copy the source column declaration.
        let shape: Vec<_> = row
            .iter()
            .map(|(name, value)| {
                [
                    name.as_str(),
                    if value.is_string() {
                        "string"
                    } else if value.is_u64() {
                        "integer"
                    } else {
                        "unsupported"
                    },
                ]
            })
            .collect();
        if shape != LANDING_SHAPE {
            return Err(Refusal::IncompatibleLanding);
        }
        let order = row["order"]
            .as_str()
            .and_then(|s| s.strip_prefix("A-"))
            .ok_or(Refusal::IncompatibleLanding)?;
        let order_id: i64 = order.parse().map_err(|_| Refusal::IncompatibleLanding)?;
        if order_id <= 0 || order != order_id.to_string() {
            return Err(Refusal::IncompatibleLanding);
        }
        let units = row["quantity"]
            .as_u64()
            .and_then(|v| u32::try_from(v).ok())
            .ok_or(Refusal::IncompatibleLanding)?;

        let mut evidence = Checked {
            native,
            source,
            landing_schema: schema_id("json-row-shape-v1", &shape),
            target: None,
            preview: None,
        };
        let lineage = checked_transform(transform)?;
        let target = match self.observe_target(target_path) {
            Ok(observation) => observation,
            // The original source and landing have been verified independently.
            // There is no exact target point to attach the declaration to.
            Err(Refusal::UnavailableTarget) => return Ok(evidence),
            Err(refusal) => return Err(refusal),
        };
        // Match an adapter-specific declaration, not inferred compatibility
        // based on matching names or the existence of a digest.
        let declared = [
            (0, "order_id", "INTEGER", 0, 1),
            (1, "units", "INTEGER", 1, 0),
            (2, "warehouse_note", "TEXT", 0, 0),
        ]
        .map(|(cid, name, affinity, notnull, pk)| Column {
            cid,
            name: name.into(),
            affinity: affinity.into(),
            notnull,
            dflt_value: None,
            pk,
            hidden: 0,
        });
        if target.columns != declared {
            return Err(Refusal::IncompatibleTarget);
        }
        evidence.target = Some((target, lineage));
        evidence.preview = Some((order_id, units));
        Ok(evidence)
    }

    pub(super) fn check(
        &self,
        store: &SqliteTaskStore,
        artifacts: &LocalArtifacts,
        corrected: &Completed,
        corrected_reader: &str,
    ) {
        let unchanged_target = durable_database_bytes(&self.target);
        let commit = &self.native.receipt.completion.commit;
        let selected = select(store, &self.request, commit);
        let inspect = |point, source, target, transform| {
            self.inspect(point, source, artifacts, target, transform)
        };
        let positive = inspect(&selected, &self.source, &self.target, TRANSFORM).unwrap();
        let source = &positive.source.capture.schema;
        let landing = &positive.landing_schema;
        let (target, transform) = positive.target.as_ref().unwrap();
        let target_schema = schema_id("sqlite-table-xinfo-v1", &target.columns);
        assert_eq!(source, &schema(&super::V1));
        assert_eq!(landing, &schema_id("json-row-shape-v1", &LANDING_SHAPE));
        assert_ne!(source, landing);
        assert_ne!(source, &target_schema);
        assert_ne!(landing, &target_schema);
        assert_eq!(positive.source.snapshot_pin, blob_digest(super::ORIGINAL));
        assert_eq!(positive.preview, Some((17, 2)));
        assert_eq!(transform.digest, blob_digest(TRANSFORM));

        let batch = store.capture_batches(STREAM, 3, 2, 1).unwrap().batches;
        let id = &batch[0].materializations[0].id;
        let corrected_commit = &batch[0].commit;
        let correction_request = request(
            3,
            2,
            std::slice::from_ref(id),
            &corrected.capture.schema,
            corrected_reader,
        );
        let correction = select(store, &correction_request, corrected_commit);
        let corrected_batch = &correction.plan.batches()[0].batch;
        assert_eq!(corrected_batch.capture, corrected.capture);
        assert_ne!(corrected_batch.capture.schema, *source);
        let original_id = &selected.plan.batches()[0].batch.materializations[0].id;
        assert_ne!(id, original_id);
        let run = &selected.receipt.completion.fence.invocation.run;
        assert!(matches!(
            store.read_catalog_export_with_capture(
                run,
                &selected.deployment,
                &correction_request,
                commit
            ),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert_eq!(
            inspect(&correction, &self.source, &self.target, TRANSFORM).err(),
            Some(Refusal::WrongSelection)
        );

        // Cut 2 still contains the very same materialization and receipt.
        // They do not make the original cut-1 observation rebindable.
        let later_request = request(
            2,
            0,
            std::slice::from_ref(original_id),
            source,
            &selected.plan.batches()[0].reader,
        );
        let later = select(store, &later_request, commit);
        assert_eq!(later.receipt, selected.receipt);
        assert_eq!(later.plan.batches(), selected.plan.batches());
        assert_ne!(later.digest(), selected.digest());
        assert_eq!(
            inspect(&later, &self.source, &self.target, TRANSFORM).err(),
            Some(Refusal::WrongSelection)
        );
        let mixed_source = self.source.with_file_name("mixed-source.json");
        fs::write(&mixed_source, super::CORRECTION).unwrap();
        assert_eq!(
            inspect(&selected, &mixed_source, &self.target, TRANSFORM).err(),
            Some(Refusal::WrongObservation)
        );

        // A second valid declaration even with identical lineage is not the
        // original policy's exact bytes.
        let mut newer: Value = serde_json::from_slice(TRANSFORM).unwrap();
        newer["eventTime"] = json!("2026-12-05T01:00:00Z");
        let newer = serde_json::to_vec(&newer).unwrap();
        assert_eq!(read_declaration(&newer).unwrap(), transform.lineage);
        assert_eq!(
            self.inspect(&selected, &self.source, artifacts, &self.target, &newer)
                .err(),
            Some(Refusal::WrongTransform)
        );
        let unbound = check_unbound_policy(store, &self.request, &selected, &newer);
        assert_eq!(
            inspect(&unbound, &self.source, &self.target, &newer).err(),
            Some(Refusal::WrongSelection)
        );
        let missing_path = self.target.with_file_name("missing-warehouse.sqlite");
        let missing = inspect(&selected, &self.source, &missing_path, TRANSFORM).unwrap();
        assert!(missing.target.is_none() && missing.preview.is_none());
        let present = catalog::project(original_id, &positive).unwrap();
        let unknown = catalog::project(original_id, &missing).unwrap();
        assert_eq!(
            catalog::project(id, &positive),
            Err(Refusal::WrongSelection)
        );
        // Same target schema does not make a different target snapshot exact.
        let other = self.target.with_file_name("other-warehouse.sqlite");
        fs::copy(&self.target, &other).unwrap();
        let result = sqlite(
            &self.sqlite,
            &other,
            &[],
            "INSERT INTO orders (order_id, units) VALUES (99, 1);",
        );
        assert!(result.status.success(), "{:?}", result.stderr);
        let other_schema = sqlite(
            &self.sqlite,
            &other,
            &["-readonly", "-json"],
            "PRAGMA main.table_xinfo('orders');",
        );
        assert!(other_schema.status.success());
        assert_eq!(
            serde_json::from_slice::<Vec<Column>>(&other_schema.stdout).unwrap(),
            target.columns
        );
        assert_eq!(
            inspect(&selected, &self.source, &other, TRANSFORM).err(),
            Some(Refusal::WrongTargetVersion)
        );
        for materialization in [original_id, id] {
            assert!(
                store
                    .consumed_input(selected.plan.scope(), materialization)
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(durable_database_bytes(&self.target), unchanged_target);
        println!(
            "Refused correction, same-materialization cut 2, mixed source/target, later declaration and unbound policy"
        );
        println!(
            "CATALOG_TRANSFORM_HANDOFF {}",
            json!({
                "present":present, "unknown":unknown, "refused_materialization":id,
                "refused_native_cut":later.digest(),
            })
        );
    }
}

fn checked_transform(bytes: &[u8]) -> Result<DeclaredTransform, Refusal> {
    // This fixture pin is deliberately not represented as durable native
    // custody. See check_unbound_policy for the retained-record boundary.
    if bytes != TRANSFORM {
        return Err(Refusal::WrongTransform);
    }
    Ok(DeclaredTransform {
        digest: blob_digest(bytes),
        lineage: read_declaration(bytes)?,
    })
}

fn read_declaration(bytes: &[u8]) -> Result<Value, Refusal> {
    // JobEvent, not RunEvent/COMPLETE: this says how the adapter maps fields,
    // not that it wrote the observed target version or proved row causality.
    let profile = profile::parse(
        include_bytes!("../../../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let mut budget = Budget::new(&profile).unwrap();
    let event = parse_standard(bytes, &mut budget).map_err(|_| Refusal::WrongTransform)?;
    let summary = event
        .indexed_summary(&mut budget)
        .map_err(|_| Refusal::WrongTransform)?;
    let event = &summary["standard_event"];
    if event["family"] != "JobEvent"
        || !event["run"].is_null()
        || !event["event_type"].is_null()
        || event["lineage"]["kind"] != "declared"
    {
        return Err(Refusal::WrongTransform);
    }
    Ok(event["lineage"].clone())
}
