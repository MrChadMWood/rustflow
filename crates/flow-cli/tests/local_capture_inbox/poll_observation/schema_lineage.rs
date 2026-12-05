//! Test-only inspection of one accepted batch. No destination operation is issued.
#[path = "schema_lineage/catalog.rs"]
mod catalog;

use super::{Completed, LIMIT, STREAM, durable_database_bytes, journey, schema, window};
use flow_model::{
    identity::blob_digest,
    native_selection::{CaptureSelection, CaptureSelectionRequest, ExactCaptureRequest},
    native_task::TaskCommands,
    observation::{
        Budget,
        event::{STANDARD_SCHEMA, parse_standard},
    },
    profile,
};
use flow_store::{native_artifacts::LocalArtifacts, native_task::SqliteTaskStore};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs,
    num::NonZeroU64,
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
    request: String,
    selection: String,
    sqlite: PathBuf,
    target: PathBuf,
    target_version: String,
}

#[derive(Debug, PartialEq, Eq)]
enum Refusal {
    WrongSelection,
    WrongObservation,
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

fn request(cut: i64, after: i64, ids: &[String], schema_pin: &str, reader: &str) -> String {
    ExactCaptureRequest::from_request(&CaptureSelectionRequest {
        consumer: "inspect-normalization",
        target: TARGET,
        target_incarnation: INCARNATION,
        generation: NonZeroU64::MIN,
        policy: &blob_digest(NORMALIZATION.as_bytes()),
        source: STREAM,
        cut,
        after,
        limit: 1,
        readers: &BTreeMap::from([(schema_pin.into(), reader.into())]),
        exact_inputs: Some(ids),
    })
    .unwrap()
    .canonical_json()
}

fn select(store: &SqliteTaskStore, retained: &str) -> CaptureSelection {
    let request = ExactCaptureRequest::parse_retained(retained).unwrap();
    store.plan_capture_inputs(&request.as_request()).unwrap()
}

impl Original {
    pub(super) fn retain(
        sqlite3: &Path,
        root: &Path,
        store: &SqliteTaskStore,
        receipt: &Value,
        reader: &str,
    ) -> Self {
        let ids: Vec<String> = serde_json::from_value(receipt["materializations"].clone()).unwrap();
        let request = request(1, 0, &ids, receipt["schema"].as_str().unwrap(), reader);
        let selection = select(store, &request);
        assert_eq!(selection.batches()[0].batch.commit, receipt["commit"]);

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
        let target_version = blob_digest(&fs::read(&target).unwrap());
        Self {
            request,
            selection: selection.digest().into(),
            sqlite: sqlite3.into(),
            target,
            target_version,
        }
    }

    fn observe_target(&self, path: &Path) -> Result<TargetObservation, Refusal> {
        let read_version = || {
            fs::read(path)
                .map(|bytes| blob_digest(&bytes))
                .map_err(|_| Refusal::UnavailableTarget)
        };
        let version = read_version()?;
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
        if read_version()? != version {
            return Err(Refusal::WrongTargetVersion);
        }
        let columns =
            serde_json::from_slice(&result.stdout).map_err(|_| Refusal::IncompatibleTarget)?;
        Ok(TargetObservation { version, columns })
    }

    fn inspect(
        &self,
        selection: &CaptureSelection,
        source: &Completed,
        artifacts: &LocalArtifacts,
        read_target: impl FnOnce() -> Result<TargetObservation, Refusal>,
    ) -> Result<Value, Refusal> {
        // This local handoff deliberately covers only the original accepted
        // occurrence. Reader compatibility alone cannot attest another one.
        if selection.digest() != self.selection {
            return Err(Refusal::WrongSelection);
        }
        let [selected] = selection.batches() else {
            return Err(Refusal::WrongSelection);
        };
        let [landing] = selected.batch.materializations.as_slice() else {
            return Err(Refusal::WrongSelection);
        };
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

        let mut evidence = json!({
            "selection":selection.digest(),
            "source":{"window":source.capture.window, "snapshot":source.snapshot_pin,
                "schema":source.capture.schema, "columns":source.columns},
            "landing":{"dataset":LANDING_DATASET, "commit":selected.batch.commit,
                "materialization":landing.id,
                "artifact":landing.artifact.to_value(),
                "schema":schema_id("json-row-shape-v1", &shape), "columns":shape},
            "reader":selected.reader, "normalization":NORMALIZATION,
            "target_observation":null, "preview_row":null, "declared_lineage":null
        });
        let TargetObservation { version, columns } = match read_target() {
            Ok(observation) => observation,
            // The original source and landing have been verified independently.
            // There is no exact target point to attach the declaration to.
            Err(Refusal::UnavailableTarget) => return Ok(evidence),
            Err(refusal) => return Err(refusal),
        };
        if version != self.target_version {
            return Err(Refusal::WrongTargetVersion);
        }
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
        if columns != declared {
            return Err(Refusal::IncompatibleTarget);
        }
        evidence["target_observation"] = json!({
            "dataset":TARGET_DATASET, "target":TARGET, "incarnation":INCARNATION,
            "version":version, "columns":columns, "schema":schema_id("sqlite-table-xinfo-v1", &columns)
        });
        evidence["preview_row"] = json!({"order_id":order_id,"units":units});
        evidence["declared_lineage"] = declared_lineage();
        Ok(evidence)
    }

    pub(super) fn check(
        &self,
        store: &SqliteTaskStore,
        artifacts: &LocalArtifacts,
        original: &Completed,
        corrected: &Completed,
        corrected_reader: &str,
    ) {
        let unchanged_target = durable_database_bytes(&self.target);
        let selected = select(store, &self.request);
        let positive = self
            .inspect(&selected, original, artifacts, || {
                self.observe_target(&self.target)
            })
            .unwrap();
        let source = &positive["source"]["schema"];
        let landing = &positive["landing"]["schema"];
        let target = &positive["target_observation"]["schema"];
        assert_eq!(source, &schema(&super::V1));
        assert_eq!(landing, &schema_id("json-row-shape-v1", &LANDING_SHAPE));
        assert_ne!(source, landing);
        assert_ne!(source, target);
        assert_ne!(landing, target);
        assert_eq!(positive["source"]["snapshot"], blob_digest(super::ORIGINAL));
        assert_eq!(positive["preview_row"], json!({"order_id":17,"units":2}));
        println!("Exact passive schema/lineage evidence: {positive}");

        let batch = store.capture_batches(STREAM, 3, 2, 1).unwrap().batches;
        let id = batch[0].materializations[0].id.clone();
        let correction = select(
            store,
            &request(
                3,
                2,
                std::slice::from_ref(&id),
                &corrected.capture.schema,
                corrected_reader,
            ),
        );
        let corrected_batch = &correction.batches()[0].batch;
        assert_eq!(corrected_batch.capture, corrected.capture);
        assert_ne!(corrected_batch.capture.schema, *source);
        assert_ne!(id, positive["landing"]["materialization"]);
        let refused = self.inspect(&correction, corrected, artifacts, || {
            panic!("an unbound correction cannot request target evidence")
        });
        assert_eq!(refused, Err(Refusal::WrongSelection));
        println!(
            "Corrected commit={} materialization={} schema={} selection={} refused: {:?}",
            corrected_batch.commit,
            id,
            corrected_batch.capture.schema,
            correction.digest(),
            refused.unwrap_err()
        );
        assert_eq!(
            self.inspect(&selected, corrected, artifacts, || {
                panic!("a mismatched observation cannot request target evidence")
            }),
            Err(Refusal::WrongObservation)
        );
        // Missing target evidence cannot be filled in from source or landing.
        let missing = self
            .inspect(&selected, original, artifacts, || {
                self.observe_target(&self.target.with_file_name("missing-warehouse.sqlite"))
            })
            .unwrap();
        for field in ["target_observation", "preview_row", "declared_lineage"] {
            assert_eq!(missing[field], Value::Null);
        }
        let original_id = positive["landing"]["materialization"].as_str().unwrap();
        let present = catalog::project(&selected, original_id, &positive).unwrap();
        let unknown = catalog::project(&selected, original_id, &missing).unwrap();
        assert_eq!(present[..2], unknown[..2]); // same original source and landing
        assert_eq!(present[2]["id"], unknown[2]["id"]);
        assert_eq!(
            catalog::project(&selected, &id, &positive),
            Err(Refusal::WrongSelection)
        );
        assert_eq!(
            catalog::project(&correction, &id, &positive),
            Err(Refusal::WrongSelection)
        );
        assert_eq!(
            catalog::project(&correction, &id, &missing),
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
        let other_version = self.observe_target(&other).unwrap();
        assert_eq!(
            schema_id("sqlite-table-xinfo-v1", &other_version.columns),
            *target
        );
        assert_eq!(
            self.inspect(&selected, original, artifacts, || Ok(other_version)),
            Err(Refusal::WrongTargetVersion)
        );
        for materialization in [
            positive["landing"]["materialization"].as_str().unwrap(),
            &id,
        ] {
            assert!(
                store
                    .consumed_input(selected.scope(), materialization)
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(durable_database_bytes(&self.target), unchanged_target);
        println!(
            "CATALOG_TRANSFORM_HANDOFF {}",
            json!({
                "deployment":store.deployment(),
                "selection":selected.digest(),
                "present":present, "unknown":unknown, "refused_materialization":id
            })
        );
    }
}

fn declared_lineage() -> Value {
    // JobEvent, not RunEvent/COMPLETE: this says how the adapter maps fields,
    // not that it wrote the observed target version or proved row causality.
    const PRODUCER: &str = "urn:rustflow:test:schema-lineage";
    let input = |field, subtype| {
        json!({"namespace":LANDING_DATASET[0],"name":LANDING_DATASET[1],"field":field,
            "transformations":[{"type":"DIRECT","subtype":subtype}]})
    };
    let fields = json!({
        "order_id":{"inputFields":[input("order", "TRANSFORMATION")]},
        "units":{"inputFields":[input("quantity", "IDENTITY")]}
    });
    let bytes = serde_json::to_vec(&json!({
        "schemaURL":STANDARD_SCHEMA, "producer":PRODUCER, "eventTime":"2026-12-05T00:00:00Z",
        "job":{"namespace":"fixture", "name":"normalize-orders-v1"},
        "inputs":[{"namespace":LANDING_DATASET[0],"name":LANDING_DATASET[1]}],
        "outputs":[{"namespace":TARGET_DATASET[0],"name":TARGET_DATASET[1],"facets":{"columnLineage":{
            "_producer":PRODUCER,
            "_schemaURL":"https://openlineage.io/spec/facets/1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet",
            "fields":fields
        }}}],
    }))
    .unwrap();
    let profile = profile::parse(
        include_bytes!("../../../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let mut budget = Budget::new(&profile).unwrap();
    let event = parse_standard(&bytes, &mut budget).unwrap();
    let summary = event.indexed_summary(&mut budget).unwrap();
    assert_eq!(summary["standard_event"]["family"], "JobEvent");
    assert_eq!(summary["standard_event"]["run"], Value::Null);
    assert_eq!(summary["standard_event"]["event_type"], Value::Null);
    let lineage = &summary["standard_event"]["lineage"];
    assert_eq!(lineage["kind"], "declared");
    assert_eq!(
        lineage["legacy_columns"],
        json!([{"dataset":TARGET_DATASET,"body":{"fields":fields},"effective":true}])
    );
    lineage.clone()
}
