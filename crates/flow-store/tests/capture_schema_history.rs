#![cfg(target_os = "linux")]

//! R32-W07: a private extract/load adapter on native SQLite capture history.
//! The embedded landing schema is fixture evidence, not a new native pin.

use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_selection::{CaptureSelection, CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{
        Completion, EmptyCapture, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands,
    },
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use flow_store::native_artifacts::unbounded_deadline;
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{CommandError, SqliteTaskStore},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    num::NonZeroU64,
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    time::{Instant, SystemTime},
};

const SPACE: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const SOURCE: &str = "orders";
const MAX_BYTES: u64 = 256;

fn deadline() -> Instant {
    unbounded_deadline()
}

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().canonicalize().unwrap().join(format!(
            "flow-capture-schema-{}-{nonce}",
            std::process::id()
        ));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Copy)]
enum SourceSchema {
    Integer,
    DecimalText,
    EmptyWithNewSchema,
}

impl SourceSchema {
    fn identity(self) -> String {
        blob_digest(match self {
            Self::Integer => b"orders/source/v1:id=u64",
            Self::DecimalText => b"orders/source/v2:id=utf8-decimal",
            Self::EmptyWithNewSchema => b"orders/source/v3:id=utf8-decimal,note=utf8?",
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LandingSchema {
    IntegerV1,
    TextV2,
}

impl LandingSchema {
    fn identity(self) -> String {
        blob_digest(match self {
            Self::IntegerV1 => b"orders/landing/v1:order_id=u64",
            Self::TextV2 => b"orders/landing/v2:order_id=utf8-decimal",
        })
    }
}

// The extract adapter renames `id` while writing, so the source digest cannot
// stand in for this format. The closed decoder checks both the tag and row shape.
#[derive(Serialize, Deserialize)]
#[serde(tag = "schema", deny_unknown_fields)]
enum LandingRow {
    IntegerV1 { order_id: u64 },
    TextV2 { order_id: String },
}

impl LandingRow {
    fn schema(&self) -> LandingSchema {
        match self {
            Self::IntegerV1 { .. } => LandingSchema::IntegerV1,
            Self::TextV2 { .. } => LandingSchema::TextV2,
        }
    }
}

#[derive(Clone, Copy)]
enum Reader {
    Direct,
    Normalize,
}

impl Reader {
    fn contract(self) -> String {
        blob_digest(match self {
            Self::Direct => b"orders/reader/v1:integer-v1->u64/identity",
            Self::Normalize => b"orders/reader/v2:text-v2->u64/decimal",
        })
    }

    fn schemas(self) -> (SourceSchema, LandingSchema) {
        match self {
            Self::Direct => (SourceSchema::Integer, LandingSchema::IntegerV1),
            Self::Normalize => (SourceSchema::DecimalText, LandingSchema::TextV2),
        }
    }

    fn bind(contract: &str, source: &str, landing: Option<LandingSchema>) -> Result<Self, Refusal> {
        let reader = [Self::Direct, Self::Normalize]
            .into_iter()
            .find(|reader| reader.contract() == contract)
            .ok_or(Refusal::Unknown)?;
        let (expected_source, expected_landing) = reader.schemas();
        if expected_source.identity() != source
            || landing.is_some_and(|schema| schema != expected_landing)
        {
            return Err(Refusal::Incompatible);
        }
        landing.map(|_| reader).ok_or(Refusal::Unknown)
    }

    fn apply(self, row: LandingRow) -> Result<u64, Refusal> {
        match (self, row) {
            (Self::Direct, LandingRow::IntegerV1 { order_id }) => Ok(order_id),
            (Self::Normalize, LandingRow::TextV2 { order_id })
                if !order_id.is_empty() && order_id.bytes().all(|b| b.is_ascii_digit()) =>
            {
                order_id.parse().map_err(|_| Refusal::InvalidInput)
            }
            (Self::Normalize, LandingRow::TextV2 { .. }) => Err(Refusal::InvalidInput),
            _ => Err(Refusal::Incompatible),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Refusal {
    Unknown,
    Incompatible,
    InvalidInput,
}

#[derive(Debug, PartialEq, Eq)]
struct LoadedRow {
    commit: String,
    revision: i64,
    materialization: String,
    artifact: ArtifactRef,
    source_schema: String,
    landing_schema: String,
    reader: String,
    order_id: u64,
}

// Fixture adapter only: normalize verified immutable bytes, return passive
// lineage and in-memory rows, and never call a destination or a native write.
fn load(cas: &LocalArtifacts, selection: &CaptureSelection) -> Result<Vec<LoadedRow>, Refusal> {
    let mut rows = Vec::new();
    for selected in selection.batches() {
        for material in &selected.batch.materializations {
            let bytes = cas
                .read_verified(&material.artifact, MAX_BYTES, deadline())
                .map_err(|_| Refusal::InvalidInput)?;
            let row: LandingRow =
                serde_json::from_slice(&bytes).map_err(|_| Refusal::InvalidInput)?;
            let source_schema = &selected.batch.capture.schema;
            let landing = row.schema();
            let reader = Reader::bind(&selected.reader, source_schema, Some(landing))?;
            rows.push(LoadedRow {
                commit: selected.batch.commit.clone(),
                revision: selected.batch.capture.revision().unwrap(),
                materialization: material.id.clone(),
                artifact: material.artifact.clone(),
                source_schema: source_schema.clone(),
                landing_schema: landing.identity(),
                reader: selected.reader.clone(),
                order_id: reader.apply(row)?,
            });
        }
    }
    Ok(rows)
}

fn publish(
    store: &mut SqliteTaskStore,
    cas: &LocalArtifacts,
    task: &str,
    schema: SourceSchema,
    row: Option<LandingRow>,
) {
    let capture = EmptyCapture {
        source: SOURCE.into(),
        expected_revision: store.checkpoint(SOURCE).unwrap().revision,
        next_cursor: blob_digest(format!("{task}:cursor").as_bytes()),
        window: blob_digest(format!("{task}:window").as_bytes()),
        schema: schema.identity(),
    };
    let slot = EmptyOutputSlot {
        coordinate: format!(
            "asset_coordinate:{}",
            blob_digest(b"orders landing coordinate")
        ),
        binding: format!("asset_binding:{}", blob_digest(b"orders landing binding")),
        asset: "landing".into(),
    };
    let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let invocation = Invocation {
        id: InvocationId {
            run: "extract".into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"extract"),
        inputs: blob_digest(b"fixture source"),
        output_contract: if row.is_some() {
            contract.digest()
        } else {
            capture.contract_digest().unwrap()
        },
        loss_policy: LossPolicy::Hold,
    };
    if row.is_some() {
        store
            .submit_capture_batch(&invocation, &contract, SOURCE, capture.expected_revision)
            .unwrap();
    } else {
        store.submit(&invocation).unwrap();
    }
    let worker = store.register_worker(task).unwrap();
    let admitted = store
        .claim(&invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let mut completion = Completion {
        fence: admitted.fence,
        commit: task.into(),
        status: OutcomeStatus::Succeeded,
        outcome: capture.outcome_digest().unwrap(),
    };
    if let Some(row) = row {
        let bytes = serde_json::to_vec(&row).unwrap();
        let artifact = cas
            .install(bytes.as_slice(), MAX_BYTES, deadline())
            .unwrap();
        let bundle = ResultBundle::new(
            SPACE,
            ProposedOutcome::Succeeded {
                returned: None,
                checks: vec![],
                outputs: vec![OutputEvidence {
                    coordinate: slot.coordinate,
                    binding: slot.binding,
                    coverage: Coverage::Materialized(artifact),
                }],
            },
        )
        .unwrap();
        completion.outcome = capture
            .batch_outcome_digest(&bundle.outcome_digest())
            .unwrap();
        store
            .complete_local_capture_batch(
                &completion,
                &bundle,
                &capture,
                cas,
                MAX_BYTES,
                deadline(),
            )
            .unwrap();
    } else {
        store.complete_empty_capture(&completion, &capture).unwrap();
    }
}

#[test]
fn exact_mixed_history_keeps_per_batch_schema_and_reader() {
    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, SPACE).unwrap();
    let db = scratch.0.join("coord.sqlite");
    let mut store = SqliteTaskStore::initialize(&db, SPACE).unwrap();
    publish(
        &mut store,
        &cas,
        "first",
        SourceSchema::Integer,
        Some(LandingRow::IntegerV1 { order_id: 17 }),
    );
    publish(
        &mut store,
        &cas,
        "second",
        SourceSchema::DecimalText,
        Some(LandingRow::TextV2 {
            order_id: "0042".into(),
        }),
    );
    let cut = store.checkpoint(SOURCE).unwrap().revision;
    assert_eq!(cut, 2);
    let page = store.capture_batches(SOURCE, cut, 0, 2).unwrap();
    let ids = ["first", "second"].map(|commit| {
        let materials = store.materializations(commit).unwrap();
        assert_eq!(materials.len(), 1);
        materials[0].id.clone()
    });
    let old = SourceSchema::Integer.identity();
    let new = SourceSchema::DecimalText.identity();
    assert_ne!(old, new);
    let direct = Reader::Direct.contract();
    let normalize = Reader::Normalize.contract();
    let readers = BTreeMap::from([
        (old.clone(), direct.clone()),
        (new.clone(), normalize.clone()),
    ]);
    let policy = blob_digest(b"orders:explicit-reader-policy/v1");
    let request = CaptureSelectionRequest {
        consumer: "loader",
        target: "warehouse",
        target_incarnation: "warehouse:v1",
        generation: NonZeroU64::MIN,
        policy: &policy,
        source: SOURCE,
        cut,
        after: 0,
        limit: 2,
        readers: &readers,
        exact_inputs: Some(&ids),
    };
    let saved = ExactCaptureRequest::from_request(&request)
        .unwrap()
        .canonical_json();
    let before = store.plan_capture_inputs(&request).unwrap();

    // A newer schema-only capture advances the producer without erasing backlog.
    publish(
        &mut store,
        &cas,
        "empty",
        SourceSchema::EmptyWithNewSchema,
        None,
    );
    drop(store);
    let store = SqliteTaskStore::open_read_only(&db).unwrap();
    let cas = LocalArtifacts::open(&scratch.0, SPACE).unwrap();
    let head = store.checkpoint(SOURCE).unwrap();
    assert_eq!(head.revision, 3);
    assert!(store.materializations("empty").unwrap().is_empty());
    assert_eq!(store.capture_batches(SOURCE, cut, 0, 2).unwrap(), page);
    let retained = ExactCaptureRequest::parse_retained(&saved).unwrap();
    let plan = store.plan_capture_inputs(&retained.as_request()).unwrap();
    assert_eq!(before, plan);
    let reversed = [ids[1].clone(), ids[0].clone()];
    assert!(matches!(
        store.plan_capture_inputs(&CaptureSelectionRequest {
            exact_inputs: Some(&reversed),
            ..request
        }),
        Err(CommandError::Selection(Error("INVALID_CAPTURE_SELECTION")))
    ));
    let loaded = load(&cas, &plan).unwrap();
    assert_eq!(loaded.len(), 2);
    for (index, (schema, landing, reader, id)) in [
        (old.clone(), LandingSchema::IntegerV1, direct.clone(), 17),
        (new.clone(), LandingSchema::TextV2, normalize, 42),
    ]
    .into_iter()
    .enumerate()
    {
        let batch = &page.batches[index];
        let landing_schema = landing.identity();
        assert_ne!(schema, landing_schema);
        assert_eq!(
            loaded[index],
            LoadedRow {
                commit: ["first", "second"][index].into(),
                revision: index as i64 + 1,
                materialization: ids[index].clone(),
                artifact: batch.materializations[0].artifact.clone(),
                source_schema: schema,
                landing_schema,
                reader,
                order_id: id,
            }
        );
    }

    let missing = BTreeMap::from([(old, direct.clone())]);
    assert!(matches!(
        store.plan_capture_inputs(&CaptureSelectionRequest {
            readers: &missing,
            ..request
        }),
        Err(CommandError::Selection(Error("MISSING_CAPTURE_READER")))
    ));
    for (reader, expected) in [
        (blob_digest(b"unavailable reader"), Refusal::Unknown),
        (direct.clone(), Refusal::Incompatible),
    ] {
        let mut changed = readers.clone();
        changed.insert(new.clone(), reader);
        let changed_plan = store
            .plan_capture_inputs(&CaptureSelectionRequest {
                readers: &changed,
                ..request
            })
            .unwrap();
        assert_ne!(changed_plan.digest(), plan.digest());
        assert_eq!(load(&cas, &changed_plan), Err(expected));
    }
    assert!(matches!(
        Reader::bind(&direct, &SourceSchema::Integer.identity(), None),
        Err(Refusal::Unknown)
    ));
    assert!(matches!(
        Reader::bind(
            &direct,
            &SourceSchema::Integer.identity(),
            Some(LandingSchema::TextV2)
        ),
        Err(Refusal::Incompatible)
    ));

    // Neither successful adaptation nor refusal records destination progress.
    let pending = store
        .plan_pending_capture_inputs(&CaptureSelectionRequest {
            cut: head.revision,
            exact_inputs: None,
            ..request
        })
        .unwrap();
    assert_eq!(pending.batches(), plan.batches());
    for id in ids {
        assert!(store.consumed_input(plan.scope(), &id).unwrap().is_none());
    }
    assert_eq!(store.checkpoint(SOURCE).unwrap(), head);
}
