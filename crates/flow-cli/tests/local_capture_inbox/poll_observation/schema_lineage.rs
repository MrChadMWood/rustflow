//! Test-only declaration custody and inspection of one accepted batch. No destination operation is issued.
#[path = "schema_lineage/catalog.rs"]
mod catalog;
#[path = "schema_lineage/consumer_definition.rs"]
mod consumer_definition;
#[path = "schema_lineage/historical_target.rs"]
mod historical_target;
#[path = "schema_lineage/owner_retention.rs"]
mod owner_retention;

use self::{
    consumer_definition::{ConsumerDefinition, deadline, policy},
    historical_target::{Column, TargetObservation},
    owner_retention::OwnerPin,
};
use super::{
    Completed, LIMIT, NAMESPACE, STREAM, durable_database_bytes, journey, observe, schema, window,
};
use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_selection::{CaptureSelection, CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{Checkpoint, Deployment, InvocationId, Receipt, Rejection, TaskCommands},
    observation::{Budget, event::parse_standard},
    profile,
    result_bundle::ProposedOutcome,
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{CommandError, SqliteTaskStore},
};
use serde::Serialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    fs::{self, DirBuilder, File},
    num::NonZeroU64,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const TARGET: &str = "sample-warehouse";
const INCARNATION: &str = "sample-warehouse-1";
const LANDING_DATASET: [&str; 2] = ["fixture-landing", "orders"];
const TARGET_DATASET: [&str; 2] = ["fixture-target", "orders"];
const TRANSFORM: &[u8] = include_bytes!("schema_lineage/original_transform.json");
const ORIGINAL_CUSTODY: &str = "sample-orders-custody-original";
const OTHER_CUSTODY: &str = "sample-orders-custody-other";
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
    native: NativePoint,
    owner: OwnerPin,
    custody_root: PathBuf,
    later_definition: ConsumerDefinition,
    later_declaration: ArtifactRef,
    source: PathBuf,
    source_version: String,
    target: historical_target::Fixture,
}

#[derive(PartialEq, Eq)]
struct NativePoint {
    deployment: Deployment,
    cut: i64,
    request: ExactCaptureRequest,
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
    declaration: DeclaredTransform,
    target: Option<TargetObservation>,
    preview: Option<(i64, u32)>,
}

struct DeclaredTransform {
    digest: String,
    binding: String,
    lineage: Value,
}

#[derive(Debug, PartialEq, Eq)]
enum Refusal {
    WrongSelection,
    WrongObservation,
    WrongTransform,
    UnboundOwner,
    UnboundDefinition,
    UnavailableNativeEvidence,
    UnavailableDefinition,
    UnavailableDeclaration,
    UnavailableLanding,
    IncompatibleLanding,
    UnavailableTarget,
    WrongTargetVersion,
    IncompatibleTarget,
}

fn schema_id<T: Serialize>(encoding: &str, description: &T) -> String {
    blob_digest(&serde_json::to_vec(&(encoding, description)).unwrap())
}

fn request(
    cut: i64,
    after: i64,
    ids: &[String],
    schema_pin: &str,
    reader: &str,
    policy: &str,
) -> ExactCaptureRequest {
    ExactCaptureRequest::from_request(&CaptureSelectionRequest {
        consumer: "inspect-normalization",
        target: TARGET,
        target_incarnation: INCARNATION,
        generation: NonZeroU64::MIN,
        policy,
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
        request: request.clone(),
        plan,
        receipt,
    }
}

/// Boundary probe, not a resolver: the inbox capture record attests landing,
/// not which transform declaration an inspector may attach to it.
fn check_unbound_policy(
    store: &SqliteTaskStore,
    selected: &NativePoint,
    substituted_declaration: &ArtifactRef,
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
    let original = selected.request.as_request();
    let policy = policy(substituted_declaration.blob_digest());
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

impl Original {
    pub(super) fn retain(
        sqlite3: &Path,
        root: &Path,
        db: &Path,
        writer: &mut SqliteTaskStore,
        reader: &str,
    ) -> Self {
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
        let invocation = InvocationId {
            run: "sample-orders-consumer".into(),
            revision: "original".into(),
            task: "normalize".into(),
        };
        // This independently configured owner root is not the landing CAS
        // and is not selected by either the declared object or the inspector.
        let custody_root = root.join("transform-custody");
        DirBuilder::new().mode(0o700).create(&custody_root).unwrap();
        File::open(root).unwrap().sync_all().unwrap();
        let custody = LocalArtifacts::initialize(&custody_root, NAMESPACE).unwrap();
        let (definition, declaration) =
            ConsumerDefinition::stage(&custody, invocation.clone(), TRANSFORM);
        let request = request(
            1,
            0,
            std::slice::from_ref(&landing.id),
            &batch.capture.schema,
            reader,
            &policy(declaration.blob_digest()),
        );
        let native = select(&store, &request, &batch.commit);
        drop(store);
        definition.submit(writer, &custody, &native);
        let owner = OwnerPin::issue(
            writer,
            &custody,
            &native,
            &definition,
            &declaration,
            ORIGINAL_CUSTODY,
        );
        // Another genuinely accepted receipt from a different invocation and
        // worker carries the same bundle. It is not the provisioned owner.
        OwnerPin::issue(
            writer,
            &custody,
            &native,
            &definition,
            &declaration,
            OTHER_CUSTODY,
        );
        // Stage an independently valid later event and its Definition, but
        // do not authorize them under the original invocation.
        let mut newer: Value = serde_json::from_slice(TRANSFORM).unwrap();
        newer["eventTime"] = json!("2026-12-05T01:00:00Z");
        let (later_definition, later_declaration) =
            ConsumerDefinition::stage(&custody, invocation, &serde_json::to_vec(&newer).unwrap());
        // Fixture-local immutable source export, independent of moving source
        // metadata. At inspection this still has to match the native window.
        let source = root.join("original-source.json");
        fs::copy(root.join("source.json"), &source).unwrap();
        let source_version = blob_digest(super::ORIGINAL);

        let verified = owner.resolve(writer, &custody, &native).unwrap();
        let target =
            historical_target::Fixture::provision(sqlite3, root, writer, &native, &verified);
        Self {
            native,
            owner,
            custody_root,
            later_definition,
            later_declaration,
            source,
            source_version,
            target,
        }
    }

    fn inspect<'a>(
        &self,
        store: &SqliteTaskStore,
        native: &'a NativePoint,
        source_path: &Path,
        artifacts: &LocalArtifacts,
        target_commit: &str,
    ) -> Result<Checked<'a>, Refusal> {
        let custody = LocalArtifacts::open(&self.custody_root, NAMESPACE)
            .map_err(|_| Refusal::UnavailableDefinition)?;
        let declaration = self.owner.resolve(store, &custody, native)?;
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
            declaration,
            target: None,
            preview: None,
        };
        let target =
            match self
                .target
                .reader
                .observe(store, native, &evidence.declaration, target_commit)
            {
                Ok(observation) => observation,
                // The original source and landing have been verified independently.
                // The declaration remains checked. There is no observed target
                // version to present alongside it.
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
        evidence.target = Some(target);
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
        let target_fixture = &self.target;
        let unchanged_target = durable_database_bytes(&target_fixture.db);
        let unchanged_other = durable_database_bytes(&target_fixture.other_db);
        let unchanged_image = fs::read(&target_fixture.image).unwrap();
        let unchanged_descriptor = fs::read(&target_fixture.descriptor).unwrap();
        let ordinary_target = target_fixture.db.with_file_name("offline-warehouse.sqlite");
        fs::rename(&target_fixture.db, &ordinary_target).unwrap();
        let commit = &self.native.receipt.completion.commit;
        let selected = select(store, &self.native.request, commit);
        assert!(selected == self.native);
        // Both owners and their writer handles have gone away. Recover the
        // refs from the exact native result, not from the staging response.
        let custody = LocalArtifacts::open(&self.custody_root, NAMESPACE).unwrap();
        let (definition, declaration) = self.owner.references(store, ORIGINAL_CUSTODY).unwrap();
        let (original_receipt, original_bundle) = store
            .lookup_named_bundle(ORIGINAL_CUSTODY)
            .unwrap()
            .unwrap();
        let (other_receipt, other_bundle) =
            store.lookup_named_bundle(OTHER_CUSTODY).unwrap().unwrap();
        let original_fence = &original_receipt.completion.fence;
        let other_fence = &other_receipt.completion.fence;
        assert_ne!(other_fence.invocation, original_fence.invocation);
        assert_ne!(
            other_fence.worker_incarnation,
            original_fence.worker_incarnation
        );
        assert_eq!(other_bundle, original_bundle);
        for offer in [OTHER_CUSTODY, definition.object.blob_digest(), commit] {
            assert_eq!(
                self.owner.references(store, offer).err(),
                Some(Refusal::UnboundOwner)
            );
        }
        for reference in [&definition.object, &declaration] {
            assert_eq!(
                artifacts.read_verified(reference, LIMIT, deadline()),
                Err(flow_model::Error("ARTIFACT_UNAVAILABLE"))
            );
        }
        let inspect = |point, source| {
            self.inspect(store, point, source, artifacts, historical_target::ORIGINAL)
        };
        let positive = inspect(&selected, &self.source).unwrap();
        let source = &positive.source.capture.schema;
        let landing = &positive.landing_schema;
        let target = positive.target.as_ref().unwrap();
        assert_eq!(
            target.version,
            blob_digest(unchanged_target[0].as_ref().unwrap())
        );
        assert_eq!(unchanged_image, *unchanged_target[0].as_ref().unwrap());
        let transform = &positive.declaration;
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
            selected.request.as_request().policy,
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
            inspect(&correction, &self.source).err(),
            Some(Refusal::UnboundDefinition)
        );

        // Cut 2 still contains the very same materialization and receipt.
        // They do not make the original cut-1 observation rebindable.
        let later_request = request(
            2,
            0,
            std::slice::from_ref(original_id),
            source,
            &selected.plan.batches()[0].reader,
            selected.request.as_request().policy,
        );
        let later = select(store, &later_request, commit);
        assert_eq!(later.receipt, selected.receipt);
        assert_eq!(later.plan.batches(), selected.plan.batches());
        assert_ne!(later.digest(), selected.digest());
        assert_eq!(
            definition
                .resolve(store, &custody, &later, &declaration)
                .err(),
            Some(Refusal::UnboundDefinition)
        );
        assert_eq!(
            inspect(&later, &self.source).err(),
            Some(Refusal::UnboundDefinition)
        );
        let mixed_source = self.source.with_file_name("mixed-source.json");
        fs::write(&mixed_source, super::CORRECTION).unwrap();
        assert_eq!(
            inspect(&selected, &mixed_source).err(),
            Some(Refusal::WrongObservation)
        );

        // A second valid declaration even with identical lineage is not the
        // original policy's exact bytes.
        let newer = custody
            .read_verified(
                &self.later_declaration,
                LIMIT,
                Instant::now() + Duration::from_secs(10),
            )
            .unwrap();
        assert_ne!(self.later_declaration.blob_digest(), transform.digest);
        assert_eq!(read_declaration(&newer).unwrap(), transform.lineage);
        assert_eq!(
            self.later_definition
                .resolve(store, &custody, &selected, &self.later_declaration)
                .err(),
            Some(Refusal::UnboundDefinition)
        );
        // Even the genuine Definition object is insufficient without its
        // retained invocation record.
        let unstored = ConsumerDefinition {
            invocation: InvocationId {
                revision: "not-submitted".into(),
                ..definition.invocation.clone()
            },
            object: definition.object.clone(),
        };
        assert_eq!(
            unstored
                .resolve(store, &custody, &selected, &declaration)
                .err(),
            Some(Refusal::UnboundDefinition)
        );
        let wrong_locator = ArtifactRef::s3(
            declaration.workspace_id(),
            declaration.blob_digest(),
            declaration.byte_count(),
            "different-bucket",
            "different-version",
        )
        .unwrap();
        assert_eq!(
            definition
                .resolve(store, &custody, &selected, &wrong_locator)
                .err(),
            Some(Refusal::WrongTransform)
        );
        let unbound = check_unbound_policy(store, &selected, &self.later_declaration);
        assert_eq!(
            inspect(&unbound, &self.source).err(),
            Some(Refusal::UnboundDefinition)
        );
        // A genuine target-owner receipt for another target incarnation
        // cannot supply authority, nor can a digest offered as a descriptor.
        for offer in [
            historical_target::OTHER,
            blob_digest(&unchanged_descriptor).as_str(),
            ORIGINAL_CUSTODY,
        ] {
            assert_eq!(
                self.inspect(store, &selected, &self.source, artifacts, offer)
                    .err(),
                Some(Refusal::UnboundOwner)
            );
        }
        assert_eq!(
            target_fixture
                .other_reader
                .observe(store, &selected, transform, historical_target::OTHER)
                .err(),
            Some(Refusal::UnboundOwner)
        );
        assert_eq!(
            target_fixture
                .reader
                .observe(store, &later, transform, historical_target::ORIGINAL)
                .err(),
            Some(Refusal::UnboundOwner)
        );
        // Simulate loss of the held image without changing its receipt or
        // its original bytes. There is no fallback to a live or other target.
        let offline = target_fixture.image.with_file_name("offline-target-image");
        fs::rename(&target_fixture.image, &offline).unwrap();
        let missing = inspect(&selected, &self.source).unwrap();
        assert!(missing.target.is_none() && missing.preview.is_none());
        assert_eq!(missing.declaration.digest, transform.digest);
        assert_eq!(missing.source.capture, positive.source.capture);
        assert_eq!(missing.landing_schema, positive.landing_schema);
        let present = catalog::project(original_id, &positive).unwrap();
        let unknown = catalog::project(original_id, &missing).unwrap();
        assert_eq!(
            catalog::project(id, &positive),
            Err(Refusal::WrongSelection)
        );
        // This other image was independently retained and has the same
        // columns and length; placing it at the original locator still fails.
        fs::copy(&target_fixture.other_image, &target_fixture.image).unwrap();
        assert_eq!(
            inspect(&selected, &self.source).err(),
            Some(Refusal::WrongTargetVersion)
        );
        fs::remove_file(&target_fixture.image).unwrap();
        fs::rename(&offline, &target_fixture.image).unwrap();
        let offline = target_fixture
            .descriptor
            .with_file_name("offline-target-descriptor");
        fs::rename(&target_fixture.descriptor, &offline).unwrap();
        let missing_descriptor = inspect(&selected, &self.source).unwrap();
        assert!(missing_descriptor.target.is_none() && missing_descriptor.preview.is_none());
        assert_eq!(missing_descriptor.declaration.binding, transform.binding);
        fs::copy(&target_fixture.other_descriptor, &target_fixture.descriptor).unwrap();
        assert_eq!(
            inspect(&selected, &self.source).err(),
            Some(Refusal::UnboundOwner)
        );
        fs::remove_file(&target_fixture.descriptor).unwrap();
        fs::rename(&offline, &target_fixture.descriptor).unwrap();
        let restored = inspect(&selected, &self.source).unwrap();
        let restored = restored.target.unwrap();
        assert_eq!(restored.version, target.version);
        assert_eq!(restored.columns, target.columns);
        // The original object is absent even though the original Definition
        // and the later compatible event remain in the CAS. Nothing may
        // fall back to the checked-in declaration or that newer event.
        let remove = |reference: &ArtifactRef| {
            fs::remove_file(
                self.custody_root
                    .join(reference.workspace_id())
                    .join(reference.local_blob_name().unwrap()),
            )
            .unwrap();
        };
        drop(custody);
        remove(&declaration);
        assert_eq!(
            inspect(&selected, &self.source).err(),
            Some(Refusal::UnavailableDeclaration)
        );
        remove(&definition.object);
        assert_eq!(
            inspect(&selected, &self.source).err(),
            Some(Refusal::UnavailableDefinition)
        );
        let (retained_definition, retained_declaration) =
            self.owner.references(store, ORIGINAL_CUSTODY).unwrap();
        assert_eq!(retained_definition.object, definition.object);
        assert_eq!(retained_declaration, declaration);
        let consumer = store
            .read_catalog_invocation(&self.owner.consumer)
            .unwrap()
            .unwrap();
        assert!(consumer.accepted.is_none() && consumer.recovery_hold.is_none());
        for materialization in [original_id, id] {
            assert!(
                store
                    .consumed_input(selected.plan.scope(), materialization)
                    .unwrap()
                    .is_none()
            );
        }
        fs::rename(ordinary_target, &target_fixture.db).unwrap();
        assert_eq!(durable_database_bytes(&target_fixture.db), unchanged_target);
        assert_eq!(
            durable_database_bytes(&target_fixture.other_db),
            unchanged_other
        );
        assert_eq!(fs::read(&target_fixture.image).unwrap(), unchanged_image);
        assert_eq!(
            fs::read(&target_fixture.descriptor).unwrap(),
            unchanged_descriptor
        );
        println!(
            "Reopened owner-retained consumer Definition and declaration; refused byte-identical alternate receipt, substituted locator, correction, same-materialization cut 2, mixed source/target, substituted Definition, unbound policy and missing declaration/Definition"
        );
        println!(
            "Read owner-authorized historical target image with its live path offline; refused other incarnation, substituted descriptor and same-schema bytes; missing descriptor/image kept target Unknown"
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
