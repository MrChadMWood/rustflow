//! Trusted fixture caller of the ordinary native claim and capture completion.
use super::*;
use flow_model::{
    native_task::{
        Admission, Cancellation, Completion, Fence, Invocation, InvocationId, LossPolicy,
        OutcomeStatus, Rejection,
    },
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use flow_store::native_task::CommandError;

const READER: &[u8] = b"fixture-admitted-order-source-reader-v1";
const COMMIT: &str = "ordinary-order-poll-accepted";
const EXACT_ROWS: &[u8] = br#"[{"seq":1,"order":"A-17","quantity":2}]"#;

struct PollPlan<'a> {
    head: Checkpoint,
    snapshot_pin: &'a str,
    after: u64,
    through: u64,
}

struct AttemptObservation {
    fence: Fence,
    observed: Completed,
}

impl AttemptObservation {
    fn completion(&self, commit: &str, bundle: &ResultBundle) -> Completion {
        Completion {
            fence: self.fence.clone(),
            commit: commit.into(),
            status: OutcomeStatus::Succeeded,
            outcome: self
                .observed
                .capture
                .batch_outcome_digest(&bundle.outcome_digest())
                .unwrap(),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum HandoffRefusal {
    AdmissionMismatch,
    Observation(Refusal),
}

impl PollPlan<'_> {
    fn inputs(&self, id: &InvocationId) -> String {
        blob_digest(
            &serde_json::to_vec(&(
                "fixture-order-poll-plan-v1",
                id,
                STREAM,
                self.head.revision,
                &self.head.cursor,
                self.after,
                self.through,
                self.snapshot_pin,
            ))
            .unwrap(),
        )
    }

    fn read_for(
        &self,
        admission: &Admission,
        file: &Path,
    ) -> Result<AttemptObservation, HandoffRefusal> {
        let invocation = &admission.invocation;
        if invocation.id != admission.fence.invocation
            || invocation.definition != blob_digest(READER)
            || invocation.inputs != self.inputs(&invocation.id)
        {
            return Err(HandoffRefusal::AdmissionMismatch);
        }
        let observed = observe(
            file,
            self.snapshot_pin,
            &self.head,
            self.after,
            self.through,
        )
        .map_err(HandoffRefusal::Observation)?;
        Ok(AttemptObservation {
            fence: admission.fence.clone(),
            observed,
        })
    }
}

#[test]
fn admitted_ordinary_attempt_accepts_exact_observation() {
    let parent = std::env::temp_dir().canonicalize().unwrap();
    let root = Scratch(parent.join(format!(
        "rf-ordinary-source-observation-{}",
        std::process::id()
    )));
    fs::DirBuilder::new().mode(0o700).create(&root.0).unwrap();
    let db = root.0.join("native.sqlite");
    let cas = root.0.join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas).unwrap();
    let artifacts = LocalArtifacts::initialize(&cas, NAMESPACE).unwrap();
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let source = root.0.join("source.json");
    let pin = blob_digest(ORIGINAL);
    let plan = PollPlan {
        head: store.checkpoint(STREAM).unwrap(),
        snapshot_pin: &pin,
        after: 0,
        through: 1,
    };
    let landing = |asset: &str| EmptyOutputSlot {
        coordinate: format!("asset_coordinate:{}", blob_digest(asset.as_bytes())),
        binding: format!("asset_binding:{}", blob_digest(READER)),
        asset: asset.into(),
    };
    let slot = landing("ordinary-order-landing");
    let outputs = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let invocation = |task: &str, outputs: &MaterializedOutputContract| {
        let id = InvocationId {
            run: "ordinary-orders".into(),
            revision: "v1".into(),
            task: task.into(),
        };
        Invocation {
            inputs: plan.inputs(&id),
            id,
            definition: blob_digest(READER),
            output_contract: outputs.digest(),
            loss_policy: LossPolicy::Hold,
        }
    };
    let task = invocation("extract", &outputs);
    store
        .submit_capture_batch(&task, &outputs, STREAM, plan.head.revision)
        .unwrap();
    assert_eq!(
        store.ready(None, 1).unwrap().ready,
        std::slice::from_ref(&task.id)
    );
    let worker = store.register_worker("ordinary-reader").unwrap();
    let admitted = store.claim(&task.id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(admitted.invocation, task);

    // Cancel an actual admitted task without releasing its held write scope.
    // It has its own landing slot so the hold cannot block the positive task.
    let stale_slot = landing("cancelled-order-landing");
    let stale_outputs = MaterializedOutputContract::new(vec![stale_slot.clone()]).unwrap();
    let stale_task = invocation("cancelled", &stale_outputs);
    store
        .submit_capture_batch(&stale_task, &stale_outputs, STREAM, plan.head.revision)
        .unwrap();
    let cancelled = store
        .claim(&stale_task.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(
        store.cancel(&stale_task.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let unchanged = durable_database_bytes(&db);

    // Same stream, columns and sealed interval, different content.
    let changed = String::from_utf8(ORIGINAL.to_vec())
        .unwrap()
        .replace("\"quantity\":2", "\"quantity\":9");
    let changed_pin = blob_digest(changed.as_bytes());
    fs::write(&source, changed).unwrap();
    assert_eq!(
        plan.read_for(&admitted, &source).err(),
        Some(HandoffRefusal::Observation(Refusal::SnapshotSubstitution))
    );
    let substituted_plan = PollPlan {
        head: plan.head.clone(),
        snapshot_pin: &changed_pin,
        ..plan
    };
    assert_eq!(
        substituted_plan.read_for(&admitted, &source).err(),
        Some(HandoffRefusal::AdmissionMismatch)
    );
    fs::remove_file(&source).unwrap();
    assert_eq!(
        plan.read_for(&admitted, &source).err(),
        Some(HandoffRefusal::Observation(Refusal::Read(
            io::ErrorKind::NotFound
        )))
    );
    assert_eq!(store.checkpoint(STREAM).unwrap(), plan.head);
    assert!(store.lookup(COMMIT).unwrap().is_none());
    assert!(store.pending_outcomes(2).unwrap().is_empty());
    assert_eq!(durable_database_bytes(&db), unchanged);

    fs::write(&source, ORIGINAL).unwrap();
    let observation = plan.read_for(&admitted, &source).unwrap();
    let late = plan.read_for(&cancelled, &source).unwrap();
    let rows = observation.observed.rows.as_deref().unwrap().as_bytes();
    assert_eq!(rows, EXACT_ROWS);
    let deadline = || Instant::now() + Duration::from_secs(5);
    let artifact = artifacts
        .install(rows, rows.len() as u64, deadline())
        .unwrap();
    let bundle_for = |slot: EmptyOutputSlot| {
        ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: None,
                checks: vec![],
                outputs: vec![OutputEvidence {
                    coordinate: slot.coordinate,
                    binding: slot.binding,
                    coverage: Coverage::Materialized(artifact.clone()),
                }],
            },
        )
        .unwrap()
    };
    let stale_bundle = bundle_for(stale_slot);
    let bundle = bundle_for(slot);
    let completion = observation.completion(COMMIT, &bundle);
    let capture = observation.observed.capture;
    assert_eq!(
        late.observed.rows.as_deref(),
        observation.observed.rows.as_deref()
    );
    let stale_attempt = late.completion("ordinary-order-poll-cancelled", &stale_bundle);
    assert!(matches!(
        store.complete_local_capture_batch(
            &stale_attempt,
            &stale_bundle,
            &late.observed.capture,
            &artifacts,
            LIMIT,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(durable_database_bytes(&db), unchanged);
    let receipt = store
        .complete_local_capture_batch(
            &completion,
            &bundle,
            &capture,
            &artifacts,
            LIMIT,
            deadline(),
        )
        .unwrap();
    assert_eq!(receipt.completion, completion);
    assert_eq!(
        store.checkpoint(STREAM).unwrap(),
        Checkpoint {
            revision: 1,
            cursor: Some(cursor(1))
        }
    );

    // Even an active ordinary attempt with the same bound predecessor cannot
    // publish a fresh result at that cut once the original attempt has won.
    let loser = invocation("old-predecessor", &outputs);
    store
        .submit_capture_batch(&loser, &outputs, STREAM, plan.head.revision)
        .unwrap();
    let loser = store.claim(&loser.id, &worker, 60_000).unwrap().unwrap();
    let stale_source = Completion {
        fence: loser.fence,
        commit: "ordinary-order-poll-stale-predecessor".into(),
        ..completion.clone()
    };
    let unchanged = durable_database_bytes(&db);
    assert!(matches!(
        store.complete_local_capture_batch(
            &stale_source,
            &bundle,
            &capture,
            &artifacts,
            LIMIT,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(store.lookup(&stale_source.commit).unwrap().is_none());
    assert_eq!(durable_database_bytes(&db), unchanged);

    fs::remove_file(&source).unwrap();
    drop(store);
    let mut store = SqliteTaskStore::open(&db).unwrap();
    let unchanged = durable_database_bytes(&db);
    assert_eq!(
        store
            .complete_local_capture_batch(
                &completion,
                &bundle,
                &capture,
                &artifacts,
                LIMIT,
                deadline()
            )
            .unwrap(),
        receipt
    );
    let changed_capture = EmptyCapture {
        window: blob_digest(b"substituted window"),
        ..capture.clone()
    };
    let changed_completion = Completion {
        outcome: changed_capture
            .batch_outcome_digest(&bundle.outcome_digest())
            .unwrap(),
        ..completion.clone()
    };
    let swapped_fence = Completion {
        fence: stale_attempt.fence,
        ..completion.clone()
    };
    for (command, evidence) in [
        (&swapped_fence, &capture),
        (&changed_completion, &changed_capture),
    ] {
        assert!(matches!(
            store.complete_local_capture_batch(
                command,
                &bundle,
                evidence,
                &artifacts,
                LIMIT,
                deadline()
            ),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    assert_eq!(reader.lookup(COMMIT).unwrap(), Some(receipt));
    assert_eq!(reader.lookup_bundle(COMMIT).unwrap(), Some(bundle));
    let page = reader
        .capture_batches(STREAM, 1, plan.head.revision, 1)
        .unwrap();
    let [batch] = page.batches.as_slice() else {
        panic!("expected exactly one accepted capture");
    };
    assert_eq!(batch.commit, COMMIT);
    assert_eq!(batch.capture, capture);
    assert_eq!(batch.capture.expected_revision, plan.head.revision);
    assert_eq!(batch.capture.schema, schema(&V1));
    let [landing] = batch.materializations.as_slice() else {
        panic!("expected exactly one accepted landing artifact");
    };
    assert_eq!(landing.artifact, artifact);
    assert_eq!(
        artifacts
            .read_verified(&landing.artifact, LIMIT, deadline())
            .unwrap(),
        EXACT_ROWS
    );
    assert_eq!(reader.pending_outcomes(2).unwrap(), [COMMIT]);
    assert_eq!(durable_database_bytes(&db), unchanged);
}
