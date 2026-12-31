//! Required output evidence and exclusion are both invocation-wide.
#![cfg(target_os = "linux")]

use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_hold::{HoldReason, StoppedAndAssessed},
    native_task::{
        Cancellation, Completion, Fence, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        Recovery, Rejection, TaskCommands,
    },
    protected_admission::{OperationBinding, ProtectedAdmission, StableKey, WriteScope, WriteSet},
    result_bundle::{
        Coverage, EmptyOutputSlot, MaterializedOutputContract, OutputEvidence, ProposedOutcome,
        ResultBundle,
    },
};
use flow_runtime::native_worker::run_ordinary;
use flow_store::native_artifacts::unbounded_deadline;
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{CommandError, SqliteTaskStore},
};
use std::{
    fs,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    time::Instant,
};

const WS: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const LEASE_MS: u32 = 60_000;

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let parent = Path::new("/tmp/opencode");
        let parent = if parent.is_dir() {
            parent.to_path_buf()
        } else {
            std::env::temp_dir()
        }
        .canonicalize()
        .unwrap();
        for nonce in 0.. {
            let root = parent.join(format!(
                "rustflow-protected-outputs-{}-{nonce}",
                std::process::id()
            ));
            match fs::DirBuilder::new().mode(0o700).create(&root) {
                Ok(()) => return Self(root),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => (),
                Err(error) => panic!("create protected outputs fixture: {error}"),
            }
        }
        unreachable!()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

fn asset_writes(asset: &str, partition: Option<&str>) -> WriteSet {
    WriteSet::new(
        key(WS),
        &[WriteScope::Asset {
            asset: key(asset),
            partition: partition.map(key),
        }],
    )
    .unwrap()
}

fn protection(operation: &str, writes: WriteSet) -> ProtectedAdmission {
    ProtectedAdmission::new(
        OperationBinding {
            namespace: key(WS),
            operation: key(operation),
        },
        &[],
        writes,
    )
    .unwrap()
}

fn invocation(run: &str, task: &str, output_contract: String) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract,
        loss_policy: LossPolicy::Hold,
    }
}

fn slot(asset: &str, marker: &str) -> EmptyOutputSlot {
    EmptyOutputSlot {
        coordinate: format!("asset_coordinate:sha256:{}", marker.repeat(64)),
        binding: format!("asset_binding:sha256:{}", marker.repeat(64)),
        asset: asset.into(),
    }
}

fn deadline() -> Instant {
    unbounded_deadline()
}

fn materialized(cas: &LocalArtifacts, slot: &EmptyOutputSlot, bytes: &[u8]) -> OutputEvidence {
    OutputEvidence {
        coordinate: slot.coordinate.clone(),
        binding: slot.binding.clone(),
        coverage: Coverage::Materialized(
            cas.install(bytes, bytes.len() as u64, deadline()).unwrap(),
        ),
    }
}

fn proposal(
    commit: &str,
    fence: Fence,
    outputs: Vec<OutputEvidence>,
) -> (Completion, ResultBundle) {
    let bundle = ResultBundle::new(
        WS,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs,
            checks: vec![],
        },
    )
    .unwrap();
    let completion = Completion {
        commit: commit.into(),
        fence,
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    (completion, bundle)
}

#[test]
fn required_outputs_hold_and_release_together_without_allowing_a_repeat() {
    let scratch = Scratch::new();
    let db = scratch.0.join("coord.sqlite");
    let cas = LocalArtifacts::initialize(&scratch.0, WS).unwrap();
    let mut store = SqliteTaskStore::initialize(&db, WS).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let orders = slot("orders", "a");
    let totals = slot("totals", "b");
    let contract = MaterializedOutputContract::new(vec![orders.clone(), totals.clone()]).unwrap();
    let writes = contract.writes(WS).unwrap();

    // A different business operation can publish a complete bundle. Keep its exact
    // accepted versions to read while a later operation on those assets is held.
    let baseline = invocation("baseline", "publish", contract.digest());
    let baseline_admission = protection("publish-baseline", writes.clone());
    store
        .submit_protected_materialized_outputs(&baseline, &contract, &baseline_admission)
        .unwrap();
    let baseline_fence = store
        .claim_protected(&baseline.id, &worker, LEASE_MS, &baseline_admission)
        .unwrap()
        .unwrap()
        .fence;
    let original_orders = b"original orders".as_slice();
    let original_totals = b"original totals".as_slice();
    let (baseline_result, full) = proposal(
        "baseline-result",
        baseline_fence,
        vec![
            materialized(&cas, &orders, original_orders),
            materialized(&cas, &totals, original_totals),
        ],
    );
    let baseline_receipt = store
        .complete_local_materializations(&baseline_result, &full, &cas, 64, deadline())
        .unwrap();
    let pinned = store.materializations(&baseline_result.commit).unwrap();
    assert_eq!(pinned.len(), 2);

    let task = invocation("refresh", "publish", contract.digest());
    let admission = protection("publish-refresh", writes.clone());
    store
        .submit_protected_materialized_outputs(&task, &contract, &admission)
        .unwrap();
    assert!(store.claim(&task.id, &worker, LEASE_MS).unwrap().is_none());
    let subset = protection("publish-refresh", asset_writes("orders", None));
    assert!(matches!(
        store.claim_protected(&task.id, &worker, LEASE_MS, &subset),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let fence = store
        .claim_protected(&task.id, &worker, LEASE_MS, &admission)
        .unwrap()
        .unwrap()
        .fence;
    let (partial_result, partial) = proposal(
        "partial-result",
        fence.clone(),
        vec![materialized(&cas, &orders, b"refreshed orders")],
    );
    assert!(matches!(
        store.complete_local_materializations(&partial_result, &partial, &cas, 64, deadline()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        store.cancel(&task.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    drop(store);

    let mut store = SqliteTaskStore::open(&db).unwrap();
    assert!(store.lookup(&partial_result.commit).unwrap().is_none());
    assert!(
        store
            .lookup_bundle(&partial_result.commit)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .materializations(&partial_result.commit)
            .unwrap()
            .is_empty()
    );
    assert_eq!(store.pending_outcomes(10).unwrap(), ["baseline-result"]);
    let hold = store.inspect_hold(&task.id).unwrap().unwrap();
    assert_eq!(hold.summary.invocation, task.id);
    assert_eq!(hold.summary.attempt, fence.attempt);
    assert_eq!(hold.summary.reason, HoldReason::CancelledAfterAdmission);
    assert_eq!(hold.writes, writes);
    assert_eq!(hold.writes.scopes().len(), 2);

    let assessment = StoppedAndAssessed {
        deployment: store.deployment().clone(),
        hold: hold.clone(),
        actor: key("operator"),
        reason: key("fixture-destination-assessed"),
        evidence: blob_digest(b"fixture full assessment"),
    };
    let mut partial_assessment = assessment.clone();
    partial_assessment.hold.writes = asset_writes("orders", None);
    partial_assessment.evidence = blob_digest(b"fixture orders-only assessment");
    assert!(matches!(
        store.release_stopped_and_assessed(&partial_assessment, |_| panic!("subset is stale")),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(store.inspect_hold(&task.id).unwrap(), Some(hold.clone()));
    assert!(store.lookup_hold_release(&task.id).unwrap().is_none());

    let ordinary = |name| invocation("other-run", name, blob_digest(b"ordinary-return"));
    let overlaps = [ordinary("orders-writer"), ordinary("totals-writer")];
    for (candidate, asset) in overlaps.iter().zip(["orders", "totals"]) {
        store
            .submit_scoped(candidate, &asset_writes(asset, Some("today")))
            .unwrap();
        assert!(
            store
                .claim(&candidate.id, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
    }

    let mut reader = ordinary("report-reader");
    let pinned_ids = pinned.iter().map(|version| &version.id).collect::<Vec<_>>();
    reader.inputs = blob_digest(&serde_json::to_vec(&pinned_ids).unwrap());
    store
        .submit_scoped(&reader, &asset_writes("report", None))
        .unwrap();
    let read = |artifact: &ArtifactRef| cas.read_verified(artifact, 64, deadline()).unwrap();
    let accepted = run_ordinary(
        &mut store,
        &reader.id,
        &worker,
        LEASE_MS,
        |permit| {
            assert_eq!(permit.invocation.inputs, reader.inputs);
            pinned
                .iter()
                .map(|version| read(&version.artifact))
                .collect::<Vec<_>>()
        },
        serde_json::to_vec,
    )
    .unwrap()
    .unwrap();
    assert_eq!(accepted.value, [original_orders, original_totals]);
    assert_eq!(accepted.receipt.completion.status, OutcomeStatus::Succeeded);
    assert_eq!(store.inspect_hold(&task.id).unwrap(), Some(hold));
    assert_eq!(
        store.lookup(&baseline_result.commit).unwrap(),
        Some(baseline_receipt)
    );
    assert_eq!(
        store.materializations(&baseline_result.commit).unwrap(),
        pinned
    );

    // No external stop is inferred from cancellation. This fixture stands in
    // for a trusted adapter with an assessment covering the complete hold.
    let released = store
        .release_stopped_and_assessed(&assessment, |candidate| candidate == &assessment)
        .unwrap();
    let record = store.lookup_hold_release(&task.id).unwrap().unwrap();
    assert_eq!(record.hold, assessment.hold);
    assert_eq!(record.receipt, released);
    assert!(released.release_generation > released.hold_generation);
    assert!(store.inspect_hold(&task.id).unwrap().is_none());
    assert_eq!(
        store.recover_expired(&task.id).unwrap(),
        Recovery::ExclusionReleased
    );
    assert!(store.lookup(&partial_result.commit).unwrap().is_none());

    let repeat = invocation("later-run", "publish", contract.digest());
    store
        .submit_protected_materialized_outputs(&repeat, &contract, &admission)
        .unwrap();
    assert!(
        store
            .claim_protected(&repeat.id, &worker, LEASE_MS, &admission)
            .unwrap()
            .is_none()
    );
    for candidate in overlaps {
        assert!(
            store
                .claim(&candidate.id, &worker, LEASE_MS)
                .unwrap()
                .is_some()
        );
    }
}
