#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_repeat::RepeatRisk,
    native_selection::CaptureSelectionRequest,
    native_task::{
        Cancellation, Completion, EmptyCapture, Invocation, InvocationId, LossPolicy,
        MAX_DISCOVERY_PAGE, OutcomeStatus, ReadyPage, Rejection, TaskCommands,
    },
    once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
    protected_admission::{StableKey, WriteScope, WriteSet},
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
use std::{
    fs,
    num::NonZeroU64,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

const SPACE: &str = "workspace:r128:0123456789abcdef0123456789abcdef";
const LEASE_MS: u32 = 60_000;

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let parent = std::env::temp_dir().canonicalize().unwrap();
        let path = parent.join(format!(
            "flow-store-gated-once-discovery-{}-{nonce}",
            std::process::id()
        ));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }

    fn database(&self) -> PathBuf {
        self.0.join("native.sqlite")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn invocation(run: &str, task: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"pinned inputs"),
        output_contract: blob_digest(b"ordinary outcome"),
        loss_policy: LossPolicy::Hold,
    }
}

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

fn writes(asset: &str) -> WriteSet {
    WriteSet::new(
        key(SPACE),
        &[WriteScope::Asset {
            asset: key(asset),
            partition: None,
        }],
    )
    .unwrap()
}

#[track_caller]
fn assert_page(
    page: ReadyPage,
    ready: &[&InvocationId],
    scanned: u32,
    next: Option<&InvocationId>,
) {
    assert_eq!(
        page,
        ReadyPage {
            ready: ready.iter().map(|id| (*id).clone()).collect(),
            scanned,
            next: next.cloned(),
        }
    );
}

// Submit a real capture recipe from one accepted materialization so route
// isolation is checked with a positive control in each discovery stream.
fn submit_capture_recipe(store: &mut SqliteTaskStore, root: &Path, worker: &str) -> InvocationId {
    let cas = LocalArtifacts::initialize(root, SPACE).unwrap();
    let deadline = || unbounded_deadline();
    let reference = cas.install(&b"input"[..], 5, deadline()).unwrap();
    let slot = EmptyOutputSlot {
        coordinate: format!("asset_coordinate:sha256:{}", "a".repeat(64)),
        binding: format!("asset_binding:sha256:{}", "b".repeat(64)),
        asset: "source".into(),
    };
    let contract = MaterializedOutputContract::new(vec![slot.clone()]).unwrap();
    let bundle = ResultBundle::new(
        SPACE,
        ProposedOutcome::Succeeded {
            returned: None,
            checks: vec![],
            outputs: vec![OutputEvidence {
                coordinate: slot.coordinate,
                binding: slot.binding,
                coverage: Coverage::Materialized(reference),
            }],
        },
    )
    .unwrap();
    let capture = EmptyCapture {
        source: "source".into(),
        expected_revision: 0,
        next_cursor: blob_digest(b"cursor"),
        window: blob_digest(b"window"),
        schema: blob_digest(b"schema"),
    };
    let batch = Invocation {
        output_contract: contract.digest(),
        ..invocation("run", "capture-batch")
    };
    store
        .submit_capture_batch(&batch, &contract, &capture.source, 0)
        .unwrap();
    let admission = store.claim(&batch.id, worker, LEASE_MS).unwrap().unwrap();
    store
        .complete_local_capture_batch(
            &Completion {
                commit: "captured".into(),
                fence: admission.fence,
                status: OutcomeStatus::Succeeded,
                outcome: capture
                    .batch_outcome_digest(&bundle.outcome_digest())
                    .unwrap(),
            },
            &bundle,
            &capture,
            &cas,
            5,
            deadline(),
        )
        .unwrap();
    let ids: Vec<_> = store
        .materializations("captured")
        .unwrap()
        .into_iter()
        .map(|m| m.id)
        .collect();
    let recipe = invocation("run", "c-capture-recipe");
    store
        .submit_planned_gated_consumption(
            recipe.id.clone(),
            recipe.definition,
            &[],
            &CaptureSelectionRequest {
                consumer: "loader",
                target: "warehouse",
                target_incarnation: "target-v1",
                generation: NonZeroU64::MIN,
                policy: &blob_digest(b"policy"),
                source: &capture.source,
                cut: 1,
                after: 0,
                limit: 1,
                readers: &[(capture.schema, blob_digest(b"reader"))].into(),
                exact_inputs: Some(&ids),
            },
            "load",
            &writes("warehouse"),
        )
        .unwrap();
    recipe.id
}

#[test]
fn bounded_pages_advance_across_unmet_predecessors_and_isolate_routes() {
    let scratch = Scratch::new();
    let mut store = SqliteTaskStore::initialize(&scratch.database(), SPACE).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let capture = submit_capture_recipe(&mut store, &scratch.0, &worker);
    let first = invocation("run", "a-waits-for-success");
    let second = invocation("run", "b-depends-on-failure");
    let last = invocation("run", "z-ready");
    let pending = invocation("run", "d-pending");
    let failed = invocation("run", "e-failed");
    let ungated = invocation("run", "f-ungated");
    store.submit(&pending).unwrap();
    store.submit(&failed).unwrap();
    store.submit_once(&ungated, &writes("ungated")).unwrap();
    store
        .submit_planned_gated_once(&first, std::slice::from_ref(&pending.id.task), &writes("a"))
        .unwrap();
    store
        .submit_planned_gated_once(&second, std::slice::from_ref(&failed.id.task), &writes("b"))
        .unwrap();
    store.submit_gated_once(&last, &writes("z")).unwrap();
    let failure = store.claim(&failed.id, &worker, LEASE_MS).unwrap().unwrap();
    store
        .complete(&Completion {
            fence: failure.fence,
            commit: "failed".into(),
            status: OutcomeStatus::Failed,
            outcome: blob_digest(b"failed"),
        })
        .unwrap();

    assert_page(store.ready(None, 8).unwrap(), &[&pending.id], 1, None);
    assert_page(
        store.ready_planned_gated(None, 8).unwrap(),
        &[&capture],
        1,
        None,
    );

    let page = store.ready_gated_once(None, 1).unwrap();
    assert_page(page.clone(), &[], 1, Some(&first.id));
    let page = store.ready_gated_once(page.next.as_ref(), 1).unwrap();
    assert_page(page.clone(), &[], 1, Some(&second.id));
    // Neither the capture recipe, unprotected work, nor ungated once work may
    // consume a slot on this stream between b and z.
    let page = store.ready_gated_once(page.next.as_ref(), 1).unwrap();
    assert_page(page.clone(), &[&last.id], 1, Some(&last.id));
    assert_page(
        store.ready_gated_once(page.next.as_ref(), 1).unwrap(),
        &[],
        0,
        None,
    );

    let executing = store
        .claim(&pending.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_page(
        store.ready_gated_once(None, 8).unwrap(),
        &[&last.id],
        3,
        None,
    );
    store
        .complete(&Completion {
            fence: executing.fence,
            commit: "succeeded".into(),
            status: OutcomeStatus::Succeeded,
            outcome: blob_digest(b"succeeded"),
        })
        .unwrap();
    // Restart the sweep: the newly eligible ID is behind the old cursor.
    assert_page(
        store.ready_gated_once(None, 8).unwrap(),
        &[&first.id, &last.id],
        3,
        None,
    );

    for (after, limit) in [
        (None, 0),
        (None, MAX_DISCOVERY_PAGE + 1),
        (Some(&invocation("", "invalid-cursor").id), 1),
    ] {
        assert!(matches!(
            store.ready_gated_once(after, limit),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
}

#[test]
fn discovery_is_passive_and_does_not_reserve_or_authorize() {
    let scratch = Scratch::new();
    let path = scratch.database();
    let mut store = SqliteTaskStore::initialize(&path, SPACE).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let plan = invocation("run", "once");
    store.submit_gated_once(&plan, &writes("target")).unwrap();

    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    for handle in [&store, &reader] {
        assert_page(
            handle.ready_gated_once(None, 8).unwrap(),
            &[&plan.id],
            1,
            None,
        );
    }
    let sql =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let counts: (i64, i64, i64, i64) = sql
        .query_row(
            "SELECT (SELECT count(*) FROM attempt), (SELECT count(*) FROM once_guard),
                (SELECT count(*) FROM write_reservation), (SELECT highwater FROM write_generation)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap();
    assert_eq!(counts, (0, 0, 0, 0));

    let fence = store
        .reserve_gated_once(&plan.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(fence.epoch, 1);
    assert_page(reader.ready_gated_once(None, 8).unwrap(), &[], 0, None);
    let completion = Completion {
        fence: fence.clone(),
        commit: "result".into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"result"),
    };
    assert!(matches!(
        store.complete(&completion),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
    store.complete(&completion).unwrap();
}

#[test]
fn named_once_recovery_is_filtered_but_not_spent_by_discovery() {
    let scratch = Scratch::new();
    let mut store = SqliteTaskStore::initialize(&scratch.database(), SPACE).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let original = invocation("original", "once");
    let replacement = invocation("replacement", "once");
    let unrelated = invocation("unrelated", "once");
    let scope = writes("target");
    store.submit_gated_once(&original, &scope).unwrap();
    let fence = store
        .reserve_gated_once(&original.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
    assert_eq!(
        store.cancel(&original.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    store
        .submit_planned_gated_once(&replacement, &[], &scope)
        .unwrap();
    store
        .submit_gated_once(&unrelated, &writes("other"))
        .unwrap();
    // Discovery is a candidate scan, not a check for overlapping guards or holds.
    assert_page(
        store.ready_gated_once(None, 1).unwrap(),
        &[&replacement.id],
        1,
        Some(&replacement.id),
    );
    let decision = OnceRecoveryRequest {
        authority: store.deployment().clone(),
        original: store.inspect_hold(&original.id).unwrap().unwrap(),
        replacement: replacement.id.clone(),
        actor: key("operator"),
        reason: key("fixture-recovery"),
        action: OnceRecoveryAction::DeliberateRepeat {
            risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        },
    };
    assert!(store.record_once_recovery(&decision).unwrap());
    let page = store.ready_gated_once(None, 1).unwrap();
    assert_page(page.clone(), &[], 1, Some(&replacement.id));
    assert_page(
        store.ready_gated_once(page.next.as_ref(), 8).unwrap(),
        &[&unrelated.id],
        1,
        None,
    );
    assert_eq!(
        store.lookup_once_recovery(&original.id).unwrap(),
        Some(decision.clone())
    );
    assert_eq!(
        store.inspect_hold(&original.id).unwrap(),
        Some(decision.original.clone())
    );
    assert!(
        store
            .reserve_gated_once(&replacement.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .reserve_once_recovery(&decision, &worker, LEASE_MS)
            .unwrap()
            .is_some()
    );
}

#[test]
fn discovery_requires_active_current_incarnation() {
    let scratch = Scratch::new();
    let path = scratch.database();
    let mut source = SqliteTaskStore::initialize(&path, SPACE).unwrap();
    let plan = invocation("run", "once");
    source.submit_gated_once(&plan, &writes("target")).unwrap();
    assert_page(
        source.ready_gated_once(None, 8).unwrap(),
        &[&plan.id],
        1,
        None,
    );

    source.deactivate().unwrap();
    let copied_path = scratch.0.join("restored.sqlite");
    let mut original_handle = SqliteTaskStore::restore_inactive(&path, &copied_path).unwrap();
    assert!(matches!(
        original_handle.ready_gated_once(None, 8),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let previous = original_handle.deployment().clone();
    assert_ne!(original_handle.activate_restored().unwrap(), previous);
    assert!(matches!(
        original_handle.ready_gated_once(None, 8),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let current = SqliteTaskStore::open_read_only(&copied_path).unwrap();
    assert_page(
        current.ready_gated_once(None, 8).unwrap(),
        &[&plan.id],
        1,
        None,
    );
}
