//! R32 regrouping cases on native SQLite: a previously admitted protected
//! input B1 is regrouped with B2 (P33) under a fresh run, group and operation
//! (W25). B1's retained consumer/input application key refuses every such
//! candidate while B1 is held, after the operator releases exclusion without
//! repeat permission, after a successful or empty completion, and after
//! reopen. B2 alone, a corrected B1 version and an explicitly authorized
//! reprocessing generation remain distinct applications. Refused candidates
//! are also offered to the trusted ordinary worker entry point, whose body
//! must not run.
#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_hold::{ExclusionReleaseSelection, HoldDetails, HoldReason},
    native_task::{
        Admission, Cancellation, Completion, Fence, Invocation, InvocationId, LossPolicy,
        OutcomeStatus, Receipt, Recovery, TaskCommands,
    },
    protected_admission::{
        ApplicationBinding, ExactInputVersion, InputVersionKind, OperationBinding,
        ProtectedAdmission, RepeatConflict, StableKey, WriteScope, WriteSet,
    },
};
use flow_runtime::native_worker::run_ordinary;
use flow_store::native_task::SqliteTaskStore;
use std::{
    convert::Infallible, fs, num::NonZeroU64, os::unix::fs::DirBuilderExt, path::PathBuf, thread,
    time::Duration,
};

const SPACE: &str = "regroup-cases";
const LEASE_MS: u32 = 60_000;
/// Short enough to lapse during `expire()`.
const LOST_LEASE_MS: u32 = 250;

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let preferred = PathBuf::from("/tmp/opencode");
        let parent = if preferred.is_dir() {
            preferred
        } else {
            std::env::temp_dir()
        };
        for nonce in 0.. {
            let path = parent.join(format!(
                "rustflow-regroup-cases-{}-{nonce}",
                std::process::id()
            ));
            match fs::DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => return Self(path),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
                Err(e) => panic!("create regroup fixture: {e}"),
            }
        }
        unreachable!()
    }

    fn db(&self) -> PathBuf {
        self.0.join("native.sqlite")
    }

    fn initialize(&self) -> SqliteTaskStore {
        SqliteTaskStore::initialize(&self.db(), SPACE).unwrap()
    }

    fn reopen(&self) -> SqliteTaskStore {
        SqliteTaskStore::open(&self.db()).unwrap()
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

/// One accepted batch applied by the stable warehouse consumer.
fn batch(version: &str, generation: u64) -> ApplicationBinding {
    ApplicationBinding {
        namespace: key(SPACE),
        consumer: key("warehouse-orders-loader"),
        processing_generation: NonZeroU64::new(generation).unwrap(),
        input: ExactInputVersion::new(InputVersionKind::AcceptedBatch, version).unwrap(),
    }
}

fn b1() -> ApplicationBinding {
    batch("orders:b1-v1", 1)
}

fn b2() -> ApplicationBinding {
    batch("orders:b2-v1", 1)
}

fn target(name: &str) -> WriteSet {
    WriteSet::new(key(SPACE), &[WriteScope::Resource(key(name))]).unwrap()
}

/// The production target that the original B1 load writes.
const WAREHOUSE: &str = "warehouse-orders";

fn load(operation: &str, inputs: &[ApplicationBinding], writes: &str) -> ProtectedAdmission {
    ProtectedAdmission::new(
        OperationBinding {
            namespace: key(SPACE),
            operation: key(operation),
        },
        inputs,
        target(writes),
    )
    .unwrap()
}

/// Every candidate is a fresh run with an edited definition and task name, so
/// no run, invocation, revision or group identity matches the original.
fn invocation(run: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: format!("{run}-rev"),
            task: format!("{run}-task"),
        },
        definition: blob_digest(run.as_bytes()),
        inputs: blob_digest(format!("{run}-inputs").as_bytes()),
        output_contract: blob_digest(b"warehouse-load-outcome"),
        loss_policy: LossPolicy::Hold,
    }
}

struct Candidate {
    label: &'static str,
    task: Invocation,
    admission: ProtectedAdmission,
}

fn candidate(
    label: &'static str,
    operation: &str,
    inputs: &[ApplicationBinding],
    writes: &str,
) -> Candidate {
    Candidate {
        label,
        task: invocation(label),
        admission: load(operation, inputs, writes),
    }
}

/// Fresh group/operation identities that still contain B1 at generation 1.
/// The `*-elsewhere` candidates declare a nonoverlapping resource so that the
/// application key, not write-scope overlap, is the only reason to refuse them.
fn regrouped() -> Vec<Candidate> {
    vec![
        candidate("regroup-b1-b2", "merge-b1-b2", &[b1(), b2()], WAREHOUSE),
        candidate(
            "regroup-b2-b1-elsewhere",
            "merge-b2-b1-shadow",
            &[b2(), b1()],
            "warehouse-shadow",
        ),
        candidate(
            "b1-new-operation-elsewhere",
            "merge-b1-again",
            &[b1()],
            "warehouse-shadow-2",
        ),
        // The original operation over different inputs is not a repeat permit.
        candidate(
            "same-operation-b2-elsewhere",
            "merge-b1",
            &[b2()],
            "warehouse-shadow-3",
        ),
    ]
}

fn submit_all(store: &mut SqliteTaskStore, candidates: &[Candidate]) {
    for c in candidates {
        store.submit_protected(&c.task, &c.admission).unwrap();
    }
}

fn no_body(_: &Admission) {
    panic!("a refused regrouped candidate ran user work");
}

fn no_prepare(_: &()) -> Result<Vec<u8>, Infallible> {
    panic!("a refused regrouped candidate prepared an outcome");
}

/// No route admits a candidate, and the model explains which retained key
/// refuses it. Only the protected claim can admit it, so it is tried twice.
fn refused(
    store: &mut SqliteTaskStore,
    original: &ProtectedAdmission,
    candidates: &[Candidate],
    worker: &str,
) {
    let ready = store.ready(None, 100).unwrap().ready;
    for c in candidates {
        let expected = if c.admission.operation() == original.operation() {
            RepeatConflict::Operation
        } else {
            RepeatConflict::Application
        };
        assert_eq!(
            c.admission.repeat_conflict(original),
            Some(expected),
            "{}",
            c.label
        );
        assert!(
            !ready.contains(&c.task.id),
            "{} offered as ordinary work",
            c.label
        );
        for _ in 0..2 {
            assert!(
                store
                    .claim_protected(&c.task.id, worker, LEASE_MS, &c.admission)
                    .unwrap()
                    .is_none(),
                "{} admitted",
                c.label
            );
        }
        assert!(store.claim(&c.task.id, worker, LEASE_MS).unwrap().is_none());
        assert!(
            run_ordinary(store, &c.task.id, worker, LEASE_MS, no_body, no_prepare)
                .unwrap()
                .is_none()
        );
    }
}

fn original_not_redispatched(
    store: &mut SqliteTaskStore,
    task: &Invocation,
    admission: &ProtectedAdmission,
    worker: &str,
) {
    assert!(
        store
            .claim_protected(&task.id, worker, LEASE_MS, admission)
            .unwrap()
            .is_none()
    );
    assert!(store.claim(&task.id, worker, LEASE_MS).unwrap().is_none());
    assert!(!store.ready(None, 100).unwrap().ready.contains(&task.id));
}

fn succeed(store: &mut SqliteTaskStore, fence: Fence, commit: &str, outcome: &[u8]) -> Receipt {
    let completion = Completion {
        fence,
        commit: commit.into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(outcome),
    };
    let receipt = store.complete(&completion).unwrap();
    assert_eq!(receipt.completion, completion);
    receipt
}

/// Admit and complete a distinct application on the given target.
fn admitted(store: &mut SqliteTaskStore, c: &Candidate, worker: &str) -> Receipt {
    store.submit_protected(&c.task, &c.admission).unwrap();
    let fence = store
        .claim_protected(&c.task.id, worker, LEASE_MS, &c.admission)
        .unwrap()
        .unwrap_or_else(|| panic!("{} refused", c.label))
        .fence;
    succeed(store, fence, c.label, c.label.as_bytes())
}

fn expire() {
    thread::sleep(Duration::from_millis(u64::from(LOST_LEASE_MS) + 150));
}

fn lose_lease(
    store: &mut SqliteTaskStore,
    task: &Invocation,
    admission: &ProtectedAdmission,
    worker: &str,
) -> (Fence, HoldDetails) {
    store.submit_protected(task, admission).unwrap();
    let fence = store
        .claim_protected(&task.id, worker, LOST_LEASE_MS, admission)
        .unwrap()
        .unwrap()
        .fence;
    assert_eq!(fence.epoch, 1);
    expire();
    assert!(store.expired(100).unwrap().contains(&task.id));
    assert_eq!(store.recover_expired(&task.id).unwrap(), Recovery::Held);
    let hold = store.inspect_hold(&task.id).unwrap().unwrap();
    assert_eq!(hold.summary.attempt, fence.attempt);
    assert_eq!(hold.summary.reason, HoldReason::PriorDispatchUnresolved);
    assert_eq!(&hold.writes, admission.writes());
    assert!(store.renew(&fence, LEASE_MS).is_err());
    (fence, hold)
}

/// P33 and W25 with an unresolved prior dispatch: admit {B1}, lose the lease
/// after possible dispatch, then request B1 regrouped with B2 under fresh
/// runs, groups and operations. While held, after reopen, and after an
/// exclusion-only release, B1's application key refuses every candidate.
/// Unrelated work proceeds while held; B2 alone, a corrected B1 version and an
/// explicitly authorized reprocessing generation are distinct applications.
#[test]
fn held_b1_regrouped_with_b2_is_refused_before_and_after_exclusion_release() {
    let scratch = Scratch::new();
    let mut store = scratch.initialize();
    let lost = store.register_worker("lost-worker").unwrap();
    let worker = store.register_worker("fresh-worker").unwrap();
    let original = invocation("original-b1");
    let o1 = load("merge-b1", &[b1()], WAREHOUSE);
    let (fence, hold) = lose_lease(&mut store, &original, &o1, &lost);

    let candidates = regrouped();
    submit_all(&mut store, &candidates);
    refused(&mut store, &o1, &candidates, &worker);
    original_not_redispatched(&mut store, &original, &o1, &worker);
    // Unrelated safe work: a different batch on a different target.
    let independent = candidate(
        "independent-b3",
        "merge-b3",
        &[batch("orders:b3-v1", 1)],
        "warehouse-b3",
    );
    let independent_receipt = admitted(&mut store, &independent, &worker);
    // Cancellation keeps the hold; it is not a release or a repeat permit.
    assert_eq!(
        store.cancel(&original.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let cancelled = store.inspect_hold(&original.id).unwrap().unwrap();
    assert_eq!(
        cancelled.summary.reason,
        HoldReason::CancelledAfterAdmission
    );
    assert_eq!(cancelled.summary.attempt, hold.summary.attempt);
    assert_eq!(cancelled.summary.generation, hold.summary.generation);
    assert_eq!(cancelled.writes, hold.writes);
    let hold = cancelled;

    drop(store);
    let mut store = scratch.reopen();
    let restarted = store.register_worker("restarted-worker").unwrap();
    assert_eq!(store.recover_expired(&original.id).unwrap(), Recovery::Held);
    assert_eq!(
        store.inspect_hold(&original.id).unwrap(),
        Some(hold.clone())
    );
    refused(&mut store, &o1, &candidates, &restarted);
    original_not_redispatched(&mut store, &original, &o1, &restarted);

    let selection = ExclusionReleaseSelection {
        authority: store.deployment().clone(),
        invocation: original.id.clone(),
        attempt: key(&fence.attempt),
        hold_generation: hold.summary.generation,
        actor: key("operator"),
        reason: key("retire-without-repeat"),
    };
    let record = store.release_without_repeat(&selection).unwrap();
    assert_eq!(record.hold, hold);
    let after_release = |store: &mut SqliteTaskStore, worker: &str| {
        assert!(store.inspect_hold(&original.id).unwrap().is_none());
        assert_eq!(
            store.lookup_exclusion_release(&original.id).unwrap(),
            Some(record.clone())
        );
        assert_eq!(store.lookup_once_recovery(&original.id).unwrap(), None);
        assert_eq!(
            store.recover_expired(&original.id).unwrap(),
            Recovery::ExclusionReleased
        );
        // The warehouse write exclusion is gone, so only B1's retained
        // application key (or the original operation key) refuses these.
        refused(store, &o1, &candidates, worker);
        original_not_redispatched(store, &original, &o1, worker);
    };
    after_release(&mut store, &restarted);
    drop(store);
    let mut store = scratch.reopen();
    let worker = store.register_worker("after-release-worker").unwrap();
    after_release(&mut store, &worker);

    // Distinct applications proceed on the released production target.
    let b2_only = candidate("b2-only", "merge-b2", &[b2()], WAREHOUSE);
    let corrected = candidate(
        "corrected-b1-v2",
        "merge-b1-v2",
        &[batch("orders:b1-v2", 1)],
        WAREHOUSE,
    );
    let reprocess = candidate(
        "reprocess-b1-generation-2",
        "reprocess-b1-g2",
        &[batch("orders:b1-v1", 2)],
        WAREHOUSE,
    );
    for c in [&b2_only, &corrected, &reprocess] {
        assert_eq!(c.admission.repeat_conflict(&o1), None, "{}", c.label);
        admitted(&mut store, c, &worker);
    }
    refused(&mut store, &o1, &candidates, &worker);
    assert_eq!(
        store.lookup("independent-b3").unwrap(),
        Some(independent_receipt)
    );
    assert_eq!(
        store.recover_expired(&original.id).unwrap(),
        Recovery::ExclusionReleased
    );
    println!(
        "{}",
        serde_json::json!({
            "case": "R32-P33+R32-W25", "backend": "sqlite", "prior": "held-then-released",
            "held_attempt": fence.attempt, "hold_generation": hold.summary.generation,
            "release_generation": record.receipt.release_generation,
            "regrouped_candidates_refused": candidates.len(), "regrouped_bodies_run": 0,
            "independent_while_held": true, "distinct_applications_admitted": 3,
        })
    );
}

/// P33 and W25 after a successful (non-empty or empty) B1 outcome: success
/// releases exclusion but retains the application key, so regrouping B1 with
/// B2 under a fresh run, group and operation cannot repeat B1.
#[test]
fn completed_b1_regrouped_with_b2_is_refused_and_b2_proceeds() {
    for outcome in [&b"rows=42"[..], &b""[..]] {
        let scratch = Scratch::new();
        let mut store = scratch.initialize();
        let worker = store.register_worker("worker").unwrap();
        let original = invocation("original-b1");
        let o1 = load("merge-b1", &[b1()], WAREHOUSE);
        store.submit_protected(&original, &o1).unwrap();
        let fence = store
            .claim_protected(&original.id, &worker, LEASE_MS, &o1)
            .unwrap()
            .unwrap()
            .fence;
        let receipt = succeed(&mut store, fence, "original-b1", outcome);
        assert!(store.inspect_hold(&original.id).unwrap().is_none());

        let candidates = regrouped();
        submit_all(&mut store, &candidates);
        refused(&mut store, &o1, &candidates, &worker);
        original_not_redispatched(&mut store, &original, &o1, &worker);
        assert_eq!(
            store.recover_expired(&original.id).unwrap(),
            Recovery::NotExpired
        );
        assert_eq!(
            store.cancel(&original.id).unwrap(),
            Cancellation::AlreadyAccepted
        );

        drop(store);
        let mut store = scratch.reopen();
        let worker = store.register_worker("restarted-worker").unwrap();
        refused(&mut store, &o1, &candidates, &worker);
        original_not_redispatched(&mut store, &original, &o1, &worker);
        let b2_only = candidate("b2-only", "merge-b2", &[b2()], WAREHOUSE);
        admitted(&mut store, &b2_only, &worker);
        let reprocess = candidate(
            "reprocess-b1-generation-2",
            "reprocess-b1-g2",
            &[batch("orders:b1-v1", 2)],
            WAREHOUSE,
        );
        admitted(&mut store, &reprocess, &worker);
        refused(&mut store, &o1, &candidates, &worker);
        assert_eq!(store.lookup("original-b1").unwrap(), Some(receipt));
        println!(
            "{}",
            serde_json::json!({
                "case": "R32-P33+R32-W25", "backend": "sqlite", "prior": "succeeded",
                "empty_outcome": outcome.is_empty(),
                "regrouped_candidates_refused": candidates.len(), "regrouped_bodies_run": 0,
                "b2_only_admitted": true, "reprocessing_generation_admitted": true,
            })
        );
    }
}
