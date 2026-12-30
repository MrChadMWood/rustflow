//! R32 once-only protocol cases on native SQLite: worker lease loss (P29),
//! new runs and backfills over a held scope (P30), a completed once-only scope
//! requested again (P31/W19), and exclusion release without repeat permission
//! (P32/W20). Every refused dispatch is also exercised through the trusted
//! runtime worker entry points, whose bodies must not run.
#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_hold::{ExclusionReleaseSelection, HoldDetails, HoldReason},
    native_repeat::RepeatRisk,
    native_task::{
        Cancellation, Completion, Fence, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        Receipt, Recovery, Rejection, TaskCommands,
    },
    once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
    protected_admission::{OperationBinding, ProtectedAdmission, StableKey, WriteScope, WriteSet},
};
use flow_runtime::native_worker::{GatedOncePlan, run_gated_once, run_once_replacement};
use flow_store::native_task::{CommandError, SqliteTaskStore, StoreClock};
use std::{cell::OnceCell, convert::Infallible, fs, os::unix::fs::DirBuilderExt, path::PathBuf};

const SPACE: &str = "once-only-cases";
const LEASE_MS: u32 = 60_000;
/// The lease that `Scratch::expire` moves the store clock past.
const LOST_LEASE_MS: u32 = 250;

/// One store file whose every connection shares a frozen clock: a lease lapses
/// only where `expire` moves time past it, never because a loaded host was slow
/// between a reservation and its dispatch authorization.
struct Scratch(PathBuf, OnceCell<StoreClock>);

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
                "rustflow-once-only-cases-{}-{nonce}",
                std::process::id()
            ));
            match fs::DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => return Self(path, OnceCell::new()),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
                Err(e) => panic!("create once-only fixture: {e}"),
            }
        }
        unreachable!()
    }

    fn db(&self) -> PathBuf {
        self.0.join("native.sqlite")
    }

    fn initialize(&self) -> SqliteTaskStore {
        let store = SqliteTaskStore::initialize(&self.db(), SPACE).unwrap();
        assert!(self.1.set(StoreClock::freeze(&store)).is_ok());
        store
    }

    fn reopen(&self) -> SqliteTaskStore {
        let store = SqliteTaskStore::open(&self.db()).unwrap();
        self.clock().hold(&store);
        store
    }

    fn clock(&self) -> &StoreClock {
        self.1.get().expect("initialized store")
    }

    /// Move every connection's clock past a lease of `LOST_LEASE_MS`.
    fn expire(&self) {
        let clock = self.clock();
        clock.advance_to(clock.now() + i64::from(LOST_LEASE_MS) + 1);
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

fn orders(partition: Option<&str>) -> WriteScope {
    WriteScope::Asset {
        asset: key("orders"),
        partition: partition.map(key),
    }
}

fn export() -> WriteScope {
    WriteScope::Resource(key("export"))
}

fn writes(scopes: &[WriteScope]) -> WriteSet {
    WriteSet::new(key(SPACE), scopes).unwrap()
}

/// The original once-only declaration: one partition plus an ancillary resource.
fn original_writes() -> WriteSet {
    writes(&[orders(Some("2026-12-01")), export()])
}

fn operation(name: &str, writes: WriteSet) -> ProtectedAdmission {
    ProtectedAdmission::new(
        OperationBinding {
            namespace: key(SPACE),
            operation: key(name),
        },
        &[],
        writes,
    )
    .unwrap()
}

/// Same business definition and pinned inputs under a different run identity.
fn invocation(run: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: "load-orders".into(),
        },
        definition: blob_digest(b"load-orders-definition"),
        inputs: blob_digest(b"orders-2026-12-01"),
        output_contract: blob_digest(b"ordinary-outcome"),
        loss_policy: LossPolicy::Hold,
    }
}

/// A fresh run with an edited definition, revision and task name.
fn edited(run: &str) -> Invocation {
    let mut changed = invocation(run);
    changed.id.revision = "edited-rev".into();
    changed.id.task = "renamed-load".into();
    changed.definition = blob_digest(run.as_bytes());
    changed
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

fn no_body(_: &Fence) {
    panic!("a refused once-only dispatch ran user work");
}

fn no_prepare(_: &()) -> Result<Vec<u8>, Infallible> {
    panic!("a refused once-only dispatch prepared an outcome");
}

/// Exercise the trusted gated worker seam for a queued gated once-only task.
fn gated_worker_refuses(
    store: &mut SqliteTaskStore,
    task: &Invocation,
    scopes: &WriteSet,
    worker: &str,
) {
    let plan = GatedOncePlan::recover(store, task, &[], scopes)
        .unwrap()
        .expect("exact trusted pins");
    assert!(
        run_gated_once(
            store,
            &plan,
            worker,
            LEASE_MS,
            |_| true,
            no_body,
            no_prepare
        )
        .unwrap()
        .is_none()
    );
}

/// Ordinary discovery never offers once-only work. Gated discovery is only a
/// hint and may list a guard-blocked candidate; `gated_worker_refuses` proves
/// that the worker's reservation still refuses it before any body runs.
fn not_discovered(store: &SqliteTaskStore, ids: &[&InvocationId]) {
    let ready = store.ready(None, 100).unwrap().ready;
    for id in ids {
        assert!(!ready.contains(id), "{id:?} offered as ordinary work");
    }
}

#[derive(Clone, Copy, Debug)]
enum Route {
    /// `claim_once`: admission is dispatch.
    Ungated,
    /// `reserve_gated_once` then a committed dispatch authorization.
    GatedAuthorized,
}

/// Admit the original, lose its lease, and require the conservative hold.
fn admit_and_lose_lease(
    scratch: &Scratch,
    store: &mut SqliteTaskStore,
    route: Route,
    original: &Invocation,
    scopes: &WriteSet,
    worker: &str,
) -> (Fence, HoldDetails) {
    let fence = match route {
        Route::Ungated => {
            store.submit_once(original, scopes).unwrap();
            store
                .claim_once(&original.id, worker, LOST_LEASE_MS)
                .unwrap()
                .unwrap()
                .fence
        }
        Route::GatedAuthorized => {
            store.submit_gated_once(original, scopes).unwrap();
            let fence = store
                .reserve_gated_once(&original.id, worker, LOST_LEASE_MS)
                .unwrap()
                .unwrap();
            assert!(store.authorize_gated_dispatch(&fence).unwrap());
            fence
        }
    };
    assert_eq!(fence.epoch, 1);
    scratch.expire();
    assert!(store.expired(100).unwrap().contains(&original.id));
    assert_eq!(store.recover_expired(&original.id).unwrap(), Recovery::Held);
    assert_eq!(store.recover_expired(&original.id).unwrap(), Recovery::Held);
    assert!(!store.expired(100).unwrap().contains(&original.id));
    let hold = store.inspect_hold(&original.id).unwrap().unwrap();
    assert_eq!(hold.summary.invocation, original.id);
    assert_eq!(hold.summary.attempt, fence.attempt);
    assert_eq!(hold.summary.epoch, 1);
    assert_eq!(hold.summary.reason, HoldReason::PriorDispatchUnresolved);
    assert_eq!(&hold.writes, scopes);
    let listed = store.list_holds(None, 100).unwrap().holds;
    assert!(listed.contains(&hold.summary));
    (fence, hold)
}

/// No automatic second dispatch of the original on any route or worker.
fn original_not_redispatched(
    store: &mut SqliteTaskStore,
    route: Route,
    original: &Invocation,
    scopes: &WriteSet,
    fence: &Fence,
    worker: &str,
) {
    assert!(
        store
            .claim(&original.id, worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .claim_once(&original.id, worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .reserve_gated_once(&original.id, worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    if matches!(route, Route::GatedAuthorized) {
        gated_worker_refuses(store, original, scopes, worker);
        // The lost attempt's fence cannot obtain another dispatch grant.
        assert!(matches!(
            store.authorize_gated_dispatch(fence),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
    }
    assert!(store.renew(fence, LEASE_MS).is_err());
    not_discovered(store, &[&original.id]);
}

/// P29 and P30: a once-only task loses its worker lease. Admission history and
/// the hold persist across reopen, no second dispatch occurs, and new runs or
/// backfills over the held scope stay blocked while unrelated work proceeds.
#[test]
fn lease_loss_keeps_admission_and_hold_and_new_runs_cannot_bypass_it() {
    for route in [Route::Ungated, Route::GatedAuthorized] {
        let scratch = Scratch::new();
        let mut store = scratch.initialize();
        let lost = store.register_worker("lost-worker").unwrap();
        let fresh = store.register_worker("fresh-worker").unwrap();
        let original = invocation("original");
        let scopes = original_writes();
        let (fence, hold) =
            admit_and_lose_lease(&scratch, &mut store, route, &original, &scopes, &lost);
        original_not_redispatched(&mut store, route, &original, &scopes, &fence, &fresh);

        // P30: new run IDs, an edited definition, and a backfill of the whole
        // asset target the held scope through every admission route.
        let today = writes(&[orders(Some("2026-12-01"))]);
        let new_once = edited("rerun-once");
        store.submit_once(&new_once, &today).unwrap();
        let new_gated = invocation("rerun-gated");
        store.submit_gated_once(&new_gated, &today).unwrap();
        let backfill_whole = edited("backfill-whole-orders");
        store
            .submit_once(&backfill_whole, &writes(&[orders(None)]))
            .unwrap();
        let backfill_today = edited("backfill-orders-2026-12-01");
        store.submit_scoped(&backfill_today, &today).unwrap();
        let new_operation = edited("new-operation");
        let new_pin = operation("load-orders-2026-12-01-again", today.clone());
        store.submit_protected(&new_operation, &new_pin).unwrap();
        let export_only = edited("export-only");
        store
            .submit_scoped(&export_only, &writes(&[export()]))
            .unwrap();
        // Unrelated safe work: a sibling partition backfill and a task without writes.
        let sibling = edited("backfill-orders-2026-12-02");
        store
            .submit_once(&sibling, &writes(&[orders(Some("2026-12-02"))]))
            .unwrap();
        let unrelated = edited("report");
        store.submit(&unrelated).unwrap();

        let blocked = |store: &mut SqliteTaskStore| {
            assert!(
                store
                    .claim_once(&new_once.id, &fresh, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            gated_worker_refuses(store, &new_gated, &today, &fresh);
            assert!(
                store
                    .claim_once(&backfill_whole.id, &fresh, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            assert!(
                store
                    .claim(&backfill_today.id, &fresh, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            assert!(
                store
                    .claim_protected(&new_operation.id, &fresh, LEASE_MS, &new_pin)
                    .unwrap()
                    .is_none()
            );
            assert!(
                store
                    .claim(&export_only.id, &fresh, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
        };
        blocked(&mut store);
        let sibling_fence = store
            .claim_once(&sibling.id, &fresh, LEASE_MS)
            .unwrap()
            .unwrap()
            .fence;
        let sibling_receipt = succeed(&mut store, sibling_fence, "sibling", b"sibling");
        let unrelated_fence = store
            .claim(&unrelated.id, &fresh, LEASE_MS)
            .unwrap()
            .unwrap()
            .fence;
        let unrelated_receipt = succeed(&mut store, unrelated_fence, "report", b"report");

        // Persist across a new connection and worker registration.
        drop(store);
        let mut store = scratch.reopen();
        let restarted = store.register_worker("restarted-worker").unwrap();
        assert_eq!(store.recover_expired(&original.id).unwrap(), Recovery::Held);
        assert_eq!(
            store.inspect_hold(&original.id).unwrap(),
            Some(hold.clone())
        );
        original_not_redispatched(&mut store, route, &original, &scopes, &fence, &restarted);
        blocked(&mut store);
        assert_eq!(store.lookup("sibling").unwrap(), Some(sibling_receipt));
        assert_eq!(store.lookup("report").unwrap(), Some(unrelated_receipt));
        // Cancellation keeps the hold and its reason history; it is not a release.
        assert_eq!(
            store.cancel(&original.id).unwrap(),
            Cancellation::HeldForRecovery
        );
        let cancelled = store.inspect_hold(&original.id).unwrap().unwrap();
        assert_eq!(cancelled.summary.attempt, fence.attempt);
        assert_eq!(cancelled.writes, scopes);
        blocked(&mut store);
        println!(
            "{}",
            serde_json::json!({
                "case": "R32-P29+R32-P30", "backend": "sqlite", "route": format!("{route:?}"),
                "held_attempt": fence.attempt, "hold_generation": hold.summary.generation,
                "second_dispatch": false, "new_runs_blocked": 6, "unrelated_completed": 2,
            })
        );
    }
}

/// P31 and W19: a completed once-only scope is requested again. Successful or
/// empty completion released exclusion but retained admission, so no route or
/// fresh run repeats it. A recurring target configured with operation-scoped
/// admission instead admits a new logical operation, never the same one.
#[test]
fn completed_once_scope_is_not_repeated_but_new_logical_operations_follow_policy() {
    for outcome in [&b"rows=42"[..], &b""[..]] {
        let scratch = Scratch::new();
        let mut store = scratch.initialize();
        let worker = store.register_worker("worker").unwrap();
        let original = invocation("original");
        let scopes = original_writes();
        store.submit_gated_once(&original, &scopes).unwrap();
        let plan = GatedOncePlan::recover(&store, &original, &[], &scopes)
            .unwrap()
            .unwrap();
        let accepted = run_gated_once(
            &mut store,
            &plan,
            &worker,
            LEASE_MS,
            |_| true,
            |_| outcome.to_vec(),
            |value| Ok::<_, Infallible>(value.clone()),
        )
        .unwrap()
        .unwrap();
        let receipt = accepted.receipt;
        assert_eq!(receipt.completion.outcome, blob_digest(outcome));
        assert!(store.inspect_hold(&original.id).unwrap().is_none());

        let today = writes(&[orders(Some("2026-12-01"))]);
        let again_gated = invocation("requested-again");
        store.submit_gated_once(&again_gated, &scopes).unwrap();
        let again_once = edited("new-run-same-partition");
        store.submit_once(&again_once, &today).unwrap();
        let again_whole = edited("backfill-whole");
        store
            .submit_once(&again_whole, &writes(&[orders(None)]))
            .unwrap();
        let again_ordinary = edited("ordinary-overwrite");
        store.submit_scoped(&again_ordinary, &today).unwrap();
        let again_operation = edited("operation-overwrite");
        let again_pin = operation("fresh-operation-on-once-scope", today.clone());
        store
            .submit_protected(&again_operation, &again_pin)
            .unwrap();
        // Success released exclusion on the ancillary resource.
        let export_only = edited("export-only");
        store
            .submit_scoped(&export_only, &writes(&[export()]))
            .unwrap();

        let refused = |store: &mut SqliteTaskStore| {
            assert!(
                store
                    .claim_once(&original.id, &worker, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            gated_worker_refuses(store, &original, &scopes, &worker);
            assert_eq!(
                store.recover_expired(&original.id).unwrap(),
                Recovery::NotExpired
            );
            assert_eq!(
                store.cancel(&original.id).unwrap(),
                Cancellation::AlreadyAccepted
            );
            gated_worker_refuses(store, &again_gated, &scopes, &worker);
            assert!(
                store
                    .claim_once(&again_once.id, &worker, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            assert!(
                store
                    .claim_once(&again_whole.id, &worker, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            assert!(
                store
                    .claim(&again_ordinary.id, &worker, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            assert!(
                store
                    .claim_protected(&again_operation.id, &worker, LEASE_MS, &again_pin)
                    .unwrap()
                    .is_none()
            );
            not_discovered(store, &[&original.id, &again_gated.id]);
        };
        refused(&mut store);
        let export_fence = store
            .claim(&export_only.id, &worker, LEASE_MS)
            .unwrap()
            .unwrap()
            .fence;
        succeed(&mut store, export_fence, "export-only", b"export");

        // W19 operation-scoped policy on a recurring mutable target.
        let ledger = writes(&[WriteScope::Asset {
            asset: key("ledger"),
            partition: None,
        }]);
        let first_pin = operation("ledger-apply-batch-0001", ledger.clone());
        let first = edited("ledger-run-1");
        store.submit_protected(&first, &first_pin).unwrap();
        let first_fence = store
            .claim_protected(&first.id, &worker, LEASE_MS, &first_pin)
            .unwrap()
            .unwrap()
            .fence;
        let first_receipt = succeed(&mut store, first_fence, "ledger-0001", b"");
        let same_operation = edited("ledger-run-2-same-operation");
        store.submit_protected(&same_operation, &first_pin).unwrap();
        let next_pin = operation("ledger-apply-batch-0002", ledger);
        let next = edited("ledger-run-2-next-operation");
        store.submit_protected(&next, &next_pin).unwrap();
        assert!(
            store
                .claim_protected(&same_operation.id, &worker, LEASE_MS, &first_pin)
                .unwrap()
                .is_none()
        );

        drop(store);
        let mut store = scratch.reopen();
        let worker = store.register_worker("restarted-worker").unwrap();
        refused(&mut store);
        assert!(
            store
                .claim_protected(&same_operation.id, &worker, LEASE_MS, &first_pin)
                .unwrap()
                .is_none()
        );
        let next_fence = store
            .claim_protected(&next.id, &worker, LEASE_MS, &next_pin)
            .unwrap()
            .unwrap()
            .fence;
        let next_receipt = succeed(&mut store, next_fence, "ledger-0002", b"");
        // A once-per-partition scope admits only a new identity (another partition).
        let tomorrow = edited("next-partition");
        store
            .submit_once(&tomorrow, &writes(&[orders(Some("2026-12-02"))]))
            .unwrap();
        assert!(
            store
                .claim_once(&tomorrow.id, &worker, LEASE_MS)
                .unwrap()
                .is_some()
        );
        assert_eq!(
            store.lookup(&receipt.completion.commit).unwrap(),
            Some(receipt.clone())
        );
        assert_eq!(store.lookup("ledger-0001").unwrap(), Some(first_receipt));
        assert_eq!(store.lookup("ledger-0002").unwrap(), Some(next_receipt));
        println!(
            "{}",
            serde_json::json!({
                "case": "R32-P31+R32-W19", "backend": "sqlite", "empty_outcome": outcome.is_empty(),
                "original_commit": receipt.completion.commit, "repeat_routes_refused": 6,
                "same_operation_refused": true, "next_operation_admitted": true,
            })
        );
    }
}

/// P32 and W20: after lease loss, the operator releases exclusion without
/// repeat permission. Queued repeats do not start and the original stays
/// unrepeatable. A deliberate override is a separate recorded authorization
/// that labels possible duplicate effects and still needs explicit dispatch.
#[test]
fn exclusion_release_does_not_start_a_queued_repeat_and_override_is_separate() {
    for route in [Route::Ungated, Route::GatedAuthorized] {
        let scratch = Scratch::new();
        let mut store = scratch.initialize();
        let lost = store.register_worker("lost-worker").unwrap();
        let worker = store.register_worker("queued-worker").unwrap();
        let original = invocation("original");
        let scopes = original_writes();
        // Queue repeats before the release: an exact gated replacement candidate
        // and a fresh once-only run of the same scope.
        let queued_replacement = invocation("queued-replacement");
        let queued_rerun = edited("queued-rerun");
        let (fence, hold) =
            admit_and_lose_lease(&scratch, &mut store, route, &original, &scopes, &lost);
        store
            .submit_gated_once(&queued_replacement, &scopes)
            .unwrap();
        store.submit_once(&queued_rerun, &scopes).unwrap();
        gated_worker_refuses(&mut store, &queued_replacement, &scopes, &worker);
        assert!(
            store
                .claim_once(&queued_rerun.id, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );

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
        assert!(record.receipt.release_generation > hold.summary.generation);
        assert_eq!(store.release_without_repeat(&selection).unwrap(), record);

        let ordinary = edited("ordinary-after-release");
        store
            .submit_scoped(&ordinary, &writes(&[orders(Some("2026-12-01"))]))
            .unwrap();
        let after_release = |store: &mut SqliteTaskStore, worker: &str| {
            assert!(store.inspect_hold(&original.id).unwrap().is_none());
            assert_eq!(
                store.lookup_exclusion_release(&original.id).unwrap(),
                Some(record.clone())
            );
            // Release is not a repeat authorization and records none.
            assert_eq!(store.lookup_once_recovery(&original.id).unwrap(), None);
            assert_eq!(
                store.recover_expired(&original.id).unwrap(),
                Recovery::ExclusionReleased
            );
            original_not_redispatched(store, route, &original, &scopes, &fence, worker);
            gated_worker_refuses(store, &queued_replacement, &scopes, worker);
            assert!(
                store
                    .claim_once(&queued_rerun.id, worker, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            not_discovered(store, &[&queued_replacement.id, &queued_rerun.id]);
            // Asset guards remain for ordinary writers, too.
            assert!(
                store
                    .claim(&ordinary.id, worker, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
        };
        after_release(&mut store, &worker);
        // Exclusion on the ancillary resource is gone: distinct work can proceed.
        let export_only = edited("export-after-release");
        store
            .submit_scoped(&export_only, &writes(&[export()]))
            .unwrap();
        let export_fence = store
            .claim(&export_only.id, &worker, LEASE_MS)
            .unwrap()
            .unwrap()
            .fence;
        succeed(&mut store, export_fence, "export-after-release", b"export");

        drop(store);
        let mut store = scratch.reopen();
        let restarted = store.register_worker("restarted-worker").unwrap();
        after_release(&mut store, &restarted);

        // W20 override path on a separate scope: record the deliberate repeat.
        let other_scopes = writes(&[orders(Some("2026-12-03"))]);
        let held = invocation("override-original");
        let (_, override_hold) =
            admit_and_lose_lease(&scratch, &mut store, route, &held, &other_scopes, &lost);
        let replacement = invocation("override-replacement");
        store
            .submit_gated_once(&replacement, &other_scopes)
            .unwrap();
        let decision = OnceRecoveryRequest {
            authority: store.deployment().clone(),
            original: override_hold.clone(),
            replacement: replacement.id.clone(),
            actor: key("override-reviewer"),
            reason: key("accept-possible-duplicate"),
            action: OnceRecoveryAction::DeliberateRepeat {
                risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
            },
        };
        assert!(store.record_once_recovery(&decision).unwrap());
        assert!(!store.record_once_recovery(&decision).unwrap());
        // The decision is separate history: it neither releases nor dispatches.
        assert_eq!(store.lookup_exclusion_release(&held.id).unwrap(), None);
        assert_eq!(store.inspect_hold(&held.id).unwrap(), Some(override_hold));
        assert!(
            store
                .claim_once(&replacement.id, &restarted, LEASE_MS)
                .unwrap()
                .is_none()
        );
        not_discovered(&store, &[&held.id, &replacement.id]);
        let ran = run_once_replacement(
            &mut store,
            &decision,
            &restarted,
            LEASE_MS,
            |fence| {
                assert_eq!(fence.invocation, replacement.id);
                false
            },
            |value| Ok::<_, Infallible>(value.to_string().into_bytes()),
        )
        .unwrap()
        .unwrap();
        assert!(!ran.value);
        assert_eq!(ran.receipt.completion.outcome, blob_digest(b"false"));
        assert!(
            run_once_replacement(
                &mut store, &decision, &restarted, LEASE_MS, no_body, no_prepare
            )
            .unwrap()
            .is_none()
        );
        assert_eq!(
            store.lookup_once_recovery(&held.id).unwrap(),
            Some(decision)
        );
        println!(
            "{}",
            serde_json::json!({
                "case": "R32-P32+R32-W20", "backend": "sqlite", "route": format!("{route:?}"),
                "release_generation": record.receipt.release_generation,
                "queued_repeats_started": 0, "override_risk": "AcceptPossibleOverlapAndDuplicateEffects",
                "override_runs": 1,
            })
        );
    }
}
