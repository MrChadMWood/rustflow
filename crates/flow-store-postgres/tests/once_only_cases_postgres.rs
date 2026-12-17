//! R32 once-only protocol cases on native PostgreSQL: worker lease loss (P29),
//! new runs and backfills over a held scope (P30), a completed once-only scope
//! requested again (P31/W19), and exclusion release without repeat permission
//! (P32/W20). Refused dispatch is also exercised through the trusted runtime
//! worker entry points, whose bodies must not run.
//!
//! Run each test on its own fresh disposable database. Run
//! `lease_loss_held_scope_survives_server_restart` against the database that
//! `lease_loss_keeps_admission_and_hold_and_new_runs_cannot_bypass_it` used,
//! after a hard PostgreSQL server restart.

use std::{
    convert::Infallible,
    thread,
    time::{Duration, Instant},
};

use flow_model::{
    identity::blob_digest,
    native_hold::{
        ExclusionReleaseRecord, ExclusionReleaseSelection, HoldDetails, HoldReason,
        StoppedAndAssessed,
    },
    native_repeat::RepeatRisk,
    native_task::{
        Cancellation, Completion, Deployment, Fence, Invocation, InvocationId, LossPolicy,
        OutcomeStatus, Receipt, Recovery, Rejection, TaskCommands,
    },
    once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
    protected_admission::{OperationBinding, ProtectedAdmission, StableKey, WriteScope, WriteSet},
};
use flow_runtime::native_worker::{GatedOncePlan, run_gated_once, run_once_replacement};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};

const NAMESPACE: &str = "once-only-cases";
const LEASE_MS: u32 = 60_000;
/// Long enough to authorize dispatch, short enough to lapse during `expire()`.
const LOST_LEASE_MS: u32 = 250;
const ROUTES: [Route; 2] = [Route::Ungated, Route::GatedAuthorized];

fn client() -> Client {
    std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("disposable PostgreSQL fixture only")
        .parse::<Config>()
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .options("-c statement_timeout=12000")
        .connect(NoTls)
        .unwrap()
}

fn deployment() -> Deployment {
    Deployment {
        namespace: NAMESPACE.into(),
        incarnation: "once-only-cases-source".into(),
    }
}

fn initialize() -> PostgresTasks {
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &deployment()).unwrap();
    attach()
}

fn attach() -> PostgresTasks {
    PostgresTasks::attach(client(), deployment()).unwrap()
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

fn export(name: &str) -> WriteScope {
    WriteScope::Resource(key(name))
}

fn writes(scopes: &[WriteScope]) -> WriteSet {
    WriteSet::new(key(NAMESPACE), scopes).unwrap()
}

fn operation(name: &str, writes: WriteSet) -> ProtectedAdmission {
    ProtectedAdmission::new(
        OperationBinding {
            namespace: key(NAMESPACE),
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

fn succeed(store: &mut PostgresTasks, fence: Fence, commit: &str, outcome: &[u8]) -> Receipt {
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

fn expire() {
    thread::sleep(Duration::from_millis(u64::from(LOST_LEASE_MS) + 150));
}

fn no_body(_: &Fence) {
    panic!("a refused once-only dispatch ran user work");
}

fn no_prepare(_: &()) -> Result<Vec<u8>, Infallible> {
    panic!("a refused once-only dispatch prepared an outcome");
}

fn gated_worker_refuses(
    store: &mut PostgresTasks,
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

/// Ordinary discovery never offers once-only work. Gated discovery is a hint;
/// `gated_worker_refuses` proves reservation refuses guard-blocked candidates.
fn not_discovered(store: &PostgresTasks, ids: &[&InvocationId]) {
    let ready = store.ready(None, 100).unwrap().ready;
    for id in ids {
        assert!(!ready.contains(id), "{id:?} offered as ordinary work");
    }
}

#[derive(Clone, Copy, Debug)]
enum Route {
    Ungated,
    GatedAuthorized,
}

impl Route {
    fn name(self) -> &'static str {
        match self {
            Self::Ungated => "ungated",
            Self::GatedAuthorized => "gated",
        }
    }

    fn run(self, run: &str) -> String {
        format!("{}-{run}", self.name())
    }

    fn partition(self, day: &str) -> String {
        format!("{}-{day}", self.name())
    }

    /// The original once-only declaration: one partition plus a resource.
    fn original_writes(self) -> WriteSet {
        writes(&[
            orders(Some(&self.partition("2026-12-01"))),
            export(&self.run("export")),
        ])
    }

    fn today(self) -> WriteSet {
        writes(&[orders(Some(&self.partition("2026-12-01")))])
    }
}

fn admit_and_lose_lease(
    store: &mut PostgresTasks,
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
    expire();
    assert!(store.expired(100).unwrap().contains(&original.id));
    assert_eq!(store.recover_expired(&original.id).unwrap(), Recovery::Held);
    assert_eq!(store.recover_expired(&original.id).unwrap(), Recovery::Held);
    assert!(!store.expired(100).unwrap().contains(&original.id));
    let hold = assert_held(store, &original.id, scopes);
    assert_eq!(hold.summary.attempt, fence.attempt);
    (fence, hold)
}

fn release_selection(store: &PostgresTasks, hold: &HoldDetails) -> ExclusionReleaseSelection {
    ExclusionReleaseSelection {
        authority: store.deployment().clone(),
        invocation: hold.summary.invocation.clone(),
        attempt: key(&hold.summary.attempt),
        hold_generation: hold.summary.generation,
        actor: key("operator"),
        reason: key("retire-without-repeat"),
    }
}

fn assert_held(store: &PostgresTasks, id: &InvocationId, scopes: &WriteSet) -> HoldDetails {
    let hold = store.inspect_hold(id).unwrap().unwrap();
    assert_eq!(&hold.summary.invocation, id);
    assert_eq!(hold.summary.epoch, 1);
    assert_eq!(hold.summary.reason, HoldReason::PriorDispatchUnresolved);
    assert_eq!(&hold.writes, scopes);
    let listed = store.list_holds(None, 100).unwrap().holds;
    assert!(listed.contains(&hold.summary));
    hold
}

fn original_not_redispatched(
    store: &mut PostgresTasks,
    route: Route,
    original: &Invocation,
    scopes: &WriteSet,
    fence: Option<&Fence>,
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
    }
    if let Some(fence) = fence {
        if matches!(route, Route::GatedAuthorized) {
            assert!(matches!(
                store.authorize_gated_dispatch(fence),
                Err(Error::Rejected(Rejection::Stale))
            ));
        }
        assert!(store.renew(fence, LEASE_MS).is_err());
    }
    not_discovered(store, &[&original.id]);
}

struct NewRuns {
    new_once: Invocation,
    new_gated: Invocation,
    backfill_whole: Invocation,
    backfill_today: Invocation,
    new_operation: Invocation,
    new_pin: ProtectedAdmission,
    export_only: Invocation,
}

impl NewRuns {
    fn new(route: Route) -> Self {
        let today = route.today();
        Self {
            new_once: edited(&route.run("rerun-once")),
            new_gated: invocation(&route.run("rerun-gated")),
            backfill_whole: edited(&route.run("backfill-whole-orders")),
            backfill_today: edited(&route.run("backfill-orders-2026-12-01")),
            new_operation: edited(&route.run("new-operation")),
            new_pin: operation(&route.run("load-orders-again"), today),
            export_only: edited(&route.run("export-only")),
        }
    }

    fn submit(&self, store: &mut PostgresTasks, route: Route) {
        let today = route.today();
        store.submit_once(&self.new_once, &today).unwrap();
        store.submit_gated_once(&self.new_gated, &today).unwrap();
        store
            .submit_once(&self.backfill_whole, &writes(&[orders(None)]))
            .unwrap();
        store.submit_scoped(&self.backfill_today, &today).unwrap();
        store
            .submit_protected(&self.new_operation, &self.new_pin)
            .unwrap();
        store
            .submit_scoped(&self.export_only, &writes(&[export(&route.run("export"))]))
            .unwrap();
    }

    fn blocked(&self, store: &mut PostgresTasks, route: Route, worker: &str) {
        let today = route.today();
        assert!(
            store
                .claim_once(&self.new_once.id, worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        gated_worker_refuses(store, &self.new_gated, &today, worker);
        assert!(
            store
                .claim_once(&self.backfill_whole.id, worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .claim(&self.backfill_today.id, worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .claim_protected(&self.new_operation.id, worker, LEASE_MS, &self.new_pin)
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .claim(&self.export_only.id, worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
    }
}

/// P29 and P30 on PostgreSQL. Leaves both held originals for the restart test.
#[test]
#[ignore = "run on a disposable PostgreSQL fixture"]
fn lease_loss_keeps_admission_and_hold_and_new_runs_cannot_bypass_it() {
    let mut store = initialize();
    let lost = store.register_worker("lost-worker").unwrap();
    let fresh = store.register_worker("fresh-worker").unwrap();
    for route in ROUTES {
        let original = invocation(&route.run("original"));
        let scopes = route.original_writes();
        let (fence, hold) = admit_and_lose_lease(&mut store, route, &original, &scopes, &lost);
        original_not_redispatched(&mut store, route, &original, &scopes, Some(&fence), &fresh);

        let runs = NewRuns::new(route);
        runs.submit(&mut store, route);
        runs.blocked(&mut store, route, &fresh);
        // Unrelated safe work: a sibling partition backfill and a task without writes.
        let sibling = edited(&route.run("backfill-orders-2026-12-02"));
        store
            .submit_once(
                &sibling,
                &writes(&[orders(Some(&route.partition("2026-12-02")))]),
            )
            .unwrap();
        let fence_sibling = store
            .claim_once(&sibling.id, &fresh, LEASE_MS)
            .unwrap()
            .unwrap()
            .fence;
        succeed(&mut store, fence_sibling, &route.run("sibling"), b"sibling");
        let unrelated = edited(&route.run("report"));
        store.submit(&unrelated).unwrap();
        let fence_unrelated = store
            .claim(&unrelated.id, &fresh, LEASE_MS)
            .unwrap()
            .unwrap()
            .fence;
        succeed(&mut store, fence_unrelated, &route.run("report"), b"report");

        // A peer connection and fresh worker see the same durable state.
        let mut peer = attach();
        let peer_worker = peer.register_worker("peer-worker").unwrap();
        assert_eq!(peer.recover_expired(&original.id).unwrap(), Recovery::Held);
        assert_eq!(peer.inspect_hold(&original.id).unwrap(), Some(hold.clone()));
        original_not_redispatched(
            &mut peer,
            route,
            &original,
            &scopes,
            Some(&fence),
            &peer_worker,
        );
        runs.blocked(&mut peer, route, &peer_worker);
        println!(
            "{}",
            serde_json::json!({
                "case": "R32-P29+R32-P30", "backend": "postgresql", "route": route.name(),
                "held_attempt": fence.attempt, "hold_generation": hold.summary.generation,
                "second_dispatch": false, "new_runs_blocked": 6, "unrelated_completed": 2,
            })
        );
    }
}

/// P29 persistence: after a hard server restart, admission history and the
/// hold remain, there is no second dispatch, and new runs stay blocked.
#[test]
#[ignore = "run after the lease-loss test and a hard PostgreSQL restart"]
fn lease_loss_held_scope_survives_server_restart() {
    let mut store = attach();
    let worker = store.register_worker("after-restart-worker").unwrap();
    for route in ROUTES {
        let original = invocation(&route.run("original"));
        let scopes = route.original_writes();
        assert_eq!(store.recover_expired(&original.id).unwrap(), Recovery::Held);
        let hold = assert_held(&store, &original.id, &scopes);
        original_not_redispatched(&mut store, route, &original, &scopes, None, &worker);
        let runs = NewRuns::new(route);
        runs.blocked(&mut store, route, &worker);
        for commit in ["sibling", "report"] {
            assert!(store.lookup(&route.run(commit)).unwrap().is_some());
        }
        // Cancellation keeps the hold; it is not a release.
        assert_eq!(
            store.cancel(&original.id).unwrap(),
            Cancellation::HeldForRecovery
        );
        let cancelled = store.inspect_hold(&original.id).unwrap().unwrap();
        assert_eq!(cancelled.summary.attempt, hold.summary.attempt);
        assert_eq!(
            cancelled.summary.reason,
            HoldReason::CancelledAfterAdmission
        );
        runs.blocked(&mut store, route, &worker);
        println!(
            "{}",
            serde_json::json!({
                "case": "R32-P29", "backend": "postgresql", "after_server_restart": true,
                "route": route.name(), "held_attempt": hold.summary.attempt,
                "hold_generation": hold.summary.generation, "second_dispatch": false,
            })
        );
    }
}

/// P31 and W19 on PostgreSQL.
#[test]
#[ignore = "run on a disposable PostgreSQL fixture"]
fn completed_once_scope_is_not_repeated_but_new_logical_operations_follow_policy() {
    let mut store = initialize();
    let worker = store.register_worker("worker").unwrap();
    for (route, outcome) in [
        (Route::Ungated, &b"rows=42"[..]),
        (Route::GatedAuthorized, &b""[..]),
    ] {
        let original = invocation(&route.run("original"));
        let scopes = route.original_writes();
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

        let today = route.today();
        let again_gated = invocation(&route.run("requested-again"));
        store.submit_gated_once(&again_gated, &scopes).unwrap();
        let again_once = edited(&route.run("new-run-same-partition"));
        store.submit_once(&again_once, &today).unwrap();
        let again_whole = edited(&route.run("backfill-whole"));
        store
            .submit_once(&again_whole, &writes(&[orders(None)]))
            .unwrap();
        let again_ordinary = edited(&route.run("ordinary-overwrite"));
        store.submit_scoped(&again_ordinary, &today).unwrap();
        let again_operation = edited(&route.run("operation-overwrite"));
        let again_pin = operation(&route.run("fresh-operation-on-once-scope"), today.clone());
        store
            .submit_protected(&again_operation, &again_pin)
            .unwrap();

        let refused = |store: &mut PostgresTasks, worker: &str| {
            assert!(
                store
                    .claim_once(&original.id, worker, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            gated_worker_refuses(store, &original, &scopes, worker);
            assert_eq!(
                store.recover_expired(&original.id).unwrap(),
                Recovery::NotExpired
            );
            assert_eq!(
                store.cancel(&original.id).unwrap(),
                Cancellation::AlreadyAccepted
            );
            gated_worker_refuses(store, &again_gated, &scopes, worker);
            assert!(
                store
                    .claim_once(&again_once.id, worker, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            assert!(
                store
                    .claim_once(&again_whole.id, worker, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            assert!(
                store
                    .claim(&again_ordinary.id, worker, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            assert!(
                store
                    .claim_protected(&again_operation.id, worker, LEASE_MS, &again_pin)
                    .unwrap()
                    .is_none()
            );
            not_discovered(store, &[&original.id, &again_gated.id]);
        };
        refused(&mut store, &worker);
        // Success released exclusion on the ancillary resource.
        let export_only = edited(&route.run("export-only"));
        store
            .submit_scoped(&export_only, &writes(&[export(&route.run("export"))]))
            .unwrap();
        let export_fence = store
            .claim(&export_only.id, &worker, LEASE_MS)
            .unwrap()
            .unwrap()
            .fence;
        succeed(
            &mut store,
            export_fence,
            &route.run("export-only"),
            b"export",
        );

        // W19 operation-scoped policy on a recurring mutable target.
        let ledger = writes(&[WriteScope::Asset {
            asset: key(&route.run("ledger")),
            partition: None,
        }]);
        let first_pin = operation(&route.run("ledger-apply-batch-0001"), ledger.clone());
        let first = edited(&route.run("ledger-run-1"));
        store.submit_protected(&first, &first_pin).unwrap();
        let first_fence = store
            .claim_protected(&first.id, &worker, LEASE_MS, &first_pin)
            .unwrap()
            .unwrap()
            .fence;
        let first_receipt = succeed(&mut store, first_fence, &route.run("ledger-0001"), b"");
        let same_operation = edited(&route.run("ledger-run-2-same-operation"));
        store.submit_protected(&same_operation, &first_pin).unwrap();
        let next_pin = operation(&route.run("ledger-apply-batch-0002"), ledger);
        let next = edited(&route.run("ledger-run-2-next-operation"));
        store.submit_protected(&next, &next_pin).unwrap();

        let mut peer = attach();
        let peer_worker = peer.register_worker("peer-worker").unwrap();
        refused(&mut peer, &peer_worker);
        assert!(
            peer.claim_protected(&same_operation.id, &peer_worker, LEASE_MS, &first_pin)
                .unwrap()
                .is_none()
        );
        let next_fence = peer
            .claim_protected(&next.id, &peer_worker, LEASE_MS, &next_pin)
            .unwrap()
            .unwrap()
            .fence;
        let next_receipt = succeed(&mut peer, next_fence, &route.run("ledger-0002"), b"");
        let tomorrow = edited(&route.run("next-partition"));
        peer.submit_once(
            &tomorrow,
            &writes(&[orders(Some(&route.partition("2026-12-02")))]),
        )
        .unwrap();
        assert!(
            peer.claim_once(&tomorrow.id, &peer_worker, LEASE_MS)
                .unwrap()
                .is_some()
        );
        assert_eq!(
            peer.lookup(&receipt.completion.commit).unwrap(),
            Some(receipt.clone())
        );
        assert_eq!(
            peer.lookup(&route.run("ledger-0001")).unwrap(),
            Some(first_receipt)
        );
        assert_eq!(
            peer.lookup(&route.run("ledger-0002")).unwrap(),
            Some(next_receipt)
        );
        println!(
            "{}",
            serde_json::json!({
                "case": "R32-P31+R32-W19", "backend": "postgresql",
                "empty_outcome": outcome.is_empty(), "original_commit": receipt.completion.commit,
                "repeat_routes_refused": 6, "same_operation_refused": true,
                "next_operation_admitted": true,
            })
        );
    }
}

/// P32 and W20 on PostgreSQL: after lease loss, the operator releases exclusion
/// with `release_without_repeat` on both routes. It records no assessment and
/// grants no repeat. Queued repeats do not start and the original stays
/// unrepeatable. A deliberate override is separate recorded history that
/// labels possible duplicate effects and still needs explicit dispatch.
#[test]
#[ignore = "run on a disposable PostgreSQL fixture"]
fn exclusion_release_does_not_start_a_queued_repeat_and_override_is_separate() {
    let mut store = initialize();
    let lost = store.register_worker("lost-worker").unwrap();
    let worker = store.register_worker("queued-worker").unwrap();
    for route in ROUTES {
        let original = invocation(&route.run("original"));
        let scopes = route.original_writes();
        let queued_replacement = invocation(&route.run("queued-replacement"));
        let queued_rerun = edited(&route.run("queued-rerun"));
        let (fence, hold) = admit_and_lose_lease(&mut store, route, &original, &scopes, &lost);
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
        let ordinary = edited(&route.run("ordinary-after-release"));
        store.submit_scoped(&ordinary, &route.today()).unwrap();

        // Nothing in the fixture runs external work. An assessed release needs
        // a trusted stop/effect assessment and never covers a gated original.
        let assessment = StoppedAndAssessed {
            deployment: store.deployment().clone(),
            hold: hold.clone(),
            actor: key("operator"),
            reason: key("retire-without-repeat"),
            evidence: blob_digest(b"fixture assessment"),
        };
        if matches!(route, Route::GatedAuthorized) {
            assert!(matches!(
                store.release_stopped_and_assessed(&assessment, |_| true),
                Err(Error::Rejected(Rejection::Conflict))
            ));
            assert_eq!(store.lookup_hold_release(&original.id).unwrap(), None);
            assert_eq!(
                store.inspect_hold(&original.id).unwrap(),
                Some(hold.clone())
            );
        }
        // The exclusion-only release needs no assessment because the retained
        // once guards already cover the original possible dispatch.
        let selection = release_selection(&store, &hold);
        let stale = ExclusionReleaseSelection {
            hold_generation: hold.summary.generation + 1_000,
            ..selection.clone()
        };
        assert!(matches!(
            store.release_without_repeat(&stale),
            Err(Error::Rejected(Rejection::Stale))
        ));
        assert_eq!(
            store.inspect_hold(&original.id).unwrap(),
            Some(hold.clone())
        );
        let record = store.release_without_repeat(&selection).unwrap();
        assert_eq!(record.hold, hold);
        assert_eq!(&record.authority, store.deployment());
        assert_eq!(
            (record.actor.as_str(), record.reason.as_str()),
            ("operator", "retire-without-repeat")
        );
        assert_eq!(record.receipt.hold_generation, hold.summary.generation);
        assert!(record.receipt.release_generation > hold.summary.generation);
        assert_eq!(store.release_without_repeat(&selection).unwrap(), record);
        // One retained decision per hold: a different envelope or the other
        // release kind is refused and changes nothing.
        let different = ExclusionReleaseSelection {
            reason: key("different-reason"),
            ..selection.clone()
        };
        assert!(matches!(
            store.release_without_repeat(&different),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        assert!(matches!(
            store.release_stopped_and_assessed(&assessment, |_| true),
            Err(Error::Rejected(Rejection::Conflict))
        ));

        let after_release = |store: &mut PostgresTasks, worker: &str| {
            assert!(store.inspect_hold(&original.id).unwrap().is_none());
            assert_eq!(
                store.lookup_exclusion_release(&original.id).unwrap(),
                Some(record.clone())
            );
            // Release is not an assessment or a repeat authorization.
            assert_eq!(store.lookup_hold_release(&original.id).unwrap(), None);
            assert_eq!(store.lookup_once_recovery(&original.id).unwrap(), None);
            assert_eq!(
                store.recover_expired(&original.id).unwrap(),
                Recovery::ExclusionReleased
            );
            assert_eq!(store.release_without_repeat(&selection).unwrap(), record);
            original_not_redispatched(store, route, &original, &scopes, Some(&fence), worker);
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
        // The released resource is usable by independent work.
        let export_only = edited(&route.run("export-after-release"));
        store
            .submit_scoped(&export_only, &writes(&[export(&route.run("export"))]))
            .unwrap();
        let export_fence = store
            .claim(&export_only.id, &worker, LEASE_MS)
            .unwrap()
            .unwrap()
            .fence;
        succeed(
            &mut store,
            export_fence,
            &route.run("export-after-release"),
            b"export",
        );
        let mut reader = attach();
        let reader_worker = reader.register_worker("reader-worker").unwrap();
        after_release(&mut reader, &reader_worker);
        let release_generation = record.receipt.release_generation;
        let mut peer = attach();
        let peer_worker = peer.register_worker("peer-worker").unwrap();

        // W20 override on a separate scope: record the deliberate repeat.
        let other_scopes = writes(&[orders(Some(&route.partition("2026-12-03")))]);
        let held = invocation(&route.run("override-original"));
        let (_, override_hold) =
            admit_and_lose_lease(&mut peer, route, &held, &other_scopes, &lost);
        let replacement = invocation(&route.run("override-replacement"));
        peer.submit_gated_once(&replacement, &other_scopes).unwrap();
        let decision = OnceRecoveryRequest {
            authority: peer.deployment().clone(),
            original: override_hold.clone(),
            replacement: replacement.id.clone(),
            actor: key("override-reviewer"),
            reason: key("accept-possible-duplicate"),
            action: OnceRecoveryAction::DeliberateRepeat {
                risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
            },
        };
        assert!(peer.record_once_recovery(&decision).unwrap());
        assert!(!peer.record_once_recovery(&decision).unwrap());
        assert_eq!(peer.lookup_hold_release(&held.id).unwrap(), None);
        assert_eq!(peer.inspect_hold(&held.id).unwrap(), Some(override_hold));
        assert!(
            peer.claim_once(&replacement.id, &peer_worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        not_discovered(&peer, &[&held.id, &replacement.id]);
        let ran = run_once_replacement(
            &mut peer,
            &decision,
            &peer_worker,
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
                &mut store, &decision, &worker, LEASE_MS, no_body, no_prepare
            )
            .unwrap()
            .is_none()
        );
        assert_eq!(peer.lookup_once_recovery(&held.id).unwrap(), Some(decision));
        println!(
            "{}",
            serde_json::json!({
                "case": "R32-P32+R32-W20", "backend": "postgresql", "route": route.name(),
                "release_generation": release_generation,
                "queued_repeats_started": 0,
                "override_risk": "AcceptPossibleOverlapAndDuplicateEffects", "override_runs": 1,
            })
        );
    }
}

fn pid(client: &mut Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0)
}

fn wait_for_lock(observer: &mut Client, blocked: i32, blocker: i32) {
    let deadline = Instant::now() + Duration::from_secs(4);
    while !observer
        .query_one(
            "SELECT $1 = ANY(pg_blocking_pids($2))",
            &[&blocker, &blocked],
        )
        .unwrap()
        .get::<_, bool>(0)
    {
        assert!(
            Instant::now() < deadline,
            "expected {blocked} to wait for {blocker}"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

/// P32 on PostgreSQL across concurrent operators and inactive restore. Two
/// different exclusion-only decisions race on one gated hold: the second
/// waits on the invocation, then sees the committed decision and is refused.
/// While the winner is uncommitted, queued repeats still cannot start. A
/// staged inactive copy reads and validates the retained exclusion-only
/// history, rejects altered kind or envelope, and a fresh activation keeps
/// the original authority's decision without letting it be re-recorded.
#[test]
#[ignore = "run on a disposable PostgreSQL fixture"]
fn exclusion_release_race_and_inactive_restore_keep_one_decision() {
    let mut store = initialize();
    let lost = store.register_worker("lost-worker").unwrap();
    let worker = store.register_worker("queued-worker").unwrap();
    let mut released: Vec<(InvocationId, ExclusionReleaseRecord)> = Vec::new();
    for route in ROUTES {
        let original = invocation(&route.run("race-original"));
        let scopes = route.original_writes();
        let (_, hold) = admit_and_lose_lease(&mut store, route, &original, &scopes, &lost);
        let queued_rerun = edited(&route.run("race-queued-rerun"));
        store.submit_once(&queued_rerun, &scopes).unwrap();

        let mut admin = client();
        let admin_pid = pid(&mut admin);
        let mut left_connection = client();
        let left_pid = pid(&mut left_connection);
        let mut left = PostgresTasks::attach(left_connection, deployment()).unwrap();
        let mut right_connection = client();
        let right_pid = pid(&mut right_connection);
        let mut right = PostgresTasks::attach(right_connection, deployment()).unwrap();
        let mut observer = client();
        let winner = release_selection(&store, &hold);
        let loser = ExclusionReleaseSelection {
            actor: key("second-operator"),
            reason: key("competing-release"),
            ..winner.clone()
        };
        // Stall the first release between append and commit.
        admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_release_wait() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
            PERFORM pg_advisory_xact_lock(324403); RETURN NEW; END $$;
            CREATE TRIGGER fixture_release_wait AFTER INSERT ON flow_native_v1.write_exclusion_release
            FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fixture_release_wait(); SELECT pg_advisory_lock(324403)").unwrap();
        let (won, lost_race) = thread::scope(|scope| {
            let first = scope.spawn(|| left.release_without_repeat(&winner));
            wait_for_lock(&mut observer, left_pid, admin_pid);
            let second = scope.spawn(|| right.release_without_repeat(&loser));
            wait_for_lock(&mut observer, right_pid, left_pid);
            // Uncommitted: the hold is still visible and nothing can start.
            assert_eq!(
                store.inspect_hold(&original.id).unwrap(),
                Some(hold.clone())
            );
            assert_eq!(store.lookup_exclusion_release(&original.id).unwrap(), None);
            assert!(
                store
                    .claim_once(&queued_rerun.id, &worker, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            admin
                .batch_execute("SELECT pg_advisory_unlock(324403)")
                .unwrap();
            (first.join().unwrap(), second.join().unwrap())
        });
        admin
            .batch_execute(
                "DROP TRIGGER fixture_release_wait ON flow_native_v1.write_exclusion_release;
                 DROP FUNCTION flow_native_v1.fixture_release_wait()",
            )
            .unwrap();
        let record = won.unwrap();
        assert!(matches!(
            lost_race,
            Err(Error::Rejected(Rejection::Conflict))
        ));
        assert_eq!(record.actor, winner.actor);
        assert_eq!(
            store.lookup_exclusion_release(&original.id).unwrap(),
            Some(record.clone())
        );
        assert!(
            store
                .claim_once(&queued_rerun.id, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        released.push((original.id.clone(), record));
    }
    // An ungated scoped write without protected keys or once guards has no
    // retained admission to cover its possible dispatch: exclusion-only
    // release is refused there; only an assessed release applies.
    let plain = edited("plain-scoped");
    let plain_scopes = writes(&[export("plain-export")]);
    store.submit_scoped(&plain, &plain_scopes).unwrap();
    store
        .claim(&plain.id, &lost, LOST_LEASE_MS)
        .unwrap()
        .unwrap();
    expire();
    assert_eq!(store.recover_expired(&plain.id).unwrap(), Recovery::Held);
    let plain_hold = store.inspect_hold(&plain.id).unwrap().unwrap();
    assert!(matches!(
        store.release_without_repeat(&release_selection(&store, &plain_hold)),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let assessed = StoppedAndAssessed {
        deployment: deployment(),
        hold: plain_hold.clone(),
        actor: key("operator"),
        reason: key("assessed"),
        evidence: blob_digest(b"plain assessment"),
    };
    store
        .release_stopped_and_assessed(&assessed, |given| given == &assessed)
        .unwrap();
    assert_eq!(store.lookup_exclusion_release(&plain.id).unwrap(), None);
    let assessed_record = store.lookup_hold_release(&plain.id).unwrap().unwrap();

    // Inactive restore of this database as the copied deployment.
    let mut admin = client();
    PostgresTasks::stage_restore_verified(&mut admin, &deployment()).unwrap();
    let staged = attach();
    for (id, record) in &released {
        assert_eq!(
            staged.lookup_exclusion_release(id).unwrap(),
            Some(record.clone())
        );
        assert_eq!(staged.lookup_hold_release(id).unwrap(), None);
    }
    assert_eq!(
        staged.lookup_hold_release(&plain.id).unwrap(),
        Some(assessed_record.clone())
    );
    let selection = release_selection(&store, &released[0].1.hold);
    assert!(matches!(
        store.release_without_repeat(&selection),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    for (id, record) in &released {
        let generation = record.receipt.hold_generation;
        for (corrupt, undo) in [
            (
                "UPDATE flow_native_v1.write_exclusion_release SET evidence = 'sha256:' || repeat('a', 64) WHERE hold_generation = $1",
                "UPDATE flow_native_v1.write_exclusion_release SET evidence = NULL WHERE hold_generation = $1",
            ),
            (
                "UPDATE flow_native_v1.write_exclusion_release SET reason = 'forged-reason' WHERE hold_generation = $1",
                "UPDATE flow_native_v1.write_exclusion_release SET reason = 'retire-without-repeat' WHERE hold_generation = $1",
            ),
            (
                "UPDATE flow_native_v1.once_guard SET slice = slice || '-x' WHERE attempt = (SELECT attempt FROM flow_native_v1.write_exclusion_release WHERE hold_generation = $1) AND slice <> ''",
                "UPDATE flow_native_v1.once_guard SET slice = left(slice, length(slice) - 2) WHERE attempt = (SELECT attempt FROM flow_native_v1.write_exclusion_release WHERE hold_generation = $1) AND slice <> ''",
            ),
        ] {
            assert_eq!(
                admin.execute(corrupt, &[&generation]).unwrap(),
                1,
                "{corrupt}"
            );
            assert!(
                matches!(staged.lookup_exclusion_release(id), Err(Error::Invariant)),
                "corruption read: {corrupt}"
            );
            assert!(
                matches!(
                    PostgresTasks::validate_restore(&mut admin, &deployment()),
                    Err(Error::Invariant)
                ),
                "corruption accepted: {corrupt}"
            );
            assert_eq!(admin.execute(undo, &[&generation]).unwrap(), 1, "{undo}");
        }
    }
    PostgresTasks::validate_restore(&mut admin, &deployment()).unwrap();
    let fresh = Deployment {
        incarnation: "once-only-cases-restored".into(),
        ..deployment()
    };
    PostgresTasks::activate_restore(&mut admin, &deployment(), &fresh).unwrap();
    let mut restored = PostgresTasks::attach(client(), fresh.clone()).unwrap();
    assert!(matches!(
        staged.lookup_exclusion_release(&released[0].0),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let restored_worker = restored.register_worker("restored-worker").unwrap();
    for (id, record) in &released {
        // History keeps the original authority, not the reader's identity.
        assert_eq!(
            restored.lookup_exclusion_release(id).unwrap(),
            Some(record.clone())
        );
        assert_eq!(
            restored.recover_expired(id).unwrap(),
            Recovery::ExclusionReleased
        );
        assert!(
            restored
                .claim_once(id, &restored_worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        let rebound = ExclusionReleaseSelection {
            authority: fresh.clone(),
            ..release_selection(&restored, &record.hold)
        };
        assert!(matches!(
            restored.release_without_repeat(&rebound),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    assert_eq!(
        restored.lookup_hold_release(&plain.id).unwrap(),
        Some(assessed_record)
    );
    println!(
        "{}",
        serde_json::json!({
            "case": "R32-P32", "backend": "postgresql", "check": "race+inactive-restore",
            "exclusion_only_releases": released.len(), "competing_release_refused": true,
            "corruptions_rejected": 3 * released.len(), "restored_authority": fresh.incarnation,
        })
    );
}
