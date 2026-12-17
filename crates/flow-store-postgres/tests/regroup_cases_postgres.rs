//! R32 regrouping cases on native PostgreSQL: a previously admitted protected
//! input B1 is regrouped with B2 (P33) under a fresh run, group and operation
//! (W25). B1's retained consumer/input application key refuses every such
//! candidate while B1 is held, across a hard server restart, after an assessed
//! exclusion release that grants no repeat, and after a successful or empty
//! completion. B2 alone, a corrected B1 version and an explicitly authorized
//! reprocessing generation remain distinct applications. Refused candidates
//! are also offered to the trusted ordinary worker entry point, whose body
//! must not run.
//!
//! Run each test on its own fresh disposable database, except
//! `held_regroup_survives_restart_and_assessed_release`, which must run on the
//! database that `held_b1_regrouped_with_b2_is_refused_while_held` used, after
//! a hard PostgreSQL server restart.

use std::{convert::Infallible, num::NonZeroU64, thread, time::Duration};

use flow_model::{
    identity::blob_digest,
    native_hold::{HoldDetails, HoldReason, StoppedAndAssessed},
    native_task::{
        Admission, Cancellation, Completion, Deployment, Fence, Invocation, InvocationId,
        LossPolicy, OutcomeStatus, Receipt, Recovery, TaskCommands,
    },
    protected_admission::{
        ApplicationBinding, ExactInputVersion, InputVersionKind, OperationBinding,
        ProtectedAdmission, RepeatConflict, StableKey, WriteScope, WriteSet,
    },
};
use flow_runtime::native_worker::run_ordinary;
use flow_store_postgres::PostgresTasks;
use postgres::{Client, Config, NoTls};

const NAMESPACE: &str = "regroup-cases";
const LEASE_MS: u32 = 60_000;
/// Short enough to lapse during `expire()`.
const LOST_LEASE_MS: u32 = 250;
/// The production target that the original B1 load writes.
const WAREHOUSE: &str = "warehouse-orders";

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
        incarnation: "regroup-cases-source".into(),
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

/// One fixture scenario; the prefix keeps scenarios sharing a database apart.
#[derive(Clone, Copy)]
struct Fx(&'static str);

struct Candidate {
    label: String,
    task: Invocation,
    admission: ProtectedAdmission,
}

impl Fx {
    fn name(self, value: &str) -> String {
        format!("{}-{value}", self.0)
    }

    /// One accepted batch applied by the stable warehouse consumer.
    fn batch(self, version: &str, generation: u64) -> ApplicationBinding {
        ApplicationBinding {
            namespace: key(NAMESPACE),
            consumer: key("warehouse-orders-loader"),
            processing_generation: NonZeroU64::new(generation).unwrap(),
            input: ExactInputVersion::new(
                InputVersionKind::AcceptedBatch,
                &format!("orders:{}", self.name(version)),
            )
            .unwrap(),
        }
    }

    fn b1(self) -> ApplicationBinding {
        self.batch("b1-v1", 1)
    }

    fn b2(self) -> ApplicationBinding {
        self.batch("b2-v1", 1)
    }

    fn load(
        self,
        operation: &str,
        inputs: &[ApplicationBinding],
        writes: &str,
    ) -> ProtectedAdmission {
        ProtectedAdmission::new(
            OperationBinding {
                namespace: key(NAMESPACE),
                operation: key(&self.name(operation)),
            },
            inputs,
            WriteSet::new(
                key(NAMESPACE),
                &[WriteScope::Resource(key(&self.name(writes)))],
            )
            .unwrap(),
        )
        .unwrap()
    }

    /// A fresh run with its own definition, revision and task name, so no
    /// run, invocation, revision or group identity matches the original.
    fn invocation(self, label: &str) -> Invocation {
        let run = self.name(label);
        Invocation {
            id: InvocationId {
                run: run.clone(),
                revision: format!("{run}-rev"),
                task: format!("{run}-task"),
            },
            definition: blob_digest(run.as_bytes()),
            inputs: blob_digest(format!("{run}-inputs").as_bytes()),
            output_contract: blob_digest(b"warehouse-load-outcome"),
            loss_policy: LossPolicy::Hold,
        }
    }

    fn candidate(
        self,
        label: &str,
        operation: &str,
        inputs: &[ApplicationBinding],
        writes: &str,
    ) -> Candidate {
        Candidate {
            label: self.name(label),
            task: self.invocation(label),
            admission: self.load(operation, inputs, writes),
        }
    }

    fn original(self) -> (Invocation, ProtectedAdmission) {
        (
            self.invocation("original-b1"),
            self.load("merge-b1", &[self.b1()], WAREHOUSE),
        )
    }

    /// Fresh group/operation identities that still contain B1 at processing
    /// generation one. The `*-elsewhere` candidates declare a nonoverlapping
    /// resource so the application key, not write overlap, refuses them.
    fn regrouped(self) -> Vec<Candidate> {
        let (b1, b2) = (self.b1(), self.b2());
        vec![
            self.candidate(
                "regroup-b1-b2",
                "merge-b1-b2",
                &[b1.clone(), b2.clone()],
                WAREHOUSE,
            ),
            self.candidate(
                "regroup-b2-b1-elsewhere",
                "merge-b2-b1-shadow",
                &[b2.clone(), b1.clone()],
                "warehouse-shadow",
            ),
            self.candidate(
                "b1-new-operation-elsewhere",
                "merge-b1-again",
                &[b1],
                "warehouse-shadow-2",
            ),
            // The original operation over different inputs is not a repeat permit.
            self.candidate(
                "same-operation-b2-elsewhere",
                "merge-b1",
                &[b2],
                "warehouse-shadow-3",
            ),
        ]
    }

    /// Distinct applications on the production target.
    fn distinct(self) -> Vec<Candidate> {
        vec![
            self.candidate("b2-only", "merge-b2", &[self.b2()], WAREHOUSE),
            self.candidate(
                "corrected-b1-v2",
                "merge-b1-v2",
                &[self.batch("b1-v2", 1)],
                WAREHOUSE,
            ),
            self.candidate(
                "reprocess-b1-generation-2",
                "reprocess-b1-g2",
                &[self.batch("b1-v1", 2)],
                WAREHOUSE,
            ),
        ]
    }
}

fn no_body(_: &Admission) {
    panic!("a refused regrouped candidate ran user work");
}

fn no_prepare(_: &()) -> Result<Vec<u8>, Infallible> {
    panic!("a refused regrouped candidate prepared an outcome");
}

fn refused(
    store: &mut PostgresTasks,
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
    store: &mut PostgresTasks,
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

fn admitted(store: &mut PostgresTasks, c: &Candidate, worker: &str) -> Receipt {
    store.submit_protected(&c.task, &c.admission).unwrap();
    let fence = store
        .claim_protected(&c.task.id, worker, LEASE_MS, &c.admission)
        .unwrap()
        .unwrap_or_else(|| panic!("{} refused", c.label))
        .fence;
    succeed(store, fence, &c.label, c.label.as_bytes())
}

fn assert_held(
    store: &PostgresTasks,
    id: &InvocationId,
    admission: &ProtectedAdmission,
    reason: HoldReason,
) -> HoldDetails {
    let hold = store.inspect_hold(id).unwrap().unwrap();
    assert_eq!(&hold.summary.invocation, id);
    assert_eq!(hold.summary.epoch, 1);
    assert_eq!(hold.summary.reason, reason);
    assert_eq!(&hold.writes, admission.writes());
    assert!(
        store
            .list_holds(None, 100)
            .unwrap()
            .holds
            .contains(&hold.summary)
    );
    hold
}

const HELD: Fx = Fx("held");

/// P33 and W25 with an unresolved prior dispatch: admit {B1}, lose the lease
/// after possible dispatch, then request B1 regrouped with B2 under fresh
/// runs, groups and operations, from the original and a peer connection.
#[test]
#[ignore = "run on a disposable PostgreSQL fixture"]
fn held_b1_regrouped_with_b2_is_refused_while_held() {
    let mut store = initialize();
    let lost = store.register_worker("lost-worker").unwrap();
    let worker = store.register_worker("fresh-worker").unwrap();
    let (original, o1) = HELD.original();
    store.submit_protected(&original, &o1).unwrap();
    let fence = store
        .claim_protected(&original.id, &lost, LOST_LEASE_MS, &o1)
        .unwrap()
        .unwrap()
        .fence;
    assert_eq!(fence.epoch, 1);
    thread::sleep(Duration::from_millis(u64::from(LOST_LEASE_MS) + 150));
    assert!(store.expired(100).unwrap().contains(&original.id));
    assert_eq!(store.recover_expired(&original.id).unwrap(), Recovery::Held);
    let hold = assert_held(
        &store,
        &original.id,
        &o1,
        HoldReason::PriorDispatchUnresolved,
    );
    assert_eq!(hold.summary.attempt, fence.attempt);
    assert!(store.renew(&fence, LEASE_MS).is_err());

    let candidates = HELD.regrouped();
    for c in &candidates {
        store.submit_protected(&c.task, &c.admission).unwrap();
    }
    refused(&mut store, &o1, &candidates, &worker);
    original_not_redispatched(&mut store, &original, &o1, &worker);
    let mut peer = attach();
    let peer_worker = peer.register_worker("peer-worker").unwrap();
    refused(&mut peer, &o1, &candidates, &peer_worker);
    // Unrelated safe work: a different batch on a different target.
    let independent = HELD.candidate(
        "independent-b3",
        "merge-b3",
        &[HELD.batch("b3-v1", 1)],
        "warehouse-b3",
    );
    admitted(&mut peer, &independent, &peer_worker);
    println!(
        "{}",
        serde_json::json!({
            "case": "R32-P33+R32-W25", "backend": "postgresql", "prior": "held",
            "held_attempt": fence.attempt, "hold_generation": hold.summary.generation,
            "regrouped_candidates_refused": candidates.len(), "regrouped_bodies_run": 0,
            "independent_while_held": true,
        })
    );
}

/// Continuation after a hard server restart: the hold and B1's application
/// key persist; an assessed exclusion release grants no repeat, so every
/// regrouped candidate stays refused while distinct applications proceed.
#[test]
#[ignore = "run after held_b1_regrouped_with_b2_is_refused_while_held and a server restart"]
fn held_regroup_survives_restart_and_assessed_release() {
    let mut store = attach();
    let worker = store.register_worker("after-restart-worker").unwrap();
    let (original, o1) = HELD.original();
    let candidates = HELD.regrouped();
    assert_eq!(store.recover_expired(&original.id).unwrap(), Recovery::Held);
    let hold = assert_held(
        &store,
        &original.id,
        &o1,
        HoldReason::PriorDispatchUnresolved,
    );
    refused(&mut store, &o1, &candidates, &worker);
    original_not_redispatched(&mut store, &original, &o1, &worker);
    assert!(
        store
            .lookup(&HELD.name("independent-b3"))
            .unwrap()
            .is_some()
    );
    // Cancellation keeps the hold; it is not a release or a repeat permit.
    assert_eq!(
        store.cancel(&original.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let hold = HoldDetails {
        summary: flow_model::native_hold::HoldSummary {
            reason: HoldReason::CancelledAfterAdmission,
            ..hold.summary
        },
        writes: hold.writes,
    };
    assert_eq!(
        assert_held(
            &store,
            &original.id,
            &o1,
            HoldReason::CancelledAfterAdmission
        ),
        hold
    );
    refused(&mut store, &o1, &candidates, &worker);

    // Nothing in the fixture runs external work; the callback stands in for
    // a trusted adapter's exact stop and effect assessment.
    let assessment = StoppedAndAssessed {
        deployment: store.deployment().clone(),
        hold: hold.clone(),
        actor: key("operator"),
        reason: key("retire-without-repeat"),
        evidence: blob_digest(b"fixture assessment"),
    };
    let receipt = store
        .release_stopped_and_assessed(&assessment, |given| given == &assessment)
        .unwrap();
    assert_eq!(receipt.hold_generation, hold.summary.generation);
    let after_release = |store: &mut PostgresTasks, worker: &str| {
        assert!(store.inspect_hold(&original.id).unwrap().is_none());
        let record = store.lookup_hold_release(&original.id).unwrap().unwrap();
        assert_eq!(record.hold, hold);
        assert_eq!(record.receipt, receipt);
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
    after_release(&mut store, &worker);
    let mut peer = attach();
    let peer_worker = peer.register_worker("peer-after-release").unwrap();
    after_release(&mut peer, &peer_worker);

    let distinct = HELD.distinct();
    for c in &distinct {
        assert_eq!(c.admission.repeat_conflict(&o1), None, "{}", c.label);
        admitted(&mut peer, c, &peer_worker);
    }
    refused(&mut store, &o1, &candidates, &worker);
    assert_eq!(
        store.recover_expired(&original.id).unwrap(),
        Recovery::ExclusionReleased
    );
    println!(
        "{}",
        serde_json::json!({
            "case": "R32-P33+R32-W25", "backend": "postgresql", "prior": "held-restart-released",
            "after_server_restart": true, "hold_generation": hold.summary.generation,
            "release_generation": receipt.release_generation,
            "regrouped_candidates_refused": candidates.len(), "regrouped_bodies_run": 0,
            "distinct_applications_admitted": distinct.len(),
        })
    );
}

/// P33 and W25 after a successful (non-empty or empty) B1 outcome: success
/// releases exclusion but retains the application key.
#[test]
#[ignore = "run on a disposable PostgreSQL fixture"]
fn completed_b1_regrouped_with_b2_is_refused_and_b2_proceeds() {
    let mut store = initialize();
    let worker = store.register_worker("worker").unwrap();
    for (fx, outcome) in [(Fx("rows"), &b"rows=42"[..]), (Fx("empty"), &b""[..])] {
        let (original, o1) = fx.original();
        store.submit_protected(&original, &o1).unwrap();
        let fence = store
            .claim_protected(&original.id, &worker, LEASE_MS, &o1)
            .unwrap()
            .unwrap()
            .fence;
        let commit = fx.name("original-b1");
        let receipt = succeed(&mut store, fence, &commit, outcome);
        assert!(store.inspect_hold(&original.id).unwrap().is_none());

        let candidates = fx.regrouped();
        for c in &candidates {
            store.submit_protected(&c.task, &c.admission).unwrap();
        }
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

        let mut peer = attach();
        let peer_worker = peer.register_worker(&fx.name("peer-worker")).unwrap();
        refused(&mut peer, &o1, &candidates, &peer_worker);
        let distinct = fx.distinct();
        for c in &distinct {
            admitted(&mut peer, c, &peer_worker);
        }
        refused(&mut store, &o1, &candidates, &worker);
        assert_eq!(store.lookup(&commit).unwrap(), Some(receipt));
        println!(
            "{}",
            serde_json::json!({
                "case": "R32-P33+R32-W25", "backend": "postgresql", "prior": "succeeded",
                "empty_outcome": outcome.is_empty(),
                "regrouped_candidates_refused": candidates.len(), "regrouped_bodies_run": 0,
                "distinct_applications_admitted": distinct.len(),
            })
        );
    }
}
