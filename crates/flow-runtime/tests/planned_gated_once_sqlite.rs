//! Trusted first-attempt execution of pinned gated write-once plans on SQLite.
#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_dispatch_gate::SealDispatchGate,
    native_repeat::RepeatRisk,
    native_task::{
        Admission, Cancellation, Completion, Deployment, Fence, Invocation, InvocationId,
        LossPolicy, OutcomeStatus, ReadyPage, Receipt, Recovery, Rejection, TaskCommands,
    },
    once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_runtime::native_worker::{
    GatedOnceCommands, GatedOncePlan, RunError, run_gated_once, run_once_replacement, run_ordinary,
};
use flow_store::native_task::{CommandError, SqliteTaskStore};
use std::{convert::Infallible, fs, io, os::unix::fs::DirBuilderExt, path::PathBuf};

const SPACE: &str = "planned-gated-once-fixture";
const LEASE_MS: u32 = 60_000;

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
                "rustflow-planned-gated-once-{}-{nonce}",
                std::process::id()
            ));
            match fs::DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => return Self(path),
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => (),
                Err(err) => panic!("create planned gated once fixture: {err}"),
            }
        }
        unreachable!()
    }

    fn db(&self) -> PathBuf {
        self.0.join("source.sqlite")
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

fn asset(partition: &str) -> WriteScope {
    WriteScope::Asset {
        asset: key("orders"),
        partition: Some(key(partition)),
    }
}

fn resource() -> WriteScope {
    WriteScope::Resource(key("export"))
}

fn writes(scopes: &[WriteScope]) -> WriteSet {
    WriteSet::new(key(SPACE), scopes).unwrap()
}

fn invocation(run: &str, task: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"ordinary-outcome"),
        loss_policy: LossPolicy::Hold,
    }
}

struct Fixture {
    scratch: Scratch,
    worker: String,
    task: Invocation,
    predecessor: Invocation,
    predecessors: Vec<String>,
    writes: WriteSet,
}

impl Fixture {
    fn new() -> Self {
        let scratch = Scratch::new();
        let mut store = SqliteTaskStore::initialize(&scratch.db(), SPACE).unwrap();
        let worker = store.register_worker("writer").unwrap();
        let task = invocation("planned", "writer");
        let predecessor = invocation("planned", "extract");
        let predecessors = vec![predecessor.id.task.clone()];
        let writes = writes(&[asset("today"), asset("tomorrow"), resource()]);
        store.submit(&predecessor).unwrap();
        store
            .submit_planned_gated_once(&task, &predecessors, &writes)
            .unwrap();
        Self {
            scratch,
            worker,
            task,
            predecessor,
            predecessors,
            writes,
        }
    }

    fn open(&self) -> SqliteTaskStore {
        SqliteTaskStore::open(&self.scratch.db()).unwrap()
    }

    fn recover(&self, store: &SqliteTaskStore) -> GatedOncePlan {
        GatedOncePlan::recover(store, &self.task, &self.predecessors, &self.writes)
            .unwrap()
            .expect("exact trusted pins must recover after reopen")
    }

    fn finish_predecessor(&self, store: &mut SqliteTaskStore) {
        assert!(
            run_ordinary(
                store,
                &self.predecessor.id,
                &self.worker,
                LEASE_MS,
                |_| (),
                |_| Ok::<_, Infallible>(b"extracted".to_vec()),
            )
            .unwrap()
            .is_some()
        );
    }
}

fn no_body(_: &Fence) -> bool {
    panic!("unexpected task body")
}

fn no_preparation(_: &bool) -> Result<Vec<u8>, Infallible> {
    panic!("unexpected outcome preparation")
}

fn assert_no_dispatch(
    store: &mut SqliteTaskStore,
    plan: &GatedOncePlan,
    worker: &str,
    inputs_available: impl FnOnce(&Invocation) -> bool,
) {
    assert!(
        run_gated_once(
            store,
            plan,
            worker,
            LEASE_MS,
            inputs_available,
            no_body,
            no_preparation,
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn reopen_recovers_only_the_exact_trusted_plan() {
    let f = Fixture::new();
    let store = f.open();
    f.recover(&store);
    let mut changed_inputs = f.task.clone();
    changed_inputs.inputs = blob_digest(b"different inputs");
    let mut changed_output = f.task.clone();
    changed_output.output_contract = blob_digest(b"different output contract");
    let mut changed_definition = f.task.clone();
    changed_definition.definition = blob_digest(b"different definition");
    let partial_writes = writes(&[asset("today"), resource()]);
    for (task, predecessors, scopes) in [
        (&changed_inputs, f.predecessors.as_slice(), &f.writes),
        (&changed_output, &f.predecessors, &f.writes),
        (&changed_definition, &f.predecessors, &f.writes),
        (&f.task, &[], &f.writes),
        (&f.task, &f.predecessors, &partial_writes),
    ] {
        assert!(matches!(
            GatedOncePlan::recover(&store, task, predecessors, scopes),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    for task in [&f.predecessor, &invocation("missing", "writer")] {
        assert!(
            GatedOncePlan::recover(&store, task, &[], &f.writes)
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn waits_for_predecessor_and_inputs_then_accepts_false_and_retains_guards() {
    let f = Fixture::new();
    let mut store = f.open();
    let plan = f.recover(&store);
    assert_no_dispatch(&mut store, &plan, &f.worker, |_| true);
    f.finish_predecessor(&mut store);

    let mut checked = false;
    assert_no_dispatch(&mut store, &plan, &f.worker, |pinned| {
        assert_eq!(pinned, &f.task);
        checked = true;
        false
    });
    assert!(checked);

    let mut peer = f.open();
    let mut body_fence = None;
    let accepted = run_gated_once(
        &mut store,
        &plan,
        &f.worker,
        LEASE_MS,
        |pinned| {
            assert_eq!(pinned, &f.task);
            true
        },
        |fence| {
            assert_eq!(fence.invocation, f.task.id);
            assert_eq!(fence.deployment, *peer.deployment());
            assert_eq!(fence.worker_incarnation, f.worker);
            assert_eq!(fence.epoch, 1);
            // A separate connection must already see the grant as spent.
            assert!(!peer.authorize_gated_dispatch(fence).unwrap());
            body_fence = Some(fence.clone());
            false
        },
        |value| {
            assert!(!value);
            Ok::<_, Infallible>(b"false".to_vec())
        },
    )
    .unwrap()
    .expect("missing inputs must not have spent the first attempt");
    assert!(!accepted.value);
    let completion = &accepted.receipt.completion;
    assert_eq!(Some(&completion.fence), body_fence.as_ref());
    assert_eq!(completion.status, OutcomeStatus::Succeeded);
    assert_eq!(completion.outcome, blob_digest(b"false"));
    drop(store);
    let mut store = f.open();
    assert_eq!(
        store.lookup(&completion.commit).unwrap(),
        Some(accepted.receipt)
    );
    assert_eq!(store.inspect_hold(&f.task.id).unwrap(), None);
    assert_no_dispatch(&mut store, &plan, &f.worker, |_| true);

    // Completion releases live exclusion, but each asset guard survives.
    for partition in ["today", "tomorrow"] {
        let probe = invocation(partition, "ordinary-overlap");
        store
            .submit_scoped(&probe, &writes(&[asset(partition)]))
            .unwrap();
        assert!(
            store
                .claim(&probe.id, &f.worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
    }
    let repeat = invocation("new-run", "writer");
    store
        .submit_planned_gated_once(&repeat, &[], &f.writes)
        .unwrap();
    let repeat_plan = GatedOncePlan::recover(&store, &repeat, &[], &f.writes)
        .unwrap()
        .unwrap();
    assert_no_dispatch(&mut store, &repeat_plan, &f.worker, |_| true);
    let safe = invocation("safe-run", "ordinary-disjoint");
    store
        .submit_scoped(&safe, &writes(&[asset("later"), resource()]))
        .unwrap();
    assert!(
        store
            .claim(&safe.id, &f.worker, LEASE_MS)
            .unwrap()
            .is_some()
    );
}

#[derive(Clone, Copy)]
enum LostReply {
    Reservation,
    Authorization,
}

// Execute the real transactions, but return a transport error after a commit.
// Keep the fence on the test side; it must not be recovered by the runner.
struct DiscardReply<'a> {
    store: &'a mut SqliteTaskStore,
    lost: LostReply,
    fence: Option<Fence>,
    authorized: bool,
}

fn discarded_reply() -> CommandError {
    CommandError::Io(io::Error::new(
        io::ErrorKind::ConnectionReset,
        "discarded committed reply",
    ))
}

impl GatedOnceCommands for DiscardReply<'_> {
    fn reserve_gated_once(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Fence>, Self::Error> {
        assert!(self.fence.is_none(), "must not retry reservation");
        let fence = self
            .store
            .reserve_gated_once(id, worker, lease_ms)?
            .expect("the real reservation must commit");
        self.fence = Some(fence.clone());
        match self.lost {
            LostReply::Reservation => Err(discarded_reply()),
            LostReply::Authorization => Ok(Some(fence)),
        }
    }

    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool, Self::Error> {
        assert!(matches!(self.lost, LostReply::Authorization));
        assert!(!self.authorized, "must not retry authorization");
        assert_eq!(self.fence.as_ref(), Some(fence));
        assert!(self.store.authorize_gated_dispatch(fence)?);
        self.authorized = true;
        Err(discarded_reply())
    }
}

impl TaskCommands for DiscardReply<'_> {
    type Error = CommandError;

    fn deployment(&self) -> &Deployment {
        self.store.deployment()
    }
    fn register_worker(&mut self, _: &str) -> Result<String, Self::Error> {
        unreachable!()
    }
    fn submit(&mut self, _: &Invocation) -> Result<(), Self::Error> {
        unreachable!()
    }
    fn ready(&self, _: Option<&InvocationId>, _: u32) -> Result<ReadyPage, Self::Error> {
        unreachable!()
    }
    fn expired(&self, _: u32) -> Result<Vec<InvocationId>, Self::Error> {
        unreachable!()
    }
    fn claim(
        &mut self,
        _: &InvocationId,
        _: &str,
        _: u32,
    ) -> Result<Option<Admission>, Self::Error> {
        panic!("unexpected ordinary claim")
    }
    fn renew(&mut self, _: &Fence, _: u32) -> Result<i64, Self::Error> {
        unreachable!()
    }
    fn recover_expired(&mut self, _: &InvocationId) -> Result<Recovery, Self::Error> {
        unreachable!()
    }
    fn cancel(&mut self, _: &InvocationId) -> Result<Cancellation, Self::Error> {
        unreachable!()
    }
    fn complete(&mut self, _: &Completion) -> Result<Receipt, Self::Error> {
        panic!("unexpected completion after a lost reply")
    }
    fn lookup(&self, _: &str) -> Result<Option<Receipt>, Self::Error> {
        unreachable!()
    }
}

fn check_lost_reply(lost: LostReply) {
    let f = Fixture::new();
    let mut store = f.open();
    f.finish_predecessor(&mut store);
    let plan = f.recover(&store);
    let mut fault = DiscardReply {
        store: &mut store,
        lost,
        fence: None,
        authorized: false,
    };
    let result = run_gated_once(
        &mut fault,
        &plan,
        &f.worker,
        LEASE_MS,
        |_| true,
        no_body,
        no_preparation,
    );
    let error = match (lost, result) {
        (LostReply::Reservation, Err(RunError::Claim(CommandError::Io(error))))
        | (LostReply::Authorization, Err(RunError::Authorization(CommandError::Io(error)))) => {
            error
        }
        (_, other) => panic!("expected the discarded reply at its command boundary, got {other:?}"),
    };
    assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
    let fence = fault.fence.expect("the reservation committed");
    drop(store);

    let mut store = f.open();
    let recovered = f.recover(&store);
    assert_no_dispatch(&mut store, &recovered, &f.worker, |_| true);
    assert_eq!(
        store.cancel(&f.task.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let hold = store.inspect_hold(&f.task.id).unwrap().unwrap();
    assert_eq!(hold.summary.attempt, fence.attempt);
    assert_eq!(hold.writes, f.writes);
    let seal = SealDispatchGate {
        authority: store.deployment().clone(),
        hold,
        actor: key("operator"),
        reason: key("probe-durable-gate"),
    };
    let sealed = store.seal_dispatch_without_authorization(&seal);
    match lost {
        LostReply::Reservation => assert!(sealed.unwrap()),
        LostReply::Authorization => {
            assert!(matches!(
                sealed,
                Err(CommandError::Rejected(Rejection::Conflict))
            ));
        }
    }

    // A resource-only write has no once guard; the unresolved hold blocks it.
    let probe = invocation("resource-probe", "ordinary");
    store.submit_scoped(&probe, &writes(&[resource()])).unwrap();
    assert!(
        store
            .claim(&probe.id, &f.worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
}

#[test]
fn discarded_reservation_reply_prevents_body_and_preparation() {
    check_lost_reply(LostReply::Reservation);
}

#[test]
fn discarded_authorization_reply_prevents_body_and_preparation() {
    check_lost_reply(LostReply::Authorization);
}

#[test]
fn a_named_replacement_requires_its_separate_recovery_runner() {
    let f = Fixture::new();
    let mut store = f.open();
    f.finish_predecessor(&mut store);
    let original = store
        .reserve_gated_once(&f.task.id, &f.worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert!(store.authorize_gated_dispatch(&original).unwrap());
    assert_eq!(
        store.cancel(&f.task.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let replacement = invocation("replacement", "writer");
    store
        .submit_planned_gated_once(&replacement, &[], &f.writes)
        .unwrap();
    let plan = GatedOncePlan::recover(&store, &replacement, &[], &f.writes)
        .unwrap()
        .unwrap();
    let decision = OnceRecoveryRequest {
        authority: store.deployment().clone(),
        original: store.inspect_hold(&f.task.id).unwrap().unwrap(),
        replacement: replacement.id.clone(),
        actor: key("operator"),
        reason: key("fixture-recovery"),
        action: OnceRecoveryAction::DeliberateRepeat {
            risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
        },
    };
    assert!(store.record_once_recovery(&decision).unwrap());
    drop(store);

    let mut store = f.open();
    assert_no_dispatch(&mut store, &plan, &f.worker, |_| true);
    assert_eq!(
        store.inspect_hold(&f.task.id).unwrap(),
        Some(decision.original.clone())
    );
    let accepted = run_once_replacement(
        &mut store,
        &decision,
        &f.worker,
        LEASE_MS,
        |fence| {
            assert_eq!(fence.invocation, replacement.id);
            assert_ne!(fence.attempt, original.attempt);
        },
        |_| Ok::<_, Infallible>(b"replacement outcome".to_vec()),
    )
    .unwrap()
    .expect("only the named recovery route can use the decision");
    assert_eq!(accepted.receipt.completion.status, OutcomeStatus::Succeeded);
}
