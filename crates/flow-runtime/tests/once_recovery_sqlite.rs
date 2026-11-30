//! Native SQLite write-once recovery audits, reservations and worker dispatch.
#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_dispatch_gate::SealDispatchGate,
    native_hold::StoppedAndAssessed,
    native_repeat::RepeatRisk,
    native_task::{
        Admission, Cancellation, Completion, Deployment, Fence, Invocation, InvocationId,
        LossPolicy, OutcomeStatus, ReadyPage, Receipt, Recovery, Rejection, TaskCommands,
    },
    once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_runtime::native_worker::{OnceReplacementCommands, RunError, run_once_replacement};
use flow_store::native_task::{CommandError, SqliteTaskStore};
use std::{convert::Infallible, fs, io, os::unix::fs::DirBuilderExt, path::PathBuf, sync::Barrier};

const SPACE: &str = "once-recovery-fixture";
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
                "rustflow-once-recovery-{}-{nonce}",
                std::process::id()
            ));
            match fs::DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => return Self(path),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => (),
                Err(err) => panic!("create once recovery fixture: {err}"),
            }
        }
        unreachable!()
    }

    fn source(&self) -> PathBuf {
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

fn invocation(run: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: "writer".into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"ordinary-outcome"),
        loss_policy: LossPolicy::Hold,
    }
}

fn repeat() -> OnceRecoveryAction {
    OnceRecoveryAction::DeliberateRepeat {
        risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
    }
}

#[derive(Clone, Copy, Debug)]
enum OriginalRoute {
    ReservedThenSealed,
    Authorized,
    Ungated,
}

struct Fixture {
    store: SqliteTaskStore,
    worker: String,
    request: OnceRecoveryRequest,
    scratch: Scratch,
}

impl Fixture {
    fn new(route: OriginalRoute) -> Self {
        let scratch = Scratch::new();
        let mut store = SqliteTaskStore::initialize(&scratch.source(), SPACE).unwrap();
        let worker = store.register_worker("writer").unwrap();
        let original = invocation("original");
        let replacement = invocation("replacement");
        let scopes = writes(&[asset("today"), asset("tomorrow"), resource()]);
        let fence = match route {
            OriginalRoute::ReservedThenSealed | OriginalRoute::Authorized => {
                store.submit_gated_once(&original, &scopes).unwrap();
                let fence = store
                    .reserve_gated_once(&original.id, &worker, LEASE_MS)
                    .unwrap()
                    .unwrap();
                if matches!(route, OriginalRoute::Authorized) {
                    assert!(store.authorize_gated_dispatch(&fence).unwrap());
                }
                fence
            }
            OriginalRoute::Ungated => {
                store.submit_once(&original, &scopes).unwrap();
                store
                    .claim_once(&original.id, &worker, LEASE_MS)
                    .unwrap()
                    .unwrap()
                    .fence
            }
        };
        assert_eq!(
            store.cancel(&original.id).unwrap(),
            Cancellation::HeldForRecovery
        );
        let hold = store.inspect_hold(&original.id).unwrap().unwrap();
        assert_eq!(hold.summary.attempt, fence.attempt);
        assert_eq!(hold.writes, scopes);
        store.submit_gated_once(&replacement, &scopes).unwrap();

        let mut request = OnceRecoveryRequest {
            authority: store.deployment().clone(),
            original: hold,
            replacement: replacement.id,
            actor: key("recovery-operator"),
            reason: key("fixture-recovery"),
            action: repeat(),
        };
        if matches!(route, OriginalRoute::ReservedThenSealed) {
            // A reservation without authorization is not evidence of possible dispatch.
            Self::assert_rejected_without_audit(&mut store, &request);
            let seal = SealDispatchGate {
                authority: request.authority.clone(),
                hold: request.original.clone(),
                actor: key("seal-operator"),
                reason: key("never-authorized"),
            };
            assert!(store.seal_dispatch_without_authorization(&seal).unwrap());
            let retained = store
                .lookup_dispatch_gate_seal(&original.id)
                .unwrap()
                .unwrap();
            let mut forged = retained.clone();
            forged.actor = key("different-seal-operator");
            request.action = OnceRecoveryAction::NonStart {
                seal: Box::new(forged),
            };
            Self::assert_rejected_without_audit(&mut store, &request);
            request.action = OnceRecoveryAction::NonStart {
                seal: Box::new(retained),
            };
        }
        Self {
            store,
            worker,
            request,
            scratch,
        }
    }

    fn assert_rejected_without_audit(store: &mut SqliteTaskStore, request: &OnceRecoveryRequest) {
        assert!(matches!(
            store.record_once_recovery(request),
            Err(CommandError::Rejected(_))
        ));
        assert_eq!(
            store
                .lookup_once_recovery(&request.original.summary.invocation)
                .unwrap(),
            None
        );
    }

    fn release(&mut self) {
        // No fixture starts external work. The callback stands in for a trusted
        // adapter's exact stop and partial-effect assessment.
        let assessment = StoppedAndAssessed {
            deployment: self.request.authority.clone(),
            hold: self.request.original.clone(),
            actor: key("release-operator"),
            reason: key("fixture-assessed"),
            evidence: blob_digest(b"fixture assessment"),
        };
        self.store
            .release_stopped_and_assessed(&assessment, |wanted| wanted == &assessment)
            .unwrap();
        assert_eq!(
            self.store
                .inspect_hold(&assessment.hold.summary.invocation)
                .unwrap(),
            None
        );
    }
}

#[test]
fn both_recovery_actions_are_exact_audits_and_leave_exclusion_with_the_original() {
    for route in [
        OriginalRoute::ReservedThenSealed,
        OriginalRoute::Authorized,
        OriginalRoute::Ungated,
    ] {
        let mut f = Fixture::new(route);
        let request = f.request.clone();
        let original = &request.original.summary.invocation;
        let replacement = &request.replacement;

        let mut changed_pins = invocation("changed-pins");
        changed_pins.inputs = blob_digest(b"different-inputs");
        f.store
            .submit_gated_once(&changed_pins, &request.original.writes)
            .unwrap();
        let mut wrong = request.clone();
        wrong.replacement = changed_pins.id;
        Fixture::assert_rejected_without_audit(&mut f.store, &wrong);

        let partial = invocation("partial-writes");
        f.store
            .submit_gated_once(&partial, &writes(&[asset("today"), asset("tomorrow")]))
            .unwrap();
        wrong.replacement = partial.id;
        Fixture::assert_rejected_without_audit(&mut f.store, &wrong);

        let ungated = invocation("ungated-replacement");
        f.store
            .submit_once(&ungated, &request.original.writes)
            .unwrap();
        wrong.replacement = ungated.id;
        Fixture::assert_rejected_without_audit(&mut f.store, &wrong);
        assert_eq!(
            f.store.inspect_hold(original).unwrap(),
            Some(request.original.clone())
        );

        let alternate = invocation("another-exact-replacement");
        f.store
            .submit_gated_once(&alternate, &request.original.writes)
            .unwrap();

        // Competing exact recordings from separate connections acknowledge a
        // single durable write; they cannot produce two fresh decisions.
        let mut peer = SqliteTaskStore::open(&f.scratch.source()).unwrap();
        let start = Barrier::new(2);
        let (first, second) = std::thread::scope(|scope| {
            let rival = scope.spawn(|| {
                start.wait();
                peer.record_once_recovery(&request).unwrap()
            });
            start.wait();
            (
                f.store.record_once_recovery(&request).unwrap(),
                rival.join().unwrap(),
            )
        });
        assert_ne!(first, second, "route: {route:?}");
        assert_eq!(
            peer.lookup_once_recovery(original).unwrap(),
            Some(request.clone())
        );
        assert_eq!(peer.lookup_once_recovery(replacement).unwrap(), None);
        for conflict in [
            OnceRecoveryRequest {
                actor: key("other-operator"),
                ..request.clone()
            },
            OnceRecoveryRequest {
                replacement: alternate.id,
                ..request.clone()
            },
        ] {
            assert!(matches!(
                peer.record_once_recovery(&conflict),
                Err(CommandError::Rejected(Rejection::Conflict))
            ));
        }
        assert!(!peer.record_once_recovery(&request).unwrap());

        assert!(
            f.store
                .claim(replacement, &f.worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert!(
            f.store
                .claim_once(replacement, &f.worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert!(
            f.store
                .reserve_gated_once(replacement, &f.worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            f.store.inspect_hold(original).unwrap(),
            Some(request.original.clone())
        );

        // The resource has no write-once guard. This probe isolates live exclusion
        // from asset guards: recording did not release or shrink the hold.
        let probe = invocation("resource-probe");
        f.store
            .submit_scoped(&probe, &writes(&[resource()]))
            .unwrap();
        assert!(
            f.store
                .claim(&probe.id, &f.worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        // The assessed release command currently supports only ungated originals.
        if matches!(route, OriginalRoute::Ungated) {
            f.release();
            assert_eq!(
                f.store.lookup_once_recovery(original).unwrap(),
                Some(request.clone())
            );
            assert!(!f.store.record_once_recovery(&request).unwrap());
            assert!(
                f.store
                    .claim(&probe.id, &f.worker, LEASE_MS)
                    .unwrap()
                    .is_some()
            );
            // Independently check both original asset guards after exclusion is gone.
            for partition in ["today", "tomorrow"] {
                let probe = invocation(partition);
                f.store
                    .submit_scoped(&probe, &writes(&[asset(partition)]))
                    .unwrap();
                assert!(
                    f.store
                        .claim(&probe.id, &f.worker, LEASE_MS)
                        .unwrap()
                        .is_none()
                );
            }
        }
        assert_eq!(
            f.store.cancel(replacement).unwrap(),
            Cancellation::CancelledBeforeDispatch
        );
    }
}

#[test]
fn released_hold_cannot_get_its_first_recovery_audit() {
    let mut f = Fixture::new(OriginalRoute::Ungated);
    f.release();
    Fixture::assert_rejected_without_audit(&mut f.store, &f.request);
}

#[test]
fn abandoned_hold_cannot_get_its_first_recovery_audit() {
    use flow_model::native_hold::{HeldResolutionAction, HeldResolutionRequest};

    for route in [OriginalRoute::ReservedThenSealed, OriginalRoute::Ungated] {
        let mut f = Fixture::new(route);
        f.store
            .record_held_resolution(&HeldResolutionRequest {
                authority: f.request.authority.clone(),
                hold: f.request.original.clone(),
                action: HeldResolutionAction::Abandon,
                actor: key("operator"),
                reason: key("do-not-replace"),
            })
            .unwrap();
        Fixture::assert_rejected_without_audit(&mut f.store, &f.request);
        assert_eq!(
            f.store
                .inspect_hold(&f.request.original.summary.invocation)
                .unwrap(),
            Some(f.request.original)
        );
    }
}

#[test]
fn inactive_restore_reads_history_but_cannot_record_even_an_exact_replay() {
    for route in [
        OriginalRoute::ReservedThenSealed,
        OriginalRoute::Authorized,
        OriginalRoute::Ungated,
    ] {
        let mut f = Fixture::new(route);
        assert!(f.store.record_once_recovery(&f.request).unwrap());
        if matches!(route, OriginalRoute::Ungated) {
            f.release();
        }
        f.store.deactivate().unwrap();
        let copy = f.scratch.0.join("restored.sqlite");
        let mut restored = SqliteTaskStore::restore_inactive(&f.scratch.source(), &copy).unwrap();
        let original = &f.request.original.summary.invocation;
        assert_eq!(
            restored.lookup_once_recovery(original).unwrap(),
            Some(f.request.clone())
        );
        assert!(matches!(
            restored.record_once_recovery(&f.request),
            Err(CommandError::Rejected(Rejection::Inactive))
        ));
        assert!(matches!(
            restored.reserve_once_recovery(&f.request, &f.worker, LEASE_MS),
            Err(CommandError::Rejected(Rejection::Inactive))
        ));

        let active = restored.activate_restored().unwrap();
        assert_ne!(active.incarnation, f.request.authority.incarnation);
        let mut reopened = SqliteTaskStore::open(&copy).unwrap();
        assert_eq!(
            reopened.lookup_once_recovery(original).unwrap(),
            Some(f.request.clone())
        );
        assert!(matches!(
            reopened.record_once_recovery(&f.request),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
        let worker = reopened.register_worker("restored-writer").unwrap();
        assert!(matches!(
            reopened.reserve_once_recovery(&f.request, &worker, LEASE_MS),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
    }
}

#[test]
fn exact_once_recovery_transfers_exclusion_once_and_requires_separate_authorization() {
    for route in [
        OriginalRoute::ReservedThenSealed,
        OriginalRoute::Authorized,
        OriginalRoute::Ungated,
    ] {
        let mut f = Fixture::new(route);
        let request = &f.request;
        let original = &request.original.summary.invocation;
        assert!(
            f.store
                .reserve_once_recovery(request, &f.worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert!(f.store.record_once_recovery(request).unwrap());

        let forged = OnceRecoveryRequest {
            actor: key("different-operator"),
            ..request.clone()
        };
        assert!(matches!(
            f.store.reserve_once_recovery(&forged, &f.worker, LEASE_MS),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(matches!(
            f.store
                .reserve_once_recovery(request, "unregistered", LEASE_MS),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
        assert_eq!(
            f.store.inspect_hold(original).unwrap(),
            Some(request.original.clone())
        );

        let mut peer = SqliteTaskStore::open(&f.scratch.source()).unwrap();
        let start = Barrier::new(2);
        let worker = &f.worker;
        let (first, second) = std::thread::scope(|scope| {
            let rival = scope.spawn(|| {
                start.wait();
                peer.reserve_once_recovery(request, worker, LEASE_MS)
                    .unwrap()
            });
            start.wait();
            let first = f
                .store
                .reserve_once_recovery(request, worker, LEASE_MS)
                .unwrap();
            (first, rival.join().unwrap())
        });
        let fence = match (first, second) {
            (Some(fence), None) | (None, Some(fence)) => fence,
            pair => panic!("expected exactly one reservation for {route:?}, got {pair:?}"),
        };
        assert_eq!(fence.invocation, request.replacement);
        assert_eq!(fence.deployment, request.authority);
        assert_eq!(fence.worker_incarnation, *worker);
        assert_eq!(fence.epoch, 1);
        assert_ne!(fence.attempt, request.original.summary.attempt);
        assert_eq!(peer.inspect_hold(original).unwrap(), None);
        assert_eq!(peer.lookup_hold_release(original).unwrap(), None);
        assert_eq!(
            peer.lookup_once_recovery(original).unwrap(),
            Some(request.clone())
        );
        if let OnceRecoveryAction::NonStart { seal } = &request.action {
            assert_eq!(
                peer.lookup_dispatch_gate_seal(original).unwrap().as_ref(),
                Some(seal.as_ref())
            );
        }

        // This resource has no once guard, so only a live reservation blocks it.
        let probe = invocation("resource-after-transfer");
        peer.submit_scoped(&probe, &writes(&[resource()])).unwrap();
        assert!(peer.claim(&probe.id, worker, LEASE_MS).unwrap().is_none());

        let result = Completion {
            fence: fence.clone(),
            commit: "replacement-outcome".into(),
            status: OutcomeStatus::Succeeded,
            outcome: blob_digest(b"fixture replacement outcome"),
        };
        assert!(matches!(
            peer.complete(&result),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert_eq!(peer.lookup(&result.commit).unwrap(), None);
        assert!(f.store.authorize_gated_dispatch(&fence).unwrap());
        assert!(!peer.authorize_gated_dispatch(&fence).unwrap());
        assert_eq!(peer.complete(&result).unwrap().completion, result);
        assert!(peer.claim(&probe.id, worker, LEASE_MS).unwrap().is_some());

        // Completion ends exclusion, but ordinary writes still cannot bypass
        // either original guard. Reading the audit also checks original ownership.
        for partition in ["today", "tomorrow"] {
            let probe = invocation(partition);
            peer.submit_scoped(&probe, &writes(&[asset(partition)]))
                .unwrap();
            assert!(peer.claim(&probe.id, worker, LEASE_MS).unwrap().is_none());
        }
        assert_eq!(
            peer.lookup_once_recovery(original).unwrap(),
            Some(request.clone())
        );
        assert!(!peer.record_once_recovery(request).unwrap());
        assert!(
            peer.reserve_once_recovery(request, worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn once_replacement_worker_runs_after_committed_authorization_and_accepts_false() {
    for route in [OriginalRoute::ReservedThenSealed, OriginalRoute::Authorized] {
        let mut f = Fixture::new(route);
        let mut peer = SqliteTaskStore::open(&f.scratch.source()).unwrap();
        assert_no_replacement_dispatch(&mut f.store, &f.request, &f.worker);
        assert!(f.store.record_once_recovery(&f.request).unwrap());

        let mut body_fence = None;
        let accepted = run_once_replacement(
            &mut f.store,
            &f.request,
            &f.worker,
            LEASE_MS,
            |fence| {
                assert_eq!(fence.invocation, f.request.replacement);
                assert_eq!(fence.deployment, f.request.authority);
                assert_eq!(fence.worker_incarnation, f.worker);
                assert_ne!(fence.attempt, f.request.original.summary.attempt);
                // Another connection already sees a spent grant, not a fresh one.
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
        .expect("fresh acknowledgement of both commands must dispatch");
        assert!(!accepted.value);
        let completion = &accepted.receipt.completion;
        assert_eq!(Some(&completion.fence), body_fence.as_ref());
        assert_eq!(completion.status, OutcomeStatus::Succeeded);
        assert_eq!(completion.outcome, blob_digest(b"false"));
        assert_no_replacement_dispatch(&mut peer, &f.request, &f.worker);
        assert_eq!(
            peer.lookup(&completion.commit).unwrap(),
            Some(accepted.receipt)
        );
    }
}

fn assert_no_replacement_dispatch(
    store: &mut SqliteTaskStore,
    request: &OnceRecoveryRequest,
    worker: &str,
) {
    assert!(
        run_once_replacement(
            store,
            request,
            worker,
            LEASE_MS,
            |_| -> bool { panic!("unexpected replacement body") },
            |_| -> Result<Vec<u8>, Infallible> { panic!("unexpected outcome preparation") },
        )
        .unwrap()
        .is_none()
    );
}

#[derive(Clone, Copy)]
enum LostReply {
    Reservation,
    Authorization,
}

// Run the real SQLite commands; fault only the reply delivered to the runner.
// Keep the committed fence on the test side so another connection can probe it.
struct DiscardReply<'a> {
    store: &'a mut SqliteTaskStore,
    lost: LostReply,
    fence: Option<Fence>,
    authorized: bool,
}

fn discarded_reply() -> CommandError {
    CommandError::Io(io::Error::new(
        io::ErrorKind::ConnectionReset,
        "discarded reply",
    ))
}

impl OnceReplacementCommands for DiscardReply<'_> {
    fn reserve_once_recovery(
        &mut self,
        request: &OnceRecoveryRequest,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Fence>, Self::Error> {
        assert!(self.fence.is_none(), "must not retry reservation");
        let fence = self
            .store
            .reserve_once_recovery(request, worker, lease_ms)?
            .expect("fixture must commit a reservation before discarding a reply");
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

fn assert_discarded_reply_prevents_dispatch(lost: LostReply) {
    let mut f = Fixture::new(OriginalRoute::ReservedThenSealed);
    assert!(f.store.record_once_recovery(&f.request).unwrap());
    let mut fault = DiscardReply {
        store: &mut f.store,
        lost,
        fence: None,
        authorized: false,
    };
    let result = run_once_replacement(
        &mut fault,
        &f.request,
        &f.worker,
        LEASE_MS,
        |_| -> bool { panic!("lost reply must not run the body") },
        |_| -> Result<Vec<u8>, Infallible> { panic!("lost reply must not prepare an outcome") },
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
    let mut peer = SqliteTaskStore::open(&f.scratch.source()).unwrap();
    let original = &f.request.original.summary.invocation;
    assert_eq!(
        peer.lookup_once_recovery(original).unwrap(),
        Some(f.request.clone())
    );
    assert_eq!(peer.inspect_hold(original).unwrap(), None);
    assert_no_replacement_dispatch(&mut peer, &f.request, &f.worker);

    // Cancellation retains the replacement's full exclusion. Only a gate whose
    // authorization did not commit can now be sealed as non-started.
    assert_eq!(
        peer.cancel(&fence.invocation).unwrap(),
        Cancellation::HeldForRecovery
    );
    let hold = peer.inspect_hold(&fence.invocation).unwrap().unwrap();
    assert_eq!(hold.summary.attempt, fence.attempt);
    assert_eq!(hold.writes, f.request.original.writes);
    let seal = SealDispatchGate {
        authority: f.request.authority.clone(),
        hold,
        actor: key("seal-operator"),
        reason: key("check-replacement-gate"),
    };
    let sealed = peer.seal_dispatch_without_authorization(&seal);
    match lost {
        LostReply::Reservation => assert!(sealed.unwrap()),
        LostReply::Authorization => {
            assert!(matches!(
                sealed,
                Err(CommandError::Rejected(Rejection::Conflict))
            ));
        }
    }
}

#[test]
fn once_replacement_worker_does_not_run_after_discarded_committed_reservation() {
    assert_discarded_reply_prevents_dispatch(LostReply::Reservation);
}

#[test]
fn once_replacement_worker_does_not_run_after_discarded_committed_authorization() {
    assert_discarded_reply_prevents_dispatch(LostReply::Authorization);
}

#[test]
fn abandonment_vetoes_use_of_a_retained_once_recovery_decision() {
    use flow_model::native_hold::{HeldResolutionAction, HeldResolutionRequest};

    for route in [OriginalRoute::ReservedThenSealed, OriginalRoute::Ungated] {
        let mut f = Fixture::new(route);
        assert!(f.store.record_once_recovery(&f.request).unwrap());
        f.store
            .record_held_resolution(&HeldResolutionRequest {
                authority: f.request.authority.clone(),
                hold: f.request.original.clone(),
                action: HeldResolutionAction::Abandon,
                actor: key("operator"),
                reason: key("do-not-use-recorded-decision"),
            })
            .unwrap();
        let mut peer = SqliteTaskStore::open(&f.scratch.source()).unwrap();
        let result = peer.reserve_once_recovery(&f.request, &f.worker, LEASE_MS);
        assert!(matches!(
            result,
            Ok(None) | Err(CommandError::Rejected(Rejection::Conflict))
        ));
        let original = &f.request.original.summary.invocation;
        assert_eq!(
            peer.inspect_hold(original).unwrap(),
            Some(f.request.original.clone())
        );
        assert_eq!(
            peer.lookup_once_recovery(original).unwrap(),
            Some(f.request.clone())
        );
        assert_eq!(
            peer.cancel(&f.request.replacement).unwrap(),
            Cancellation::CancelledBeforeDispatch
        );
    }
}

#[test]
fn restored_once_recovery_history_cannot_reserve_or_authorize_again() {
    let mut f = Fixture::new(OriginalRoute::ReservedThenSealed);
    let request = &f.request;
    let original = &request.original.summary.invocation;
    assert!(f.store.record_once_recovery(request).unwrap());
    let fence = f
        .store
        .reserve_once_recovery(request, &f.worker, LEASE_MS)
        .unwrap()
        .unwrap();
    f.store.deactivate().unwrap();
    let copy = f.scratch.0.join("restored.sqlite");
    let mut restored = SqliteTaskStore::restore_inactive(&f.scratch.source(), &copy).unwrap();
    assert_eq!(
        restored.lookup_once_recovery(original).unwrap(),
        Some(request.clone())
    );
    assert_eq!(restored.inspect_hold(original).unwrap(), None);
    assert!(matches!(
        restored.reserve_once_recovery(request, &f.worker, LEASE_MS),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));

    let active = restored.activate_restored().unwrap();
    assert_ne!(active.incarnation, request.authority.incarnation);
    let mut reopened = SqliteTaskStore::open(&copy).unwrap();
    let worker = reopened.register_worker("restored-writer").unwrap();
    assert_eq!(
        reopened.lookup_once_recovery(original).unwrap(),
        Some(request.clone())
    );
    assert!(matches!(
        reopened.reserve_once_recovery(request, &worker, LEASE_MS),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        reopened.authorize_gated_dispatch(&fence),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
}
