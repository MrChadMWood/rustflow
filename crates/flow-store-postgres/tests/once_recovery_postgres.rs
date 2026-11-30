//! Run the seed on a fresh disposable database, then quiesce and isolate it.
//! Dump and restore into a separate quarantined database, and run the restore
//! test with RUSTFLOW_TEST_POSTGRES pointing at that copy.
//! Run each standalone test on its own fresh disposable database.

use std::{convert::Infallible, sync::Barrier, thread, time::Duration};

use flow_model::{
    identity::blob_digest,
    native_dispatch_gate::SealDispatchGate,
    native_hold::{HeldResolutionAction, HeldResolutionRequest, HoldReason, StoppedAndAssessed},
    native_repeat::RepeatRisk,
    native_task::{
        Admission, Cancellation, Completion, Deployment, Fence, Invocation, InvocationId,
        LossPolicy, MAX_DISCOVERY_PAGE, OutcomeStatus, ReadyPage, Receipt, Recovery, Rejection,
        TaskCommands,
    },
    once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_runtime::native_worker::{
    GatedOnceCommands, GatedOncePlan, OnceReplacementCommands, RunError, run_gated_once,
    run_once_replacement,
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls, error::SqlState};

const NAMESPACE: &str = "once-recovery-fixture";
const LEASE_MS: u32 = 60_000;
const SEALED: &str = "sealed";
const AUTHORIZED: &str = "authorized";
const RELEASED: &str = "released-after-audit";
const RELEASED_WITHOUT_AUDIT: &str = "released-without-audit";
const ABANDONED: &str = "abandoned-without-audit";
const NON_START_USE: &str = "non-start-use";
const REPEAT_USE: &str = "repeat-use";
const SPENT: &str = "spent-without-acknowledgment";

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

fn source() -> Deployment {
    Deployment {
        namespace: NAMESPACE.into(),
        incarnation: "once-recovery-source".into(),
    }
}

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

fn asset(name: &str, partition: &str) -> WriteScope {
    WriteScope::Asset {
        asset: key(name),
        partition: Some(key(partition)),
    }
}

fn resource(name: &str) -> WriteScope {
    WriteScope::Resource(key(name))
}

fn writes(scopes: &[WriteScope]) -> WriteSet {
    WriteSet::new(key(NAMESPACE), scopes).unwrap()
}

fn declaration(name: &str) -> WriteSet {
    writes(&[
        asset(name, "today"),
        asset(name, "tomorrow"),
        resource(name),
    ])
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

fn replacement(run: &str) -> Invocation {
    invocation(&format!("{run}-replacement"))
}

fn repeat() -> OnceRecoveryAction {
    OnceRecoveryAction::DeliberateRepeat {
        risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
    }
}

#[derive(Clone, Copy)]
enum Route {
    Sealed,
    Authorized,
    Ungated,
}

fn assert_rejected_without_audit(store: &mut PostgresTasks, request: &OnceRecoveryRequest) {
    let result = store.record_once_recovery(request);
    assert!(matches!(result, Err(Error::Rejected(_))), "{result:?}");
    assert_eq!(
        store
            .lookup_once_recovery(&request.original.summary.invocation)
            .unwrap(),
        None
    );
}

fn prepare(
    store: &mut PostgresTasks,
    worker: &str,
    name: &str,
    route: Route,
) -> OnceRecoveryRequest {
    let original = invocation(name);
    let scopes = declaration(name);
    let fence = match route {
        Route::Ungated => {
            store.submit_once(&original, &scopes).unwrap();
            store
                .claim_once(&original.id, worker, LEASE_MS)
                .unwrap()
                .unwrap()
                .fence
        }
        Route::Sealed | Route::Authorized => {
            store.submit_gated_once(&original, &scopes).unwrap();
            let fence = store
                .reserve_gated_once(&original.id, worker, LEASE_MS)
                .unwrap()
                .unwrap();
            if matches!(route, Route::Authorized) {
                assert!(store.authorize_gated_dispatch(&fence).unwrap());
            }
            fence
        }
    };
    assert_eq!(
        store.cancel(&original.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let hold = store.inspect_hold(&original.id).unwrap().unwrap();
    assert_eq!(hold.summary.attempt, fence.attempt);
    assert_eq!(hold.summary.epoch, fence.epoch);
    assert_eq!(hold.summary.reason, HoldReason::CancelledAfterAdmission);
    assert_eq!(hold.writes, scopes);
    let replacement = replacement(name);
    store.submit_gated_once(&replacement, &scopes).unwrap();

    let mut request = OnceRecoveryRequest {
        authority: source(),
        original: hold,
        replacement: replacement.id,
        actor: key("recovery-operator"),
        reason: key("fixture-recovery"),
        action: repeat(),
    };
    if matches!(route, Route::Sealed) {
        // A reserved but unauthorized attempt is not evidence of dispatch.
        assert_rejected_without_audit(store, &request);
        assert!(
            store
                .seal_dispatch_without_authorization(&SealDispatchGate {
                    authority: request.authority.clone(),
                    hold: request.original.clone(),
                    actor: key("seal-operator"),
                    reason: key("never-authorized"),
                })
                .unwrap()
        );
        let seal = store
            .lookup_dispatch_gate_seal(&original.id)
            .unwrap()
            .unwrap();
        let mut forged = seal.clone();
        forged.actor = key("different-seal-operator");
        request.action = OnceRecoveryAction::NonStart {
            seal: Box::new(forged),
        };
        assert_rejected_without_audit(store, &request);
        request.action = OnceRecoveryAction::NonStart {
            seal: Box::new(seal),
        };
    }
    request
}

fn assert_bad_replacements(store: &mut PostgresTasks, request: &OnceRecoveryRequest) {
    let name = &request.original.summary.invocation.run;
    let mut changed = invocation(&format!("{name}-changed-pins"));
    changed.inputs = blob_digest(b"different-inputs");
    store
        .submit_gated_once(&changed, &request.original.writes)
        .unwrap();
    let partial = invocation(&format!("{name}-partial-writes"));
    store
        .submit_gated_once(
            &partial,
            &writes(&[asset(name, "today"), asset(name, "tomorrow")]),
        )
        .unwrap();
    let ungated = invocation(&format!("{name}-ungated"));
    store
        .submit_once(&ungated, &request.original.writes)
        .unwrap();
    let cancelled = invocation(&format!("{name}-cancelled"));
    store
        .submit_gated_once(&cancelled, &request.original.writes)
        .unwrap();
    assert_eq!(
        store.cancel(&cancelled.id).unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    for replacement in [changed.id, partial.id, ungated.id, cancelled.id] {
        assert_rejected_without_audit(
            store,
            &OnceRecoveryRequest {
                replacement,
                ..request.clone()
            },
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires disposable PostgreSQL"]
fn peer_once_operator_records_only_exact_audit() {
    use flow_runtime::operator_recovery::unix_once::{
        OnceRecoveryError, OnceRecoveryResult, OnceRecoverySelection, PeerOnceRecoveryGrant,
        record_selected,
    };
    use std::os::unix::net::UnixStream;

    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &source()).unwrap();
    let mut store = PostgresTasks::attach(client(), source()).unwrap();
    let worker = store.register_worker("writer").unwrap();
    let (stream, _peer) = UnixStream::pair().unwrap();
    let uid = rustix::process::geteuid().as_raw();
    for (name, route) in [
        ("peer-sealed", Route::Sealed),
        ("peer-ungated", Route::Ungated),
    ] {
        let decision = prepare(&mut store, &worker, name, route);
        let hold = &decision.original.summary;
        let mut selection = OnceRecoverySelection {
            deployment: decision.authority.clone(),
            invocation: hold.invocation.clone(),
            attempt: key(&hold.attempt),
            hold_generation: hold.generation,
            replacement: decision.replacement.clone(),
        };
        let mut grant = PeerOnceRecoveryGrant {
            uid: uid ^ 1,
            decision: decision.clone(),
        };
        assert_eq!(
            record_selected(&stream, &grant, &mut store, &selection),
            Err(OnceRecoveryError::Denied)
        );
        grant.uid = uid;
        selection.hold_generation += 1;
        assert_eq!(
            record_selected(&stream, &grant, &mut store, &selection),
            Err(OnceRecoveryError::Denied)
        );
        selection.hold_generation -= 1;
        assert!(
            store
                .lookup_once_recovery(&hold.invocation)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            record_selected(&stream, &grant, &mut store, &selection),
            Ok(OnceRecoveryResult::Recorded)
        );
        assert_eq!(
            record_selected(&stream, &grant, &mut store, &selection),
            Ok(OnceRecoveryResult::Retained)
        );
        let observer = PostgresTasks::attach(client(), source()).unwrap();
        assert_eq!(
            observer
                .lookup_once_recovery(&hold.invocation)
                .unwrap()
                .as_ref(),
            Some(&decision)
        );
        assert_eq!(
            observer.inspect_hold(&hold.invocation).unwrap().as_ref(),
            Some(&decision.original)
        );
        assert_unchanged_guards(&mut admin, &decision);
        assert!(
            store
                .reserve_gated_once(&decision.replacement, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
    }
}

fn assert_unchanged_guards(admin: &mut Client, request: &OnceRecoveryRequest) {
    let rows = admin
        .query(
            "SELECT slice, attempt FROM flow_native_v1.once_guard WHERE asset = $1 ORDER BY slice",
            &[&request.original.summary.invocation.run],
        )
        .unwrap();
    let guards: Vec<(&str, &str)> = rows.iter().map(|row| (row.get(0), row.get(1))).collect();
    let attempt = request.original.summary.attempt.as_str();
    assert_eq!(guards, [("today", attempt), ("tomorrow", attempt)]);
}

fn assert_deferred_rollback(
    admin: &mut Client,
    store: &mut PostgresTasks,
    request: &OnceRecoveryRequest,
) {
    // A constraint trigger cannot fire until the audit insert reaches COMMIT.
    admin.batch_execute(
        "CREATE FUNCTION flow_native_v1.fixture_once_recovery_fault() RETURNS trigger
         LANGUAGE plpgsql AS $$ BEGIN
             RAISE EXCEPTION 'fixture once recovery commit failure' USING ERRCODE = '23514';
         END $$;
         CREATE CONSTRAINT TRIGGER fixture_once_recovery_fault AFTER INSERT ON flow_native_v1.once_recovery
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
         EXECUTE FUNCTION flow_native_v1.fixture_once_recovery_fault();",
    ).unwrap();
    let Err(Error::Database(error)) = store.record_once_recovery(request) else {
        panic!("expected deferred audit failure");
    };
    assert_eq!(error.code(), Some(&SqlState::CHECK_VIOLATION));
    assert_eq!(
        error.as_db_error().unwrap().message(),
        "fixture once recovery commit failure"
    );
    let peer = PostgresTasks::attach(client(), source()).unwrap();
    let original = &request.original.summary.invocation;
    assert_eq!(peer.lookup_once_recovery(original).unwrap(), None);
    assert_eq!(
        peer.inspect_hold(original).unwrap(),
        Some(request.original.clone())
    );
    assert_unchanged_guards(admin, request);
    admin
        .batch_execute(
            "DROP TRIGGER fixture_once_recovery_fault ON flow_native_v1.once_recovery;
         DROP FUNCTION flow_native_v1.fixture_once_recovery_fault();",
        )
        .unwrap();
}

fn race_exact_recording(store: &mut PostgresTasks, request: &OnceRecoveryRequest) {
    let original = &request.original.summary.invocation;
    let alternate = invocation(&format!("{}-other-exact", original.run));
    store
        .submit_gated_once(&alternate, &request.original.writes)
        .unwrap();

    let mut peer = PostgresTasks::attach(client(), source()).unwrap();
    let start = Barrier::new(2);
    thread::scope(|scope| {
        let rival = scope.spawn(|| {
            start.wait();
            peer.record_once_recovery(request).unwrap()
        });
        start.wait();
        assert_ne!(
            store.record_once_recovery(request).unwrap(),
            rival.join().unwrap(),
            "{original:?}"
        );
    });
    assert_eq!(
        peer.lookup_once_recovery(original).unwrap().as_ref(),
        Some(request)
    );
    assert_eq!(
        peer.lookup_once_recovery(&request.replacement).unwrap(),
        None
    );
    for conflict in [
        OnceRecoveryRequest {
            actor: key("other-operator"),
            ..request.clone()
        },
        OnceRecoveryRequest {
            reason: key("other-reason"),
            ..request.clone()
        },
        OnceRecoveryRequest {
            replacement: alternate.id,
            ..request.clone()
        },
    ] {
        assert!(matches!(
            peer.record_once_recovery(&conflict),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    assert!(!peer.record_once_recovery(request).unwrap());
    assert_eq!(
        peer.lookup_once_recovery(original).unwrap().as_ref(),
        Some(request)
    );
}

fn release(store: &mut PostgresTasks, request: &OnceRecoveryRequest) {
    // Nothing in the fixture runs user work. Stand in for the trusted adapter.
    let assessment = assessment(request);
    store
        .release_stopped_and_assessed(&assessment, |given| given == &assessment)
        .unwrap();
    assert_eq!(
        store
            .inspect_hold(&assessment.hold.summary.invocation)
            .unwrap(),
        None
    );
}

fn assessment(request: &OnceRecoveryRequest) -> StoppedAndAssessed {
    StoppedAndAssessed {
        deployment: request.authority.clone(),
        hold: request.original.clone(),
        actor: key("release-operator"),
        reason: key("fixture-assessed"),
        evidence: blob_digest(b"fixture assessment"),
    }
}

fn assert_use_rollback(
    admin: &mut Client,
    store: &mut PostgresTasks,
    request: &OnceRecoveryRequest,
    worker: &str,
) {
    // Fail at COMMIT, after the gate, transfer and spend have all been written.
    admin
        .batch_execute(
            "CREATE FUNCTION flow_native_v1.fixture_once_use_fault() RETURNS trigger
         LANGUAGE plpgsql AS $$ BEGIN
             RAISE EXCEPTION 'fixture once recovery use commit failure' USING ERRCODE = '23514';
         END $$;
         CREATE CONSTRAINT TRIGGER fixture_once_use_fault AFTER INSERT ON flow_native_v1.attempt
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
         EXECUTE FUNCTION flow_native_v1.fixture_once_use_fault();",
        )
        .unwrap();
    let Err(Error::Database(error)) = store.reserve_once_recovery(request, worker, LEASE_MS) else {
        panic!("expected deferred reservation failure");
    };
    assert_eq!(error.code(), Some(&SqlState::CHECK_VIOLATION));
    assert_eq!(
        error.as_db_error().unwrap().message(),
        "fixture once recovery use commit failure"
    );
    admin
        .batch_execute(
            "DROP TRIGGER fixture_once_use_fault ON flow_native_v1.attempt;
             DROP FUNCTION flow_native_v1.fixture_once_use_fault();",
        )
        .unwrap();

    let peer = PostgresTasks::attach(client(), source()).unwrap();
    let original = &request.original.summary.invocation;
    assert_eq!(
        peer.inspect_hold(original).unwrap().as_ref(),
        Some(&request.original)
    );
    assert_eq!(
        peer.lookup_once_recovery(original).unwrap().as_ref(),
        Some(request)
    );
    assert_unchanged_guards(admin, request);
    let id = &request.replacement;
    let row = admin
        .query_one(
            "SELECT state, epoch, (SELECT count(*) FROM flow_native_v1.attempt a
            WHERE (a.run, a.revision, a.task) = (i.run, i.revision, i.task))
         FROM flow_native_v1.invocation i WHERE (i.run, i.revision, i.task) = ($1, $2, $3)",
            &[&id.run, &id.revision, &id.task],
        )
        .unwrap();
    assert_eq!(
        (
            row.get::<_, &str>(0),
            row.get::<_, i64>(1),
            row.get::<_, i64>(2)
        ),
        ("ready", 0, 0)
    );
}

fn exercise_once_use(admin: &mut Client, store: &mut PostgresTasks, worker: &str) {
    for (name, route) in [
        (NON_START_USE, Route::Sealed),
        (REPEAT_USE, Route::Authorized),
    ] {
        let request = prepare(store, worker, name, route);
        let original = &request.original.summary.invocation;
        assert!(
            store
                .reserve_once_recovery(&request, worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert!(store.record_once_recovery(&request).unwrap());
        let forged = OnceRecoveryRequest {
            actor: key("other-operator"),
            ..request.clone()
        };
        assert!(matches!(
            store.reserve_once_recovery(&forged, worker, LEASE_MS),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        assert!(matches!(
            store.reserve_once_recovery(&request, "unregistered", LEASE_MS),
            Err(Error::Rejected(Rejection::Stale))
        ));
        let probe = invocation(&format!("{name}-resource-probe"));
        store
            .submit_scoped(&probe, &writes(&[resource(name)]))
            .unwrap();
        assert!(store.claim(&probe.id, worker, LEASE_MS).unwrap().is_none());
        assert!(
            store
                .reserve_gated_once(&request.replacement, worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert_use_rollback(admin, store, &request, worker);

        let mut peer = PostgresTasks::attach(client(), source()).unwrap();
        let start = Barrier::new(2);
        let request_ref = &request;
        let (first, second) = thread::scope(|scope| {
            let rival = scope.spawn(|| {
                start.wait();
                peer.reserve_once_recovery(request_ref, worker, LEASE_MS)
                    .unwrap()
            });
            start.wait();
            let first = store
                .reserve_once_recovery(request_ref, worker, LEASE_MS)
                .unwrap();
            (first, rival.join().unwrap())
        });
        let fence = match (first, second) {
            (Some(fence), None) | (None, Some(fence)) => fence,
            pair => panic!("expected exactly one reservation for {name}, got {pair:?}"),
        };
        assert_eq!(fence.invocation, request.replacement);
        assert_eq!(fence.deployment, request.authority);
        assert_eq!(fence.worker_incarnation, worker);
        assert_eq!(fence.epoch, 1);
        assert_ne!(fence.attempt, request.original.summary.attempt);
        assert_eq!(peer.inspect_hold(original).unwrap(), None);
        assert_eq!(peer.lookup_hold_release(original).unwrap(), None);
        assert_unchanged_guards(admin, &request);
        // No once guard covers the resource, so only transferred exclusion blocks it.
        assert!(peer.claim(&probe.id, worker, LEASE_MS).unwrap().is_none());

        let completion = Completion {
            fence: fence.clone(),
            commit: format!("{name}-outcome"),
            status: OutcomeStatus::Succeeded,
            outcome: blob_digest(b"fixture replacement outcome"),
        };
        assert!(matches!(
            peer.complete(&completion),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        assert_eq!(peer.lookup(&completion.commit).unwrap(), None);
        assert!(store.authorize_gated_dispatch(&fence).unwrap());
        assert!(!peer.authorize_gated_dispatch(&fence).unwrap());
        assert_eq!(peer.complete(&completion).unwrap().completion, completion);
        assert!(peer.claim(&probe.id, worker, LEASE_MS).unwrap().is_some());
        for slice in ["today", "tomorrow"] {
            let probe = invocation(&format!("{name}-{slice}-asset-probe"));
            peer.submit_scoped(&probe, &writes(&[asset(name, slice)]))
                .unwrap();
            assert!(peer.claim(&probe.id, worker, LEASE_MS).unwrap().is_none());
        }
        assert_eq!(
            peer.lookup_once_recovery(original).unwrap().as_ref(),
            Some(&request)
        );
        if let OnceRecoveryAction::NonStart { seal } = &request.action {
            assert_eq!(
                peer.lookup_dispatch_gate_seal(original).unwrap().as_ref(),
                Some(seal.as_ref())
            );
        }
        assert!(!peer.record_once_recovery(&request).unwrap());
        assert!(
            peer.reserve_once_recovery(&request, worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
    }
}

fn seed_spent_without_acknowledgment(store: &mut PostgresTasks, worker: &str) {
    let request = prepare(store, worker, SPENT, Route::Ungated);
    assert!(store.record_once_recovery(&request).unwrap());
    // Discard the only successful response and disconnect without authorizing.
    {
        let mut sender = PostgresTasks::attach(client(), source()).unwrap();
        assert!(
            sender
                .reserve_once_recovery(&request, worker, LEASE_MS)
                .unwrap()
                .is_some()
        );
    }
    assert!(
        store
            .reserve_once_recovery(&request, worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .inspect_hold(&request.original.summary.invocation)
            .unwrap(),
        None
    );
    let assessment = assessment(&request);
    assert!(matches!(
        store.release_stopped_and_assessed(&assessment, |_| true),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        store
            .lookup_hold_release(&request.original.summary.invocation)
            .unwrap(),
        None
    );
}

fn retained_replacement_fence(
    admin: &mut Client,
    request: &OnceRecoveryRequest,
    expected_gate: &str,
) -> Fence {
    let id = &request.replacement;
    let row = admin
        .query_one(
            "SELECT id, worker, epoch, dispatch_gate FROM flow_native_v1.attempt
             WHERE (run, revision, task) = ($1, $2, $3)",
            &[&id.run, &id.revision, &id.task],
        )
        .unwrap();
    assert_eq!(row.get::<_, &str>(3), expected_gate);
    Fence {
        deployment: request.authority.clone(),
        invocation: id.clone(),
        worker_incarnation: row.get(1),
        attempt: row.get(0),
        epoch: row.get(2),
    }
}

#[derive(Clone, Copy)]
enum LostReply {
    Reservation,
    Authorization,
}

struct ReplyFault<'a> {
    store: &'a mut PostgresTasks,
    lose: LostReply,
}

impl OnceReplacementCommands for ReplyFault<'_> {
    fn reserve_once_recovery(
        &mut self,
        decision: &OnceRecoveryRequest,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Fence>, Self::Error> {
        let fence = self
            .store
            .reserve_once_recovery(decision, worker, lease_ms)
            .unwrap()
            .expect("the reservation must commit before injecting a fault");
        match self.lose {
            LostReply::Reservation => Err(Error::Invariant),
            LostReply::Authorization => Ok(Some(fence)),
        }
    }

    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool, Self::Error> {
        assert!(matches!(self.lose, LostReply::Authorization));
        assert!(self.store.authorize_gated_dispatch(fence).unwrap());
        Err(Error::Invariant)
    }
}

impl GatedOnceCommands for ReplyFault<'_> {
    // Exercise the real transaction, then withhold its committed response.
    fn reserve_gated_once(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
    ) -> Result<Option<Fence>, Self::Error> {
        let fence = self
            .store
            .reserve_gated_once(id, worker, lease_ms)?
            .expect("the reservation must commit before discarding the reply");
        match self.lose {
            LostReply::Reservation => Err(Error::Invariant),
            LostReply::Authorization => Ok(Some(fence)),
        }
    }

    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool, Self::Error> {
        assert!(matches!(self.lose, LostReply::Authorization));
        assert!(self.store.authorize_gated_dispatch(fence)?);
        Err(Error::Invariant)
    }
}

impl TaskCommands for ReplyFault<'_> {
    type Error = Error;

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

#[test]
#[ignore = "run only on a disposable PostgreSQL fixture"]
fn planned_gated_once_pins_and_predecessors() {
    const RUN: &str = "planned-once";
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &source()).unwrap();
    let mut store = PostgresTasks::attach(client(), source()).unwrap();
    let worker = store.register_worker("planned-writer").unwrap();
    let plan = invocation(RUN);
    let upstream = |run: &str, task: &str| {
        let mut inv = invocation(run);
        inv.id.task = task.into();
        inv
    };
    let collect = upstream(RUN, "collect");
    let prepare = upstream(RUN, "prepare");
    let failed = upstream(RUN, "failed");
    let deps = [collect.id.task.clone(), prepare.id.task.clone()];
    let reverse = [deps[1].clone(), deps[0].clone()];
    let full = declaration(RUN);
    let reordered = writes(&[resource(RUN), asset(RUN, "tomorrow"), asset(RUN, "today")]);
    let partial = writes(&[asset(RUN, "today"), asset(RUN, "tomorrow")]);
    for predecessor in [&collect, &prepare, &failed] {
        store.submit(predecessor).unwrap();
    }
    assert!(
        !store
            .recover_planned_gated_once(&plan, &deps, &full)
            .unwrap()
    );
    let ordinary = invocation("planned-once-ordinary");
    let ungated = invocation("planned-once-ungated");
    store.submit_scoped(&ordinary, &full).unwrap();
    store.submit_once(&ungated, &full).unwrap();
    store
        .submit_planned_gated_once(&plan, &reverse, &full)
        .unwrap();
    drop(store);

    let mut store = PostgresTasks::attach(client(), source()).unwrap();
    for wrong_route in [&ordinary, &ungated] {
        assert!(
            !store
                .recover_planned_gated_once(wrong_route, &[], &full)
                .unwrap()
        );
        assert!(matches!(
            store.submit_planned_gated_once(wrong_route, &[], &full),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    assert!(
        store
            .recover_planned_gated_once(&plan, &deps, &reordered)
            .unwrap()
    );
    store
        .submit_planned_gated_once(&plan, &deps, &reordered)
        .unwrap();
    let changed = [
        Invocation {
            definition: blob_digest(b"changed definition"),
            ..plan.clone()
        },
        Invocation {
            inputs: blob_digest(b"changed inputs"),
            ..plan.clone()
        },
        Invocation {
            output_contract: blob_digest(b"changed contract"),
            ..plan.clone()
        },
    ];
    // Omitting just the resource leaves the once guard identities unchanged.
    for (candidate, predecessors, declared) in changed
        .iter()
        .map(|candidate| (candidate, deps.as_slice(), &full))
        .chain([
            (&plan, &deps[..1], &full),
            (&plan, deps.as_slice(), &partial),
        ])
    {
        assert!(matches!(
            store.recover_planned_gated_once(candidate, predecessors, declared),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        assert!(matches!(
            store.submit_planned_gated_once(candidate, predecessors, declared),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    assert!(
        store
            .recover_planned_gated_once(&plan, &reverse, &full)
            .unwrap()
    );

    let complete_upstream = |store: &mut PostgresTasks, predecessor: &Invocation, status| {
        let id = &predecessor.id;
        let admission = store.claim(id, &worker, LEASE_MS).unwrap().unwrap();
        store
            .complete(&Completion {
                fence: admission.fence,
                commit: format!("{}-{}-outcome", id.run, id.task),
                status,
                outcome: blob_digest(id.task.as_bytes()),
            })
            .unwrap();
    };
    let blocked = upstream(RUN, "blocked");
    store
        .submit_planned_gated_once(
            &blocked,
            std::slice::from_ref(&failed.id.task),
            &declaration("planned-once-blocked"),
        )
        .unwrap();
    complete_upstream(&mut store, &failed, OutcomeStatus::Failed);
    assert!(
        store
            .reserve_gated_once(&blocked.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .reserve_gated_once(&plan.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    complete_upstream(&mut store, &collect, OutcomeStatus::Succeeded);
    assert!(
        store
            .reserve_gated_once(&plan.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    complete_upstream(&mut store, &prepare, OutcomeStatus::Succeeded);
    assert!(store.claim(&plan.id, &worker, LEASE_MS).unwrap().is_none());
    assert!(
        store
            .claim_once(&plan.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    let fence = store
        .reserve_gated_once(&plan.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(fence.epoch, 1);
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
    assert_eq!(
        store.cancel(&plan.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let hold = store.inspect_hold(&plan.id).unwrap().unwrap();
    assert_eq!(hold.writes, full);

    let replacement = replacement(RUN);
    let replacement_collect = upstream(&replacement.id.run, &collect.id.task);
    let replacement_prepare = upstream(&replacement.id.run, &prepare.id.task);
    for predecessor in [&replacement_collect, &replacement_prepare] {
        store.submit(predecessor).unwrap();
    }
    store
        .submit_planned_gated_once(&replacement, &deps, &full)
        .unwrap();
    let decision = OnceRecoveryRequest {
        authority: source(),
        original: hold,
        replacement: replacement.id.clone(),
        actor: key("recovery-operator"),
        reason: key("fixture-recovery"),
        action: repeat(),
    };
    assert!(store.record_once_recovery(&decision).unwrap());
    assert!(
        store
            .recover_planned_gated_once(&replacement, &reverse, &full)
            .unwrap()
    );
    // Recovering the pins does not spend the audit or bypass the replacement's
    // own same-run predecessors, even though the original's have succeeded.
    assert!(
        store
            .reserve_once_recovery(&decision, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    complete_upstream(&mut store, &replacement_collect, OutcomeStatus::Succeeded);
    complete_upstream(&mut store, &replacement_prepare, OutcomeStatus::Succeeded);
    assert!(
        store
            .reserve_gated_once(&replacement.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    let replacement_fence = store
        .reserve_once_recovery(&decision, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(replacement_fence.invocation, replacement.id);
    assert_unchanged_guards(&mut admin, &decision);
}

#[test]
#[ignore = "run only on a disposable PostgreSQL fixture"]
fn gated_once_discovery_pages() {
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

    let mut admin = client();
    let authority = source();
    PostgresTasks::initialize(&mut admin, &authority).unwrap();
    let mut store = PostgresTasks::attach(client(), authority.clone()).unwrap();
    let worker = store.register_worker("discovery-writer").unwrap();
    let mut conn = client();
    conn.batch_execute("SET default_transaction_read_only = on; SET lock_timeout = '1s'")
        .unwrap();
    let reader = PostgresTasks::attach(conn, authority.clone()).unwrap();

    let task = |name: &str| {
        let mut inv = invocation("a-discovery");
        inv.id.task = name.into();
        inv
    };
    let waiting = task("a-waiting");
    let blocked = task("b-blocked");
    let pending = task("pending");
    let failed = task("failed");
    let ordinary = invocation("n-ordinary");
    let ungated = invocation("o-ungated-once");
    let last = invocation("z-ready");
    store.submit(&pending).unwrap();
    store.submit(&failed).unwrap();
    store.submit(&ordinary).unwrap();
    store
        .submit_once(&ungated, &declaration("ungated"))
        .unwrap();
    store
        .submit_gated_once(&last, &declaration("last"))
        .unwrap();
    for (plan, upstream) in [(&waiting, &pending), (&blocked, &failed)] {
        store
            .submit_planned_gated_once(
                plan,
                std::slice::from_ref(&upstream.id.task),
                &declaration(&plan.id.task),
            )
            .unwrap();
    }
    let complete_upstream = |store: &mut PostgresTasks, inv: &Invocation, status| {
        let fence = store
            .claim(&inv.id, &worker, LEASE_MS)
            .unwrap()
            .unwrap()
            .fence;
        store
            .complete(&Completion {
                fence,
                commit: format!("{}-outcome", inv.id.task),
                status,
                outcome: blob_digest(inv.id.task.as_bytes()),
            })
            .unwrap();
    };
    complete_upstream(&mut store, &failed, OutcomeStatus::Failed);

    let decision = prepare(
        &mut store,
        &worker,
        "m-discovery-recovery",
        Route::Authorized,
    );
    // Overlapping guards and holds are not discovery filters. The exact same
    // candidate becomes hidden only when it is named in a recovery decision.
    assert_page(
        reader.ready_gated_once(Some(&blocked.id), 1).unwrap(),
        &[&decision.replacement],
        1,
        Some(&decision.replacement),
    );
    assert!(store.record_once_recovery(&decision).unwrap());
    assert_page(
        reader.ready(None, 8).unwrap(),
        &[&pending.id, &ordinary.id],
        2,
        None,
    );

    // Discovery doesn't wait for reservation-style locks on the deployment or candidates.
    let mut locked = admin.transaction().unwrap();
    locked
        .query_one("SELECT 1 FROM flow_native_v1.deployment FOR UPDATE", &[])
        .unwrap();
    locked
        .query(
            "SELECT 1 FROM flow_native_v1.invocation WHERE state = 'ready' FOR UPDATE",
            &[],
        )
        .unwrap();
    let mut cursor = None;
    for id in [&waiting.id, &blocked.id, &decision.replacement, &last.id] {
        let page = reader.ready_gated_once(cursor.as_ref(), 1).unwrap();
        cursor = page.next.clone();
        let ready = [&last.id];
        assert_page(page, if id == &last.id { &ready } else { &[] }, 1, Some(id));
    }
    assert_page(
        reader.ready_gated_once(cursor.as_ref(), 1).unwrap(),
        &[],
        0,
        None,
    );
    assert_page(
        reader.ready_gated_once(None, 8).unwrap(),
        &[&last.id],
        4,
        None,
    );
    locked.rollback().unwrap();

    for (after, limit) in [
        (None, 0),
        (None, MAX_DISCOVERY_PAGE + 1),
        (Some(&invocation("").id), 1),
    ] {
        assert!(matches!(
            reader.ready_gated_once(after, limit),
            Err(Error::Rejected(Rejection::Invalid))
        ));
    }

    // A fresh sweep finds work behind the earlier cursor once its predecessor
    // succeeds, but continuation is still the last scanned (filtered) key.
    complete_upstream(&mut store, &pending, OutcomeStatus::Succeeded);
    let page = reader.ready_gated_once(None, 2).unwrap();
    assert_page(page.clone(), &[&waiting.id], 2, Some(&blocked.id));
    assert_page(
        reader.ready_gated_once(page.next.as_ref(), 8).unwrap(),
        &[&last.id],
        2,
        None,
    );

    let original = &decision.original.summary.invocation;
    assert_eq!(
        reader.inspect_hold(original).unwrap().as_ref(),
        Some(&decision.original)
    );
    assert_eq!(
        reader.lookup_once_recovery(original).unwrap().as_ref(),
        Some(&decision)
    );
    assert_unchanged_guards(&mut admin, &decision);
    assert!(
        store
            .reserve_gated_once(&decision.replacement, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .reserve_once_recovery(&decision, &worker, LEASE_MS)
            .unwrap()
            .is_some()
    );

    assert!(
        store
            .claim(&waiting.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .claim_once(&waiting.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    let fence = store
        .reserve_gated_once(&waiting.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(fence.epoch, 1);
    assert_page(
        reader.ready_gated_once(None, 8).unwrap(),
        &[&last.id],
        2,
        None,
    );
    let completion = Completion {
        fence,
        commit: "gated-discovery-outcome".into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"gated discovery outcome"),
    };
    assert!(matches!(
        store.complete(&completion),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(store.authorize_gated_dispatch(&completion.fence).unwrap());
    store.complete(&completion).unwrap();

    // This disposable database stands in for an isolated restored copy.
    PostgresTasks::stage_restore(&mut admin, &authority).unwrap();
    assert!(matches!(
        reader.ready_gated_once(None, 8),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let fresh = Deployment {
        incarnation: admin
            .query_one("SELECT pg_catalog.gen_random_uuid()::text", &[])
            .unwrap()
            .get(0),
        ..authority.clone()
    };
    PostgresTasks::activate_restore(&mut admin, &authority, &fresh).unwrap();
    assert!(matches!(
        reader.ready_gated_once(None, 8),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let current = PostgresTasks::attach(client(), fresh).unwrap();
    assert_page(
        current.ready_gated_once(None, 8).unwrap(),
        &[&last.id],
        2,
        None,
    );
}

#[test]
#[ignore = "run only on a disposable PostgreSQL fixture"]
fn once_replacement_runtime_requires_fresh_acknowledgments() {
    fn no_body(_: &Fence) {
        panic!("unexpected replacement body");
    }
    let no_prepare =
        |_: &()| -> Result<Vec<u8>, Infallible> { panic!("unexpected outcome preparation") };
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &source()).unwrap();
    let mut store = PostgresTasks::attach(client(), source()).unwrap();
    let mut peer = PostgresTasks::attach(client(), source()).unwrap();
    let worker = store.register_worker("runtime-writer").unwrap();

    let decision = prepare(&mut store, &worker, "runtime-acknowledged", Route::Sealed);
    assert!(store.record_once_recovery(&decision).unwrap());
    let accepted = run_once_replacement(
        &mut store,
        &decision,
        &worker,
        LEASE_MS,
        |fence| {
            // A separate connection sees the authorization before user work runs.
            assert_eq!(
                fence,
                &retained_replacement_fence(&mut admin, &decision, "authorized")
            );
            assert_eq!(fence.worker_incarnation, worker);
            false
        },
        |value| Ok::<_, Infallible>(value.to_string().into_bytes()),
    )
    .unwrap()
    .unwrap();
    assert!(!accepted.value);
    let completion = &accepted.receipt.completion;
    assert_eq!(completion.fence.invocation, decision.replacement);
    assert_eq!(completion.status, OutcomeStatus::Succeeded);
    assert_eq!(completion.outcome, blob_digest(b"false"));
    assert_eq!(
        peer.lookup(&completion.commit).unwrap(),
        Some(accepted.receipt)
    );

    assert!(
        run_once_replacement(&mut peer, &decision, &worker, LEASE_MS, no_body, no_prepare)
            .unwrap()
            .is_none()
    );

    for (name, lose, gate) in [
        (
            "runtime-reservation-reply-lost",
            LostReply::Reservation,
            "reserved",
        ),
        (
            "runtime-authorization-reply-lost",
            LostReply::Authorization,
            "authorized",
        ),
    ] {
        let decision = prepare(&mut store, &worker, name, Route::Authorized);
        assert!(store.record_once_recovery(&decision).unwrap());
        let result = run_once_replacement(
            &mut ReplyFault {
                store: &mut store,
                lose,
            },
            &decision,
            &worker,
            LEASE_MS,
            no_body,
            no_prepare,
        );
        match lose {
            LostReply::Reservation => {
                assert!(matches!(result, Err(RunError::Claim(Error::Invariant))))
            }
            LostReply::Authorization => assert!(matches!(
                result,
                Err(RunError::Authorization(Error::Invariant))
            )),
        }

        // On a separate connection, observe the durable attempt and spend. In
        // neither case can a clean retry reserve or execute the replacement.
        let fence = retained_replacement_fence(&mut admin, &decision, gate);
        assert!(
            run_once_replacement(&mut peer, &decision, &worker, LEASE_MS, no_body, no_prepare)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            retained_replacement_fence(&mut admin, &decision, gate),
            fence
        );
        if matches!(lose, LostReply::Authorization) {
            assert!(!peer.authorize_gated_dispatch(&fence).unwrap());
        }
    }
}

#[test]
#[ignore = "run only on a disposable PostgreSQL fixture"]
fn planned_gated_once_runtime_requires_fresh_acknowledgments() {
    fn no_body(_: &Fence) -> bool {
        panic!("unexpected first-attempt body");
    }
    fn no_prepare(_: &bool) -> Result<Vec<u8>, Infallible> {
        panic!("unexpected outcome preparation");
    }
    #[track_caller]
    fn assert_no_dispatch(
        store: &mut PostgresTasks,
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
                no_prepare
            )
            .unwrap()
            .is_none()
        );
    }
    fn active_attempt(admin: &mut Client, id: &InvocationId, gate: &str) -> String {
        let row = admin
            .query_one(
                "SELECT id, epoch, dispatch_gate, state FROM flow_native_v1.attempt
                 WHERE (run, revision, task) = ($1, $2, $3)",
                &[&id.run, &id.revision, &id.task],
            )
            .unwrap();
        assert_eq!(row.get::<_, i64>(1), 1);
        assert_eq!(row.get::<_, &str>(2), gate);
        assert_eq!(row.get::<_, &str>(3), "active");
        row.get(0)
    }

    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &source()).unwrap();
    let mut store = PostgresTasks::attach(client(), source()).unwrap();
    let worker = store.register_worker("planned-runtime-writer").unwrap();
    let task = invocation("planned-runtime-acknowledged");
    let mut upstream = invocation(&task.id.run);
    upstream.id.task = "extract".into();
    let predecessors = [upstream.id.task.clone()];
    let full = declaration(&task.id.run);
    store.submit(&upstream).unwrap();
    store
        .submit_planned_gated_once(&task, &predecessors, &full)
        .unwrap();
    drop(store);

    let mut store = PostgresTasks::attach(client(), source()).unwrap();
    let mut peer = PostgresTasks::attach(client(), source()).unwrap();
    let plan = GatedOncePlan::recover(&store, &task, &predecessors, &full)
        .unwrap()
        .expect("exact trusted pins must recover after reconnect");
    assert_no_dispatch(&mut store, &plan, &worker, |_| true);
    let admission = store
        .claim(&upstream.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    store
        .complete(&Completion {
            fence: admission.fence,
            commit: "planned-runtime-extracted".into(),
            status: OutcomeStatus::Succeeded,
            outcome: blob_digest(b"extracted"),
        })
        .unwrap();

    let mut checked = false;
    assert_no_dispatch(&mut store, &plan, &worker, |pinned| {
        assert_eq!(pinned, &task);
        checked = true;
        false
    });
    assert!(checked);

    let mut body_fence = None;
    let accepted = run_gated_once(
        &mut store,
        &plan,
        &worker,
        LEASE_MS,
        |pinned| {
            assert_eq!(pinned, &task);
            true
        },
        |fence| {
            assert_eq!(fence.invocation, task.id);
            assert_eq!(fence.deployment, source());
            assert_eq!(fence.worker_incarnation, worker);
            assert_eq!(fence.epoch, 1);
            // A separate connection must already see the committed grant.
            assert_eq!(
                active_attempt(&mut admin, &task.id, "authorized"),
                fence.attempt
            );
            body_fence = Some(fence.clone());
            false
        },
        |value| {
            assert!(!value);
            Ok::<_, Infallible>(b"false".to_vec())
        },
    )
    .unwrap()
    .expect("missing inputs must not spend the first attempt");
    assert!(!accepted.value);
    let completion = &accepted.receipt.completion;
    assert_eq!(Some(&completion.fence), body_fence.as_ref());
    assert_eq!(completion.status, OutcomeStatus::Succeeded);
    assert_eq!(completion.outcome, blob_digest(b"false"));
    assert_eq!(
        peer.lookup(&completion.commit).unwrap(),
        Some(accepted.receipt)
    );

    // Completion releases live exclusion but preserves each asset's once guard.
    for slice in ["today", "tomorrow"] {
        let probe = invocation(&format!("planned-runtime-probe-{slice}"));
        peer.submit_scoped(&probe, &writes(&[asset(&task.id.run, slice)]))
            .unwrap();
        assert!(peer.claim(&probe.id, &worker, LEASE_MS).unwrap().is_none());
    }
    let probe = invocation("planned-runtime-resource-probe");
    peer.submit_scoped(&probe, &writes(&[resource(&task.id.run)]))
        .unwrap();
    assert!(peer.claim(&probe.id, &worker, LEASE_MS).unwrap().is_some());

    for (name, lose, gate) in [
        (
            "planned-runtime-lost-reservation",
            LostReply::Reservation,
            "reserved",
        ),
        (
            "planned-runtime-lost-authorization",
            LostReply::Authorization,
            "authorized",
        ),
    ] {
        let task = invocation(name);
        let full = declaration(name);
        store.submit_planned_gated_once(&task, &[], &full).unwrap();
        let plan = GatedOncePlan::recover(&store, &task, &[], &full)
            .unwrap()
            .unwrap();
        let result = run_gated_once(
            &mut ReplyFault {
                store: &mut store,
                lose,
            },
            &plan,
            &worker,
            LEASE_MS,
            |_| true,
            no_body,
            no_prepare,
        );
        assert!(matches!(
            (lose, result),
            (
                LostReply::Reservation,
                Err(RunError::Claim(Error::Invariant))
            ) | (
                LostReply::Authorization,
                Err(RunError::Authorization(Error::Invariant))
            )
        ));

        // Both fault paths committed. A clean worker cannot obtain a new
        // reservation or run either callback with the recovered pins.
        let attempt = active_attempt(&mut admin, &task.id, gate);
        let plan = GatedOncePlan::recover(&peer, &task, &[], &full)
            .unwrap()
            .unwrap();
        assert_no_dispatch(&mut peer, &plan, &worker, |_| true);
        assert_eq!(active_attempt(&mut admin, &task.id, gate), attempt);
    }
}

#[test]
#[ignore = "run only on a disposable PostgreSQL fixture"]
fn seed_once_recovery_restore_source() {
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &source()).unwrap();
    let mut store = PostgresTasks::attach(client(), source()).unwrap();
    let worker = store.register_worker("writer").unwrap();

    for (name, route) in [
        (SEALED, Route::Sealed),
        (AUTHORIZED, Route::Authorized),
        (RELEASED, Route::Ungated),
    ] {
        let request = prepare(&mut store, &worker, name, route);
        let original = &request.original.summary.invocation;
        let mut stale = request.clone();
        stale.original.summary.generation += 1;
        assert_rejected_without_audit(&mut store, &stale);
        assert_bad_replacements(&mut store, &request);
        if name == SEALED {
            assert_deferred_rollback(&mut admin, &mut store, &request);
        }
        race_exact_recording(&mut store, &request);
        assert_eq!(
            store.inspect_hold(original).unwrap(),
            Some(request.original.clone())
        );
        assert_unchanged_guards(&mut admin, &request);
        assert!(
            store
                .claim(&request.replacement, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .claim_once(&request.replacement, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .reserve_gated_once(&request.replacement, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );

        // This probe is independent of asset guards; it detects live exclusion.
        let probe = invocation(&format!("{name}-resource-probe"));
        store
            .submit_scoped(&probe, &writes(&[resource(name)]))
            .unwrap();
        assert!(store.claim(&probe.id, &worker, LEASE_MS).unwrap().is_none());
        if name == RELEASED {
            release(&mut store, &request);
            assert_eq!(
                store.lookup_once_recovery(original).unwrap(),
                Some(request.clone())
            );
            assert!(!store.record_once_recovery(&request).unwrap());
            assert!(
                store
                    .reserve_once_recovery(&request, &worker, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            // Check the asset guards after release, before reserving the resource again.
            for slice in ["today", "tomorrow"] {
                let probe = invocation(&format!("{name}-{slice}-asset-probe"));
                store
                    .submit_scoped(&probe, &writes(&[asset(name, slice)]))
                    .unwrap();
                assert!(store.claim(&probe.id, &worker, LEASE_MS).unwrap().is_none());
            }
            assert!(
                store
                    .reserve_gated_once(&request.replacement, &worker, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            assert!(store.claim(&probe.id, &worker, LEASE_MS).unwrap().is_some());
        }
        if name != AUTHORIZED {
            assert_eq!(
                store.cancel(&request.replacement).unwrap(),
                Cancellation::CancelledBeforeDispatch
            );
            assert!(!store.record_once_recovery(&request).unwrap());
        }
    }

    let request = prepare(&mut store, &worker, RELEASED_WITHOUT_AUDIT, Route::Ungated);
    release(&mut store, &request);
    assert_rejected_without_audit(&mut store, &request);

    let request = prepare(&mut store, &worker, ABANDONED, Route::Sealed);
    store
        .record_held_resolution(&HeldResolutionRequest {
            authority: request.authority.clone(),
            hold: request.original.clone(),
            action: HeldResolutionAction::Abandon,
            actor: key("abandon-operator"),
            reason: key("do-not-replace"),
        })
        .unwrap();
    assert_rejected_without_audit(&mut store, &request);
    assert_eq!(
        store
            .inspect_hold(&request.original.summary.invocation)
            .unwrap(),
        Some(request.original)
    );

    exercise_once_use(&mut admin, &mut store, &worker);
    seed_spent_without_acknowledgment(&mut store, &worker);
}

#[test]
#[ignore = "run only via the disposable pg_dump/pg_restore fixture"]
fn restore_retains_once_recovery_audits() {
    let mut admin = client();
    let copied = source();
    PostgresTasks::stage_restore(&mut admin, &copied).unwrap();
    PostgresTasks::validate_restore(&mut admin, &copied).unwrap();
    let mut inactive = PostgresTasks::attach(client(), copied.clone()).unwrap();
    let mut retained = Vec::new();
    for name in [SEALED, AUTHORIZED, RELEASED] {
        let original = invocation(name).id;
        let live = inactive.inspect_hold(&original).unwrap();
        let hold = if name == RELEASED {
            assert_eq!(live, None);
            inactive
                .lookup_hold_release(&original)
                .unwrap()
                .unwrap()
                .hold
        } else {
            live.unwrap()
        };
        assert_eq!(hold.summary.invocation, original);
        assert_eq!(hold.summary.reason, HoldReason::CancelledAfterAdmission);
        assert_eq!(hold.writes, declaration(name));
        let action = if name == SEALED {
            let seal = inactive
                .lookup_dispatch_gate_seal(&original)
                .unwrap()
                .unwrap();
            assert_eq!(seal.authority, copied);
            assert_eq!(seal.original, hold);
            assert_eq!(seal.actor, key("seal-operator"));
            assert_eq!(seal.reason, key("never-authorized"));
            OnceRecoveryAction::NonStart {
                seal: Box::new(seal),
            }
        } else {
            repeat()
        };
        let expected = OnceRecoveryRequest {
            authority: copied.clone(),
            original: hold,
            replacement: replacement(name).id,
            actor: key("recovery-operator"),
            reason: key("fixture-recovery"),
            action,
        };
        assert_eq!(
            inactive.lookup_once_recovery(&original).unwrap(),
            Some(expected.clone())
        );
        assert!(matches!(
            inactive.record_once_recovery(&expected),
            Err(Error::Rejected(Rejection::Inactive))
        ));
        retained.push(expected);
    }
    for name in [RELEASED_WITHOUT_AUDIT, ABANDONED] {
        assert_eq!(
            inactive.lookup_once_recovery(&invocation(name).id).unwrap(),
            None
        );
    }

    let spent_original = invocation(SPENT).id;
    let spent = inactive
        .lookup_once_recovery(&spent_original)
        .unwrap()
        .unwrap();
    assert_eq!(spent.authority, copied);
    assert_eq!(spent.original.summary.invocation, spent_original);
    assert_eq!(spent.original.writes, declaration(SPENT));
    assert_eq!(spent.replacement, replacement(SPENT).id);
    assert_eq!(spent.action, repeat());
    assert_eq!(inactive.inspect_hold(&spent_original).unwrap(), None);
    assert_eq!(inactive.lookup_hold_release(&spent_original).unwrap(), None);
    assert_unchanged_guards(&mut admin, &spent);
    // This is evidence, not a dispatch grant: the copy still retains Reserved.
    let old_fence = retained_replacement_fence(&mut admin, &spent, "reserved");
    assert!(matches!(
        inactive.reserve_once_recovery(&spent, &old_fence.worker_incarnation, LEASE_MS),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    assert!(matches!(
        inactive.authorize_gated_dispatch(&old_fence),
        Err(Error::Rejected(Rejection::Inactive))
    ));

    let fresh = Deployment {
        incarnation: admin
            .query_one("SELECT pg_catalog.gen_random_uuid()::text", &[])
            .unwrap()
            .get(0),
        ..copied.clone()
    };
    PostgresTasks::activate_restore(&mut admin, &copied, &fresh).unwrap();
    let mut store = PostgresTasks::attach(client(), fresh).unwrap();
    for expected in retained {
        assert_eq!(
            store
                .lookup_once_recovery(&expected.original.summary.invocation)
                .unwrap(),
            Some(expected.clone())
        );
        assert!(matches!(
            store.record_once_recovery(&expected),
            Err(Error::Rejected(Rejection::Stale))
        ));
        assert_unchanged_guards(&mut admin, &expected);
    }
    let worker = store.register_worker("restored-writer").unwrap();
    assert_eq!(
        store
            .lookup_once_recovery(&spent_original)
            .unwrap()
            .as_ref(),
        Some(&spent)
    );
    assert_eq!(store.inspect_hold(&spent_original).unwrap(), None);
    assert_unchanged_guards(&mut admin, &spent);
    assert!(matches!(
        store.reserve_once_recovery(&spent, &worker, LEASE_MS),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        store.authorize_gated_dispatch(&old_fence),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let replacement_hold = store.inspect_hold(&spent.replacement).unwrap().unwrap();
    assert_eq!(replacement_hold.summary.attempt, old_fence.attempt);
    assert_eq!(replacement_hold.summary.epoch, old_fence.epoch);
    assert_eq!(replacement_hold.writes, spent.original.writes);
    assert_eq!(
        retained_replacement_fence(&mut admin, &spent, "reserved"),
        old_fence
    );
    assert!(
        store
            .reserve_gated_once(&replacement(AUTHORIZED).id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
}
