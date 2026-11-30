//! Trusted first-attempt execution of pinned gated write-once plans on SQLite.
#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_dispatch_gate::SealDispatchGate,
    native_hold::HoldReason,
    native_repeat::RepeatRisk,
    native_task::{
        Admission, Cancellation, Completion, Deployment, Fence, Invocation, InvocationId,
        LossPolicy, OutcomeStatus, ReadyPage, Receipt, Recovery, Rejection, TaskCommands,
    },
    once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_runtime::{
    gated_once_worker::{
        GatedOnceBinding, GatedOnceBody, RegisteredOnceCommands, RegisteredOnceError,
        run_registered_once,
    },
    native_worker::{
        GatedOnceCommands, GatedOncePlan, GatedOncePlanning, RunError, run_once_replacement,
        run_ordinary,
    },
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
    deployment: Deployment,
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
            deployment: store.deployment().clone(),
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

    fn binding(&self) -> GatedOnceBinding<'_> {
        GatedOnceBinding {
            deployment: &self.deployment,
            invocation: &self.task,
            predecessors: &self.predecessors,
            writes: &self.writes,
            worker_incarnation: &self.worker,
            lease_ms: LEASE_MS,
        }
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

const INPUT_BYTES: &[u8] = b"inputs";

#[derive(Default)]
struct RegisteredBody<'a> {
    expected: Option<&'a Invocation>,
    loads: usize,
    unavailable: bool,
    load_error: Option<&'static str>,
    peer: Option<SqliteTaskStore>,
    fence: Option<Fence>,
}

impl GatedOnceBody for RegisteredBody<'_> {
    type Inputs = &'static [u8];
    type Value = bool;
    type Error = &'static str;

    fn load_inputs(
        &mut self,
        invocation: &Invocation,
    ) -> Result<Option<Self::Inputs>, Self::Error> {
        assert_eq!(self.expected, Some(invocation), "unexpected input load");
        assert_eq!(invocation.inputs, blob_digest(INPUT_BYTES));
        self.loads += 1;
        match self.load_error {
            Some(error) => Err(error),
            None => Ok((!self.unavailable).then_some(INPUT_BYTES)),
        }
    }

    fn run(&mut self, fence: &Fence, inputs: Self::Inputs) -> Self::Value {
        let peer = self.peer.as_mut().expect("unexpected registered body run");
        assert!(self.fence.is_none(), "registered body ran more than once");
        assert_eq!(inputs, INPUT_BYTES);
        assert_eq!(fence.invocation, self.expected.unwrap().id);
        assert_eq!(fence.deployment, *peer.deployment());
        assert_eq!(fence.epoch, 1);
        // A separate connection must already see the grant as spent.
        assert!(!peer.authorize_gated_dispatch(fence).unwrap());
        self.fence = Some(fence.clone());
        false
    }

    fn prepare(&mut self, value: &Self::Value) -> Result<Vec<u8>, Self::Error> {
        assert!(self.fence.is_some(), "unexpected registered preparation");
        assert!(!value);
        Ok(b"false".to_vec())
    }
}

fn no_preparation(_: &bool) -> Result<Vec<u8>, Infallible> {
    panic!("unexpected outcome preparation")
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
fn registered_worker_rejects_other_selectors_stale_deployment_and_stale_plan_pins() {
    let f = Fixture::new();
    let mut store = f.open();
    let other = invocation("other-run", "writer");
    let other_writes = writes(&[asset("later")]);
    store
        .submit_planned_gated_once(&other, &[], &other_writes)
        .unwrap();
    let mut body = RegisteredBody::default();

    // The ready ordinary predecessor still belongs to the ordinary route.
    let ordinary = GatedOnceBinding {
        invocation: &f.predecessor,
        predecessors: &[],
        ..f.binding()
    };
    assert!(
        run_registered_once(&mut store, &ordinary, &f.predecessor.id, &mut body)
            .unwrap()
            .is_none()
    );
    f.finish_predecessor(&mut store);

    // Both planned tasks are now ready; the selector must match every ID field.
    for selector in [
        other.id.clone(),
        InvocationId {
            revision: "other-revision".into(),
            ..f.task.id.clone()
        },
        f.predecessor.id.clone(),
    ] {
        assert!(
            run_registered_once(&mut store, &f.binding(), &selector, &mut body)
                .unwrap()
                .is_none()
        );
    }

    let stale_deployment = Deployment {
        incarnation: "stale-incarnation".into(),
        ..f.deployment.clone()
    };
    let stale = GatedOnceBinding {
        deployment: &stale_deployment,
        ..f.binding()
    };
    assert!(matches!(
        run_registered_once(&mut store, &stale, &f.task.id, &mut body),
        Err(RegisteredOnceError::DeploymentMismatch)
    ));

    let stale_inputs = Invocation {
        inputs: blob_digest(b"different inputs"),
        ..f.task.clone()
    };
    let stale_definition = Invocation {
        definition: blob_digest(b"different definition"),
        ..f.task.clone()
    };
    let stale_output = Invocation {
        output_contract: blob_digest(b"different output contract"),
        ..f.task.clone()
    };
    let partial_writes = writes(&[asset("today"), resource()]);
    for stale in [
        GatedOnceBinding {
            invocation: &stale_inputs,
            ..f.binding()
        },
        GatedOnceBinding {
            invocation: &stale_definition,
            ..f.binding()
        },
        GatedOnceBinding {
            invocation: &stale_output,
            ..f.binding()
        },
        GatedOnceBinding {
            predecessors: &[],
            ..f.binding()
        },
        GatedOnceBinding {
            writes: &partial_writes,
            ..f.binding()
        },
    ] {
        assert!(matches!(
            run_registered_once(&mut store, &stale, &f.task.id, &mut body),
            Err(RegisteredOnceError::Plan(CommandError::Rejected(
                Rejection::Conflict
            )))
        ));
    }

    for task in [&f.task, &other] {
        assert!(
            store
                .reserve_gated_once(&task.id, &f.worker, LEASE_MS)
                .unwrap()
                .is_some(),
            "refusals must not have spent a reservation"
        );
    }
}

#[test]
fn waits_for_predecessor_and_inputs_then_accepts_false_and_retains_guards() {
    let f = Fixture::new();
    let mut store = f.open();
    let mut body = RegisteredBody {
        expected: Some(&f.task),
        ..RegisteredBody::default()
    };
    assert!(
        run_registered_once(&mut store, &f.binding(), &f.task.id, &mut body)
            .unwrap()
            .is_none()
    );
    f.finish_predecessor(&mut store);

    assert!(
        run_ordinary(
            &mut store,
            &f.task.id,
            &f.worker,
            LEASE_MS,
            |_| panic!("the ordinary route must not dispatch the gated plan"),
            no_preparation,
        )
        .unwrap()
        .is_none()
    );
    body.loads = 0;
    body.unavailable = true;
    assert!(
        run_registered_once(&mut store, &f.binding(), &f.task.id, &mut body)
            .unwrap()
            .is_none()
    );
    body.load_error = Some("pinned input read failed");
    assert!(matches!(
        run_registered_once(&mut store, &f.binding(), &f.task.id, &mut body),
        Err(RegisteredOnceError::Inputs("pinned input read failed"))
    ));
    body.unavailable = false;
    body.load_error = None;
    body.peer = Some(f.open());
    let accepted = run_registered_once(&mut store, &f.binding(), &f.task.id, &mut body)
        .unwrap()
        .expect("unavailable or failed input loads must not have spent the first attempt");
    assert_eq!(body.loads, 3);
    assert!(!accepted.value);
    let completion = &accepted.receipt.completion;
    assert_eq!(Some(&completion.fence), body.fence.as_ref());
    assert_eq!(completion.fence.worker_incarnation, f.worker);
    assert_eq!(completion.status, OutcomeStatus::Succeeded);
    assert_eq!(completion.outcome, blob_digest(b"false"));
    drop(store);
    let mut store = f.open();
    assert_eq!(
        store.lookup(&completion.commit).unwrap(),
        Some(accepted.receipt)
    );
    assert_eq!(store.inspect_hold(&f.task.id).unwrap(), None);
    assert!(
        run_registered_once(&mut store, &f.binding(), &f.task.id, &mut body)
            .unwrap()
            .is_none()
    );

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
    let repeat_binding = GatedOnceBinding {
        invocation: &repeat,
        predecessors: &[],
        ..f.binding()
    };
    let mut repeat_body = RegisteredBody {
        expected: Some(&repeat),
        ..RegisteredBody::default()
    };
    assert!(
        run_registered_once(&mut store, &repeat_binding, &repeat.id, &mut repeat_body)
            .unwrap()
            .is_none()
    );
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
enum ReplyFault {
    LostReservation,
    LostAuthorization,
    LostProvenance,
    NonfreshProvenance,
}

// Execute the real transactions, then lose the selected reply or return a real
// nonfresh provenance acknowledgment. Retain exact requests as test evidence.
struct DiscardReply<'a> {
    store: &'a mut SqliteTaskStore,
    fault: ReplyFault,
    fence: Option<Fence>,
    authorized: bool,
    provenance: Option<Completion>,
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
        if matches!(self.fault, ReplyFault::LostReservation) {
            Err(discarded_reply())
        } else {
            Ok(Some(fence))
        }
    }

    fn authorize_gated_dispatch(&mut self, fence: &Fence) -> Result<bool, Self::Error> {
        assert!(!matches!(self.fault, ReplyFault::LostReservation));
        assert!(!self.authorized, "must not retry authorization");
        assert_eq!(self.fence.as_ref(), Some(fence));
        assert!(self.store.authorize_gated_dispatch(fence)?);
        self.authorized = true;
        if matches!(self.fault, ReplyFault::LostAuthorization) {
            Err(discarded_reply())
        } else {
            Ok(true)
        }
    }
}

impl GatedOncePlanning for DiscardReply<'_> {
    fn submit_planned_gated_once(
        &mut self,
        _: &Invocation,
        _: &[String],
        _: &WriteSet,
    ) -> Result<(), Self::Error> {
        panic!("the registered worker must not submit a plan")
    }

    fn recover_planned_gated_once(
        &self,
        invocation: &Invocation,
        predecessors: &[String],
        writes: &WriteSet,
    ) -> Result<bool, Self::Error> {
        self.store
            .recover_planned_gated_once(invocation, predecessors, writes)
    }
}

impl RegisteredOnceCommands for DiscardReply<'_> {
    fn record_once_completion_provenance(
        &mut self,
        completion: &Completion,
    ) -> Result<bool, Self::Error> {
        assert!(self.authorized);
        assert!(
            self.provenance.is_none(),
            "must not retry provenance recording"
        );
        assert_eq!(self.fence.as_ref(), Some(&completion.fence));
        self.provenance = Some(completion.clone());
        match self.fault {
            ReplyFault::LostProvenance => {
                assert!(self.store.record_once_completion_provenance(completion)?);
                Err(discarded_reply())
            }
            ReplyFault::NonfreshProvenance => {
                // Pre-record the exact request, then expose SQLite's real replay response.
                assert!(self.store.record_once_completion_provenance(completion)?);
                self.store.record_once_completion_provenance(completion)
            }
            _ => panic!("unexpected provenance recording after a lost reply"),
        }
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
        panic!("must not accept without a fresh provenance acknowledgment")
    }
    fn lookup(&self, _: &str) -> Result<Option<Receipt>, Self::Error> {
        unreachable!()
    }
}

fn check_lost_reply(reply_fault: ReplyFault) {
    let f = Fixture::new();
    let mut store = f.open();
    f.finish_predecessor(&mut store);
    let mut body = RegisteredBody {
        expected: Some(&f.task),
        ..RegisteredBody::default()
    };
    let mut fault = DiscardReply {
        store: &mut store,
        fault: reply_fault,
        fence: None,
        authorized: false,
        provenance: None,
    };
    let result = run_registered_once(&mut fault, &f.binding(), &f.task.id, &mut body);
    let error = match (reply_fault, result) {
        (
            ReplyFault::LostReservation,
            Err(RegisteredOnceError::Run(RunError::Claim(CommandError::Io(error)))),
        )
        | (
            ReplyFault::LostAuthorization,
            Err(RegisteredOnceError::Run(RunError::Authorization(CommandError::Io(error)))),
        ) => error,
        (_, other) => panic!("expected the discarded reply at its command boundary, got {other:?}"),
    };
    assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
    let fence = fault.fence.expect("the reservation committed");
    drop(store);

    let mut store = f.open();
    assert!(
        run_registered_once(&mut store, &f.binding(), &f.task.id, &mut body)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.cancel(&f.task.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let hold = store.inspect_hold(&f.task.id).unwrap().unwrap();
    assert_eq!(hold.summary.attempt, fence.attempt);
    assert_eq!(hold.writes, f.writes);
    assert_eq!(
        store.lookup_once_completion_provenance(&hold).unwrap(),
        None
    );
    let seal = SealDispatchGate {
        authority: store.deployment().clone(),
        hold,
        actor: key("operator"),
        reason: key("probe-durable-gate"),
    };
    let sealed = store.seal_dispatch_without_authorization(&seal);
    match reply_fault {
        ReplyFault::LostReservation => assert!(sealed.unwrap()),
        ReplyFault::LostAuthorization => {
            assert!(matches!(
                sealed,
                Err(CommandError::Rejected(Rejection::Conflict))
            ));
        }
        _ => unreachable!(),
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
    check_lost_reply(ReplyFault::LostReservation);
}

#[test]
fn discarded_authorization_reply_prevents_body_and_preparation() {
    check_lost_reply(ReplyFault::LostAuthorization);
}

fn check_unconfirmed_provenance(reply_fault: ReplyFault) {
    let f = Fixture::new();
    let mut store = f.open();
    f.finish_predecessor(&mut store);
    let mut body = RegisteredBody {
        expected: Some(&f.task),
        peer: Some(f.open()),
        ..RegisteredBody::default()
    };
    let mut fault = DiscardReply {
        store: &mut store,
        fault: reply_fault,
        fence: None,
        authorized: false,
        provenance: None,
    };
    let result = run_registered_once(&mut fault, &f.binding(), &f.task.id, &mut body);
    let (request, source) = match result {
        Err(RegisteredOnceError::ProvenanceUnconfirmed { request, source }) => (request, source),
        other => panic!("expected unconfirmed provenance, got {other:?}"),
    };
    match (reply_fault, source) {
        (ReplyFault::LostProvenance, Some(CommandError::Io(error))) => {
            assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
        }
        (ReplyFault::NonfreshProvenance, None) => (),
        (_, other) => panic!("unexpected provenance error source: {other:?}"),
    }
    assert_eq!(fault.provenance.as_ref(), Some(request.as_ref()));
    assert_eq!(body.fence.as_ref(), Some(&request.fence));
    assert_eq!(body.loads, 1);
    assert_eq!(request.status, OutcomeStatus::Succeeded);
    assert_eq!(request.outcome, blob_digest(b"false"));
    drop(store);

    let mut store = f.open();
    assert_eq!(store.lookup(&request.commit).unwrap(), None);
    assert!(
        run_registered_once(&mut store, &f.binding(), &f.task.id, &mut body)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.cancel(&f.task.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    drop(store);

    let reader = SqliteTaskStore::open_read_only(&f.scratch.db()).unwrap();
    let hold = reader.inspect_hold(&f.task.id).unwrap().unwrap();
    assert_eq!(hold.summary.invocation, request.fence.invocation);
    assert_eq!(hold.summary.attempt, request.fence.attempt);
    assert_eq!(hold.summary.epoch, request.fence.epoch);
    assert_eq!(hold.summary.reason, HoldReason::CancelledAfterAdmission);
    assert_eq!(hold.writes, f.writes);
    assert_eq!(
        reader.lookup_once_completion_provenance(&hold).unwrap(),
        Some(request.as_ref().clone())
    );
    let mut wrong_generation = hold.clone();
    wrong_generation.summary.generation += 1;
    let mut partial_scopes = hold.clone();
    partial_scopes.writes = writes(&[asset("today"), resource()]);
    for changed_hold in [wrong_generation, partial_scopes] {
        assert_eq!(
            reader
                .lookup_once_completion_provenance(&changed_hold)
                .unwrap(),
            None
        );
    }

    let mut store = f.open();
    assert!(
        run_registered_once(&mut store, &f.binding(), &f.task.id, &mut body)
            .unwrap()
            .is_none()
    );
    let repeat = invocation("new-run", "writer");
    store
        .submit_planned_gated_once(&repeat, &[], &f.writes)
        .unwrap();
    let repeat_binding = GatedOnceBinding {
        invocation: &repeat,
        predecessors: &[],
        ..f.binding()
    };
    let mut repeat_body = RegisteredBody {
        expected: Some(&repeat),
        ..RegisteredBody::default()
    };
    assert!(
        run_registered_once(&mut store, &repeat_binding, &repeat.id, &mut repeat_body)
            .unwrap()
            .is_none()
    );
    // The resource has no once guard; attribution must not release its hold.
    let probe = invocation("resource-probe", "ordinary");
    store.submit_scoped(&probe, &writes(&[resource()])).unwrap();
    assert!(
        store
            .claim(&probe.id, &f.worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert_eq!(reader.lookup(&request.commit).unwrap(), None);
    assert_eq!(reader.inspect_hold(&f.task.id).unwrap(), Some(hold));
}

#[test]
fn discarded_provenance_reply_prevents_acceptance_and_retains_exact_evidence() {
    check_unconfirmed_provenance(ReplyFault::LostProvenance);
}

#[test]
fn nonfresh_provenance_reply_prevents_acceptance_and_retains_exact_evidence() {
    check_unconfirmed_provenance(ReplyFault::NonfreshProvenance);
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
    let binding = GatedOnceBinding {
        invocation: &replacement,
        predecessors: &[],
        ..f.binding()
    };
    let mut body = RegisteredBody {
        expected: Some(&replacement),
        ..RegisteredBody::default()
    };
    assert!(
        run_registered_once(&mut store, &binding, &replacement.id, &mut body)
            .unwrap()
            .is_none()
    );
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
