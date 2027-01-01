//! The backend conformance suite: the definition of parity.
//!
//! Every case drives the public engine commands against a fresh deployment
//! and asserts only on what they return, so the same cases run unchanged on
//! the memory, SQLite and PostgreSQL stores. A backend supplies nothing but
//! [`Backend::connect`]; clock movement, commit faults and lost hints come
//! from `flow_store_api::testkit`.
//!
//! The cases are seeded from the native claim, stale-completion, replay,
//! retry-timing and cancellation protocol tests of the route-based stores
//! (`flow-store/src/native_task/tests*`, `preview_retry/tests.rs`). Real
//! races between connections are backend-specific and live with each backend.

mod admission;
mod artifacts;
mod assets;
mod automation;
mod automation_partitions;
mod automation_retention;
mod backfills;
mod catalog;
mod checkpoints;
mod commit_groups;
mod condition_slices;
mod conditions;
mod consumers;
mod context;
mod eligibility;
mod expansions;
pub mod faults;
mod fill;
mod gates;
mod generation;
mod grouped;
mod history;
mod joins;
mod limit_pacing;
mod limit_rates;
mod limit_throttles;
mod limits;
mod lineage;
mod lineage_import;
mod linked;
mod maintenance;
mod observed;
mod order;
mod order_automation;
mod partition_backfills;
mod partition_completion;
mod partition_status;
mod partitions;
mod partitions_orders;
mod project;
mod project_partitions;
mod project_schedules;
mod protected;
mod protected_consumers;
mod prune;
// Recovery evaluators.
mod recovery_evaluators;
mod retention;
mod run_selection;
mod runs;
mod schedule_operations;
mod schedules;
mod sensors;
mod sources;
mod streams;
mod values;

use crate::*;
use flow_model::identity::blob_digest;
use flow_model::native_task::{
    Cancellation as C, LossPolicy, MAX_LEASE_MS, OutcomeStatus, PredecessorEvidence, Recovery,
    RunCancellationOutcome,
};
use flow_store_api::testkit::{CommitFault, Controlled, Controls};

pub mod reader;

pub trait Backend {
    type Store: Store;

    /// Another handle on this case's deployment, like a new connection or a
    /// restarted process. The deployment's namespace is `"deployment"`.
    fn connect(&mut self) -> Self::Store;

    /// A physical copy of this case's deployment, which the case has
    /// deactivated, as another backend: the restore of a backup. The copy
    /// shares nothing with the source afterwards.
    /// Required by the linked-run and restore cases.
    fn restore_copy(&mut self) -> Self
    where
        Self: Sized,
    {
        unimplemented!("this backend does not run the restore cases")
    }

    /// Fault injection: lose the stored outputs of `commit` (a damaged or
    /// incomplete store), bypassing every guard of the schema.
    fn lose_outputs(&mut self, commit: &str) {
        let _ = commit;
        unimplemented!("this backend does not run the restore cases")
    }

    /// Fault injection: lose every stored checkpoint of an invocation,
    /// bypassing every guard of the schema.
    fn lose_checkpoints(&mut self, run: &str, task: &str) {
        let _ = (run, task);
        unimplemented!("this backend does not run the restore cases")
    }
}

pub struct Harness<B: Backend> {
    backend: B,
    pub controls: Controls,
}

type E<B> = Engine<Controlled<<B as Backend>::Store>>;

impl<B: Backend> Harness<B> {
    pub fn new(backend: B) -> Self {
        Self {
            backend,
            controls: Controls::default(),
        }
    }

    /// A harness on a restored copy of this (deactivated) deployment.
    pub fn restore_copy(&mut self) -> Self {
        Self::new(self.backend.restore_copy())
    }

    pub fn lose_outputs(&mut self, commit: &str) {
        self.backend.lose_outputs(commit);
    }

    pub fn lose_checkpoints(&mut self, run: &str, task: &str) {
        self.backend.lose_checkpoints(run, task);
    }

    /// Another plain handle on this case's deployment.
    pub fn connect(&mut self) -> B::Store {
        self.backend.connect()
    }

    pub fn engine(&mut self) -> E<B> {
        self.engine_with(Limits::default())
    }

    pub fn engine_with(&mut self, limits: Limits) -> E<B> {
        let store = Controlled::new(self.backend.connect(), self.controls.clone());
        Engine::open_with(store, limits).expect("open a v2 deployment")
    }
}

pub type Case<B> = (&'static str, fn(&mut Harness<B>));

/// The registry's case names, in order, independent of any backend: the list
/// every backend's run is compared against.
pub fn case_names() -> Vec<&'static str> {
    /// Names only: no case runs on it.
    struct Registry;
    impl Backend for Registry {
        type Store = flow_store_api::memory::MemoryStore;
        fn connect(&mut self) -> Self::Store {
            unreachable!("the registry backend runs no case")
        }
    }
    cases::<Registry>()
        .into_iter()
        .map(|(name, _)| name)
        .collect()
}

/// Fails unless `ran` is exactly the registry: every case of [`case_names`]
/// once, in registry order, and the registry names no case twice. A backend
/// run that skips, repeats or invents a case fails here, so no count needs
/// maintaining when a case is added.
pub fn assert_ran_every_case(ran: &[&str]) {
    let registry = case_names();
    let mut seen = std::collections::BTreeSet::new();
    let twice: Vec<_> = registry.iter().filter(|n| !seen.insert(**n)).collect();
    assert!(
        twice.is_empty(),
        "conformance cases registered twice: {twice:?}"
    );
    let missing: Vec<_> = registry.iter().filter(|n| !ran.contains(*n)).collect();
    let unknown: Vec<_> = ran.iter().filter(|n| !registry.contains(n)).collect();
    assert!(
        missing.is_empty() && unknown.is_empty(),
        "this backend's run skipped {missing:?} and ran unregistered {unknown:?}"
    );
    assert_eq!(
        ran,
        registry.as_slice(),
        "the run differs from the registry"
    );
}

/// Runs every registered case on one backend, each on the fresh harness
/// `fresh` builds for it, then checks the run with [`assert_ran_every_case`].
/// Returns the number of cases run.
pub fn run_every_case<B: Backend>(mut fresh: impl FnMut(&'static str) -> Harness<B>) -> usize {
    let mut ran = Vec::new();
    for (name, case) in cases::<B>() {
        eprintln!("conformance case: {name}");
        case(&mut fresh(name));
        ran.push(name);
    }
    assert_ran_every_case(&ran);
    ran.len()
}

pub fn cases<B: Backend>() -> Vec<Case<B>> {
    let mut cases = core_cases::<B>();
    cases.extend(protected::cases::<B>());
    cases.extend(artifacts::cases::<B>());
    cases.extend(eligibility::cases::<B>());
    cases.extend(linked::cases::<B>());
    cases.extend(joins::cases::<B>());
    cases.extend(checkpoints::cases::<B>());
    cases.extend(maintenance::cases::<B>());
    cases.extend(project::cases::<B>());
    cases.extend(prune::cases::<B>());
    cases.extend(project_schedules::cases::<B>());
    cases.extend(project_partitions::cases::<B>());
    cases.extend(schedule_operations::cases::<B>());
    cases.extend(retention::cases::<B>());
    cases.extend(catalog::cases::<B>());
    cases.extend(lineage::cases::<B>());
    cases.extend(lineage_import::cases::<B>());
    cases.extend(history::cases::<B>());
    cases.extend(generation::cases::<B>());
    cases.extend(values::cases::<B>());
    cases.extend(runs::cases::<B>());
    cases.extend(assets::cases::<B>());
    cases.extend(observed::cases::<B>());
    cases.extend(automation::cases::<B>());
    cases.extend(context::cases::<B>());
    cases.extend(schedules::cases::<B>());
    cases.extend(conditions::cases::<B>());
    cases.extend(condition_slices::cases::<B>());
    cases.extend(backfills::cases::<B>());
    cases.extend(sensors::cases::<B>());
    cases.extend(automation_partitions::cases::<B>());
    cases.extend(fill::cases::<B>());
    // Recovery evaluators.
    cases.extend(recovery_evaluators::cases::<B>());
    cases.extend(automation_retention::cases::<B>());
    cases.extend(partitions_orders::cases::<B>());
    cases.extend(gates::cases::<B>());
    cases.extend(order::cases::<B>());
    cases.extend(order_automation::cases::<B>());
    cases.extend(grouped::cases::<B>());
    cases.extend(streams::cases::<B>());
    cases.extend(sources::cases::<B>());
    cases.extend(partitions::cases::<B>());
    cases.extend(partition_completion::cases::<B>());
    cases.extend(run_selection::cases::<B>());
    cases.extend(partition_status::cases::<B>());
    cases.extend(partition_backfills::cases::<B>());
    cases.extend(admission::cases::<B>());
    cases.extend(limits::cases::<B>());
    cases.extend(limit_rates::cases::<B>());
    cases.extend(limit_throttles::cases::<B>());
    cases.extend(limit_pacing::cases::<B>());
    cases.extend(consumers::cases::<B>());
    cases.extend(protected_consumers::cases::<B>());
    cases.extend(expansions::cases::<B>());
    cases.extend(commit_groups::cases::<B>());
    cases
}

fn core_cases<B: Backend>() -> Vec<Case<B>> {
    vec![
        (
            "submit_is_idempotent_by_run_key_and_content",
            submit_is_idempotent,
        ),
        (
            "paged_submission_is_claimable_only_once_sealed",
            paged_submission,
        ),
        (
            "predecessor_success_is_pinned_as_input_evidence",
            pinned_inputs,
        ),
        (
            "completion_is_atomic_and_replays_its_exact_receipt",
            atomic_replay,
        ),
        (
            "lost_acknowledgement_is_resolved_by_lookup",
            lost_acknowledgement,
        ),
        ("one_claim_wins_and_the_loser_refreshes", one_claim_wins),
        (
            "expired_claims_follow_the_loss_policy_and_fence_old_fences",
            expiry,
        ),
        (
            "an_unstarted_release_is_accepted_only_while_no_recovery_settled_the_attempt",
            unstarted_release,
        ),
        (
            "cancellation_never_relabels_a_dispatch_as_never_started",
            cancel_states,
        ),
        (
            "cancellation_and_completion_have_one_winner_per_task",
            cancel_race,
        ),
        (
            "run_cancellation_reports_each_task_truthfully",
            run_cancellation,
        ),
        ("handles_pin_their_deployment_incarnation", incarnations),
        ("retry_schedule_and_budget_survive_restart", retry_timing),
        (
            "capped_and_jittered_retries_survive_restart_and_replay",
            retry_cap_and_jitter,
        ),
        ("deadlines_bound_claims_leases_and_retries", deadlines),
        (
            "a_deadline_stop_reported_after_its_capped_lease_is_accepted",
            deadline_stop_after_lease,
        ),
        ("trigger_rules_decide_from_durable_outcomes", trigger_rules),
        (
            "hooks_follow_committed_outcomes_and_a_failed_hook_is_not_the_runs_failure",
            hooks,
        ),
        (
            "lost_readiness_update_is_rebuilt_by_reconcile",
            reconcile_repairs,
        ),
        (
            "wide_fanout_is_deferred_to_bounded_propagation",
            wide_fanout,
        ),
        ("run_budget_and_queues_select_work", budget_and_queues),
        ("inline_outputs_follow_the_pinned_contract", output_contract),
        (
            "plan_document_and_run_summary_read_back_what_was_stored",
            plan_and_summary,
        ),
        ("many_runs_share_one_deployment", many_runs),
        (
            "a_drained_worker_admits_nothing_new_and_keeps_its_fences",
            drained_worker,
        ),
        (
            "a_named_slot_refuses_a_second_live_incarnation_until_exit_expiry_or_replace",
            named_slot,
        ),
    ]
}

/// Run every case, each on its own fresh deployment.
pub fn run_all<B: Backend>(mut fresh: impl FnMut(&'static str) -> B) {
    for (name, case) in cases::<B>() {
        let mut harness = Harness::new(fresh(name));
        case(&mut harness);
    }
}

const LEASE: u32 = 60_000;
/// Base retry delay of the timing cases, and the margin they keep from every
/// time boundary. Real backends run on a real clock that the suite can only
/// push forward, so no case depends on less than `SLACK` of elapsed time.
const DELAY: i64 = 100_000;
const SLACK: i64 = 50_000;

fn codec() -> String {
    blob_digest(b"codec")
}

fn task(name: &str) -> TaskSpec {
    TaskSpec {
        task: name.into(),
        definition: blob_digest(name.as_bytes()),
        inputs: blob_digest(b"pinned-input"),
        outputs: vec![SlotContract {
            slot: "return".into(),
            codec_contract: codec(),
            required: true,
            keyed: false,
        }],
        loss_policy: LossPolicy::Hold,
        queue: plan::DEFAULT_QUEUE.into(),
        trigger_rule: TriggerRule::AllSuccess,
        retry: None,
        deadline_at_ms: None,
        attempt_timeout_ms: None,
        after: Vec::new(),
        writes: Vec::new(),
        once: false,
        checkpoint: None,
    }
}

fn after(name: &str, rule: TriggerRule, predecessors: &[&str]) -> TaskSpec {
    let mut spec = task(name);
    spec.trigger_rule = rule;
    spec.after = predecessors.iter().map(|p| EdgeSpec::control(p)).collect();
    spec.after.sort_by(|a, b| a.predecessor.cmp(&b.predecessor));
    spec
}

fn plan_of(mut tasks: Vec<TaskSpec>) -> PlanSpec {
    tasks.sort_by(|a, b| a.task.cmp(&b.task));
    PlanSpec::new(tasks)
}

fn request(run: &str) -> RunRequest {
    RunRequest {
        run: Some(run.into()),
        parameters: blob_digest(b"parameters"),
        deadline_at_ms: None,
        max_running: None,
        context: None,
    }
}

fn id(run: &Submitted, task: &str) -> InvocationId {
    InvocationId {
        run: run.run.clone(),
        revision: run.revision.clone(),
        task: task.into(),
    }
}

fn succeed(admission: &Admission, commit: &str) -> Envelope {
    Envelope {
        fence: admission.fence.clone(),
        commit: commit.into(),
        status: Status::Succeeded,
        outputs: vec![Output::inline("return", &codec(), *b"null")],
        report: Vec::new(),
        checks: Vec::new(),
        evaluation: None,
        empty: Vec::new(),
        paced: Vec::new(),
        capture: None,
        consumption: None,
        expanded: None,
    }
}

fn fail(admission: &Admission, commit: &str, class: &str) -> Envelope {
    Envelope {
        fence: admission.fence.clone(),
        commit: commit.into(),
        status: Status::Failed {
            class: class.into(),
            body_started: BodyStarted::Yes,
            retry_after_ms: None,
        },
        outputs: Vec::new(),
        report: Vec::new(),
        checks: Vec::new(),
        evaluation: None,
        empty: Vec::new(),
        paced: Vec::new(),
        capture: None,
        consumption: None,
        expanded: None,
    }
}

fn claim<S: Store>(engine: &mut Engine<S>, worker: &str, id: &InvocationId) -> Option<Admission> {
    engine.claim(worker, &Selector::only(id), LEASE).unwrap()
}

fn admit<S: Store>(engine: &mut Engine<S>, worker: &str, id: &InvocationId) -> Admission {
    claim(engine, worker, id).unwrap_or_else(|| panic!("{} must be admitted", id.task))
}

fn row<S: Store>(engine: &mut Engine<S>, id: &InvocationId) -> InvocationRow {
    engine.explain(id, "observer").unwrap().unwrap().invocation
}

fn state<S: Store>(engine: &mut Engine<S>, id: &InvocationId) -> InvocationState {
    row(engine, id).state
}

fn verdict<S: Store>(engine: &mut Engine<S>, id: &InvocationId, worker: &str) -> Verdict {
    engine
        .explain(id, worker)
        .unwrap()
        .unwrap()
        .verdict()
        .clone()
}

fn drain<S: Store>(engine: &mut Engine<S>) {
    while engine.propagate(16).unwrap() {}
}

fn rejected<T: std::fmt::Debug>(result: Result<T>, reason: Rejection) {
    match result {
        Err(Error::Rejected(actual)) if actual == reason => {}
        other => panic!("expected {reason:?}, got {other:?}"),
    }
}

fn submit_is_idempotent<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let plan = plan_of(vec![task("a"), task("b")]);
    let first = e.submit(&plan, &request("one-run")).unwrap();
    assert_eq!(first.revision, plan.revision());
    assert!(!first.replayed);
    let again = e.submit(&plan, &request("one-run")).unwrap();
    assert_eq!((again.run.as_str(), again.replayed), ("one-run", true));

    let mut changed = plan.clone();
    changed.tasks[0].inputs = blob_digest(b"different");
    rejected(e.submit(&changed, &request("one-run")), Rejection::Conflict);
    let mut other_parameters = request("one-run");
    other_parameters.parameters = blob_digest(b"other");
    rejected(e.submit(&plan, &other_parameters), Rejection::Conflict);

    // Without a key every admission is a new run; many runs share a deployment.
    let mut unkeyed = request("unused");
    unkeyed.run = None;
    let generated = e.submit(&plan, &unkeyed).unwrap();
    let second = e.submit(&plan, &unkeyed).unwrap();
    assert_ne!(generated.run, second.run);
    assert!(!generated.replayed && !second.replayed);
    assert_eq!(generated.revision, first.revision);

    for (refused, code) in [
        (
            plan_of(vec![
                after("a", TriggerRule::AllSuccess, &["b"]),
                after("b", TriggerRule::AllSuccess, &["a"]),
            ]),
            "DEPENDENCY_CYCLE",
        ),
        (
            plan_of(vec![after("a", TriggerRule::AllSuccess, &["missing"])]),
            "UNKNOWN_PREDECESSOR",
        ),
        (PlanSpec::new(vec![task("b"), task("a")]), "TASK_ORDER"),
        (PlanSpec::new(vec![]), "EMPTY_PLAN"),
    ] {
        match e.submit(&refused, &request("refused")) {
            Err(Error::Invalid(found)) => assert_eq!(found[0].code, code),
            other => panic!("expected {code}, got {other:?}"),
        }
    }
    assert!(
        e.explain(&id(&first, "missing"), "observer")
            .unwrap()
            .is_none()
    );

    let old_worker = e.register_worker("same-name", "host").unwrap();
    let new_worker = e.register_worker("same-name", "host").unwrap();
    assert_ne!(old_worker, new_worker);
    let a = id(&first, "a");
    rejected(
        e.claim("unregistered", &Selector::only(&a), 10),
        Rejection::Stale,
    );
    assert_eq!(
        verdict(&mut e, &a, "unregistered"),
        Verdict::Refuse(Refusal::WorkerNotRegistered)
    );
    let admitted = admit(&mut e, &new_worker, &a);
    assert_eq!(admitted.invocation.id, a);
    assert_eq!(admitted.invocation.definition, plan.tasks[0].definition);
    assert_eq!(admitted.invocation.inputs, plan.tasks[0].inputs);
    assert_eq!(
        admitted.invocation.output_contract,
        plan::output_contract(&plan.tasks[0].outputs).1
    );
    assert_eq!(admitted.fence.worker_incarnation, new_worker);
    assert_eq!(admitted.fence.deployment, *e.deployment());
    assert_eq!(admitted.fence.epoch, 1);
    // The same task of another run is unaffected.
    assert_eq!(state(&mut e, &id(&generated, "a")), InvocationState::Ready);
}

fn paged_submission<B: Backend>(h: &mut Harness<B>) {
    let limits = Limits {
        submit_page: 2,
        ..Limits::default()
    };
    let mut e = h.engine_with(limits.clone());
    let worker = e.register_worker("worker", "host").unwrap();
    let plan = plan_of(vec![
        task("a"),
        task("b"),
        task("c"),
        task("d"),
        after("e", TriggerRule::AllSuccess, &["a"]),
    ]);
    // The first page commits, then the submitter loses contact.
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(
        e.submit(&plan, &request("paged")),
        Err(Error::CommitUnknown)
    ));
    let partial = Submitted {
        run: "paged".into(),
        revision: plan.revision(),
        replayed: false,
    };
    let a = id(&partial, "a");
    assert_eq!(
        verdict(&mut e, &a, &worker),
        Verdict::Wait(Wait::RunNotSealed)
    );
    assert!(claim(&mut e, &worker, &a).is_none());
    assert!(
        e.claim(&worker, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );
    assert!(e.explain(&id(&partial, "c"), &worker).unwrap().is_none());

    let mut changed = plan.clone();
    changed.tasks[4].inputs = blob_digest(b"different");
    rejected(e.submit(&changed, &request("paged")), Rejection::Conflict);
    // Another handle continues the interrupted submission to its seal.
    let mut resumed = h.engine_with(limits);
    let done = resumed.submit(&plan, &request("paged")).unwrap();
    assert!(!done.replayed);
    assert!(resumed.submit(&plan, &request("paged")).unwrap().replayed);
    for name in ["a", "b", "c", "d"] {
        assert_eq!(state(&mut e, &id(&done, name)), InvocationState::Ready);
    }
    assert_eq!(state(&mut e, &id(&done, "e")), InvocationState::Waiting);
    let admitted = admit(&mut e, &worker, &a);
    e.complete(&succeed(&admitted, "a")).unwrap();
    assert_eq!(state(&mut e, &id(&done, "e")), InvocationState::Ready);
}

fn pinned_inputs<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut child = task("child");
    child.after = vec![EdgeSpec {
        predecessor: "parent".into(),
        kind: EdgeKind::Data,
        slot: Some("return".into()),
        parameter: Some("x".into()),
        optional: false,
        binding: 0,
    }];
    let plan = plan_of(vec![task("parent"), child]);
    let run = e.submit(&plan, &request("one-run")).unwrap();
    let other = e.submit(&plan, &request("other-run")).unwrap();
    let worker = e.register_worker("producer", "host").unwrap();
    // The same task succeeding in another run does not satisfy this one.
    let different = admit(&mut e, &worker, &id(&other, "parent"));
    e.complete(&succeed(&different, "other")).unwrap();
    let mut observer = h.engine();
    let reader = observer.register_worker("consumer", "host").unwrap();
    let child = id(&run, "child");
    assert!(claim(&mut observer, &reader, &child).is_none());
    assert_eq!(
        verdict(&mut observer, &child, &reader),
        Verdict::Wait(Wait::State(InvocationState::Waiting))
    );
    let first = observer
        .claim(&reader, &Selector::default(), LEASE)
        .unwrap()
        .unwrap();
    assert_eq!(
        first.invocation.id,
        id(&run, "parent"),
        "claim order is eligibility order"
    );
    let exact = succeed(&first, "right");
    let receipt = observer.complete(&exact).unwrap();
    drop(e);
    drop(observer);

    let mut observer = h.engine();
    let admitted = admit(&mut observer, &reader, &child);
    assert_eq!(admitted.fence.epoch, 1);
    assert_eq!(admitted.inputs.len(), 1);
    assert_eq!(admitted.inputs[0].state, InvocationState::Succeeded);
    assert_eq!(admitted.inputs[0].edge.parameter.as_deref(), Some("x"));
    assert_eq!(
        admitted.inputs[0].evidence,
        Some(PredecessorEvidence {
            task: "parent".into(),
            commit: "right".into(),
            outcome: receipt.completion.outcome,
        })
    );
    let outputs = observer.outputs("right").unwrap();
    assert_eq!(outputs.len(), 1);
    assert_eq!(
        (outputs[0].slot.as_str(), outputs[0].bytes.as_slice()),
        ("return", &b"null"[..])
    );
    assert_eq!(outputs[0].digest, blob_digest(b"null"));
}

fn atomic_replay<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let run = e
        .submit(&plan_of(vec![task("a")]), &request("one-run"))
        .unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let admitted = admit(&mut e, &worker, &id(&run, "a"));
    let envelope = succeed(&admitted, "commit-a");
    // The whole completion transaction is lost: nothing of it may remain.
    h.controls.fail_next_commit(CommitFault::CommitLost);
    assert!(matches!(e.complete(&envelope), Err(Error::CommitUnknown)));
    assert_eq!(e.lookup("commit-a").unwrap(), None);
    assert!(e.events(10).unwrap().is_empty());
    assert!(e.outputs("commit-a").unwrap().is_empty());
    assert_eq!(state(&mut e, &id(&run, "a")), InvocationState::Running);
    e.renew(&envelope.fence, LEASE).unwrap();
    let receipt = e.complete(&envelope).unwrap();
    assert_eq!(receipt.completion, envelope.completion());
    drop(e);

    let mut reader = h.engine();
    assert_eq!(reader.lookup("commit-a").unwrap(), Some(receipt.clone()));
    let events = reader.events(10).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(
        (events[0].kind, events[0].commit.as_deref()),
        (EventKind::Succeeded, Some("commit-a"))
    );
    assert_eq!(reader.complete(&envelope).unwrap(), receipt);
    assert_eq!(
        reader.events(10).unwrap(),
        events,
        "a replay records nothing"
    );
    // Same commit id, different content: a conflict, never a second outcome.
    let mut changed = envelope.clone();
    changed.outputs[0].value = Value::Inline(b"false".to_vec());
    rejected(reader.complete(&changed), Rejection::Conflict);
    let mut failed = fail(&admitted, "commit-a", "error");
    rejected(reader.complete(&failed), Rejection::Conflict);
    // A different commit id under the consumed fence is stale.
    changed.commit = "new-commit".into();
    rejected(reader.complete(&changed), Rejection::Stale);
    failed.commit = "other-commit".into();
    rejected(reader.complete(&failed), Rejection::Stale);
    rejected(reader.renew(&envelope.fence, LEASE), Rejection::Stale);
    assert_eq!(reader.lookup("commit-a").unwrap(), Some(receipt));
    assert_eq!(reader.lookup("new-commit").unwrap(), None);
    assert_eq!(reader.outputs("commit-a").unwrap()[0].bytes, b"null");
}

fn lost_acknowledgement<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let run = e
        .submit(
            &plan_of(vec![task("a"), after("b", TriggerRule::AllSuccess, &["a"])]),
            &request("one-run"),
        )
        .unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let a = id(&run, "a");
    let admitted = admit(&mut e, &worker, &a);
    let envelope = succeed(&admitted, "commit-a");
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(e.complete(&envelope), Err(Error::CommitUnknown)));
    // The worker resolves by identity instead of inferring failure.
    let receipt = e
        .lookup("commit-a")
        .unwrap()
        .expect("the commit took effect");
    assert_eq!(receipt.completion, envelope.completion());
    assert_eq!(e.complete(&envelope).unwrap(), receipt);
    // No new attempt is inferred from the missing acknowledgement.
    assert!(claim(&mut e, &worker, &a).is_none());
    let after_loss = row(&mut e, &a);
    assert_eq!(
        (after_loss.state, after_loss.epoch),
        (InvocationState::Succeeded, 1)
    );
    assert!(e.expired(10).unwrap().is_empty());
    assert_eq!(e.recover_expired(&a).unwrap(), Recovery::NotExpired);
    assert_eq!(e.events(10).unwrap().len(), 1);
    // The successor was advanced by that same transaction.
    assert_eq!(state(&mut e, &id(&run, "b")), InvocationState::Ready);

    // A failure that schedules a retry is acknowledged the same way.
    let mut retried = task("r");
    retried.retry = Some(RetryPolicy::fixed(1, 1_000));
    let run = e
        .submit(&plan_of(vec![retried]), &request("retry-run"))
        .unwrap();
    let r = id(&run, "r");
    let admitted = admit(&mut e, &worker, &r);
    let failure = fail(&admitted, "commit-r1", "error");
    h.controls
        .fail_next_commit(CommitFault::AcknowledgementLost);
    assert!(matches!(e.complete(&failure), Err(Error::CommitUnknown)));
    let receipt = e.lookup("commit-r1").unwrap().unwrap();
    assert_eq!(receipt.completion.status, OutcomeStatus::Failed);
    assert_eq!(e.complete(&failure).unwrap(), receipt);
    let waiting = row(&mut e, &r);
    assert_eq!(
        (waiting.state, waiting.retries_used),
        (InvocationState::RetryWait, 1)
    );
}

fn one_claim_wins<B: Backend>(h: &mut Harness<B>) {
    let mut setup = h.engine();
    let run = setup
        .submit(
            &plan_of(vec![task("contended"), task("independent")]),
            &request("one-run"),
        )
        .unwrap();
    drop(setup);
    let (mut first, mut second) = (h.engine(), h.engine());
    let first_worker = first.register_worker("first", "host").unwrap();
    let second_worker = second.register_worker("second", "host").unwrap();
    assert_ne!(first_worker, second_worker);
    let contended = id(&run, "contended");
    // Both workers conclude from their own reads that the task is claimable.
    assert_eq!(
        verdict(&mut first, &contended, &first_worker),
        Verdict::Admit
    );
    assert_eq!(
        verdict(&mut second, &contended, &second_worker),
        Verdict::Admit
    );
    let won = admit(&mut first, &first_worker, &contended);
    assert_eq!(
        (won.fence.epoch, won.fence.worker_incarnation.as_str()),
        (1, first_worker.as_str())
    );
    assert!(claim(&mut second, &second_worker, &contended).is_none());
    assert_eq!(
        verdict(&mut second, &contended, &second_worker),
        Verdict::Wait(Wait::State(InvocationState::Running))
    );
    // The loser refreshes and continues with other work.
    let other = second
        .claim(&second_worker, &Selector::default(), LEASE)
        .unwrap()
        .unwrap();
    assert_eq!(other.invocation.id, id(&run, "independent"));
    assert!(
        second
            .claim(&second_worker, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );
    second.complete(&succeed(&other, "independent")).unwrap();
    // A fence is not transferable to the other worker.
    let mut forged = succeed(&won, "forged");
    forged.fence.worker_incarnation = second_worker.clone();
    rejected(second.complete(&forged), Rejection::Stale);
    let accepted = succeed(&won, "contended");
    assert_eq!(
        first.complete(&accepted).unwrap().completion,
        accepted.completion()
    );
    assert_eq!(
        second.lookup("contended").unwrap().unwrap().completion,
        accepted.completion()
    );
    assert_eq!(row(&mut second, &contended).epoch, 1);
}

fn expiry<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut retry = task("retry");
    retry.loss_policy = LossPolicy::RetrySafe;
    // A retry policy on the same task: a lost attempt spends no retry.
    retry.retry = Some(RetryPolicy::fixed(1, 1_000));
    let run = e
        .submit(
            &plan_of(vec![retry, task("held"), task("other")]),
            &request("one-run"),
        )
        .unwrap();
    let (retry, held, other) = (id(&run, "retry"), id(&run, "held"), id(&run, "other"));
    let worker = e.register_worker("lost", "host").unwrap();
    let old = admit(&mut e, &worker, &retry);
    e.claim(&worker, &Selector::only(&held), 30_000)
        .unwrap()
        .unwrap();
    assert_eq!(e.recover_expired(&retry).unwrap(), Recovery::NotExpired);
    assert!(e.expired(10).unwrap().is_empty());
    // Time passes; nothing about the worker is known or assumed.
    h.controls.advance(i64::from(LEASE) + 1);
    let stale = succeed(&old, "old");
    rejected(e.complete(&stale), Rejection::Stale);
    rejected(e.renew(&old.fence, LEASE), Rejection::Stale);
    drop(e);

    let mut second = h.engine();
    assert_eq!(second.expired(1).unwrap(), std::slice::from_ref(&held));
    assert_eq!(second.recover_expired(&held).unwrap(), Recovery::Held);
    assert_eq!(second.expired(1).unwrap(), std::slice::from_ref(&retry));
    assert_eq!(second.recover_expired(&retry).unwrap(), Recovery::Ready);
    assert!(second.expired(1).unwrap().is_empty());
    let worker = second.register_worker("replacement", "host").unwrap();
    assert_eq!(second.recover_expired(&held).unwrap(), Recovery::Held);
    assert!(claim(&mut second, &worker, &held).is_none());
    assert_eq!(state(&mut second, &held), InvocationState::Held);
    let replacement = admit(&mut second, &worker, &retry);
    assert_eq!(replacement.fence.epoch, old.fence.epoch + 1);
    assert_eq!((old.retries_used, replacement.retries_used), (0, 0));
    assert_ne!(replacement.fence.attempt, old.fence.attempt);
    rejected(second.renew(&stale.fence, LEASE), Rejection::Stale);
    rejected(second.complete(&stale), Rejection::Stale);
    // Held work does not block unrelated work.
    let other = admit(&mut second, &worker, &other);
    second.complete(&succeed(&other, "other")).unwrap();
    let accepted = succeed(&replacement, "replacement");
    second.complete(&accepted).unwrap();
    rejected(second.complete(&stale), Rejection::Stale);
    assert_eq!(
        second.lookup("replacement").unwrap().unwrap().completion,
        accepted.completion()
    );
    assert_eq!(second.lookup("old").unwrap(), None);
    let kinds: Vec<_> = second
        .events(10)
        .unwrap()
        .into_iter()
        .map(|event| (event.task, event.kind))
        .collect();
    assert_eq!(
        kinds,
        [
            ("held".to_owned(), EventKind::Held),
            ("retry".to_owned(), EventKind::Recovered),
            ("other".to_owned(), EventKind::Succeeded),
            ("retry".to_owned(), EventKind::Succeeded),
        ]
    );
}

fn unstarted_release<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut retry = task("expired");
    retry.loss_policy = LossPolicy::RetrySafe;
    let run = e
        .submit(
            &plan_of(vec![
                task("released"),
                retry,
                task("held"),
                task("scanned"),
                task("cancelled"),
            ]),
            &request("one-run"),
        )
        .unwrap();
    let task_id = |name: &str| id(&run, name);
    let worker = e.register_worker("slow", "host").unwrap();
    let released = admit(&mut e, &worker, &task_id("released"));
    let expired = admit(&mut e, &worker, &task_id("expired"));
    let held = admit(&mut e, &worker, &task_id("held"));
    let scanned = admit(&mut e, &worker, &task_id("scanned"));
    let cancelled = admit(&mut e, &worker, &task_id("cancelled"));
    // Every lease ends before its worker started a body.
    h.controls.advance(i64::from(LEASE) + 1);
    let mut control = h.engine();

    // Unsettled: accepted though the lease ended, with no hold and no retry
    // spent, even for a task whose loss policy holds; a repeat is a no-op.
    rejected(e.renew(&released.fence, LEASE), Rejection::Stale);
    e.release_unstarted(&released.fence).unwrap();
    e.release_unstarted(&released.fence).unwrap();
    assert_eq!(state(&mut e, &task_id("released")), InvocationState::Ready);
    assert_eq!(
        control.recover_expired(&task_id("released")).unwrap(),
        Recovery::NotExpired
    );
    rejected(e.complete(&succeed(&released, "late")), Rejection::Stale);
    let again = admit(&mut control, &worker, &task_id("released"));
    assert_eq!(again.fence.epoch, released.fence.epoch + 1);
    assert_eq!((released.retries_used, again.retries_used), (0, 0));
    // The accepted release replays; it never touches the new fence.
    e.release_unstarted(&released.fence).unwrap();
    assert_eq!(
        state(&mut e, &task_id("released")),
        InvocationState::Running
    );
    control.complete(&succeed(&again, "released")).unwrap();

    // Expiry recovery settled it first: refused, whatever it decided.
    assert_eq!(
        control.recover_expired(&task_id("expired")).unwrap(),
        Recovery::Ready
    );
    rejected(e.release_unstarted(&expired.fence), Rejection::Stale);
    assert_eq!(
        control.recover_expired(&task_id("held")).unwrap(),
        Recovery::Held
    );
    rejected(e.release_unstarted(&held.fence), Rejection::Stale);
    assert_eq!(state(&mut e, &task_id("held")), InvocationState::Held);
    // A new fence took the task: the old one stays refused.
    let retried = admit(&mut control, &worker, &task_id("expired"));
    rejected(e.release_unstarted(&expired.fence), Rejection::Stale);
    assert_eq!(state(&mut e, &task_id("expired")), InvocationState::Running);
    // The current fence is released, its lease live or not.
    e.release_unstarted(&retried.fence).unwrap();
    assert_eq!(state(&mut e, &task_id("expired")), InvocationState::Ready);

    // A recovery scan listed the attempt, then the release committed: the
    // recovery finds nothing to settle. One outcome, no hold.
    assert!(control.expired(10).unwrap().contains(&task_id("scanned")));
    e.release_unstarted(&scanned.fence).unwrap();
    assert_eq!(
        control.recover_expired(&task_id("scanned")).unwrap(),
        Recovery::NotExpired
    );
    assert_eq!(state(&mut e, &task_id("scanned")), InvocationState::Ready);
    // Cancellation asked for meanwhile holds nothing the body never began.
    assert_eq!(
        control.cancel(&task_id("cancelled")).unwrap(),
        C::HeldForRecovery
    );
    rejected(e.release_unstarted(&cancelled.fence), Rejection::Stale);
    let holds: Vec<_> = control
        .holds(None, 10)
        .unwrap()
        .into_iter()
        .map(|hold| hold.task)
        .collect();
    assert_eq!(holds, ["cancelled", "held"]);
}

fn cancel_states<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut active = task("active");
    active.loss_policy = LossPolicy::RetrySafe;
    let mut retry = task("retry");
    retry.loss_policy = LossPolicy::RetrySafe;
    let plan = plan_of(vec![
        task("queued"),
        active,
        retry,
        task("accepted"),
        after("dependent", TriggerRule::AllSuccess, &["queued"]),
    ]);
    let run = e.submit(&plan, &request("one-run")).unwrap();
    let task_id = |name: &str| id(&run, name);
    assert_eq!(e.cancel(&task_id("missing")).unwrap(), C::NotFound);
    assert_eq!(
        e.cancel(&task_id("queued")).unwrap(),
        C::CancelledBeforeDispatch
    );
    assert!(e.submit(&plan, &request("one-run")).unwrap().replayed);
    let worker = e.register_worker("worker", "host").unwrap();
    assert!(claim(&mut e, &worker, &task_id("queued")).is_none());

    // Lost under RetrySafe and ready again: still a prior dispatch.
    admit(&mut e, &worker, &task_id("retry"));
    h.controls.advance(i64::from(LEASE) + 1);
    assert_eq!(
        e.recover_expired(&task_id("retry")).unwrap(),
        Recovery::Ready
    );
    assert_eq!(e.cancel(&task_id("retry")).unwrap(), C::HeldForRecovery);
    assert_eq!(
        e.recover_expired(&task_id("retry")).unwrap(),
        Recovery::Held
    );
    assert!(claim(&mut e, &worker, &task_id("retry")).is_none());

    let active_attempt = admit(&mut e, &worker, &task_id("active"));
    assert_eq!(e.cancel(&task_id("active")).unwrap(), C::HeldForRecovery);
    rejected(
        e.complete(&succeed(&active_attempt, "too-late")),
        Rejection::Stale,
    );
    rejected(e.renew(&active_attempt.fence, LEASE), Rejection::Stale);

    let accepted = admit(&mut e, &worker, &task_id("accepted"));
    let failure = fail(&accepted, "accepted-failure", "error");
    let receipt = e.complete(&failure).unwrap();
    assert_eq!(e.cancel(&task_id("accepted")).unwrap(), C::AlreadyAccepted);
    assert_eq!(e.complete(&failure).unwrap(), receipt);
    drop(e);

    let mut reopened = h.engine();
    assert_eq!(
        reopened.cancel(&task_id("queued")).unwrap(),
        C::CancelledBeforeDispatch
    );
    assert_eq!(
        reopened.cancel(&task_id("active")).unwrap(),
        C::HeldForRecovery
    );
    assert_eq!(
        reopened.cancel(&task_id("retry")).unwrap(),
        C::HeldForRecovery
    );
    assert!(
        reopened
            .claim(&worker, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );
    // The dependant of the cancelled task is settled without running.
    drain(&mut reopened);
    assert_eq!(
        state(&mut reopened, &task_id("dependent")),
        InvocationState::UpstreamFailed
    );
    assert!(claim(&mut reopened, &worker, &task_id("dependent")).is_none());
    assert_eq!(
        reopened.cancel(&task_id("dependent")).unwrap(),
        C::CancelledBeforeDispatch
    );
    assert_eq!(reopened.lookup("accepted-failure").unwrap(), Some(receipt));
    assert_eq!(reopened.lookup("too-late").unwrap(), None);
}

fn cancel_race<B: Backend>(h: &mut Harness<B>) {
    let mut owner = h.engine();
    let run = owner
        .submit(
            &plan_of(vec![
                task("cancel-first"),
                task("complete-first"),
                task("unrelated"),
            ]),
            &request("one-run"),
        )
        .unwrap();
    let worker = owner.register_worker("worker", "host").unwrap();
    let mut control = h.engine();

    // The intent commits first: the completion loses and nothing is accepted.
    let racing = id(&run, "cancel-first");
    let envelope = succeed(&admit(&mut owner, &worker, &racing), "cancel-first");
    assert_eq!(control.cancel(&racing).unwrap(), C::HeldForRecovery);
    rejected(owner.complete(&envelope), Rejection::Stale);
    assert_eq!(control.lookup("cancel-first").unwrap(), None);
    assert_eq!(control.recover_expired(&racing).unwrap(), Recovery::Held);
    rejected(owner.renew(&envelope.fence, LEASE), Rejection::Stale);
    assert_eq!(control.cancel(&racing).unwrap(), C::HeldForRecovery);
    assert!(claim(&mut owner, &worker, &racing).is_none());

    // The completion commits first: it stands and the intent reports so.
    let racing = id(&run, "complete-first");
    let envelope = succeed(&admit(&mut owner, &worker, &racing), "complete-first");
    let receipt = owner.complete(&envelope).unwrap();
    assert_eq!(control.cancel(&racing).unwrap(), C::AlreadyAccepted);
    assert_eq!(
        control.lookup("complete-first").unwrap(),
        Some(receipt.clone())
    );
    assert_eq!(control.complete(&envelope).unwrap(), receipt);
    assert_eq!(control.cancel(&racing).unwrap(), C::AlreadyAccepted);
    assert!(claim(&mut owner, &worker, &racing).is_none());

    assert!(claim(&mut control, &worker, &id(&run, "unrelated")).is_some());
    let accepted: Vec<_> = control
        .events(10)
        .unwrap()
        .into_iter()
        .filter(|event| event.kind == EventKind::Succeeded)
        .map(|event| event.task)
        .collect();
    assert_eq!(accepted, ["complete-first"]);
}

fn run_cancellation<B: Backend>(h: &mut Harness<B>) {
    let limits = Limits {
        cancel_page: 2,
        ..Limits::default()
    };
    let mut e = h.engine_with(limits);
    let worker = e.register_worker("worker", "host").unwrap();
    let mut retrying = task("retrying");
    retrying.retry = Some(RetryPolicy::fixed(1, 1_000));
    let plan = plan_of(vec![
        task("done"),
        task("running"),
        task("queued"),
        retrying,
        after("waiting", TriggerRule::AllSuccess, &["queued"]),
    ]);
    let mixed = e.submit(&plan, &request("mixed")).unwrap();
    let done = admit(&mut e, &worker, &id(&mixed, "done"));
    e.complete(&succeed(&done, "done")).unwrap();
    let running = admit(&mut e, &worker, &id(&mixed, "running"));
    let failed = admit(&mut e, &worker, &id(&mixed, "retrying"));
    e.complete(&fail(&failed, "retrying-1", "error")).unwrap();

    let cancelled = e.cancel_run("mixed").unwrap();
    let expected = [
        ("done", C::AlreadyAccepted),
        ("queued", C::CancelledBeforeDispatch),
        ("retrying", C::HeldForRecovery),
        ("running", C::HeldForRecovery),
        ("waiting", C::CancelledBeforeDispatch),
    ];
    let expected: std::collections::BTreeMap<String, C> = expected
        .into_iter()
        .map(|(task, outcome)| (task.to_owned(), outcome))
        .collect();
    assert_eq!(cancelled.tasks, expected);
    // A dispatched task without an outcome keeps the run from "cancelled".
    assert_eq!(cancelled.outcome(), RunCancellationOutcome::Unresolved);
    assert_eq!(e.cancel_run("mixed").unwrap().tasks, expected);
    rejected(e.complete(&succeed(&running, "late")), Rejection::Stale);
    // The scheduled retry is never armed.
    h.controls.advance(5_000);
    assert!(
        e.claim(&worker, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        state(&mut e, &id(&mixed, "retrying")),
        InvocationState::Held
    );
    assert_eq!(
        e.lookup("retrying-1").unwrap().unwrap().completion.status,
        OutcomeStatus::Failed
    );
    rejected(e.submit(&plan, &request("mixed")), Rejection::Conflict);

    let simple = plan_of(vec![
        task("a"),
        after("b", TriggerRule::AllSuccess, &["a"]),
        task("c"),
    ]);
    let untouched = e.submit(&simple, &request("untouched")).unwrap();
    assert_eq!(
        e.cancel_run("untouched").unwrap().outcome(),
        RunCancellationOutcome::Cancelled
    );
    assert!(
        e.claim(&worker, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        state(&mut e, &id(&untouched, "b")),
        InvocationState::Cancelled
    );

    let partial = e.submit(&simple, &request("partial")).unwrap();
    let a = admit(&mut e, &worker, &id(&partial, "a"));
    e.complete(&succeed(&a, "partial-a")).unwrap();
    assert_eq!(
        e.cancel_run("partial").unwrap().outcome(),
        RunCancellationOutcome::PartiallyCompleted
    );
    assert!(claim(&mut e, &worker, &id(&partial, "b")).is_none());

    let finished = e
        .submit(&plan_of(vec![task("a")]), &request("finished"))
        .unwrap();
    let a = admit(&mut e, &worker, &id(&finished, "a"));
    e.complete(&succeed(&a, "finished-a")).unwrap();
    assert_eq!(
        e.cancel_run("finished").unwrap().outcome(),
        RunCancellationOutcome::AlreadyCompleted
    );

    // An intent for a run that does not exist cancels nothing.
    let absent = e.cancel_run("absent").unwrap();
    assert!(absent.tasks.is_empty());
    assert_eq!(absent.outcome(), RunCancellationOutcome::Unresolved);
}

fn incarnations<B: Backend>(h: &mut Harness<B>) {
    let mut original = h.engine();
    let plan = plan_of(vec![task("a"), task("b"), task("c")]);
    let run = original.submit(&plan, &request("one-run")).unwrap();
    let worker = original.register_worker("worker", "host").unwrap();
    let a = admit(&mut original, &worker, &id(&run, "a"));
    let receipt = original.complete(&succeed(&a, "commit-a")).unwrap();
    let in_flight = admit(&mut original, &worker, &id(&run, "b"));
    let mut other = h.engine();
    original.deactivate().unwrap();
    rejected(other.register_worker("next", "host"), Rejection::Inactive);
    rejected(
        other.claim(&worker, &Selector::default(), LEASE),
        Rejection::Inactive,
    );
    rejected(
        other.complete(&succeed(&in_flight, "commit-b")),
        Rejection::Inactive,
    );
    // Reads keep working on an inactive deployment.
    assert_eq!(other.lookup("commit-a").unwrap(), Some(receipt.clone()));
    assert_eq!(state(&mut other, &id(&run, "c")), InvocationState::Ready);

    original.activate().unwrap();
    rejected(
        other.submit(&plan, &request("one-run")),
        Rejection::Inactive,
    );
    rejected(other.cancel(&id(&run, "c")), Rejection::Inactive);
    let mut fresh = h.engine();
    assert_ne!(fresh.deployment(), other.deployment());
    assert_eq!(fresh.deployment(), original.deployment());
    // Registrations and fences of the earlier incarnation cannot be presented again.
    rejected(
        fresh.claim(&worker, &Selector::only(&id(&run, "c")), LEASE),
        Rejection::Stale,
    );
    rejected(
        fresh.complete(&succeed(&in_flight, "commit-b")),
        Rejection::Stale,
    );
    rejected(fresh.renew(&in_flight.fence, LEASE), Rejection::Stale);
    assert_eq!(fresh.lookup("commit-a").unwrap(), Some(receipt));
    let worker = fresh.register_worker("worker", "host").unwrap();
    let c = admit(&mut fresh, &worker, &id(&run, "c"));
    assert_eq!(c.fence.deployment, *fresh.deployment());
    fresh.complete(&succeed(&c, "commit-c")).unwrap();
}

fn retry_timing<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let policy = |change: fn(&mut RetryPolicy)| {
        let mut policy = RetryPolicy::fixed(2, DELAY as u64);
        change(&mut policy);
        Some(policy)
    };
    let mut backoff = task("a-backoff");
    backoff.retry = policy(|p| p.backoff = Backoff::Exponential);
    let mut unclassified = task("b-unclassified");
    unclassified.retry = policy(|p| p.retry_on = RetryOn::Only(vec!["timeout".into()]));
    let mut classified = task("c-classified");
    classified.retry = unclassified.retry.clone();
    let mut jitter = task("d-jitter");
    jitter.retry = policy(|p| {
        p.delay_ms = 10 * DELAY as u64;
        p.jitter_permille = 500;
    });
    let plan = plan_of(vec![
        backoff,
        unclassified,
        classified,
        jitter,
        task("e-none"),
        after("z-child", TriggerRule::AllSuccess, &["a-backoff"]),
    ]);
    let run = e.submit(&plan, &request("one-run")).unwrap();
    let task_id = |name: &str| id(&run, name);
    let worker = e.register_worker("worker", "host").unwrap();
    let start = e.now_ms().unwrap();

    let a = task_id("a-backoff");
    let first = admit(&mut e, &worker, &a);
    assert_eq!(first.retries_used, 0);
    let failure = fail(&first, "a-1", "error");
    let receipt = e.complete(&failure).unwrap();
    assert_eq!(receipt.completion.status, OutcomeStatus::Failed);
    let scheduled = row(&mut e, &a);
    assert_eq!(scheduled.state, InvocationState::RetryWait);
    assert_eq!(scheduled.retries_used, 1);
    assert_eq!(scheduled.failure.as_deref(), Some("error"));
    assert!(scheduled.not_before_ms >= start + DELAY);
    let eligible = scheduled.not_before_ms;
    assert!(claim(&mut e, &worker, &a).is_none());
    assert_eq!(
        verdict(&mut e, &a, &worker),
        Verdict::Wait(Wait::NotBefore(eligible))
    );
    assert_eq!(state(&mut e, &task_id("z-child")), InvocationState::Waiting);
    // The failed attempt keeps its receipt but can accept nothing further.
    assert_eq!(e.lookup("a-1").unwrap(), Some(receipt.clone()));
    assert_eq!(e.complete(&failure).unwrap(), receipt);
    rejected(e.complete(&succeed(&first, "a-1-late")), Rejection::Stale);
    drop(e);

    // The delay spans a worker shutdown: a new process sees the same
    // eligibility time and the same consumed budget.
    let now = h.engine().now_ms().unwrap();
    h.controls.advance(eligible - now - SLACK);
    let mut e = h.engine();
    assert_eq!(row(&mut e, &a), scheduled);
    assert!(claim(&mut e, &worker, &a).is_none());
    assert!(
        e.claim(
            &worker,
            &Selector {
                queues: vec!["absent".into()],
                only: None
            },
            LEASE
        )
        .unwrap()
        .is_none()
    );
    h.controls.advance(SLACK);
    let second = admit(&mut e, &worker, &a);
    assert_eq!((second.fence.epoch, second.retries_used), (2, 1));
    assert_ne!(second.fence.attempt, first.fence.attempt);
    rejected(
        e.complete(&fail(&first, "a-1-again", "error")),
        Rejection::Stale,
    );
    let before = e.now_ms().unwrap();
    e.complete(&fail(&second, "a-2", "error")).unwrap();
    let scheduled = row(&mut e, &a);
    assert_eq!(
        (scheduled.state, scheduled.retries_used),
        (InvocationState::RetryWait, 2)
    );
    // Exponential backoff: the second retry waits twice the base delay.
    assert!(
        scheduled.not_before_ms >= before + 2 * DELAY,
        "{scheduled:?}"
    );
    h.controls
        .advance(2 * DELAY - SLACK + before - e.now_ms().unwrap());
    assert!(claim(&mut e, &worker, &a).is_none());
    h.controls
        .advance(scheduled.not_before_ms - e.now_ms().unwrap());
    let third = admit(&mut e, &worker, &a);
    assert_eq!((third.fence.epoch, third.retries_used), (3, 2));
    // The budget is spent: this failure is the invocation's outcome.
    e.complete(&fail(&third, "a-3", "error")).unwrap();
    let spent = row(&mut e, &a);
    assert_eq!(
        (spent.state, spent.retries_used, spent.epoch),
        (InvocationState::Failed, 2, 3)
    );
    assert_eq!(
        state(&mut e, &task_id("z-child")),
        InvocationState::UpstreamFailed
    );
    for commit in ["a-1", "a-2", "a-3"] {
        assert_eq!(
            e.lookup(commit).unwrap().unwrap().completion.status,
            OutcomeStatus::Failed
        );
    }

    // Classification: only the named class is retried.
    let b = admit(&mut e, &worker, &task_id("b-unclassified"));
    e.complete(&fail(&b, "b-1", "error")).unwrap();
    let unretried = row(&mut e, &task_id("b-unclassified"));
    assert_eq!(
        (unretried.state, unretried.retries_used),
        (InvocationState::Failed, 0)
    );
    let c = admit(&mut e, &worker, &task_id("c-classified"));
    e.complete(&fail(&c, "c-1", "timeout")).unwrap();
    assert_eq!(
        state(&mut e, &task_id("c-classified")),
        InvocationState::RetryWait
    );
    // No policy, no retry.
    let none = admit(&mut e, &worker, &task_id("e-none"));
    e.complete(&fail(&none, "e-1", "error")).unwrap();
    assert_eq!(state(&mut e, &task_id("e-none")), InvocationState::Failed);

    // Jitter is chosen once, within its bound, and stored.
    let d = task_id("d-jitter");
    let attempt = admit(&mut e, &worker, &d);
    let before = e.now_ms().unwrap();
    e.complete(&fail(&attempt, "d-1", "error")).unwrap();
    let jittered = row(&mut e, &d).not_before_ms;
    let after_commit = e.now_ms().unwrap();
    assert!(
        (before + 5 * DELAY..=after_commit + 10 * DELAY).contains(&jittered),
        "{jittered}"
    );
    assert_eq!(row(&mut h.engine(), &d).not_before_ms, jittered);
    assert!(claim(&mut e, &worker, &d).is_none());
    // An untargeted claim takes due work and leaves what is not due.
    h.controls.advance(DELAY);
    let due = e
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .unwrap();
    assert_eq!(due.invocation.id, task_id("c-classified"));
    assert!(
        e.claim(&worker, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );
    h.controls.advance(9 * DELAY);
    let due = e
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .unwrap();
    assert_eq!((due.invocation.id, due.fence.epoch), (d, 2));
}

/// The authored range: an exponential delay stops at its cap, and seeded
/// jitter shortens a delay by an amount the failed attempt fixes, the same
/// on replay of that failure and after a restart.
fn retry_cap_and_jitter<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let capped_policy = RetryPolicy {
        max_retries: 3,
        delay_ms: DELAY as u64,
        backoff: Backoff::Exponential,
        max_delay_ms: Some(3 * DELAY as u64),
        jitter_permille: 0,
        retry_on: RetryOn::Any,
        errors: Vec::new(),
    };
    let jitter_policy = RetryPolicy {
        max_retries: 10_000,
        delay_ms: 10 * DELAY as u64,
        backoff: Backoff::Exponential,
        max_delay_ms: Some(15 * DELAY as u64),
        jitter_permille: 500,
        retry_on: RetryOn::Any,
        errors: Vec::new(),
    };
    let mut capped = task("a-capped");
    capped.retry = Some(capped_policy.clone());
    let mut jittered = task("b-jittered");
    jittered.retry = Some(jitter_policy.clone());
    let run = e
        .submit(&plan_of(vec![capped, jittered]), &request("one-run"))
        .unwrap();
    let worker = e.register_worker("worker", "host").unwrap();

    // Delays D, 2D, then the cap 3D instead of 4D; a restart between
    // attempts keeps each chosen time.
    let a = id(&run, "a-capped");
    for (used, delay) in [(1, DELAY), (2, 2 * DELAY), (3, 3 * DELAY)] {
        let attempt = admit(&mut e, &worker, &a);
        assert_eq!(attempt.retries_used, used - 1);
        let before = e.now_ms().unwrap();
        e.complete(&fail(&attempt, &format!("a-{used}"), "error"))
            .unwrap();
        let after = e.now_ms().unwrap();
        let scheduled = row(&mut e, &a);
        assert_eq!(
            (scheduled.state, scheduled.retries_used),
            (InvocationState::RetryWait, used)
        );
        assert!(
            (before + delay..=after + delay).contains(&scheduled.not_before_ms),
            "retry {used}: {scheduled:?}"
        );
        drop(e);
        e = h.engine();
        assert_eq!(row(&mut e, &a), scheduled);
        h.controls
            .advance(scheduled.not_before_ms - e.now_ms().unwrap() - SLACK);
        assert!(claim(&mut e, &worker, &a).is_none());
        h.controls.advance(SLACK);
    }
    let last = admit(&mut e, &worker, &a);
    e.complete(&fail(&last, "a-4", "error")).unwrap();
    let spent = row(&mut e, &a);
    assert_eq!(
        (spent.state, spent.retries_used),
        (InvocationState::Failed, 3)
    );
    let stored: RetryPolicy = serde_json::from_str(spent.retry.as_deref().unwrap()).unwrap();
    assert_eq!(stored, capped_policy);

    // Jitter: the time is the policy's for this attempt's seed, within
    // half the delay; replaying the same failure and restarting keep it.
    let b = id(&run, "b-jittered");
    for (used, delay) in [(1, 10 * DELAY), (2, 15 * DELAY)] {
        let attempt = admit(&mut e, &worker, &b);
        let offset = jitter_policy
            .not_before_ms(0, used as u32, "error", &attempt.fence.attempt)
            .unwrap();
        assert!(
            (delay / 2..=delay).contains(&offset),
            "retry {used}: offset {offset} of {delay}"
        );
        let failure = fail(&attempt, &format!("b-{used}"), "error");
        let before = e.now_ms().unwrap();
        let receipt = e.complete(&failure).unwrap();
        let after = e.now_ms().unwrap();
        let scheduled = row(&mut e, &b);
        assert_eq!(
            (scheduled.state, scheduled.retries_used),
            (InvocationState::RetryWait, used)
        );
        assert!(
            (before + offset..=after + offset).contains(&scheduled.not_before_ms),
            "retry {used}: {scheduled:?} offset {offset}"
        );
        // The replayed failure returns its receipt and chooses no new time.
        h.controls.advance(SLACK / 2);
        assert_eq!(e.complete(&failure).unwrap(), receipt);
        assert_eq!(row(&mut e, &b), scheduled);
        drop(e);
        e = h.engine();
        assert_eq!(e.complete(&failure).unwrap(), receipt);
        assert_eq!(row(&mut e, &b), scheduled);
        h.controls
            .advance(scheduled.not_before_ms - e.now_ms().unwrap() - SLACK);
        assert!(claim(&mut e, &worker, &b).is_none());
        h.controls.advance(SLACK);
    }
    let third = admit(&mut e, &worker, &b);
    assert_eq!((third.fence.epoch, third.retries_used), (3, 2));
}

fn deadlines<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let start = e.now_ms().unwrap();
    let mut expired = task("a-expired");
    expired.deadline_at_ms = Some(start + 100);
    let deadline = start + 10 * DELAY;
    let mut capped = task("b-capped");
    capped.deadline_at_ms = Some(deadline);
    let mut retrying = task("c-retrying");
    retrying.deadline_at_ms = Some(deadline);
    retrying.retry = Some(RetryPolicy::fixed(3, 20 * DELAY as u64));
    let mut timeout = task("d-timeout");
    timeout.attempt_timeout_ms = Some(250);
    let plan = plan_of(vec![
        expired,
        capped,
        retrying,
        timeout,
        after("y-tolerant", TriggerRule::AllDone, &["a-expired"]),
        after("z-strict", TriggerRule::AllSuccess, &["a-expired"]),
    ]);
    let run = e.submit(&plan, &request("one-run")).unwrap();
    let task_id = |name: &str| id(&run, name);
    h.controls.advance(100);
    assert_eq!(
        verdict(&mut e, &task_id("a-expired"), &worker),
        Verdict::Settle(Settlement::DeadlinePassed)
    );
    // The claim settles the expired task without running it and takes the next.
    let admitted = e
        .claim(&worker, &Selector::default(), MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(admitted.invocation.id, task_id("b-capped"));
    let late = row(&mut e, &task_id("a-expired"));
    assert_eq!((late.state, late.epoch), (InvocationState::Failed, 0));
    assert_eq!(late.failure.as_deref(), Some(decide::FAILURE_DEADLINE));
    assert_eq!(
        e.cancel(&task_id("a-expired")).unwrap(),
        C::CancelledBeforeDispatch
    );
    drain(&mut e);
    assert_eq!(
        state(&mut e, &task_id("y-tolerant")),
        InvocationState::Ready
    );
    assert_eq!(
        state(&mut e, &task_id("z-strict")),
        InvocationState::UpstreamFailed
    );

    // A lease never outlives the absolute deadline, at claim or renewal.
    assert!(i64::from(MAX_LEASE_MS) > 10 * DELAY);
    assert_eq!(admitted.deadline_at_ms, Some(deadline));
    assert_eq!(admitted.lease_until_ms, deadline);
    assert_eq!(e.renew(&admitted.fence, MAX_LEASE_MS).unwrap(), deadline);
    // A retry that could only start after the deadline is not scheduled.
    let retrying = admit(&mut e, &worker, &task_id("c-retrying"));
    e.complete(&fail(&retrying, "c-1", "error")).unwrap();
    let unscheduled = row(&mut e, &task_id("c-retrying"));
    assert_eq!(
        (unscheduled.state, unscheduled.retries_used),
        (InvocationState::Failed, 0)
    );
    let before = e.now_ms().unwrap();
    let timed = admit(&mut e, &worker, &task_id("d-timeout"));
    assert_eq!(
        (timed.attempt_timeout_ms, timed.deadline_at_ms),
        (Some(250), None)
    );
    let lease = i64::from(LEASE);
    assert!((before + lease..=e.now_ms().unwrap() + lease).contains(&timed.lease_until_ms));
    assert!(e.renew(&timed.fence, 2 * LEASE).unwrap() >= before + 2 * lease);
    e.complete(&succeed(&timed, "d")).unwrap();

    // Past the deadline the work cannot be accepted, and expiry still proves nothing.
    h.controls.advance(deadline - e.now_ms().unwrap());
    rejected(e.complete(&succeed(&admitted, "b-late")), Rejection::Stale);
    rejected(e.renew(&admitted.fence, LEASE), Rejection::Stale);
    assert_eq!(e.expired(10).unwrap(), [task_id("b-capped")]);
    assert_eq!(
        e.recover_expired(&task_id("b-capped")).unwrap(),
        Recovery::Held
    );

    // A run deadline bounds every task of the run.
    let mut bounded = request("bounded");
    let now = e.now_ms().unwrap();
    bounded.deadline_at_ms = Some(now + SLACK);
    let mut looser = task("b");
    looser.deadline_at_ms = Some(now + 2 * SLACK);
    let mut tighter = task("c");
    tighter.deadline_at_ms = Some(now + 10);
    let run = e
        .submit(&plan_of(vec![task("a"), looser, tighter]), &bounded)
        .unwrap();
    assert_eq!(
        row(&mut e, &id(&run, "a")).deadline_at_ms,
        Some(now + SLACK)
    );
    assert_eq!(
        row(&mut e, &id(&run, "b")).deadline_at_ms,
        Some(now + SLACK)
    );
    assert_eq!(row(&mut e, &id(&run, "c")).deadline_at_ms, Some(now + 10));
    assert!(
        claim(&mut e, &worker, &id(&run, "b")).is_some(),
        "within the run deadline"
    );
    h.controls.advance(SLACK);
    assert!(
        e.claim(
            &worker,
            &Selector {
                queues: vec![],
                only: Some(id(&run, "a"))
            },
            LEASE
        )
        .unwrap()
        .is_none()
    );
    assert_eq!(state(&mut e, &id(&run, "a")), InvocationState::Failed);
}

/// The deadline caps the lease, so the fenced worker's own report that it
/// stopped its body at the cutoff can only arrive after the lease ended.
/// Whether that report or the store clock comes first must not decide the
/// outcome: until recovery settles the attempt the report is a `deadline`
/// failure. Anything else after the lease is stale, a lease that ended
/// before the deadline is a lost lease, and recovery that comes first still
/// holds the unreported attempt.
fn deadline_stop_after_lease<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let start = e.now_ms().unwrap();
    let deadline = start + 10 * DELAY;
    let names = [
        "a-reported",
        "b-late-success",
        "c-recovered-first",
        "d-lost-early",
    ];
    let tasks = names
        .iter()
        .map(|name| {
            let mut capped = task(name);
            capped.deadline_at_ms = Some(deadline);
            capped
        })
        .collect();
    let run = e.submit(&plan_of(tasks), &request("one-run")).unwrap();
    let task_id = |name: &str| id(&run, name);
    let mut admitted: Vec<Admission> = names[..3]
        .iter()
        .map(|name| {
            e.claim(&worker, &Selector::only(&task_id(name)), MAX_LEASE_MS)
                .unwrap()
                .unwrap()
        })
        .collect();
    // A short lease that ends before the deadline is not capped by it.
    let early = admit(&mut e, &worker, &task_id("d-lost-early"));
    assert!(early.lease_until_ms < deadline);
    assert!(admitted.iter().all(|a| a.lease_until_ms == deadline));

    // The store clock passes the cutoff before any report arrives.
    h.controls.advance(deadline - e.now_ms().unwrap());
    let mut expired = e.expired(10).unwrap();
    expired.sort_by(|a, b| a.task.cmp(&b.task));
    assert_eq!(
        expired,
        names.iter().map(|name| task_id(name)).collect::<Vec<_>>()
    );
    rejected(e.renew(&admitted[0].fence, LEASE), Rejection::Stale);
    rejected(
        e.complete(&succeed(&admitted[1], "b-late")),
        Rejection::Stale,
    );
    rejected(
        e.complete(&fail(&admitted[1], "b-error", "error")),
        Rejection::Stale,
    );
    rejected(
        e.complete(&fail(&early, "d-deadline", decide::FAILURE_DEADLINE)),
        Rejection::Stale,
    );

    // The fenced report of the deadline stop is accepted, and replays.
    let reported = admitted.remove(0);
    let stop = fail(&reported, "a-deadline", decide::FAILURE_DEADLINE);
    let receipt = e.complete(&stop).unwrap();
    assert_eq!(e.complete(&stop).unwrap(), receipt);
    let accepted = row(&mut e, &task_id("a-reported"));
    assert_eq!(
        (accepted.state, accepted.failure.as_deref()),
        (InvocationState::Failed, Some(decide::FAILURE_DEADLINE))
    );
    assert_eq!(
        e.recover_expired(&task_id("a-reported")).unwrap(),
        Recovery::NotExpired
    );

    // Recovery that comes first holds the attempt; a later report is stale.
    let recovered = admitted.remove(1);
    assert_eq!(
        e.recover_expired(&task_id("c-recovered-first")).unwrap(),
        Recovery::Held
    );
    rejected(
        e.complete(&fail(&recovered, "c-deadline", decide::FAILURE_DEADLINE)),
        Rejection::Stale,
    );
    assert_eq!(
        state(&mut e, &task_id("c-recovered-first")),
        InvocationState::Held
    );
    for name in ["b-late-success", "d-lost-early"] {
        assert_eq!(e.recover_expired(&task_id(name)).unwrap(), Recovery::Held);
    }
}

fn trigger_rules<B: Backend>(h: &mut Harness<B>) {
    use TriggerRule::*;
    let mut e = h.engine();
    let plan = plan_of(vec![
        task("bad"),
        task("held"),
        task("ok"),
        task("slow"),
        after("j-all-success", AllSuccess, &["bad", "ok", "slow"]),
        after("j-all-done", AllDone, &["bad", "ok"]),
        after("j-one-success", OneSuccess, &["bad", "ok", "slow"]),
        after("j-none-failed", NoneFailed, &["bad", "ok"]),
        after("j-min-one", NoneFailedMinOneSuccess, &["ok"]),
        after("j-one-of-failed", OneSuccess, &["bad"]),
        after("j-waits-on-held", AllDone, &["held", "ok"]),
        after("k-strict", AllSuccess, &["j-all-success"]),
        after("k-tolerant", AllDone, &["j-all-success"]),
        after("l-deep", NoneFailed, &["k-strict"]),
    ]);
    let run = e.submit(&plan, &request("one-run")).unwrap();
    let task_id = |name: &str| id(&run, name);
    let worker = e.register_worker("worker", "host").unwrap();
    let states = |e: &mut E<B>, names: &[&str]| -> Vec<InvocationState> {
        names.iter().map(|name| state(e, &task_id(name))).collect()
    };
    let joins = [
        "j-all-success",
        "j-all-done",
        "j-one-success",
        "j-none-failed",
        "j-min-one",
        "j-one-of-failed",
        "j-waits-on-held",
    ];
    use InvocationState as S;
    assert_eq!(states(&mut e, &joins), [S::Waiting; 7]);

    admit(&mut e, &worker, &task_id("slow"));
    let held = admit(&mut e, &worker, &task_id("held"));
    assert_eq!(e.cancel(&held.invocation.id).unwrap(), C::HeldForRecovery);
    let ok = admit(&mut e, &worker, &task_id("ok"));
    e.complete(&succeed(&ok, "ok")).unwrap();
    // One success decides the rules that need no more; the rest still wait.
    assert_eq!(
        states(&mut e, &joins),
        [
            S::Waiting,
            S::Waiting,
            S::Ready,
            S::Waiting,
            S::Ready,
            S::Waiting,
            S::Waiting
        ]
    );
    let bad = admit(&mut e, &worker, &task_id("bad"));
    e.complete(&fail(&bad, "bad", "error")).unwrap();
    assert_eq!(
        states(&mut e, &joins),
        [
            S::UpstreamFailed,
            S::Ready,
            S::Ready,
            S::UpstreamFailed,
            S::Ready,
            S::UpstreamFailed,
            S::Waiting
        ]
    );
    // Settlements cascade through bounded propagation, not through the completion.
    assert_eq!(
        states(&mut e, &["k-strict", "k-tolerant", "l-deep"]),
        [S::Waiting; 3]
    );
    drain(&mut e);
    assert_eq!(
        states(&mut e, &["k-strict", "k-tolerant", "l-deep"]),
        [S::UpstreamFailed, S::Ready, S::UpstreamFailed]
    );
    // A held predecessor is not a decided one.
    assert_eq!(state(&mut e, &task_id("j-waits-on-held")), S::Waiting);
    assert!(claim(&mut e, &worker, &task_id("j-waits-on-held")).is_none());
    assert!(claim(&mut e, &worker, &task_id("j-all-success")).is_none());

    // A tolerant join is admitted with each predecessor's actual outcome.
    let join = admit(&mut e, &worker, &task_id("j-all-done"));
    let seen: Vec<_> = join
        .inputs
        .iter()
        .map(|input| {
            (
                input.edge.predecessor.as_str(),
                input.state,
                input.evidence.as_ref().map(|e| e.commit.as_str()),
            )
        })
        .collect();
    assert_eq!(
        seen,
        [("bad", S::Failed, None), ("ok", S::Succeeded, Some("ok"))]
    );
    let early = admit(&mut e, &worker, &task_id("j-one-success"));
    assert_eq!(early.inputs[2].state, S::Running);
    let kinds: Vec<_> = e
        .events(64)
        .unwrap()
        .into_iter()
        .filter(|event| event.kind == EventKind::UpstreamFailed)
        .map(|event| event.task)
        .collect();
    assert_eq!(kinds.len(), 5, "{kinds:?}");
}

/// Hooks (`on_success`, `on_failure`) are follow-up tasks of committed
/// outcomes: one that does not apply is skipped, and a failed hook is its
/// own history, not its run's failure, unless a task depends on it.
fn hooks<B: Backend>(h: &mut Harness<B>) {
    use InvocationState as S;
    use TriggerRule::*;
    let mut e = h.engine();
    let plan = plan_of(vec![
        task("load"),
        after("loaded", OnSuccess, &["load"]),
        after("alert", OnFailure, &["load"]),
    ]);
    let run = e.submit(&plan, &request("hooked")).unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let load = admit(&mut e, &worker, &id(&run, "load"));
    e.complete(&succeed(&load, "load")).unwrap();
    drain(&mut e);
    assert_eq!(state(&mut e, &id(&run, "alert")), S::Skipped);
    let loaded = admit(&mut e, &worker, &id(&run, "loaded"));
    e.complete(&fail(&loaded, "loaded", "error")).unwrap();
    drain(&mut e);
    let outcome = |e: &mut E<B>, run: &Submitted| {
        let summary = e.run_summary(&run.run).unwrap().unwrap();
        RunOutcome::of(
            summary.run.sealed,
            summary.run.cancel_requested_at_ms.is_some(),
            &summary.outcome_states(),
        )
    };
    let listed = |e: &mut E<B>, wanted: RunState| -> Vec<String> {
        e.list_runs(&RunListing {
            state: Some(wanted),
            limit: 16,
            ..RunListing::default()
        })
        .unwrap()
        .into_iter()
        .map(|listed| listed.run.run)
        .collect()
    };
    assert_eq!(state(&mut e, &id(&run, "loaded")), S::Failed);
    assert_eq!(outcome(&mut e, &run), Some(RunOutcome::Succeeded));
    assert_eq!(listed(&mut e, RunState::Succeeded), ["hooked"]);

    // A failed task decides the run; its failure hook runs.
    let failing = e.submit(&plan, &request("unhooked")).unwrap();
    let load = admit(&mut e, &worker, &id(&failing, "load"));
    e.complete(&fail(&load, "load-2", "error")).unwrap();
    drain(&mut e);
    assert_eq!(state(&mut e, &id(&failing, "loaded")), S::Skipped);
    let alert = admit(&mut e, &worker, &id(&failing, "alert"));
    e.complete(&succeed(&alert, "alert-2")).unwrap();
    drain(&mut e);
    assert_eq!(outcome(&mut e, &failing), Some(RunOutcome::Failed));
    assert_eq!(listed(&mut e, RunState::Failed), ["unhooked"]);

    // A task after a hook makes the hook part of the run's success.
    let gated = plan_of(vec![
        task("load"),
        after("loaded", OnSuccess, &["load"]),
        after("publish", AllSuccess, &["loaded"]),
    ]);
    let gated_run = e.submit(&gated, &request("gated")).unwrap();
    let load = admit(&mut e, &worker, &id(&gated_run, "load"));
    e.complete(&succeed(&load, "load-3")).unwrap();
    drain(&mut e);
    let loaded = admit(&mut e, &worker, &id(&gated_run, "loaded"));
    e.complete(&fail(&loaded, "loaded-3", "error")).unwrap();
    drain(&mut e);
    assert_eq!(state(&mut e, &id(&gated_run, "publish")), S::UpstreamFailed);
    assert_eq!(outcome(&mut e, &gated_run), Some(RunOutcome::Failed));
}

fn reconcile_repairs<B: Backend>(h: &mut Harness<B>) {
    // Every successor update of this engine goes through a propagation row.
    let limits = Limits {
        fanout: 0,
        propagation_batch: 1,
        ..Limits::default()
    };
    let mut e = h.engine_with(limits);
    let plan = plan_of(vec![
        task("a-parent"),
        after("b-child", TriggerRule::AllSuccess, &["a-parent"]),
        task("c-cancelled"),
        after("d-child", TriggerRule::AllSuccess, &["c-cancelled"]),
        after("e-grandchild", TriggerRule::AllDone, &["d-child"]),
    ]);
    let run = e.submit(&plan, &request("one-run")).unwrap();
    let task_id = |name: &str| id(&run, name);
    let worker = e.register_worker("worker", "host").unwrap();
    h.controls.lose_propagation(true);
    let parent = admit(&mut e, &worker, &task_id("a-parent"));
    e.complete(&succeed(&parent, "parent")).unwrap();
    assert_eq!(
        e.cancel(&task_id("c-cancelled")).unwrap(),
        C::CancelledBeforeDispatch
    );
    // The hints are gone: nothing discovers the work.
    assert!(!e.propagate(8).unwrap());
    assert_eq!(state(&mut e, &task_id("b-child")), InvocationState::Waiting);
    assert!(
        e.claim(&worker, &Selector::default(), LEASE)
            .unwrap()
            .is_none()
    );

    // Reconcile rebuilds readiness from the authoritative states, in pages.
    let sweep = |e: &mut E<B>| {
        let (mut position, mut pages) = (None, 0);
        loop {
            position = e.reconcile(position.as_ref()).unwrap();
            pages += 1;
            if position.is_none() {
                return pages;
            }
        }
    };
    assert!(sweep(&mut e) >= 3, "one waiting invocation per page");
    assert_eq!(state(&mut e, &task_id("b-child")), InvocationState::Ready);
    assert_eq!(
        state(&mut e, &task_id("d-child")),
        InvocationState::UpstreamFailed
    );
    // The cascade's own hint was lost too; the next sweep finds it.
    sweep(&mut e);
    assert_eq!(
        state(&mut e, &task_id("e-grandchild")),
        InvocationState::Ready
    );
    h.controls.lose_propagation(false);
    assert_eq!(sweep(&mut e), 1);
    let child = e
        .claim(&worker, &Selector::default(), LEASE)
        .unwrap()
        .unwrap();
    assert_eq!(child.invocation.id, task_id("b-child"));
    assert_eq!(child.inputs[0].evidence.as_ref().unwrap().commit, "parent");
}

fn wide_fanout<B: Backend>(h: &mut Harness<B>) {
    let limits = Limits {
        fanout: 2,
        propagation_batch: 2,
        ..Limits::default()
    };
    let mut e = h.engine_with(limits);
    let children = ["c1", "c2", "c3", "c4", "c5"];
    let mut tasks = vec![
        task("narrow"),
        task("wide"),
        after("n1", TriggerRule::AllSuccess, &["narrow"]),
    ];
    tasks.extend(
        children
            .iter()
            .map(|name| after(name, TriggerRule::AllSuccess, &["wide"])),
    );
    let run = e.submit(&plan_of(tasks), &request("one-run")).unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let ready = |e: &mut E<B>| {
        children
            .iter()
            .filter(|name| state(e, &id(&run, name)) == InvocationState::Ready)
            .count()
    };
    // Within the bound the completion advances its successors itself.
    let narrow = admit(&mut e, &worker, &id(&run, "narrow"));
    e.complete(&succeed(&narrow, "narrow")).unwrap();
    assert_eq!(state(&mut e, &id(&run, "n1")), InvocationState::Ready);
    // Above it the completion stays bounded and leaves one durable row.
    let wide = admit(&mut e, &worker, &id(&run, "wide"));
    e.complete(&succeed(&wide, "wide")).unwrap();
    assert_eq!(ready(&mut e), 0);
    assert!(e.propagate(1).unwrap());
    assert_eq!(ready(&mut e), 2);
    // Any other handle's control step continues from the stored position.
    let mut helper = h.engine_with(Limits {
        propagation_batch: 2,
        ..Limits::default()
    });
    assert!(helper.propagate(1).unwrap());
    assert_eq!(ready(&mut e), 4);
    drain(&mut helper);
    assert_eq!(ready(&mut e), 5);
    assert!(!e.propagate(1).unwrap());
}

fn budget_and_queues<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let worker = e.register_worker("worker", "host").unwrap();
    let mut limited = request("limited");
    limited.max_running = Some(1);
    let run = e
        .submit(&plan_of(vec![task("a"), task("b"), task("c")]), &limited)
        .unwrap();
    let free = e
        .submit(&plan_of(vec![task("x")]), &request("unlimited"))
        .unwrap();
    let any = Selector::default();
    let first = e.claim(&worker, &any, LEASE).unwrap().unwrap();
    assert_eq!(first.invocation.id, id(&run, "a"));
    assert_eq!(
        verdict(&mut e, &id(&run, "b"), &worker),
        Verdict::Wait(Wait::RunBudget {
            running: 1,
            limit: 1
        })
    );
    assert!(claim(&mut e, &worker, &id(&run, "b")).is_none());
    // The exhausted run does not starve another run's work.
    let other = e.claim(&worker, &any, LEASE).unwrap().unwrap();
    assert_eq!(other.invocation.id, id(&free, "x"));
    assert!(e.claim(&worker, &any, LEASE).unwrap().is_none());
    e.complete(&succeed(&first, "a")).unwrap();
    let second = e.claim(&worker, &any, LEASE).unwrap().unwrap();
    assert_eq!(second.invocation.id, id(&run, "b"));
    assert!(e.claim(&worker, &any, LEASE).unwrap().is_none());
    e.complete(&succeed(&second, "b")).unwrap();
    e.complete(&succeed(&other, "x")).unwrap();

    let mut gpu = task("g");
    gpu.queue = "gpu".into();
    let run = e
        .submit(&plan_of(vec![task("d"), gpu]), &request("queues"))
        .unwrap();
    let only_gpu = Selector {
        queues: vec!["gpu".into()],
        only: None,
    };
    let admitted = e.claim(&worker, &only_gpu, LEASE).unwrap().unwrap();
    assert_eq!(admitted.invocation.id, id(&run, "g"));
    assert!(e.claim(&worker, &only_gpu, LEASE).unwrap().is_none());
    let rest: Vec<_> = std::iter::from_fn(|| e.claim(&worker, &any, LEASE).unwrap())
        .map(|admission| admission.invocation.id.task)
        .collect();
    assert_eq!(rest, ["c", "d"]);
}

fn output_contract<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut producer = task("a");
    producer.outputs = vec![
        SlotContract {
            slot: "extra".into(),
            codec_contract: codec(),
            required: false,
            keyed: false,
        },
        SlotContract {
            slot: "return".into(),
            codec_contract: codec(),
            required: true,
            keyed: false,
        },
    ];
    let mut silent = task("b");
    silent.outputs = Vec::new();
    let run = e
        .submit(&plan_of(vec![producer, silent]), &request("one-run"))
        .unwrap();
    let worker = e.register_worker("worker", "host").unwrap();
    let admitted = admit(&mut e, &worker, &id(&run, "a"));
    let good = succeed(&admitted, "a");
    let output = |slot: &str, bytes: &[u8]| Output::inline(slot, &codec(), bytes);

    let mut missing = good.clone();
    missing.outputs = vec![output("extra", b"1")];
    let mut undeclared = good.clone();
    undeclared.outputs.push(output("other", b"1"));
    let mut wrong_codec = good.clone();
    wrong_codec.outputs[0].codec_contract = blob_digest(b"another codec");
    let mut failed_with_output = fail(&admitted, "a", "error");
    failed_with_output.outputs = vec![output("return", b"null")];
    // Required outputs never partially publish: each envelope is refused whole.
    for refused in [&missing, &undeclared, &wrong_codec, &failed_with_output] {
        rejected(e.complete(refused), Rejection::Conflict);
    }
    let mut oversize = good.clone();
    oversize.outputs[0].value = Value::Inline(vec![0; e.limits().inline_bytes + 1]);
    let mut duplicate = good.clone();
    duplicate.outputs.push(output("return", b"null"));
    let mut long_report = good.clone();
    long_report.report = vec![b'x'; e.limits().report_bytes + 1];
    for malformed in [&oversize, &duplicate, &long_report] {
        rejected(e.complete(malformed), Rejection::Invalid);
    }
    assert_eq!(e.lookup("a").unwrap(), None);
    assert!(e.outputs("a").unwrap().is_empty());
    // The claim is still live after every refusal.
    e.renew(&admitted.fence, LEASE).unwrap();

    let mut both = good.clone();
    both.outputs.push(output("extra", &[0, 159, 255]));
    both.report = b"diagnostics".to_vec();
    let receipt = e.complete(&both).unwrap();
    let stored = e.outputs("a").unwrap();
    let seen: Vec<_> = stored
        .iter()
        .map(|row| (row.slot.as_str(), row.bytes.as_slice(), row.size))
        .collect();
    assert_eq!(
        seen,
        [
            ("extra", &[0u8, 159, 255][..], 3),
            ("return", &b"null"[..], 4)
        ]
    );
    assert_eq!(stored[0].digest, blob_digest(&[0, 159, 255]));
    assert_eq!(stored[0].codec_contract, codec());
    // Replay compares the whole envelope, outputs and report included.
    assert_eq!(e.complete(&both).unwrap(), receipt);
    rejected(e.complete(&good), Rejection::Conflict);
    let mut other_report = both.clone();
    other_report.report = b"different".to_vec();
    rejected(e.complete(&other_report), Rejection::Conflict);

    // A task that declares no outputs accepts none.
    let admitted = admit(&mut e, &worker, &id(&run, "b"));
    rejected(e.complete(&succeed(&admitted, "b")), Rejection::Conflict);
    let mut empty = succeed(&admitted, "b");
    empty.outputs.clear();
    e.complete(&empty).unwrap();
    assert!(e.outputs("b").unwrap().is_empty());
}

fn plan_and_summary<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let w = e.register_worker("w", "host").unwrap();
    // The exception types a retry names are stored with the revision.
    let mut named = task("a");
    named.retry = Some(RetryPolicy {
        errors: vec!["TimeoutError".into(), "pkg.errors.Transient".into()],
        ..RetryPolicy::fixed(2, 1)
    });
    let mut plan = plan_of(vec![
        named,
        after("b", TriggerRule::AllSuccess, &["a"]),
        after("c", TriggerRule::AllSuccess, &["a"]),
    ]);
    plan.code = Some("opaque program".into());
    let bare = PlanSpec::new(plan.tasks.clone());
    assert_ne!(
        plan.revision(),
        bare.revision(),
        "code is part of the revision"
    );
    let mut unnamed = plan.clone();
    unnamed.tasks[0].retry.as_mut().unwrap().errors.clear();
    assert_ne!(
        plan.revision(),
        unnamed.revision(),
        "retry errors are part of the revision"
    );
    let run = e.submit(&plan, &request("r")).unwrap();
    let other = e.submit(&bare, &request("other")).unwrap();

    let stored = e.plan_document(&run.revision).unwrap().unwrap();
    assert_eq!(PlanSpec::parse(&stored), Some(plan.clone()));
    assert_eq!(
        e.plan_document(&other.revision).unwrap(),
        Some(bare.document())
    );
    assert_eq!(e.plan_document(&blob_digest(b"absent")).unwrap(), None);
    // A plan without code keeps the document it always had.
    assert!(
        !String::from_utf8(bare.document())
            .unwrap()
            .contains("\"code\"")
    );

    assert!(e.run_summary("absent").unwrap().is_none());
    let summary = e.run_summary("r").unwrap().unwrap();
    assert_eq!((summary.run.run.as_str(), summary.run.tasks), ("r", 3));
    assert!(summary.run.sealed);
    assert_eq!(
        summary.states,
        vec![(InvocationState::Waiting, 2), (InvocationState::Ready, 1)]
    );

    let a = admit(&mut e, &w, &id(&run, "a"));
    assert_eq!(
        e.run_summary("r").unwrap().unwrap().states,
        vec![(InvocationState::Waiting, 2), (InvocationState::Running, 1)]
    );
    e.complete(&succeed(&a, "c-a")).unwrap();
    let b = admit(&mut e, &w, &id(&run, "b"));
    e.complete(&fail(&b, "c-b", "boom")).unwrap();
    assert_eq!(
        e.run_summary("r").unwrap().unwrap().states,
        vec![
            (InvocationState::Ready, 1),
            (InvocationState::Succeeded, 1),
            (InvocationState::Failed, 1)
        ]
    );
    // Another run of the deployment is counted on its own.
    assert_eq!(
        e.run_summary("other").unwrap().unwrap().states,
        vec![(InvocationState::Waiting, 2), (InvocationState::Ready, 1)]
    );
}

fn many_runs<B: Backend>(h: &mut Harness<B>) {
    let mut engine = h.engine();
    let plan = plan_of(vec![task("a"), after("b", TriggerRule::AllSuccess, &["a"])]);
    let first = engine.submit(&plan, &request("run-b")).unwrap();
    let second = engine.submit(&plan, &request("run-a")).unwrap();
    let generated = engine
        .submit(
            &plan,
            &RunRequest {
                run: None,
                ..request("unused")
            },
        )
        .unwrap();
    assert!(generated.run.starts_with("run-") && generated.run != first.run);
    let listed: Vec<String> = engine
        .runs(None, 10)
        .unwrap()
        .into_iter()
        .map(|row| row.run)
        .collect();
    let mut expected = vec![
        "run-a".to_owned(),
        "run-b".to_owned(),
        generated.run.clone(),
    ];
    expected.sort();
    assert_eq!(listed, expected);
    let paged = engine.runs(Some(&expected[0]), 1).unwrap();
    assert_eq!(paged.len(), 1);
    assert_eq!(paged[0].run, expected[1]);
    // Runs are independent: completing one leaves the other untouched.
    let worker = engine.register_worker("many", "host").unwrap();
    let a = admit(&mut engine, &worker, &id(&first, "a"));
    engine.complete(&succeed(&a, "commit-many-a")).unwrap();
    assert_eq!(state(&mut engine, &id(&first, "b")), InvocationState::Ready);
    assert_eq!(
        state(&mut engine, &id(&second, "b")),
        InvocationState::Waiting
    );
    let page = engine.run_page(&second.run, None, 10).unwrap();
    assert_eq!(page.run.as_ref().map(|run| run.sealed), Some(true));
    assert_eq!(
        page.tasks
            .iter()
            .map(|(row, attempt)| (row.id.task.as_str(), row.state, attempt.is_some()))
            .collect::<Vec<_>>(),
        [
            ("a", InvocationState::Ready, false),
            ("b", InvocationState::Waiting, false)
        ]
    );
    assert!(engine.run_page("missing", None, 10).unwrap().run.is_none());
}

fn drained_worker<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let run = e
        .submit(&plan_of(vec![task("a"), task("b")]), &request("drain-run"))
        .unwrap();
    let capability = r#"{"cpus":4,"python":"3.14"}"#;
    let old = e
        .register_worker_with("node", "host-a", capability)
        .unwrap();
    let stored = e.worker(&old).unwrap().expect("registered");
    assert_eq!(stored.capability_revision, capability_revision(capability));
    assert_eq!(
        e.capability(&stored.capability_revision)
            .unwrap()
            .as_deref(),
        Some(capability)
    );
    assert_eq!(stored.drain_requested_at_ms, None);
    let plain = e.register_worker("node", "host-b").unwrap();
    let plain_revision = e.worker(&plain).unwrap().unwrap().capability_revision;
    assert_eq!(
        e.capability(&plain_revision).unwrap().as_deref(),
        Some(EMPTY_CAPABILITY)
    );
    assert_eq!(e.worker("unknown").unwrap(), None);
    let mut listed: Vec<String> = e
        .workers(None, 10)
        .unwrap()
        .into_iter()
        .map(|row| row.incarnation)
        .collect();
    let mut expected = vec![old.clone(), plain.clone()];
    expected.sort();
    listed.sort();
    assert_eq!(listed, expected);
    rejected(
        e.register_worker_with("node", "host", ""),
        Rejection::Invalid,
    );

    let (a, b) = (id(&run, "a"), id(&run, "b"));
    let held = admit(&mut e, &old, &a);
    let at = e.drain_worker(&old).unwrap().expect("registered");
    // Idempotent: the first drain time is kept.
    assert_eq!(e.drain_worker(&old).unwrap(), Some(at));
    assert_eq!(e.drain_worker("unknown").unwrap(), None);
    assert_eq!(
        e.worker(&old).unwrap().unwrap().drain_requested_at_ms,
        Some(at)
    );
    // Nothing new is admitted, and the refusal writes nothing.
    assert_eq!(
        verdict(&mut e, &b, &old),
        Verdict::Refuse(Refusal::WorkerDraining)
    );
    assert!(
        e.claim(&old, &Selector::default(), 10_000)
            .unwrap()
            .is_none()
    );
    assert_eq!(state(&mut e, &b), InvocationState::Ready);
    // The attempt it already holds renews and completes under its fence.
    e.renew(&held.fence, 10_000).unwrap();
    e.complete(&succeed(&held, "drained-commit")).unwrap();
    assert_eq!(state(&mut e, &a), InvocationState::Succeeded);
    // Its replacement takes the remaining work.
    let replacement = e
        .register_worker_with("node", "host-a", capability)
        .unwrap();
    assert_eq!(
        admit(&mut e, &replacement, &b).fence.worker_incarnation,
        replacement
    );
}

fn named_slot<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let run = e
        .submit(&plan_of(vec![task("a")]), &request("slot-run"))
        .unwrap();
    let a = id(&run, "a");
    let named = |incarnation: &str, replace: Option<&str>| -> (String, Option<String>) {
        (incarnation.to_owned(), replace.map(str::to_owned))
    };
    fn register<S: Store>(
        e: &mut Engine<S>,
        (incarnation, replace): &(String, Option<String>),
    ) -> Result<Registered> {
        e.register(&Registration {
            incarnation,
            logical_id: "slot",
            host: "host",
            capability: EMPTY_CAPABILITY,
            named: true,
            replace: replace.as_deref(),
        })
    }
    fn slot_live(found: Result<Registered>) -> bool {
        matches!(found, Err(Error::Invalid(d)) if d.len() == 1 && d[0].code == WORKER_SLOT_LIVE)
    }
    let first = named(&e.new_incarnation().unwrap(), None);
    let registered = register(&mut e, &first).unwrap();
    assert_eq!(registered.incarnation, first.0);
    assert!(registered.retired.is_empty());
    assert!(e.worker(&first.0).unwrap().unwrap().named);
    // A repeated registration (its first commit unknown) is answered again.
    assert_eq!(register(&mut e, &first).unwrap().incarnation, first.0);

    // A second live incarnation of the slot is refused; nothing is written.
    let before = e.workers(None, 10).unwrap();
    let second = named(&e.new_incarnation().unwrap(), None);
    assert!(slot_live(register(&mut e, &second)));
    assert_eq!(e.workers(None, 10).unwrap(), before);
    // An automatically named worker of the same logical id holds no slot.
    let plain = e.register_worker("slot", "other").unwrap();
    assert!(!e.worker(&plain).unwrap().unwrap().named);
    // The heartbeat keeps the first live past one liveness window.
    h.controls.advance(WORKER_LIVE_MS / 2);
    assert!(e.heartbeat_worker(&first.0).unwrap().is_some());
    h.controls.advance(WORKER_LIVE_MS / 2);
    assert!(slot_live(register(&mut e, &second)));

    // `--replace` takes the slot over and drains the first in one commit.
    let second = named(&second.0, Some(&first.0));
    let taken = register(&mut e, &second).unwrap();
    let drained = e.worker(&first.0).unwrap().unwrap();
    assert_eq!(
        taken.replaced_drain_requested_at_ms,
        drained.drain_requested_at_ms
    );
    assert!(drained.drain_requested_at_ms.is_some() && drained.exited_at_ms.is_none());

    // A clean exit frees the slot and admits nothing again.
    let third = named(&e.new_incarnation().unwrap(), None);
    assert!(slot_live(register(&mut e, &third)));
    let exited = e.exit_worker(&second.0).unwrap().expect("registered");
    assert_eq!(e.exit_worker(&second.0).unwrap(), Some(exited));
    assert_eq!(e.exit_worker("unknown").unwrap(), None);
    assert_eq!(
        verdict(&mut e, &a, &second.0),
        Verdict::Refuse(Refusal::WorkerExited)
    );
    assert!(
        e.claim(&second.0, &Selector::default(), 10_000)
            .unwrap()
            .is_none()
    );
    // The draining first is live, but admits nothing: it does not block.
    assert!(register(&mut e, &third).unwrap().retired.is_empty());

    // An expired heartbeat frees the slot: the dead incarnation is recorded
    // as exited by the registration that takes the slot.
    let fourth = named(&e.new_incarnation().unwrap(), None);
    assert!(slot_live(register(&mut e, &fourth)));
    h.controls.advance(WORKER_LIVE_MS + 1);
    let mut retired = register(&mut e, &fourth).unwrap().retired;
    retired.sort();
    let mut expected = vec![first.0.clone(), third.0.clone()];
    expected.sort();
    assert_eq!(retired, expected);
    assert_eq!(
        verdict(&mut e, &a, &third.0),
        Verdict::Refuse(Refusal::WorkerExited)
    );

    // `tasks explain` counts only live workers; the others are named.
    let explained = e.explain_task(&a, None, 10).unwrap().expect("task");
    assert_eq!(
        explained
            .workers
            .iter()
            .map(|w| w.worker.incarnation.clone())
            .collect::<Vec<_>>(),
        vec![fourth.0.clone()]
    );
    let mut ignored: Vec<(String, &str)> = explained
        .ignored
        .iter()
        .map(|(row, why)| (row.incarnation.clone(), *why))
        .collect();
    ignored.sort();
    let mut expected = vec![
        (first.0.clone(), "exited"),
        (second.0.clone(), "exited"),
        (third.0.clone(), "exited"),
        (plain.clone(), "expired"),
    ];
    expected.sort();
    assert_eq!(ignored, expected);
    assert!(
        e.inspect_worker(&fourth.0, None, None, 10)
            .unwrap()
            .unwrap()
            .live
    );
    assert!(
        !e.inspect_worker(&second.0, None, None, 10)
            .unwrap()
            .unwrap()
            .live
    );
    // The fourth claims the task.
    assert_eq!(
        admit(&mut e, &fourth.0, &a).fence.worker_incarnation,
        fourth.0
    );

    // `workers.reap` does not read the exit: a fresh exited registration
    // stays until it is drained or unseen for the idle age.
    let mut row = e.worker(&second.0).unwrap().unwrap();
    row.last_seen_at_ms = 1_000;
    let settings = MaintenanceSettings::default();
    let (removed, _) = crate::maintenance::reapable(&[row.clone()], "reaper", &settings, 1_000);
    assert!(removed.is_empty());
    let (removed, _) =
        crate::maintenance::reapable(&[row], "reaper", &settings, 1_000 + settings.worker_idle_ms);
    assert_eq!(removed, vec![second.0.clone()]);
}
