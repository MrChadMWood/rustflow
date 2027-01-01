//! Worker-loop cases shared by every backend. Each case drives the public
//! `flow_runtime::exec` entry points against a fresh deployment through
//! plain store handles, so the same cases run on memory, SQLite and
//! PostgreSQL. Time is real: leases, backoff and deadlines are short,
//! except where a case keeps a lease across many renewals and drives the
//! test clocks instead.

#![allow(dead_code)]

use flow_engine::{
    EdgeSpec, Engine, PlanSpec, RetryOn, RetryPolicy, RunRequest, SlotContract, Submitted,
    TaskSpec, WriteScope,
};
use flow_model::identity::blob_digest;
use flow_model::native_task::{InvocationId, LossPolicy};
use flow_runtime::exec::{
    Attempt, ExecError, ExecOptions, Exit, Fixed, LeaseClock, Outcome, Program, RETURN_SLOT,
    RunState, Stop, StopReason, class, execute, resume, run_status, serve, serve_with_exit,
};
use flow_store_api::testkit::{CommitFault, Controlled, Controls};
use flow_store_api::{EdgeKind, InvocationState, Store, TriggerRule};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// One deployment; `connect` is another handle on it, like another process.
pub trait Deployment: Sync {
    type Store: Store;
    fn connect(&self) -> Self::Store;
}

pub struct Harness<'d, D> {
    deployment: &'d D,
    pub controls: Controls,
}

type E<D> = Engine<Controlled<<D as Deployment>::Store>>;

impl<D: Deployment> Harness<'_, D> {
    pub fn engine(&self) -> E<D> {
        Engine::open(Controlled::new(
            self.deployment.connect(),
            self.controls.clone(),
        ))
        .expect("open a v2 deployment")
    }
}

pub type Case<D> = (&'static str, fn(&Harness<D>));

pub fn cases<D: Deployment>() -> Vec<Case<D>> {
    vec![
        ("two_workers_share_one_run", two_workers),
        ("values_flow_and_a_tolerant_join_reads_none", values),
        (
            "every_attempt_of_a_run_receives_its_context_and_a_retry_the_same",
            run_context,
        ),
        ("retries_wait_their_backoff_and_stop_at_the_budget", retries),
        (
            "attempt_timeout_and_task_deadline_are_recorded_failures",
            bounds,
        ),
        (
            "a_deadline_stop_reported_after_the_store_passed_the_cutoff_is_a_deadline_failure",
            late_deadline_report,
        ),
        ("cancellation_reaches_a_running_body", cancellation),
        (
            "deactivation_stops_a_running_body_and_completes_nothing",
            deactivation,
        ),
        ("one_worker_serves_several_runs_and_plans", several_runs),
        ("renewal_keeps_the_lease_of_a_long_task", renewal),
        (
            "renewal_keeps_the_lease_while_wide_inputs_are_read",
            wide_preparation,
        ),
        (
            "a_lease_that_ends_before_the_body_starts_releases_the_attempt_unstarted",
            late_start,
        ),
        (
            "an_unknown_completion_commit_is_decided_by_lookup",
            unknown_commit,
        ),
        (
            "a_stopped_worker_leaves_attempts_to_the_loss_policy_and_resume_continues",
            stopped_worker,
        ),
        ("refusals_are_reported_not_run", refusals),
        (
            "a_run_behind_a_retained_once_admission_or_held_scope_is_blocked_not_followed",
            once_blocked,
        ),
        (
            "large_values_go_through_the_artifact_store_and_a_lost_one_is_returned",
            artifacts,
        ),
        (
            "a_drained_worker_finishes_what_it_holds_and_a_replacement_continues",
            drained,
        ),
        (
            "a_deferred_body_re_enters_with_its_checkpoint_small_or_in_the_artifact_store",
            deferral,
        ),
        (
            "roles_route_work_and_bounds_stop_claiming_while_work_is_ready",
            roles_and_bounds,
        ),
        (
            "a_worker_holding_automation_evaluates_a_due_schedule_and_runs_its_tick",
            schedule_pass,
        ),
        (
            "a_worker_holding_automation_runs_a_sensor_evaluation_and_the_run_it_requests",
            sensor_pass,
        ),
        (
            "an_idle_exit_of_zero_follows_the_store_not_a_timer",
            store_decided_exit,
        ),
        (
            "a_worker_about_to_exit_evaluates_the_triggers_its_finished_tasks_may_have_made_true",
            trigger_before_exit,
        ),
        (
            "each_completion_commits_with_the_claims_it_makes_possible",
            grouped_commits,
        ),
    ]
}

pub fn run_all<D: Deployment>(mut fresh: impl FnMut(&'static str) -> D) {
    for (name, case) in cases::<D>() {
        eprintln!("exec case: {name}");
        let deployment = fresh(name);
        case(&Harness {
            deployment: &deployment,
            controls: Controls::default(),
        });
    }
}

pub fn task(name: &str) -> TaskSpec {
    TaskSpec {
        task: name.into(),
        definition: blob_digest(name.as_bytes()),
        inputs: blob_digest(b"pinned-input"),
        outputs: vec![SlotContract {
            slot: RETURN_SLOT.into(),
            codec_contract: flow_runtime::exec::python::default_codec_contract(),
            required: true,
            keyed: false,
        }],
        loss_policy: LossPolicy::Hold,
        queue: flow_engine::plan::DEFAULT_QUEUE.into(),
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

pub fn after(name: &str, predecessors: &[&str]) -> TaskSpec {
    let mut spec = task(name);
    let mut sorted = predecessors.to_vec();
    sorted.sort_unstable();
    spec.after = sorted.into_iter().map(EdgeSpec::control).collect();
    spec
}

fn data(predecessor: &str, parameter: &str, optional: bool) -> EdgeSpec {
    EdgeSpec {
        predecessor: predecessor.into(),
        kind: EdgeKind::Data,
        slot: Some(RETURN_SLOT.into()),
        parameter: Some(parameter.into()),
        optional,
        binding: 0,
    }
}

pub fn plan(mut tasks: Vec<TaskSpec>) -> PlanSpec {
    tasks.sort_by(|a, b| a.task.cmp(&b.task));
    PlanSpec::new(tasks)
}

pub fn request(run: &str) -> RunRequest {
    RunRequest {
        run: Some(run.into()),
        parameters: blob_digest(b"parameters"),
        deadline_at_ms: None,
        max_running: None,
        context: None,
    }
}

pub fn submit<S: Store>(engine: &mut Engine<S>, plan: &PlanSpec, run: &str) -> Submitted {
    engine.submit(plan, &request(run)).expect("submit")
}

/// Every body start: task, retries used, worker incarnation, instant.
#[derive(Clone, Default)]
pub struct Ledger(Arc<Mutex<Vec<Start>>>);

/// Run and task, retries used, worker incarnation, instant.
type Start = (String, i64, String, Instant);

impl Ledger {
    fn note(&self, attempt: &Attempt) {
        self.0.lock().unwrap().push((
            format!("{}/{}", attempt.run(), attempt.task()),
            attempt.retries_used,
            attempt.fence.worker_incarnation.clone(),
            Instant::now(),
        ));
    }

    fn starts(&self, key: &str) -> Vec<(i64, Instant)> {
        let all = self.0.lock().unwrap();
        all.iter()
            .filter(|(task, ..)| task == key)
            .map(|(_, retries, _, at)| (*retries, *at))
            .collect()
    }

    fn count(&self, key: &str) -> usize {
        self.starts(key).len()
    }

    fn workers(&self) -> usize {
        let all = self.0.lock().unwrap();
        let workers: std::collections::BTreeSet<&str> = all
            .iter()
            .map(|(_, _, worker, _)| worker.as_str())
            .collect();
        workers.len()
    }

    fn total(&self) -> usize {
        self.0.lock().unwrap().len()
    }

    fn wait_for(&self, key: &str, count: usize) {
        eprintln!("waiting with no time limit; a hang here means: {key} never started");
        while self.count(key) < count {
            thread::sleep(Duration::from_millis(5));
        }
    }
}

fn program(body: impl Fn(&Attempt, &Stop) -> Outcome + Send + Sync + 'static) -> Fixed {
    Fixed(Arc::new(body) as Arc<dyn Program>)
}

/// A body that runs until the worker stops it.
fn until_stopped(stop: &Stop) -> Outcome {
    loop {
        if let Some(reason) = stop.reason() {
            return Outcome::Stopped(reason);
        }
        thread::sleep(Duration::from_millis(5));
    }
}

fn options(slots: usize) -> ExecOptions {
    ExecOptions {
        slots,
        poll: Duration::from_millis(20),
        ..ExecOptions::default()
    }
}

fn row<S: Store>(
    engine: &mut Engine<S>,
    run: &Submitted,
    task: &str,
) -> flow_store_api::InvocationRow {
    let id = InvocationId {
        run: run.run.clone(),
        revision: run.revision.clone(),
        task: task.into(),
    };
    engine
        .explain(&id, "observer")
        .unwrap()
        .expect("the invocation exists")
        .invocation
}

/// Wait until the invocation row of `task` satisfies `done`.
fn settles<S: Store>(
    engine: &mut Engine<S>,
    run: &Submitted,
    task: &str,
    done: impl Fn(&flow_store_api::InvocationRow) -> bool,
) {
    eprintln!("waiting with no time limit; a hang here means: {task} never settled");
    while !done(&row(engine, run, task)) {
        thread::sleep(Duration::from_millis(5));
    }
}

fn two_workers<D: Deployment>(h: &Harness<D>) {
    let mut tasks: Vec<TaskSpec> = (0..40).map(|n| task(&format!("t{n:03}"))).collect();
    tasks.push(after("join", &["t000", "t013", "t039"]));
    tasks.push(after("last", &["join"]));
    let mut engine = h.engine();
    // Time stands still: the first bodies wait for the second worker, and
    // a loaded host can keep it (or a stalled writer it waits behind) from
    // its first claim for longer than a lease. No lease of either worker
    // ends, and none needs renewing, however long that takes.
    h.controls.freeze_clock(engine.now_ms().unwrap());
    let lease_clock = LeaseClock::manual();
    let run = submit(&mut engine, &plan(tasks), "shared");
    let ledger = Ledger::default();
    let seen = ledger.clone();
    let exited = Arc::new(AtomicBool::new(false));
    let gone = exited.clone();
    // The first bodies wait until both workers have one: a store with a
    // single writer does not promise the second worker an early turn. A
    // worker that returned (or failed) ends the wait, and the assertions
    // below report it.
    let programs = program(move |attempt, _| {
        seen.note(attempt);
        while seen.workers() < 2 && !gone.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(2));
        }
        thread::sleep(Duration::from_millis(5));
        Outcome::value(b"1".to_vec())
    });
    struct Exited(Arc<AtomicBool>);
    impl Drop for Exited {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let barrier = Barrier::new(2);
    let work = || {
        let _exited = Exited(exited.clone());
        let mut engine = h.engine();
        let options = ExecOptions {
            lease_clock: lease_clock.clone(),
            ..options(2)
        };
        barrier.wait();
        execute(&mut engine, &programs, &run.run, &options).unwrap()
    };
    let reports = thread::scope(|scope| {
        let (a, b) = (scope.spawn(work), scope.spawn(work));
        [a.join().unwrap(), b.join().unwrap()]
    });
    for report in &reports {
        assert_eq!(report.exit, Exit::Settled);
        assert_eq!(report.status.state, RunState::Succeeded);
        assert_eq!(report.status.counts.succeeded, 42);
        assert!(
            report.worker.claimed > 0,
            "both workers took work: {reports:?}"
        );
        assert_eq!(report.worker.lost, 0);
    }
    assert_ne!(reports[0].worker.incarnation, reports[1].worker.incarnation);
    assert_eq!(
        reports[0].worker.succeeded + reports[1].worker.succeeded,
        42
    );
    // Exactly one body start per task across both workers.
    assert_eq!(ledger.total(), 42);
    for n in 0..40 {
        assert_eq!(ledger.count(&format!("shared/t{n:03}")), 1);
    }
    let order = |key: &str| ledger.starts(key)[0].1;
    assert!(order("shared/join") > order("shared/t039"));
    assert!(order("shared/last") > order("shared/join"));
}

fn values<D: Deployment>(h: &Harness<D>) {
    let mut reader = task("reader");
    reader.after = vec![data("number", "x", false)];
    let mut join = task("join");
    join.trigger_rule = TriggerRule::AllDone;
    join.after = vec![data("broken", "lost", true), data("number", "kept", true)];
    let run = submit(
        &mut h.engine(),
        &plan(vec![task("number"), task("broken"), reader, join]),
        "values",
    );
    let read: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen = read.clone();
    let programs = program(move |attempt, _| match attempt.task() {
        "number" => Outcome::value(b"41".to_vec()),
        "broken" => Outcome::failed(class::TASK),
        _ => {
            for input in &attempt.inputs {
                seen.lock().unwrap().push(format!(
                    "{}.{}={:?}/{}",
                    attempt.task(),
                    input.parameter.as_deref().unwrap(),
                    input.value.as_deref().map(String::from_utf8_lossy),
                    input.state.as_str(),
                ));
            }
            Outcome::value(b"0".to_vec())
        }
    });
    let report = execute(&mut h.engine(), &programs, &run.run, &options(2)).unwrap();
    let mut read = read.lock().unwrap().clone();
    read.sort();
    assert_eq!(
        read,
        [
            "join.kept=Some(\"41\")/succeeded",
            "join.lost=None/failed",
            "reader.x=Some(\"41\")/succeeded",
        ]
    );
    // One task failed, so the run failed; the tolerant join still ran.
    assert_eq!(report.status.state, RunState::Failed);
    assert_eq!(report.status.counts.succeeded, 3);
    assert_eq!(report.status.counts.failed, 1);
    assert_eq!(report.worker.succeeded, 3);
    assert_eq!(report.worker.failed, 1);
}

/// On a store that groups commits (SQLite), a serial chain makes each
/// completion durable with its dependant's claim, one commit for the two,
/// and a fan's first claims share one commit. On one that does not, every
/// command is its own commit. Either way every task runs once and succeeds.
fn grouped_commits<D: Deployment>(h: &Harness<D>) {
    const CHAIN: usize = 12;
    const FAN: usize = 16;
    let names: Vec<String> = (0..CHAIN).map(|n| format!("c{n:02}")).collect();
    let mut tasks = vec![task(&names[0])];
    for pair in names.windows(2) {
        tasks.push(after(&pair[1], &[pair[0].as_str()]));
    }
    let chain = submit(&mut h.engine(), &plan(tasks), "chain");
    let ledger = Ledger::default();
    let seen = ledger.clone();
    let programs = program(move |attempt, _| {
        seen.note(attempt);
        Outcome::value(b"1".to_vec())
    });
    let before = h.controls.durable_commits().len();
    let report = execute(&mut h.engine(), &programs, &chain.run, &options(1)).unwrap();
    assert_eq!(report.status.state, RunState::Succeeded);
    assert_eq!(report.worker.succeeded, CHAIN as u64);
    assert_eq!(ledger.total(), CHAIN);
    let commits = h.controls.durable_commits()[before..].to_vec();
    let total = |pick: fn(&flow_store_api::testkit::DurableCommit) -> u32| -> u32 {
        commits.iter().map(pick).sum()
    };
    assert_eq!(total(|c| c.claims), CHAIN as u32);
    assert_eq!(total(|c| c.outcomes), CHAIN as u32);
    let grouped = commits.iter().any(|c| c.transactions > 1);
    let shared = commits
        .iter()
        .filter(|c| c.claims > 0 && c.outcomes > 0)
        .count();
    if grouped {
        // Every completion but the last shares its commit with the claim
        // of its dependant, and no commit carries more than one of each.
        assert_eq!(shared, CHAIN - 1, "{commits:?}");
        assert!(commits.iter().all(|c| c.claims <= 1 && c.outcomes <= 1));
    } else {
        assert_eq!(shared, 0, "{commits:?}");
        assert!(commits.iter().all(|c| c.transactions == 1));
    }

    let fan: Vec<TaskSpec> = (0..FAN).map(|n| task(&format!("f{n:02}"))).collect();
    let fan = submit(&mut h.engine(), &plan(fan), "fan");
    let before = h.controls.durable_commits().len();
    let report = execute(&mut h.engine(), &programs, &fan.run, &options(4)).unwrap();
    assert_eq!(report.status.state, RunState::Succeeded);
    assert_eq!(report.worker.succeeded, FAN as u64);
    assert_eq!(ledger.total(), CHAIN + FAN);
    let commits = h.controls.durable_commits()[before..].to_vec();
    let claims: u32 = commits.iter().map(|c| c.claims).sum();
    let outcomes: u32 = commits.iter().map(|c| c.outcomes).sum();
    assert_eq!((claims, outcomes), (FAN as u32, FAN as u32));
    let carrying = commits
        .iter()
        .filter(|c| c.claims > 0 || c.outcomes > 0)
        .collect::<Vec<_>>();
    if grouped {
        // The first pass claims four tasks in one group.
        assert_eq!(carrying[0].claims, 4, "{commits:?}");
        assert!(carrying.len() < 2 * FAN);
        assert!(commits.iter().all(|c| c.transactions as usize <= 16));
    } else {
        assert_eq!(carrying.len(), 2 * FAN);
    }
}

fn run_context<D: Deployment>(h: &Harness<D>) {
    let context = flow_engine::context_document(&serde_json::json!({
        "automation": "nightly", "kind": "schedule", "key": "20261225T020000Z",
        "params": {"day": "2026-12-25"},
    }))
    .unwrap();
    let mut flaky = task("flaky");
    flaky.retry = Some(RetryPolicy::fixed(1, 1));
    let tasks = plan(vec![task("first"), after("second", &["first"]), flaky]);
    let mut engine = h.engine();
    let with = engine
        .submit(
            &tasks,
            &RunRequest::with_context(Some("with".into()), context.clone()),
        )
        .unwrap();
    let without = submit(&mut engine, &tasks, "without");
    // (run/task, retries used, epoch, flow, context): every attempt knows
    // its run, task and dispatch epoch, with a context or without; a plan
    // submitted directly names no flow.
    type Seen = Vec<(String, i64, i64, Option<String>, Option<String>)>;
    let seen: Arc<Mutex<Seen>> = Arc::default();
    let record = seen.clone();
    let programs = program(move |attempt, _| {
        record.lock().unwrap().push((
            format!("{}/{}", attempt.run(), attempt.task()),
            attempt.retries_used,
            attempt.fence.epoch,
            attempt.flow.clone(),
            attempt.context.clone(),
        ));
        if attempt.task() == "flaky" && attempt.retries_used == 0 {
            Outcome::failed(class::TASK)
        } else {
            Outcome::value(b"0".to_vec())
        }
    });
    for run in [&with.run, &without.run] {
        let report = execute(&mut h.engine(), &programs, run, &options(1)).unwrap();
        assert_eq!(report.status.state, RunState::Succeeded);
    }
    let mut seen = seen.lock().unwrap().clone();
    seen.sort();
    let some = Some(context);
    assert_eq!(
        seen,
        [
            ("with/first".to_owned(), 0, 1, None, some.clone()),
            ("with/flaky".to_owned(), 0, 1, None, some.clone()),
            ("with/flaky".to_owned(), 1, 2, None, some.clone()),
            ("with/second".to_owned(), 0, 1, None, some),
            ("without/first".to_owned(), 0, 1, None, None),
            ("without/flaky".to_owned(), 0, 1, None, None),
            ("without/flaky".to_owned(), 1, 2, None, None),
            ("without/second".to_owned(), 0, 1, None, None),
        ]
    );
}

fn retries<D: Deployment>(h: &Harness<D>) {
    let mut flaky = task("flaky");
    flaky.retry = Some(RetryPolicy::fixed(3, 120));
    let mut dead = task("dead");
    dead.retry = Some(RetryPolicy::fixed(1, 10));
    let mut picky = task("picky");
    picky.retry = Some(RetryPolicy {
        retry_on: RetryOn::Only(vec![class::RETRYABLE.into()]),
        ..RetryPolicy::fixed(5, 10)
    });
    let run = submit(
        &mut h.engine(),
        &plan(vec![flaky, dead, picky, after("behind", &["dead"])]),
        "retries",
    );
    let ledger = Ledger::default();
    let seen = ledger.clone();
    let programs = program(move |attempt, _| {
        seen.note(attempt);
        match attempt.task() {
            "flaky" if attempt.retries_used < 2 => Outcome::failed(class::RETRYABLE),
            "flaky" => Outcome::value(b"3".to_vec()),
            _ => Outcome::failed(class::TASK),
        }
    });
    let report = execute(&mut h.engine(), &programs, &run.run, &options(2)).unwrap();
    assert_eq!(report.status.state, RunState::Failed);
    let counts = report.status.counts;
    assert_eq!(
        (counts.succeeded, counts.failed, counts.upstream_failed),
        (1, 2, 1)
    );
    let flaky = ledger.starts("retries/flaky");
    assert_eq!(
        flaky.iter().map(|(used, _)| *used).collect::<Vec<_>>(),
        [0, 1, 2]
    );
    for pair in flaky.windows(2) {
        let gap = pair[1].1 - pair[0].1;
        assert!(gap >= Duration::from_millis(115), "retried after {gap:?}");
    }
    // One retry, then the budget is spent; a class outside the policy is final at once.
    assert_eq!(ledger.count("retries/dead"), 2);
    assert_eq!(ledger.count("retries/picky"), 1);
    assert_eq!(ledger.count("retries/behind"), 0);
    let mut engine = h.engine();
    assert_eq!(row(&mut engine, &run, "dead").retries_used, 1);
    assert_eq!(row(&mut engine, &run, "flaky").retries_used, 2);
    assert_eq!(
        row(&mut engine, &run, "behind").state,
        InvocationState::UpstreamFailed
    );
    assert_eq!(report.worker.failed, 5);
}

/// Time is not real here: the store clock and the worker's lease clock,
/// which also bounds attempt timeouts and deadline stops, stand still and
/// move together, each step only once the work the previous one released
/// has landed. A loaded host that schedules the worker late slows the case
/// down instead of letting the deadline pass before `late` is claimed.
fn bounds<D: Deployment>(h: &Harness<D>) {
    let mut engine = h.engine();
    let now_ms = engine.now_ms().unwrap();
    h.controls.freeze_clock(now_ms);
    let clock = LeaseClock::manual();
    // The store first, so whatever a step releases is committed at the new
    // store time.
    let step = |ms: u64| {
        h.controls.advance(ms as i64);
        clock.advance(Duration::from_millis(ms));
    };
    let mut slow = task("slow");
    slow.attempt_timeout_ms = Some(150);
    slow.retry = Some(RetryPolicy::fixed(1, 10));
    let mut late = task("late");
    late.deadline_at_ms = Some(now_ms + 900);
    // Retries cannot outlive the deadline either.
    late.retry = Some(RetryPolicy::fixed(100, 10));
    let run = submit(
        &mut engine,
        &plan(vec![slow, late, task("quick")]),
        "bounds",
    );
    let ledger = Ledger::default();
    let seen = ledger.clone();
    let reasons: Arc<Mutex<Vec<(String, StopReason)>>> = Arc::default();
    let stopped = reasons.clone();
    let programs = program(move |attempt, stop| {
        seen.note(attempt);
        if attempt.task() == "quick" {
            return Outcome::value(b"1".to_vec());
        }
        let outcome = until_stopped(stop);
        if let Outcome::Stopped(reason) = &outcome {
            stopped
                .lock()
                .unwrap()
                .push((attempt.task().to_owned(), *reason));
        }
        outcome
    });
    let started = Instant::now();
    let report = thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let options = ExecOptions {
                lease_clock: clock.clone(),
                ..options(3)
            };
            execute(&mut h.engine(), &programs, &run.run, &options).unwrap()
        });
        // Every body starts before time moves: `late` is bounded by its
        // deadline less the stop margin, `slow` by its timeout.
        ledger.wait_for("bounds/slow", 1);
        ledger.wait_for("bounds/late", 1);
        // The first timeout; its failure waits out the retry backoff.
        step(150);
        settles(&mut engine, &run, "slow", |slow| slow.retries_used == 1);
        step(10);
        ledger.wait_for("bounds/slow", 2);
        // The retry's timeout.
        step(150);
        settles(&mut engine, &run, "slow", |slow| {
            slow.state == InvocationState::Failed
        });
        // The stop before the deadline, at 700 ms with the 200 ms margin;
        // the store has not passed the cutoff.
        step(390);
        worker.join().unwrap()
    });
    assert!(started.elapsed() < Duration::from_secs(10));
    assert_eq!(report.status.state, RunState::Failed);
    assert_eq!(report.status.counts.failed, 2);
    assert_eq!(report.status.counts.succeeded, 1);
    assert_eq!(ledger.count("bounds/slow"), 2);
    let mut reasons = reasons.lock().unwrap().clone();
    reasons.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        reasons,
        [
            ("late".to_owned(), StopReason::Deadline),
            ("slow".to_owned(), StopReason::Timeout),
            ("slow".to_owned(), StopReason::Timeout),
        ]
    );
    // Both were recorded by a live fence, not left to expire.
    assert_eq!(report.worker.lost, 0);
    assert_eq!(
        report.worker.recovered_held + report.worker.recovered_ready,
        0
    );
    let slow = row(&mut engine, &run, "slow");
    assert_eq!(
        (slow.state, slow.retries_used),
        (InvocationState::Failed, 1)
    );
    assert!(
        slow.failure
            .as_deref()
            .is_some_and(|why| why.contains(class::TIMEOUT)),
        "{slow:?}"
    );
    let late = row(&mut engine, &run, "late");
    assert_eq!(late.state, InvocationState::Failed);
    assert_eq!(ledger.count("bounds/late"), 1);
    assert!(
        late.failure
            .as_deref()
            .is_some_and(|why| why.contains(class::DEADLINE)),
        "{late:?}"
    );
}

/// The losing interleaving of a deadline stop under load. The lease is
/// capped at the deadline, the body is stopped there, and the store clock
/// passes the cutoff before the worker's report arrives; a whole recovery
/// step of the worker runs in between. The outcome is still the `deadline`
/// failure of that attempt, never a hold for a lost lease. The clock moves
/// only once `quick` has settled: an unsettled `quick` would lose its own
/// lease to the jump, which is not the interleaving under test.
fn late_deadline_report<D: Deployment>(h: &Harness<D>) {
    let mut engine = h.engine();
    let mut late = task("late");
    // The store clock stands still until the body moves it, so the deadline
    // cannot pass before a loaded worker claims `late`.
    let now_ms = engine.now_ms().unwrap();
    h.controls.freeze_clock(now_ms);
    late.deadline_at_ms = Some(now_ms + 600);
    let run = submit(&mut engine, &plan(vec![late, task("quick")]), "late-report");
    let controls = h.controls.clone();
    let quick_settled = Arc::new(AtomicBool::new(false));
    let settled = quick_settled.clone();
    let programs = program(move |attempt, stop| {
        if attempt.task() == "quick" {
            return Outcome::value(b"1".to_vec());
        }
        let outcome = until_stopped(stop);
        assert_eq!(outcome, Outcome::Stopped(StopReason::Deadline));
        while !settled.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(1));
        }
        // The store clock passes the cutoff, which also ended the lease...
        controls.advance(60_000);
        // ...and the worker's own recovery step looks at the expired lease
        // before this report: two scans begun means one whole step ran.
        let scans = controls.expiry_scans();
        while controls.expiry_scans() < scans + 2 {
            thread::sleep(Duration::from_millis(1));
        }
        outcome
    });
    let report = thread::scope(|scope| {
        let worker = scope.spawn(|| execute(&mut h.engine(), &programs, &run.run, &options(2)));
        // Ordering hook: release the clock jump once `quick` is accepted.
        while !worker.is_finished() {
            if row(&mut engine, &run, "quick").state == InvocationState::Succeeded {
                quick_settled.store(true, Ordering::SeqCst);
                break;
            }
            thread::sleep(Duration::from_millis(1));
        }
        worker.join().unwrap().unwrap()
    });
    assert_eq!(report.status.state, RunState::Failed);
    assert_eq!(
        (report.status.counts.failed, report.status.counts.succeeded),
        (1, 1)
    );
    assert_eq!((report.worker.lost, report.worker.rejected), (0, 0));
    assert_eq!(
        report.worker.recovered_held + report.worker.recovered_ready,
        0
    );
    let late = row(&mut engine, &run, "late");
    assert_eq!(
        (late.state, late.epoch, late.failure.as_deref()),
        (InvocationState::Failed, 1, Some(class::DEADLINE))
    );
}

fn cancellation<D: Deployment>(h: &Harness<D>) {
    const LEASE_MS: u32 = 600;
    let mut engine = h.engine();
    let run = submit(
        &mut engine,
        &plan(vec![task("first"), after("second", &["first"])]),
        "cancelled",
    );
    // Time stands still: a loaded host can delay the worker's renewals past
    // the end of its lease, and the attempt would then be lost (and held)
    // before the cancellation is requested. Neither the store lease nor the
    // local one ends by itself; the one renewal the case makes due below,
    // after the cancellation, is how the body learns of it.
    h.controls.freeze_clock(engine.now_ms().unwrap());
    let lease_clock = LeaseClock::manual();
    let ledger = Ledger::default();
    let seen = ledger.clone();
    let reasons: Arc<Mutex<Vec<StopReason>>> = Arc::default();
    let stopped = reasons.clone();
    let programs = program(move |attempt, stop| {
        seen.note(attempt);
        let outcome = until_stopped(stop);
        if let Outcome::Stopped(reason) = &outcome {
            stopped.lock().unwrap().push(*reason);
        }
        outcome
    });
    let report = thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let options = ExecOptions {
                lease_ms: LEASE_MS,
                lease_clock: lease_clock.clone(),
                ..options(1)
            };
            execute(&mut h.engine(), &programs, &run.run, &options).unwrap()
        });
        ledger.wait_for("cancelled/first", 1);
        engine.cancel_run(&run.run).unwrap();
        // One renewal is due, and only after the cancellation.
        lease_clock.advance(Duration::from_millis(u64::from(LEASE_MS) / 3));
        worker.join().unwrap()
    });
    // The body learned of it at its next renewal and nothing else started.
    assert_eq!(*reasons.lock().unwrap(), [StopReason::LeaseLost]);
    assert_eq!(ledger.total(), 1);
    assert_eq!(report.exit, Exit::Settled);
    assert_eq!(report.status.state, RunState::Cancelled, "{report:?}");
    assert!(report.status.cancel_requested);
    assert_eq!(report.status.counts.succeeded, 0);
    assert_eq!(report.worker.lost, 1);
    assert_eq!(report.worker.succeeded + report.worker.failed, 0);
}

/// `rflow restore deactivate` while a body runs: the worker's next write is
/// answered `Inactive`. A renewal stops the body as a lost lease; a control
/// step that comes first ends the loop, which interrupts it. Either way the
/// body stops, nothing is completed and the call is `ExecError::Inactive`.
fn deactivation<D: Deployment>(h: &Harness<D>) {
    const LEASE_MS: u32 = 600;
    let mut engine = h.engine();
    let run = submit(
        &mut engine,
        &plan(vec![task("first"), after("second", &["first"])]),
        "deactivated",
    );
    // As in `cancellation`, the lease cannot end by itself; the renewal is
    // made due after the deactivation.
    h.controls.freeze_clock(engine.now_ms().unwrap());
    let lease_clock = LeaseClock::manual();
    let ledger = Ledger::default();
    let seen = ledger.clone();
    let reasons: Arc<Mutex<Vec<StopReason>>> = Arc::default();
    let stopped = reasons.clone();
    let programs = program(move |attempt, stop| {
        seen.note(attempt);
        let outcome = until_stopped(stop);
        if let Outcome::Stopped(reason) = &outcome {
            stopped.lock().unwrap().push(*reason);
        }
        outcome
    });
    let result = thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let options = ExecOptions {
                lease_ms: LEASE_MS,
                lease_clock: lease_clock.clone(),
                ..options(1)
            };
            execute(&mut h.engine(), &programs, &run.run, &options)
        });
        ledger.wait_for("deactivated/first", 1);
        engine.deactivate().unwrap();
        lease_clock.advance(Duration::from_millis(u64::from(LEASE_MS) / 3));
        worker.join().unwrap()
    });
    assert!(matches!(result, Err(ExecError::Inactive)), "{result:?}");
    let reasons = reasons.lock().unwrap().clone();
    assert!(
        matches!(
            reasons[..],
            [StopReason::LeaseLost] | [StopReason::Interrupted]
        ),
        "{reasons:?}"
    );
    assert_eq!(ledger.total(), 1);
    // Nothing was completed: the attempt is still the one dispatch.
    assert_eq!(
        row(&mut engine, &run, "first").state,
        InvocationState::Running
    );
}

fn several_runs<D: Deployment>(h: &Harness<D>) {
    let mut engine = h.engine();
    let with_code = |tasks: Vec<TaskSpec>, code: &str| PlanSpec {
        code: Some(code.to_owned()),
        ..plan(tasks)
    };
    let one = with_code(vec![task("a"), after("b", &["a"])], "one");
    let two = with_code(vec![task("c")], "two");
    let unknown = with_code(vec![task("d"), after("e", &["d"])], "unknown");
    let first = submit(&mut engine, &one, "first");
    let second = submit(&mut engine, &one, "second");
    let third = submit(&mut engine, &two, "third");
    let fourth = submit(&mut engine, &unknown, "fourth");
    assert_eq!(first.revision, second.revision);
    assert_ne!(first.revision, third.revision);

    let ran: Arc<Mutex<Vec<String>>> = Arc::default();
    let loads: Arc<Mutex<Vec<String>>> = Arc::default();
    let (seen, loaded) = (ran.clone(), loads.clone());
    let programs = move |plan: &PlanSpec| -> Result<Arc<dyn Program>, String> {
        let code = plan.code.clone().unwrap_or_default();
        loaded.lock().unwrap().push(code.clone());
        if code == "unknown" {
            return Err("this worker has no such program".into());
        }
        let seen = seen.clone();
        Ok(Arc::new(move |attempt: &Attempt, _: &Stop| {
            // Ordering hook: the followed run settles only after the worker
            // also ran both runs of `one`, whatever order it claims them in.
            while code == "two"
                && ["one:first/b", "one:second/b"]
                    .iter()
                    .any(|done| !seen.lock().unwrap().iter().any(|ran| ran == done))
            {
                thread::sleep(Duration::from_millis(1));
            }
            seen.lock()
                .unwrap()
                .push(format!("{code}:{}/{}", attempt.run(), attempt.task()));
            Outcome::value(b"1".to_vec())
        }))
    };
    // Following one run does not confine the worker to it: its second slot
    // serves the other runs while the followed run's task waits for them.
    let report = execute(&mut engine, &programs, &third.run, &options(2)).unwrap();
    assert_eq!(report.status.state, RunState::Succeeded);
    assert_eq!(report.status.run, "third");
    let rest = ExecOptions {
        idle_exit: Some(Duration::from_millis(200)),
        ..options(2)
    };
    let served = serve(&mut engine, &programs, &rest).unwrap();
    assert_eq!(report.worker.claimed + served.claimed, 6);
    let mut ran = ran.lock().unwrap().clone();
    ran.sort();
    assert_eq!(
        ran,
        [
            "one:first/a",
            "one:first/b",
            "one:second/a",
            "one:second/b",
            "two:third/c"
        ]
    );
    for run in ["first", "second", "third"] {
        let status = run_status(&mut engine, run).unwrap().unwrap();
        assert_eq!(status.state, RunState::Succeeded, "{status:?}");
    }
    // A plan this worker cannot load fails before any body, and is loaded once.
    let status = run_status(&mut engine, "fourth").unwrap().unwrap();
    assert_eq!(status.state, RunState::Failed);
    assert_eq!(
        (status.counts.failed, status.counts.upstream_failed),
        (1, 1)
    );
    let failed = row(&mut engine, &fourth, "d");
    assert!(
        failed
            .failure
            .as_deref()
            .is_some_and(|why| why.contains(class::PROGRAM_UNAVAILABLE)),
        "{failed:?}"
    );
    let mut loads = loads.lock().unwrap().clone();
    loads.sort();
    assert_eq!(loads, ["one", "two", "unknown"]);
    assert!(run_status(&mut engine, "absent").unwrap().is_none());
}

/// A body runs five leases and keeps its one attempt. Time is not real
/// here: the store clock and the worker's lease clock stand still and move
/// together, one renewal interval per step, each step only once the renewal
/// the previous one made due has landed. A loaded host that schedules the
/// worker late slows the case down instead of ending the lease.
fn renewal<D: Deployment>(h: &Harness<D>) {
    const LEASE_MS: u32 = 300;
    const STEP_MS: u64 = LEASE_MS as u64 / 3;
    let mut engine = h.engine();
    let run = submit(&mut engine, &plan(vec![task("long")]), "renewed");
    h.controls.freeze_clock(engine.now_ms().unwrap());
    let lease_clock = LeaseClock::manual();
    let ledger = Ledger::default();
    let (seen, clock, controls) = (ledger.clone(), lease_clock.clone(), h.controls.clone());
    let programs = program(move |attempt, stop| {
        seen.note(attempt);
        for _ in 0..5 * LEASE_MS as u64 / STEP_MS {
            let end = stop.lease_end();
            clock.advance(Duration::from_millis(STEP_MS));
            controls.advance(STEP_MS as i64);
            // The step made one renewal due: wait until it lands.
            while stop.lease_end() == end {
                if let Some(reason) = stop.reason() {
                    return Outcome::Stopped(reason);
                }
                thread::sleep(Duration::from_millis(5));
            }
        }
        Outcome::value(b"1".to_vec())
    });
    let (report, bystander) = thread::scope(|scope| {
        // A second worker on another queue does nothing but control work:
        // it would settle the attempt the moment its lease ran out.
        let bystander = scope.spawn(|| {
            let options = ExecOptions {
                queues: vec!["elsewhere".into()],
                idle_exit: Some(Duration::from_millis(2500)),
                ..options(1)
            };
            serve(
                &mut h.engine(),
                &program(|_, _| Outcome::failed(class::TASK)),
                &options,
            )
            .unwrap()
        });
        let options = ExecOptions {
            lease_ms: LEASE_MS,
            lease_clock,
            ..options(1)
        };
        let report = execute(&mut h.engine(), &programs, &run.run, &options).unwrap();
        (report, bystander.join().unwrap())
    });
    assert_eq!(report.status.state, RunState::Succeeded);
    assert!(report.worker.renewals >= 5, "{report:?}");
    assert_eq!(ledger.total(), 1);
    assert_eq!(report.worker.lost, 0);
    assert_eq!(bystander.claimed, 0);
    assert_eq!(bystander.recovered_held + bystander.recovered_ready, 0);
}

/// A task with many data inputs from as many commits: the worker reads
/// their values one commit at a time before the body starts, and the reads
/// together take longer than a lease. The attempt is held, and renewed
/// between the reads, from its claim: it is neither lost nor held.
fn wide_preparation<D: Deployment>(h: &Harness<D>) {
    const LEASE_MS: u32 = 600;
    const INPUTS: usize = 12;
    // Each read takes a sixth of a lease: two leases in all.
    const READ_MS: u64 = LEASE_MS as u64 / 6;
    let mut tasks: Vec<TaskSpec> = (0..INPUTS).map(|n| task(&format!("p{n:02}"))).collect();
    let mut join = task("join");
    join.after = (0..INPUTS)
        .map(|n| data(&format!("p{n:02}"), &format!("x{n:02}"), false))
        .collect();
    tasks.push(join);
    let mut engine = h.engine();
    let run = submit(&mut engine, &plan(tasks), "wide");
    // Time passes only while values are read, on the store and on the
    // worker's lease clock alike.
    h.controls.freeze_clock(engine.now_ms().unwrap());
    let lease_clock = LeaseClock::manual();
    let (clock, controls) = (lease_clock.clone(), h.controls.clone());
    h.controls.on_output_read(move || {
        clock.advance(Duration::from_millis(READ_MS));
        controls.advance(READ_MS as i64);
    });
    let programs = program(|attempt, _| {
        if attempt.task() == "join" {
            assert_eq!(attempt.inputs.len(), INPUTS);
            assert!(attempt.inputs.iter().all(|input| input.value.is_some()));
        }
        Outcome::value(b"1".to_vec())
    });
    let options = ExecOptions {
        lease_ms: LEASE_MS,
        lease_clock,
        ..options(1)
    };
    let report = execute(&mut h.engine(), &programs, &run.run, &options).unwrap();
    assert_eq!(report.status.state, RunState::Succeeded, "{report:?}");
    assert_eq!(report.worker.lost, 0, "{report:?}");
    assert!(report.worker.renewals >= 5, "{report:?}");
    let join = row(&mut engine, &run, "join");
    assert_eq!((join.state, join.epoch), (InvocationState::Succeeded, 1));
}

/// The worker prepares an attempt for longer than its lease (one read of
/// its input takes a lease and a half, with nothing renewed meanwhile), so
/// the lease has ended before the body could start. The body is not
/// started; the store accepts the release because nothing settled the
/// attempt, and the task runs once at the next epoch, with no hold though
/// its loss policy holds and no retry spent.
fn late_start<D: Deployment>(h: &Harness<D>) {
    const LEASE_MS: u32 = 600;
    let mut consumer = task("consumer");
    consumer.after = vec![data("producer", "x", false)];
    let mut engine = h.engine();
    let run = submit(&mut engine, &plan(vec![consumer, task("producer")]), "late");
    h.controls.freeze_clock(engine.now_ms().unwrap());
    let lease_clock = LeaseClock::manual();
    let (clock, controls) = (lease_clock.clone(), h.controls.clone());
    let once = AtomicBool::new(false);
    h.controls.on_output_read(move || {
        if !once.swap(true, Ordering::SeqCst) {
            let late = u64::from(LEASE_MS) * 3 / 2;
            clock.advance(Duration::from_millis(late));
            controls.advance(late as i64);
        }
    });
    let ledger = Ledger::default();
    let seen = ledger.clone();
    let programs = program(move |attempt, _| {
        seen.note(attempt);
        Outcome::value(b"1".to_vec())
    });
    let options = ExecOptions {
        lease_ms: LEASE_MS,
        lease_clock,
        ..options(1)
    };
    let report = execute(&mut h.engine(), &programs, &run.run, &options).unwrap();
    assert_eq!(report.status.state, RunState::Succeeded, "{report:?}");
    assert_eq!(
        (report.worker.released, report.worker.lost),
        (1, 0),
        "{report:?}"
    );
    assert_eq!(ledger.count(&format!("{}/consumer", run.run)), 1);
    let consumer = row(&mut engine, &run, "consumer");
    assert_eq!(
        (consumer.state, consumer.epoch, consumer.retries_used),
        (InvocationState::Succeeded, 2, 0)
    );
    assert!(engine.holds(None, 10).unwrap().is_empty());
}

fn unknown_commit<D: Deployment>(h: &Harness<D>) {
    let run = submit(
        &mut h.engine(),
        &plan(vec![
            task("acked"),
            after("dropped", &["acked"]),
            after("end", &["dropped"]),
        ]),
        "unknown",
    );
    let ledger = Ledger::default();
    let (seen, controls) = (ledger.clone(), h.controls.clone());
    // With one slot and a long lease the worker's next write after a body
    // returns is that body's completion.
    let programs = program(move |attempt, _| {
        seen.note(attempt);
        match attempt.task() {
            // Committed, but the worker never hears so.
            "acked" => controls.fail_next_commit(CommitFault::AcknowledgementLost),
            // Never committed, and the worker cannot tell the difference.
            "dropped" => controls.fail_next_commit(CommitFault::CommitLost),
            _ => {}
        }
        Outcome::value(attempt.task().as_bytes().to_vec())
    });
    let mut engine = h.engine();
    let report = execute(&mut engine, &programs, &run.run, &options(1)).unwrap();
    assert_eq!(report.status.state, RunState::Succeeded, "{report:?}");
    assert_eq!(report.worker.unknown_commits, 2);
    assert_eq!(report.worker.succeeded, 3);
    assert_eq!(report.worker.lost, 0);
    // On a store that groups commits, each fault met a completion's group
    // with the claim of its dependant: `dropped`'s claim, acknowledged
    // late, is confirmed by its fence and started; `end`'s first claim was
    // lost with its group and `end` is claimed again at the same epoch.
    let grouped = h
        .controls
        .durable_commits()
        .iter()
        .any(|commit| commit.transactions > 1);
    assert_eq!(report.worker.unknown_claims, if grouped { 2 } else { 0 });
    assert_eq!(report.worker.claimed, 3);
    // Neither body ran again and each has exactly one attempt.
    assert_eq!(ledger.total(), 3);
    for name in ["acked", "dropped", "end"] {
        assert_eq!(row(&mut engine, &run, name).epoch, 1);
    }
}

fn stopped_worker<D: Deployment>(h: &Harness<D>) {
    let mut safe = after("safe", &["s1"]);
    safe.loss_policy = LossPolicy::RetrySafe;
    let kept = after("kept", &["s2"]);
    let mut tasks = vec![task("s1"), task("s2"), safe, kept, after("tail", &["safe"])];
    // More waiting work behind the held task than one reconcile page.
    tasks.extend((0..600).map(|n| after(&format!("w{n:03}"), &["kept"])));
    let mut engine = h.engine();
    let run = submit(&mut engine, &plan(tasks), "resumed");
    // Time is not real here: the store clock and the lease clocks stand
    // still, and the store clock moves once, past the stopped worker's
    // leases. No lease of the resuming worker can end, however late a
    // loaded host schedules it or commits for it.
    h.controls.freeze_clock(engine.now_ms().unwrap());
    let ledger = Ledger::default();
    let seen = ledger.clone();
    let programs = program(move |attempt, stop| {
        seen.note(attempt);
        let first = seen.count(&format!("{}/{}", attempt.run(), attempt.task())) == 1;
        if first && matches!(attempt.task(), "safe" | "kept") {
            return until_stopped(stop);
        }
        Outcome::value(b"1".to_vec())
    });
    let stop = Arc::new(AtomicBool::new(false));
    let lease = ExecOptions {
        lease_ms: 500,
        lease_clock: LeaseClock::manual(),
        ..options(2)
    };
    let interrupted = thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let options = ExecOptions {
                stop: Some(stop.clone()),
                ..lease.clone()
            };
            execute(&mut h.engine(), &programs, &run.run, &options).unwrap()
        });
        ledger.wait_for("resumed/safe", 1);
        ledger.wait_for("resumed/kept", 1);
        stop.store(true, Ordering::SeqCst);
        worker.join().unwrap()
    });
    assert_eq!(interrupted.exit, Exit::Interrupted);
    // Interrupted, it is recorded as exited; its abandoned attempts keep
    // their fences and expire.
    assert!(
        h.engine()
            .worker(&interrupted.worker.incarnation)
            .unwrap()
            .unwrap()
            .exited_at_ms
            .is_some()
    );
    assert_eq!(interrupted.status.state, RunState::Active);
    assert_eq!(interrupted.worker.abandoned, 2);
    assert_eq!(interrupted.status.counts.succeeded, 2);

    // Another worker continues the same run: nothing is submitted or reset.
    // Once the leases end, the loss policy decides each abandoned attempt.
    h.controls.advance(i64::from(lease.lease_ms));
    let resumed = resume(&mut h.engine(), &programs, &run.run, &lease).unwrap();
    assert_eq!(resumed.exit, Exit::Settled);
    assert_eq!(
        (
            resumed.worker.recovered_ready,
            resumed.worker.recovered_held
        ),
        (1, 1)
    );
    assert_eq!(resumed.worker.claimed, 2);
    for (name, starts) in [("s1", 1), ("s2", 1), ("safe", 2), ("kept", 1), ("tail", 1)] {
        assert_eq!(ledger.count(&format!("resumed/{name}")), starts, "{name}");
    }
    // The held task needs an operator; everything else is done.
    assert_eq!(resumed.status.state, RunState::Blocked);
    assert_eq!(
        (resumed.status.counts.succeeded, resumed.status.counts.held),
        (4, 1)
    );
    assert_eq!(resumed.status.counts.waiting, 600);
    // Resuming a settled run changes nothing.
    let again = resume(&mut h.engine(), &programs, &run.run, &lease).unwrap();
    assert_eq!(again.worker.claimed, 0);
    assert_eq!(again.status, resumed.status);
}

fn drained<D: Deployment>(h: &Harness<D>) {
    let run = submit(
        &mut h.engine(),
        &plan(vec![
            task("first"),
            task("second"),
            after("third", &["first"]),
        ]),
        "drained",
    );
    let ledger = Ledger::default();
    let seen = ledger.clone();
    let release = Arc::new(AtomicBool::new(false));
    let released = release.clone();
    let programs = program(move |attempt, stop| {
        seen.note(attempt);
        if attempt.task() == "first" && !released.load(Ordering::SeqCst) {
            while !released.load(Ordering::SeqCst) {
                if let Some(reason) = stop.reason() {
                    return Outcome::Stopped(reason);
                }
                thread::sleep(Duration::from_millis(5));
            }
        }
        Outcome::value(b"1".to_vec())
    });
    let capability = r#"{"cpus":1}"#.to_owned();
    let only_first = ExecOptions {
        // One slot: `second` stays ready while `first` runs.
        capability: Some(capability.clone()),
        ..options(1)
    };
    let drained = thread::scope(|scope| {
        let worker =
            scope.spawn(|| serve_with_exit(&mut h.engine(), &programs, &only_first).unwrap());
        ledger.wait_for("drained/first", 1);
        let mut operator = h.engine();
        let workers = operator.workers(None, 10).unwrap();
        assert_eq!(workers.len(), 1);
        assert_eq!(
            operator
                .capability(&workers[0].capability_revision)
                .unwrap()
                .as_deref(),
            Some(capability.as_str())
        );
        let at = operator
            .drain_worker(&workers[0].incarnation)
            .unwrap()
            .expect("registered");
        assert_eq!(
            operator
                .worker(&workers[0].incarnation)
                .unwrap()
                .unwrap()
                .drain_requested_at_ms,
            Some(at)
        );
        // The drain reaches the loop before the body is let go.
        thread::sleep(Duration::from_millis(1_500));
        release.store(true, Ordering::SeqCst);
        worker.join().unwrap()
    });
    let (exit, drained) = drained;
    assert_eq!(exit, Exit::Drained);
    assert_eq!(
        (drained.claimed, drained.succeeded, drained.lost),
        (1, 1, 0)
    );
    assert_eq!(ledger.count("drained/second"), 0);

    // A local drain signal has the same effect without the deployment.
    let drain = Arc::new(AtomicBool::new(true));
    let (exit, idle) = serve_with_exit(
        &mut h.engine(),
        &programs,
        &ExecOptions {
            drain: Some(drain),
            ..options(1)
        },
    )
    .unwrap();
    assert_eq!(exit, Exit::Drained);
    assert_eq!((idle.claimed, idle.succeeded), (0, 0));

    // A replacement registered first serves under the incarnation given.
    let mut engine = h.engine();
    let replacement = engine
        .register_worker_with("local", "localhost", &capability)
        .unwrap();
    let report = execute(
        &mut engine,
        &programs,
        &run.run,
        &ExecOptions {
            incarnation: Some(replacement.clone()),
            ..options(2)
        },
    )
    .unwrap();
    assert_eq!(report.worker.incarnation, replacement);
    assert_eq!(report.status.state, RunState::Succeeded);
    assert_eq!(report.worker.claimed, 2);
    for name in ["first", "second", "third"] {
        assert_eq!(ledger.count(&format!("drained/{name}")), 1, "{name}");
    }
}

fn refusals<D: Deployment>(h: &Harness<D>) {
    let mut engine = h.engine();
    let programs = program(|_, _| Outcome::value(b"1".to_vec()));
    assert!(matches!(
        execute(&mut engine, &programs, "nowhere", &options(1)),
        Err(ExecError::RunNotFound(run)) if run == "nowhere"
    ));
    // A body that returns the wrong shape fails; it is not left to expire.
    let run = submit(
        &mut engine,
        &plan(vec![task("a"), task("b"), task("c")]),
        "shapes",
    );
    for bad in [
        ExecOptions {
            slots: 0,
            ..options(1)
        },
        ExecOptions {
            lease_ms: 10,
            ..options(1)
        },
        ExecOptions {
            worker: "not a key".into(),
            ..options(1)
        },
        ExecOptions {
            queues: vec!["".into()],
            ..options(1)
        },
    ] {
        assert!(matches!(
            execute(&mut engine, &programs, &run.run, &bad),
            Err(ExecError::Options(_))
        ));
    }
    let shapes = program(|attempt, _| match attempt.task() {
        "a" => Outcome::Succeeded {
            outputs: Vec::new(),
            report: Default::default(),
            checks: Vec::new(),
            empty: Vec::new(),
            capture: None,
            expanded: None,
        },
        "b" => Outcome::Succeeded {
            outputs: vec![("undeclared".into(), b"1".to_vec())],
            report: Default::default(),
            checks: Vec::new(),
            empty: Vec::new(),
            capture: None,
            expanded: None,
        },
        _ => Outcome::value(vec![b'x'; 64 * 1024]),
    });
    let report = execute(&mut engine, &shapes, &run.run, &options(1)).unwrap();
    assert_eq!(report.status.state, RunState::Failed);
    assert_eq!(report.worker.failed, 3);
    assert_eq!(report.worker.lost, 0);
    // An attempt limit stops the worker after that many claims; the run
    // stays resumable and nothing ran twice.
    let run = submit(
        &mut engine,
        &plan(vec![task("l1"), task("l2"), task("l3")]),
        "limited",
    );
    let limited = ExecOptions {
        max_attempts: Some(2),
        ..options(3)
    };
    let report = execute(&mut engine, &programs, &run.run, &limited).unwrap();
    assert_eq!(report.exit, Exit::AttemptLimit);
    assert_eq!(
        (report.worker.claimed, report.status.counts.succeeded),
        (2, 2)
    );
    assert_eq!(report.status.state, RunState::Active);
    let report = resume(&mut engine, &programs, &run.run, &options(1)).unwrap();
    assert_eq!(
        (report.worker.claimed, report.status.state),
        (1, RunState::Succeeded)
    );
    // After deactivation the worker stops instead of spinning.
    let run = submit(&mut engine, &plan(vec![task("only")]), "inactive");
    engine.deactivate().unwrap();
    assert!(matches!(
        execute(&mut engine, &programs, &run.run, &options(1)),
        Err(ExecError::Inactive)
    ));
}

/// A task whose one write scope is the once-only target `wh:orders/day`.
fn once(name: &str, day: &str) -> TaskSpec {
    let mut spec = task(name);
    spec.writes = vec![WriteScope::asset("wh:orders", Some(day))];
    spec.once = true;
    spec
}

fn once_blocked<D: Deployment>(h: &Harness<D>) {
    let mut engine = h.engine();
    let ledger = Ledger::default();
    let seen = ledger.clone();
    let programs = program(move |attempt, _| {
        seen.note(attempt);
        match attempt.task() {
            "broken" => Outcome::failed(class::TASK),
            _ => Outcome::value(b"1".to_vec()),
        }
    });
    // A completed admission of d1; a started-and-failed body holds d2.
    let first = submit(
        &mut engine,
        &plan(vec![once("export", "d1"), once("broken", "d2")]),
        "first",
    );
    let done = execute(&mut engine, &programs, &first.run, &options(2)).unwrap();
    assert_eq!(
        (done.exit, done.status.state),
        (Exit::Settled, RunState::Blocked)
    );
    assert_eq!(
        row(&mut engine, &first, "broken").state,
        InvocationState::Held
    );
    // A new run of either scope waits for an operator: it settles as
    // blocked, dispatching nothing, instead of being followed forever.
    for (run, task) in [("again", "export"), ("behind", "broken")] {
        let later = submit(
            &mut engine,
            &plan(vec![once(task, if task == "export" { "d1" } else { "d2" })]),
            run,
        );
        let report = execute(&mut engine, &programs, &later.run, &options(2)).unwrap();
        assert_eq!(
            (report.exit, report.status.state, report.worker.claimed),
            (Exit::Settled, RunState::Blocked, 0),
            "{run}"
        );
        assert_eq!(row(&mut engine, &later, task).state, InvocationState::Ready);
        assert_eq!(ledger.count(&format!("{run}/{task}")), 0);
    }
    // An unrelated scope runs.
    let other = submit(&mut engine, &plan(vec![once("export", "d3")]), "other");
    let ran = execute(&mut engine, &programs, &other.run, &options(2)).unwrap();
    assert_eq!(ran.status.state, RunState::Succeeded);
    assert_eq!(
        (
            ledger.count("first/export"),
            ledger.count("first/broken"),
            ledger.count("other/export")
        ),
        (1, 1, 1)
    );
}

fn artifacts<D: Deployment>(h: &Harness<D>) {
    use flow_artifacts::{ArtifactStore, MemoryArtifacts, Stores};
    let mut engine = h.engine();
    let mut reader = task("reader");
    reader.after = vec![data("big", "x", false)];
    let mut tail = task("tail");
    tail.after = vec![data("reader", "n", false)];
    let run = submit(
        &mut engine,
        &plan(vec![task("big"), reader, tail]),
        "artifacts",
    );
    let big: Vec<u8> = (0..200_000u32).map(|i| b'a' + (i % 23) as u8).collect();
    let store = MemoryArtifacts::new("store-a");
    let ledger = Ledger::default();
    let (value, starts) = (big.clone(), ledger.clone());
    let programs = program(move |attempt, _| {
        starts.note(attempt);
        match attempt.task() {
            "big" => Outcome::value(value.clone()),
            _ => {
                let read = attempt.inputs[0].value.as_deref().unwrap();
                Outcome::value(read.len().to_string())
            }
        }
    });
    let with_store = |extra: ExecOptions| ExecOptions {
        artifacts: Stores::one(Arc::new(store.clone())),
        ..extra
    };
    // The producer alone: its value is above the inline limit, so it is
    // written once to the store and the row carries only the reference.
    let first = execute(
        &mut engine,
        &programs,
        &run.run,
        &with_store(ExecOptions {
            max_attempts: Some(1),
            ..options(1)
        }),
    )
    .unwrap();
    assert_eq!(
        (first.exit, first.worker.succeeded),
        (Exit::AttemptLimit, 1)
    );
    assert_eq!(store.digests(), [blob_digest(&big)]);
    assert_eq!(store.puts(), 1);

    // The bytes vanish after the commit. A worker without the store is
    // dispatched nothing; one with it returns the attempt before any task
    // code runs, and then nobody is dispatched the consumer: with nothing
    // else to run, the run settles as blocked instead of being followed.
    assert!(store.remove(&blob_digest(&big)));
    let brief = || ExecOptions {
        deadline: Some(Duration::from_millis(700)),
        ..options(2)
    };
    let blind = execute(&mut engine, &programs, &run.run, &brief()).unwrap();
    assert_eq!((blind.exit, blind.worker.claimed), (Exit::Deadline, 0));
    // Its oracle is the settled exit, not elapsed time: like the resumed
    // worker below it has no deadline, so a loaded host cannot end it first.
    let returned = execute(&mut engine, &programs, &run.run, &with_store(options(2))).unwrap();
    assert_eq!(returned.exit, Exit::Settled);
    assert_eq!(
        (
            returned.worker.claimed,
            returned.worker.inputs_unavailable,
            returned.worker.failed
        ),
        (1, 1, 0)
    );
    assert_eq!(returned.status.state, RunState::Blocked);
    assert_eq!(
        ledger.count("artifacts/reader"),
        0,
        "the body never started"
    );
    let records = engine.unavailable_inputs(None, 10).unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(
        (
            records[0].task.as_str(),
            records[0].fault,
            records[0].reports
        ),
        ("reader", flow_store_api::InputFault::Missing, 1)
    );
    let waiting = row(&mut engine, &run, "reader");
    assert_eq!(
        (waiting.state, waiting.retries_used),
        (InvocationState::Ready, 0)
    );

    // Resumed while the bytes are still missing: the record stays open, the
    // consumer is not dispatched again and the run is blocked again.
    let again = execute(&mut engine, &programs, &run.run, &with_store(options(2))).unwrap();
    assert_eq!(
        (again.exit, again.status.state, again.worker.claimed),
        (Exit::Settled, RunState::Blocked, 0)
    );
    assert_eq!(engine.unavailable_inputs(None, 10).unwrap(), records);

    // Put back, the bytes are verified again when the run is resumed: the
    // record closes and the run finishes; small values stay inline.
    let artifact = store.put_bytes(&big).unwrap();
    store.verify(&artifact).unwrap();
    let done = execute(&mut engine, &programs, &run.run, &with_store(options(2))).unwrap();
    assert!(engine.unavailable_inputs(None, 10).unwrap().is_empty());
    assert_eq!(done.status.state, RunState::Succeeded);
    assert_eq!(done.worker.succeeded, 2);
    assert_eq!(
        (
            ledger.count("artifacts/reader"),
            ledger.count("artifacts/big")
        ),
        (1, 1)
    );
    assert_eq!(store.digests().len(), 1, "inline values are never written");
    let tail = row(&mut engine, &run, "tail");
    assert_eq!(tail.state, InvocationState::Succeeded);

    // A store that fails the write fails the attempt and commits nothing.
    let run = submit(&mut engine, &plan(vec![task("big")]), "write-fails");
    store.set_unreachable(true);
    let failed = execute(&mut engine, &programs, &run.run, &with_store(options(1))).unwrap();
    store.set_unreachable(false);
    assert_eq!(failed.status.state, RunState::Failed);
    assert_eq!(
        row(&mut engine, &run, "big").failure.as_deref(),
        Some(class::ARTIFACT_STORE)
    );
}

fn resumable(name: &str) -> TaskSpec {
    TaskSpec {
        checkpoint: Some(blob_digest(b"checkpoint-codec")),
        ..task(name)
    }
}

fn deferral<D: Deployment>(h: &Harness<D>) {
    use flow_artifacts::{MemoryArtifacts, Stores};
    use flow_store_api::Representation;
    const WAIT: u32 = 300;
    let mut engine = h.engine();
    let mut then = task("then");
    then.after = vec![data("poll", "x", false)];
    let run = submit(
        &mut engine,
        &plan(vec![resumable("poll"), then]),
        "deferral",
    );
    let big: Vec<u8> = (0..200_000u32).map(|i| b'a' + (i % 23) as u8).collect();
    let store = MemoryArtifacts::new("store-a");
    let ledger = Ledger::default();
    let (large, starts, controls) = (big.clone(), ledger.clone(), h.controls.clone());
    let defer = |delay_ms: u32, checkpoint: &[u8]| Outcome::Deferred {
        delay_ms,
        checkpoint: checkpoint.to_vec(),
        report: Default::default(),
    };
    let programs = program(move |attempt, _| {
        starts.note(attempt);
        match (attempt.task(), attempt.checkpoint.as_deref()) {
            ("poll", None) => {
                assert!(attempt.resumable);
                // Committed, but the worker never hears so.
                controls.fail_next_commit(CommitFault::AcknowledgementLost);
                defer(WAIT, b"first")
            }
            ("poll", Some(b"first")) => {
                // Never committed, and the worker cannot tell the difference.
                controls.fail_next_commit(CommitFault::CommitLost);
                defer(WAIT, &large)
            }
            ("poll", Some(found)) if found == large.as_slice() => Outcome::value("3"),
            ("then", None) => {
                assert!(!attempt.resumable);
                Outcome::value(attempt.inputs[0].value.clone().unwrap())
            }
            // A task without the declaration, a wake beyond the task's
            // deadline, and a checkpoint that will be lost.
            ("plain", None) => defer(WAIT, b"x"),
            ("late", None) => defer(120_000, b"x"),
            ("gone", None) => defer(50, &large),
            other => panic!("unexpected dispatch {other:?}"),
        }
    });
    let with_store = |extra: ExecOptions| ExecOptions {
        artifacts: Stores::one(Arc::new(store.clone())),
        ..extra
    };
    // One worker defers twice and finishes: the wait needs nothing but the
    // deployment's clock, and each deferral's unknown commit is decided by
    // sending the same command again.
    let report = execute(&mut engine, &programs, &run.run, &with_store(options(1))).unwrap();
    assert_eq!(report.status.state, RunState::Succeeded, "{report:?}");
    assert_eq!(
        (
            report.worker.claimed,
            report.worker.deferred,
            report.worker.succeeded,
            report.worker.unknown_commits,
            report.worker.lost,
        ),
        (4, 2, 2, 2, 0),
        "{report:?}"
    );
    let starts = ledger.starts("deferral/poll");
    assert_eq!(starts.len(), 3);
    for pair in starts.windows(2) {
        // A deferral is not a failure: no retry was used, and the re-entry
        // did not start before its wake.
        assert_eq!((pair[0].0, pair[1].0), (0, 0));
        let waited = pair[1].1 - pair[0].1;
        assert!(
            waited >= Duration::from_millis(u64::from(WAIT) - 20),
            "{waited:?}"
        );
    }
    let poll = row(&mut engine, &run, "poll");
    assert_eq!(
        (poll.state, poll.epoch, poll.retries_used),
        (InvocationState::Succeeded, 3, 0)
    );
    // The small checkpoint is in its row; the large one was written once to
    // the artifact store and its row is a reference.
    let id = InvocationId {
        run: run.run.clone(),
        revision: run.revision.clone(),
        task: "poll".into(),
    };
    let first = engine.checkpoint(&id, Some(1)).unwrap().unwrap();
    assert_eq!(
        (first.representation, first.bytes.as_slice()),
        (Representation::Inline, b"first".as_slice())
    );
    let second = engine.checkpoint(&id, Some(2)).unwrap().unwrap();
    assert_eq!(
        (
            second.representation,
            second.bytes.len(),
            second.digest.clone()
        ),
        (Representation::External, 0, blob_digest(&big))
    );
    assert_eq!(store.digests(), [blob_digest(&big)]);
    assert_eq!(store.puts(), 1);

    // What cannot be deferred is a recorded failure of the attempt, never
    // an attempt left to expire.
    let mut late = resumable("late");
    late.deadline_at_ms = Some(engine.now_ms().unwrap() + 60_000);
    let run = submit(&mut engine, &plan(vec![task("plain"), late]), "refused");
    let report = execute(&mut engine, &programs, &run.run, &with_store(options(2))).unwrap();
    assert_eq!(report.status.state, RunState::Failed, "{report:?}");
    assert_eq!((report.worker.deferred, report.worker.failed), (0, 2));
    for name in ["plain", "late"] {
        let failed = row(&mut engine, &run, name);
        assert_eq!(
            (failed.failure.as_deref(), failed.epoch),
            (Some(class::DEFERRAL_REFUSED), 1),
            "{name}"
        );
    }

    // A worker that cannot read the checkpoint's store is not dispatched
    // the re-entry, and a re-entry never starts without its checkpoint.
    let run = submit(&mut engine, &plan(vec![resumable("gone")]), "gone");
    let first = execute(
        &mut engine,
        &programs,
        &run.run,
        &with_store(ExecOptions {
            max_attempts: Some(1),
            ..options(1)
        }),
    )
    .unwrap();
    assert_eq!((first.exit, first.worker.deferred), (Exit::AttemptLimit, 1));
    assert_eq!(first.status.counts.deferred, 1);
    let brief = || ExecOptions {
        deadline: Some(Duration::from_millis(700)),
        ..options(1)
    };
    let blind = execute(&mut engine, &programs, &run.run, &brief()).unwrap();
    assert_eq!((blind.exit, blind.worker.claimed), (Exit::Deadline, 0));
    assert!(store.remove(&blob_digest(&big)));
    let lost = execute(&mut engine, &programs, &run.run, &with_store(options(1))).unwrap();
    assert_eq!(lost.status.state, RunState::Failed, "{lost:?}");
    assert_eq!(
        row(&mut engine, &run, "gone").failure.as_deref(),
        Some(class::CHECKPOINT_UNAVAILABLE)
    );
    assert_eq!(ledger.count("gone/gone"), 1, "the re-entry never started");
}

// ---- a worker process killed in the middle of its tasks -------------------
//
// The parent test starts this same test binary again as the worker (the
// `*_child` test of the harness), waits for its bodies to start and sends
// SIGKILL. Marks are files, so body starts are counted across processes.

pub const KILLED_STORE: &str = "FLOW_EXEC_KILLED_STORE";
pub const KILLED_MARKS: &str = "FLOW_EXEC_KILLED_MARKS";
const KILLED_RUN: &str = "killed";
const KILLED_LEASE_MS: u32 = 1_000;

fn marks(dir: &std::path::Path, task: &str) -> usize {
    std::fs::read_dir(dir)
        .unwrap()
        .filter(|entry| {
            let name = entry.as_ref().unwrap().file_name();
            name.to_string_lossy().split('.').next() == Some(task)
        })
        .count()
}

fn marking(dir: std::path::PathBuf, hang: bool) -> Fixed {
    program(move |attempt, _| {
        let name = format!(
            "{}.{}.{}",
            attempt.task(),
            attempt.fence.epoch,
            std::process::id()
        );
        std::fs::write(dir.join(name), b"").unwrap();
        if hang && matches!(attempt.task(), "safe" | "kept") {
            loop {
                thread::sleep(Duration::from_secs(3600));
            }
        }
        Outcome::value(b"1".to_vec())
    })
}

/// The worker that will be killed. Returns at once when not started by
/// [`killed_parent`]; `open` receives the store argument.
pub fn killed_child<S: Store>(open: impl FnOnce(&str) -> S) {
    let (Ok(store), Ok(dir)) = (std::env::var(KILLED_STORE), std::env::var(KILLED_MARKS)) else {
        return;
    };
    // Time stands still for this worker: however late a loaded host
    // schedules it, none of its leases ends before it is killed, so the
    // parent finds both long attempts running. The parent's clock, read
    // later, has passed this frozen instant.
    let controls = Controls::default();
    let mut engine = Engine::open(Controlled::new(open(&store), controls.clone())).unwrap();
    controls.freeze_clock(engine.now_ms().unwrap());
    let options = ExecOptions {
        lease_ms: KILLED_LEASE_MS,
        lease_clock: LeaseClock::manual(),
        ..options(2)
    };
    let _ = execute(
        &mut engine,
        &marking(dir.into(), true),
        KILLED_RUN,
        &options,
    );
    unreachable!("the worker is killed while its bodies run");
}

pub fn killed_parent<D: Deployment>(
    deployment: &D,
    store: &str,
    child_test: &str,
    dir: &std::path::Path,
) {
    use std::os::unix::process::ExitStatusExt;
    let h = Harness {
        deployment,
        controls: Controls::default(),
    };
    let mut safe = after("safe", &["s1"]);
    safe.loss_policy = LossPolicy::RetrySafe;
    let run = submit(
        &mut h.engine(),
        &plan(vec![
            task("s1"),
            task("s2"),
            safe,
            after("kept", &["s2"]),
            after("tail", &["safe"]),
        ]),
        KILLED_RUN,
    );
    std::fs::create_dir_all(dir).unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([child_test, "--exact", "--nocapture", "--test-threads=1"])
        .env(KILLED_STORE, store)
        .env(KILLED_MARKS, dir)
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    eprintln!(
        "waiting with no time limit; a hang here means: the worker never reached its long tasks"
    );
    while marks(dir, "safe") == 0 || marks(dir, "kept") == 0 {
        assert!(
            child.try_wait().unwrap().is_none(),
            "the worker ended early"
        );
        thread::sleep(Duration::from_millis(10));
    }
    child.kill().unwrap();
    assert_eq!(child.wait().unwrap().signal(), Some(9));
    let before = run_status(&mut h.engine(), &run.run).unwrap().unwrap();
    assert_eq!((before.counts.succeeded, before.counts.running), (2, 2));

    // Another worker on the same host continues the same run. The dead
    // worker's leases began at its frozen instant, before this read of the
    // running clock, so the store clock stops here and moves once, one
    // lease on: its leases have ended and no lease of the replacement can,
    // however late a loaded host commits for it.
    h.controls
        .freeze_clock(h.engine().now_ms().unwrap() + i64::from(KILLED_LEASE_MS));
    let options = ExecOptions {
        lease_ms: KILLED_LEASE_MS,
        lease_clock: LeaseClock::manual(),
        ..options(2)
    };
    let resumed = resume(
        &mut h.engine(),
        &marking(dir.to_owned(), false),
        &run.run,
        &options,
    )
    .unwrap();
    assert_eq!(resumed.exit, Exit::Settled);
    // The dead worker's attempts were settled by the loss policy once their
    // leases ended: the retry-safe one ran again, the other is held.
    assert_eq!(
        (
            resumed.worker.recovered_ready,
            resumed.worker.recovered_held
        ),
        (1, 1)
    );
    assert_eq!(resumed.worker.claimed, 2);
    for (name, starts) in [("s1", 1), ("s2", 1), ("safe", 2), ("kept", 1), ("tail", 1)] {
        assert_eq!(marks(dir, name), starts, "{name}");
    }
    assert_eq!(resumed.status.state, RunState::Blocked);
    assert_eq!(
        (resumed.status.counts.succeeded, resumed.status.counts.held),
        (4, 1)
    );
    assert_eq!(row(&mut h.engine(), &run, "safe").epoch, 2);
}

// ---- the memory store on real time -----------------------------------------

/// The memory store's clock only moves when told to. The worker loop runs on
/// real time, so this moves that clock with the wall clock until dropped.
pub struct TickingMemory {
    pub store: flow_store_api::memory::MemoryStore,
    stop: Arc<AtomicBool>,
    ticker: Option<thread::JoinHandle<()>>,
}

impl TickingMemory {
    pub fn initialize() -> Self {
        let store = flow_store_api::memory::MemoryStore::initialize("deployment");
        let stop = Arc::new(AtomicBool::new(false));
        let (clock, stopped) = (store.clone(), stop.clone());
        let ticker = thread::spawn(move || {
            let started = Instant::now();
            let mut moved = 0;
            while !stopped.load(Ordering::SeqCst) {
                thread::sleep(Duration::from_millis(2));
                let elapsed = started.elapsed().as_millis() as i64;
                clock.advance(elapsed - moved);
                moved = elapsed;
            }
        });
        Self {
            store,
            stop,
            ticker: Some(ticker),
        }
    }
}

impl Drop for TickingMemory {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(ticker) = self.ticker.take() {
            let _ = ticker.join();
        }
    }
}

impl Deployment for TickingMemory {
    type Store = flow_store_api::memory::MemoryStore;

    fn connect(&self) -> Self::Store {
        self.store.clone()
    }
}

fn roles_and_bounds<D: Deployment>(h: &Harness<D>) {
    let mut engine = h.engine();
    let run = submit(
        &mut engine,
        &plan(vec![task("a"), task("b"), task("c")]),
        "bounded",
    );
    let ready = |engine: &mut E<D>| {
        run_status(engine, &run.run)
            .unwrap()
            .expect("submitted")
            .counts
            .ready
    };
    let quick = program(|_, _| Outcome::value(b"1".to_vec()));
    let served = |engine: &mut E<D>, programs: &Fixed, capability: &str, idle_ms: u64| {
        let options = ExecOptions {
            capability: Some(capability.to_owned()),
            idle_exit: Some(Duration::from_millis(idle_ms)),
            ..options(1)
        };
        serve_with_exit(engine, programs, &options).unwrap()
    };
    // A worker without the `tasks` role claims nothing while tasks are ready.
    let (exit, report) = served(&mut engine, &quick, r#"{"roles":["maintenance"]}"#, 200);
    assert_eq!((exit, report.claimed), (Exit::Idle, 0));
    assert_eq!(ready(&mut engine), 3);
    // However a worker exits, it is recorded as exited and not drained:
    // it admits nothing again and `workers.reap` reads it as before.
    let exited = |engine: &mut E<D>, incarnation: &str| {
        let row = engine.worker(incarnation).unwrap().expect("registered");
        row.exited_at_ms.is_some() && row.drain_requested_at_ms.is_none()
    };
    assert!(exited(&mut engine, &report.incarnation));
    // `max_items`: one claim, then it drains and exits though two are ready.
    let (exit, report) = served(&mut engine, &quick, r#"{"bounds":{"max_items":1}}"#, 60_000);
    assert_eq!(
        (exit, report.claimed, report.succeeded),
        (Exit::Bounded, 1, 1)
    );
    assert_eq!(ready(&mut engine), 2);
    // `max_wall_ms`: a body that outlasts the bound finishes (the worker
    // drains), and nothing more is claimed although one task is ready. The
    // bound leaves the worker two seconds to make its first claim.
    let slow = program(|_, _| {
        thread::sleep(Duration::from_millis(2_100));
        Outcome::value(b"1".to_vec())
    });
    let (exit, report) = served(
        &mut engine,
        &slow,
        r#"{"bounds":{"max_wall_ms":2000}}"#,
        60_000,
    );
    assert_eq!(
        (exit, report.claimed, report.succeeded),
        (Exit::Bounded, 1, 1)
    );
    assert_eq!(ready(&mut engine), 1);
    assert!(exited(&mut engine, &report.incarnation));
    // An unreadable role is refused before the worker registers.
    let options = ExecOptions {
        capability: Some(r#"{"roles":["janitor"]}"#.to_owned()),
        ..options(1)
    };
    assert!(matches!(
        serve_with_exit(&mut engine, &quick, &options),
        Err(ExecError::Options(_))
    ));
}

/// The automation pass is one step of the worker loop. A worker
/// without the `automation` role leaves a due schedule alone; one with it
/// evaluates the schedule, dispatches the tick and claims the run it made.
fn schedule_pass<D: Deployment>(h: &Harness<D>) {
    use flow_engine::eligibility::PolicySpec;
    use flow_engine::project::{Desired, DesiredFlow, Value, canonical};
    use flow_store_api::{AutomationKind, AutomationRow, AutomationState, Intent, Mutation, Tx};
    use serde_json::json;

    const HOUR: i64 = 3_600_000;
    let flow = "etl.orders";
    let mut engine = h.engine();
    let desired = Desired {
        project: "sales".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: vec![DesiredFlow {
            name: flow.into(),
            plan: plan(vec![task("a")]),
            values: vec![Value {
                path: "file".into(),
                value: json!("flows/etl/orders.py"),
                origin: "explicit".into(),
                source: "rflow_project.yml:9".into(),
            }],
        }],
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: Vec::new(),
        warnings: Vec::new(),
        on_missing: Default::default(),
        take_ownership: false,
        automations: Vec::new(),
        automation_on_missing: flow_engine::project::OnMissing::Warn,
        partitions: Default::default(),
    };
    let planned = engine.plan_project(&desired).unwrap();
    engine.apply_project(&planned.document, None, None).unwrap();
    let now = engine.now_ms().unwrap();
    let value = |path: &str, value: serde_json::Value| json!({"path": path, "value": value, "origin": "explicit", "source": "x"});
    let document = canonical(&json!([
        value("every", json!("1h")),
        value("flow", json!(flow))
    ]));
    let mut tx = engine.store_mut().begin(Intent::Write).unwrap();
    tx.apply(vec![Mutation::InsertAutomation(AutomationRow {
        name: "hourly".into(),
        kind: AutomationKind::Schedule,
        flow: Some(flow.into()),
        state: AutomationState::Active,
        digest: blob_digest(document.as_bytes()),
        document,
        managed_by: "project:sales".into(),
        changed_generation: 1,
        pinned_revision: None,
        cursor: Some((now - 2 * HOUR).to_string()),
        revision: 0,
        evaluation: 0,
        evaluation_run: None,
        due_at_ms: Some(now - 2 * HOUR),
        paused_at_ms: None,
        last_evaluated_at_ms: None,
        last_result: None,
        changed_at_ms: now - 2 * HOUR,
    })])
    .unwrap();
    tx.commit().unwrap();
    let quick = program(|_, _| Outcome::value(b"1".to_vec()));
    let served = |engine: &mut E<D>, capability: Option<&str>| {
        let options = ExecOptions {
            capability: capability.map(str::to_owned),
            idle_exit: Some(Duration::from_millis(300)),
            ..options(1)
        };
        serve_with_exit(engine, &quick, &options).unwrap()
    };
    // The role guard: a `tasks`-only worker does not evaluate.
    let (exit, report) = served(&mut engine, Some(r#"{"roles":["tasks"]}"#));
    assert_eq!(
        (exit, report.automation_passes, report.claimed),
        (Exit::Idle, 0, 0)
    );
    assert!(engine.automation_work().unwrap().due());
    // The default roles hold `automation`: the latest due tick becomes one
    // run, which the same worker claims and finishes.
    let (exit, report) = served(&mut engine, None);
    assert_eq!(exit, Exit::Idle);
    assert_eq!(
        (
            report.automation_requested,
            report.automation_dispatched,
            report.succeeded
        ),
        (1, 1, 1)
    );
    let tick = (now / HOUR) * HOUR;
    assert_eq!(
        report.next_automation_ms,
        Some(tick + HOUR),
        "it wakes at the next tick"
    );
    let run = format!("hourly:{}", flow_core::tick::key(tick / 1000));
    assert_eq!(
        run_status(&mut engine, &run).unwrap().unwrap().state,
        RunState::Succeeded
    );
    assert!(!engine.automation_work().unwrap().due());
}

fn sensor_pass<D: Deployment>(h: &Harness<D>) {
    use flow_engine::eligibility::PolicySpec;
    use flow_engine::project::{
        Desired, DesiredAutomation, DesiredFlow, OnMissing, Value, canonical,
    };
    use flow_engine::{Evaluation, EvaluationRequest, Evaluator};
    use flow_store_api::{AutomationKind, Intent, Tx};
    use serde_json::{Value as Json, json};

    let (flow, sensor) = ("etl.orders", "files.watch");
    let value = |path: &str, value: Json| Value {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow_project.yml:9".into(),
    };
    let mut watch = task("watch");
    watch.outputs.clear();
    watch.loss_policy = flow_model::native_task::LossPolicy::RetrySafe;
    let mut evaluator = plan(vec![watch]);
    evaluator.evaluator = Some(Evaluator::Sensor);
    let mut engine = h.engine();
    let desired = Desired {
        project: "sales".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: vec![
            DesiredFlow {
                name: flow.into(),
                plan: plan(vec![task("a")]),
                values: vec![value("file", json!("flows/etl/orders.py"))],
            },
            DesiredFlow {
                name: sensor.into(),
                plan: evaluator,
                values: vec![value("file", json!("flows/files.py"))],
            },
        ],
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: Vec::new(),
        warnings: Vec::new(),
        on_missing: Default::default(),
        take_ownership: false,
        automations: vec![DesiredAutomation {
            kind: AutomationKind::Sensor,
            name: sensor.into(),
            flow: sensor.into(),
            values: vec![
                value("every", json!("1h")),
                value("flow", json!(sensor)),
                value("paused", Json::Null),
            ],
            calendar: flow_engine::project::CalendarSource {
                zone: "UTC".into(),
                tzif: None,
                start_utc: 0,
                end_utc: 1,
            },
        }],
        automation_on_missing: OnMissing::Retire,
        partitions: Default::default(),
    };
    let planned = engine.plan_project(&desired).unwrap();
    engine.apply_project(&planned.document, None, None).unwrap();
    // The evaluator body reads its cursor from the run context and asks
    // for one run; the requested run returns a value.
    let body = program(|attempt, _| {
        if attempt.task() != "watch" {
            return Outcome::value(b"1".to_vec());
        }
        let context: Json = serde_json::from_str(attempt.context.as_deref().unwrap()).unwrap();
        assert_eq!(context["cursor"], Json::Null);
        Outcome::Evaluated {
            evaluation: Evaluation {
                requests: vec![EvaluationRequest {
                    flow: "etl.orders".into(),
                    key: "file-1".into(),
                    params: canonical(&json!({"file": "a.csv"})),
                    partitions: None,
                }],
                cursor: Some(canonical(&json!("a.csv"))),
                more: false,
                recovery: None,
                discoveries: Default::default(),
                retirements: Default::default(),
            },
            report: Default::default(),
        }
    });
    // No idle wait: the request the evaluation made is due at once, so the
    // store shows work until its run is done.
    let options = ExecOptions {
        idle_exit: Some(Duration::ZERO),
        ..options(1)
    };
    let (exit, report) = serve_with_exit(&mut engine, &body, &options).unwrap();
    assert_eq!(exit, Exit::Idle);
    // One evaluator run, then the run it requested, by the same worker.
    assert_eq!(report.succeeded, 2, "{report:?}");
    assert_eq!(
        run_status(&mut engine, &format!("{sensor}:file-1"))
            .unwrap()
            .unwrap()
            .state,
        RunState::Succeeded
    );
    let mut tx = engine.store_mut().begin(Intent::Read).unwrap();
    let row = tx.load_automation(sensor).unwrap().unwrap();
    assert_eq!(
        (row.cursor.as_deref(), row.revision),
        (Some(r#""a.csv""#), 1)
    );
    assert_eq!(row.evaluation, 1);
}

/// `idle_exit: Some(ZERO)`: a worker that finished tasks evaluates every
/// active trigger before it exits, whatever its `every`, so "run B after
/// A" with `every: 1h` runs B in the same invocation that ran A. A worker
/// that finished nothing does not wake them.
fn trigger_before_exit<D: Deployment>(h: &Harness<D>) {
    use flow_engine::eligibility::PolicySpec;
    use flow_engine::project::{CalendarSource, Desired, DesiredAutomation, DesiredFlow, Value};
    use flow_store_api::{AutomationKind, Intent, Tx};
    use serde_json::{Value as Json, json};

    let value = |path: &str, value: Json| Value {
        path: path.into(),
        value,
        origin: "explicit".into(),
        source: "rflow_project.yml:9".into(),
    };
    let flow = |name: &str| DesiredFlow {
        name: name.into(),
        plan: plan(vec![task("a")]),
        values: vec![value("file", json!(format!("flows/{name}.py")))],
    };
    let mut engine = h.engine();
    let desired = Desired {
        project: "sales".into(),
        target: "prod".into(),
        namespace: "deployment".into(),
        flows: vec![flow("etl.extract"), flow("etl.load")],
        policy: PolicySpec::parse(b"{}").unwrap(),
        policy_values: Vec::new(),
        resources: Vec::new(),
        warnings: Vec::new(),
        on_missing: Default::default(),
        take_ownership: false,
        automations: vec![DesiredAutomation {
            kind: AutomationKind::Condition,
            name: "after-extract".into(),
            flow: "etl.load".into(),
            values: vec![
                value("flow", json!("etl.load")),
                value("when", json!({"run": "etl.extract", "is": "succeeded"})),
                value("every", json!("1h")),
            ],
            calendar: CalendarSource {
                zone: "UTC".into(),
                tzif: None,
                start_utc: 0,
                end_utc: 1,
            },
        }],
        automation_on_missing: flow_engine::project::OnMissing::Retire,
        partitions: Default::default(),
    };
    let planned = engine.plan_project(&desired).unwrap();
    engine.apply_project(&planned.document, None, None).unwrap();
    let quick = program(|_, _| Outcome::value(b"1".to_vec()));
    let options = ExecOptions {
        idle_exit: Some(Duration::ZERO),
        ..options(1)
    };
    // Nothing to run: the trigger's first evaluation finds no run of A,
    // and the next is an hour away.
    let (exit, report) = serve_with_exit(&mut engine, &quick, &options).unwrap();
    assert_eq!((exit, report.claimed), (Exit::Idle, 0), "{report:?}");
    let due = |engine: &mut E<D>| {
        let mut tx = engine.store_mut().begin(Intent::Read).unwrap();
        tx.load_automation("after-extract")
            .unwrap()
            .unwrap()
            .due_at_ms
    };
    let before = due(&mut engine);
    let now = engine.now_ms().unwrap();
    assert!(before.is_some_and(|due| due > now + 60_000), "{before:?}");
    // With nothing finished, an exit leaves the trigger's due time alone.
    let (_, report) = serve_with_exit(&mut engine, &quick, &options).unwrap();
    assert_eq!(
        (report.claimed, report.automation_passes),
        (0, 0),
        "{report:?}"
    );
    assert_eq!(due(&mut engine), before);
    // A run of A: the same invocation evaluates the trigger once A is
    // done, and runs the B it requests.
    engine.submit_flow("etl.extract", &request("a1")).unwrap();
    let (exit, report) = serve_with_exit(&mut engine, &quick, &options).unwrap();
    assert_eq!(exit, Exit::Idle);
    assert_eq!(
        (
            report.succeeded,
            report.automation_requested,
            report.automation_dispatched
        ),
        (2, 1, 1),
        "{report:?}"
    );
    let status = run_status(&mut engine, "after-extract:a1")
        .unwrap()
        .unwrap();
    assert_eq!(status.state, RunState::Succeeded, "{status:?}");
}

/// `idle_exit: Some(ZERO)` (`rflow worker --once`): the worker exits as
/// soon as the store shows nothing it may run, not after a wait. The
/// store clock stands still, so a task that is not due yet never becomes
/// due: a worker that waited for it would never return.
fn store_decided_exit<D: Deployment>(h: &Harness<D>) {
    use std::sync::mpsc;

    let mut engine = h.engine();
    h.controls.freeze_clock(engine.now_ms().unwrap());
    let mut later = task("later");
    later.retry = Some(RetryPolicy::fixed(1, 60_000));
    let waits = submit(&mut engine, &plan(vec![later]), "waits");
    submit(
        &mut engine,
        &plan(vec![task("a"), after("b", &["a"])]),
        "now",
    );
    // While `now/a` runs, another process submits a run: it is claimable
    // before this worker looks for the last time, so the worker runs it.
    let (asked, ask) = mpsc::channel::<()>();
    let (answer, answered) = mpsc::channel::<()>();
    let answered = Mutex::new(answered);
    let ledger = Ledger::default();
    let seen = ledger.clone();
    let programs = program(move |attempt, _| {
        seen.note(attempt);
        match (attempt.run(), attempt.task()) {
            ("now", "a") => {
                asked.send(()).unwrap();
                answered.lock().unwrap().recv().unwrap();
                Outcome::value(b"1".to_vec())
            }
            ("waits", "later") => Outcome::failed(class::RETRYABLE),
            _ => Outcome::value(b"1".to_vec()),
        }
    });
    let options = ExecOptions {
        idle_exit: Some(Duration::ZERO),
        ..options(1)
    };
    let (exit, report) = thread::scope(|scope| {
        let worker = scope.spawn(|| serve_with_exit(&mut h.engine(), &programs, &options));
        ask.recv().unwrap();
        submit(&mut h.engine(), &plan(vec![task("c")]), "during");
        answer.send(()).unwrap();
        worker.join().unwrap().unwrap()
    });
    assert_eq!(exit, Exit::Idle);
    assert_eq!(report.claimed, 4, "{report:?}");
    for run in ["now", "during"] {
        let status = run_status(&mut engine, run).unwrap().unwrap();
        assert_eq!(status.state, RunState::Succeeded, "{status:?}");
    }
    // The retry is not due: left waiting, with its run active.
    assert_eq!(ledger.count("waits/later"), 1);
    assert_eq!(
        row(&mut engine, &waits, "later").state,
        InvocationState::RetryWait
    );
    assert_eq!(
        run_status(&mut engine, "waits").unwrap().unwrap().state,
        RunState::Active
    );

    // A run submitted after the exit is left ready for the next worker,
    // which runs it and nothing else.
    let after_exit = submit(&mut engine, &plan(vec![task("d")]), "after");
    assert_eq!(
        row(&mut engine, &after_exit, "d").state,
        InvocationState::Ready
    );
    let (exit, next) = serve_with_exit(&mut h.engine(), &programs, &options).unwrap();
    assert_eq!((exit, next.claimed), (Exit::Idle, 1), "{next:?}");
    assert_eq!(
        run_status(&mut engine, "after").unwrap().unwrap().state,
        RunState::Succeeded
    );
    assert_eq!(ledger.count("waits/later"), 1);
}
