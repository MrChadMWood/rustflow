//! The execution side of the single task lifecycle: one worker loop over
//! `flow_engine::Engine<S>` for any store. See `ARCHITECTURE.md` in this crate.
//!
//! The caller submits with [`Engine::submit`] and then calls [`execute`];
//! [`resume`] continues an existing run and [`serve`] runs a worker that
//! follows no run. A worker serves its deployment: it claims ready tasks of
//! any run in its queues and obtains each plan's code through [`Programs`].

pub mod child;
pub mod expansion;
mod program;
pub mod python;
mod trace;
mod worker;

pub use program::{
    AssetInputValue, Attempt, Fixed, InputValue, LeaseClock, Outcome, Program, Programs,
    RETURN_SLOT, Stop, StopReason, class, worker_note,
};

use flow_engine::catalog::CatalogExport;
use flow_engine::history::HistoryExport;
use flow_engine::lineage::LineageEmit;
use flow_engine::lineage_import::LineageImports;
use flow_engine::{Engine, MaintenanceSettings};
use flow_store_api::{InvocationState, MaintenanceKind, RunSummary, Store};
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

#[derive(Debug, Clone)]
pub struct ExecOptions {
    /// Task bodies this worker runs at once.
    pub slots: usize,
    /// Lease of each claim. Renewed at a third of it, at least every two
    /// seconds, which is also how soon a cancellation reaches a running body.
    pub lease_ms: u32,
    /// Longest wait between two looks at the store while nothing happens.
    pub poll: Duration,
    /// Bound on this call, not on the run. When it passes the worker stops
    /// its bodies, abandons their attempts and returns [`Exit::Deadline`].
    pub deadline: Option<Duration>,
    /// Claim at most this many attempts, finish them and return
    /// [`Exit::AttemptLimit`]. The run stays resumable.
    pub max_attempts: Option<u64>,
    /// [`serve`] only: return [`Exit::Idle`] after this long without work.
    /// However long, the exit also needs the store to show nothing this
    /// worker may do now: a control step, then a claim that finds nothing,
    /// each with a definite answer, after a due automation's pass (a
    /// worker that finished tasks since its last such look first makes
    /// every active trigger due, so that pass evaluates them). With
    /// [`Duration::ZERO`] that look decides the exit alone (`rflow worker
    /// --once`).
    pub idle_exit: Option<Duration>,
    /// [`serve`] only: do not return [`Exit::Idle`] while a task of this
    /// run waits for a stored time (a retry or throttle wait, a
    /// deferral's wake, a limit's slot, rate or timed pause, or a running
    /// attempt's lease end, after which a lost attempt is recovered): the worker
    /// sleeps until the earliest and goes on. A task only an operator
    /// moves (a limit paused with no end, or whose slots recovery holds
    /// retain) is not waited for: the worker exits idle and names the
    /// limits in [`WorkerReport::awaited_paused`] and
    /// [`WorkerReport::awaited_held`].
    pub await_run: Option<String>,
    /// [`serve`] only: do not return [`Exit::Idle`] while backfill
    /// campaign NAME is running and something of it waits for a stored
    /// time ([`flow_engine::Engine::backfill_due`]: its own due time with
    /// no member outstanding, a member's dispatch time, a member run's
    /// timed wait or a running attempt's lease end): the worker sleeps
    /// until the earliest and goes on. A campaign that ended, is paused or
    /// waits for an operator, or whose open members wait for nothing timed,
    /// lets the worker exit idle (`rflow backfills wait`).
    pub await_backfill: Option<String>,
    /// Set it to interrupt the worker: bodies are stopped, their attempts
    /// are abandoned to the loss policy, and the call returns
    /// [`Exit::Interrupted`].
    pub stop: Option<Arc<AtomicBool>>,
    /// Queues served. Empty serves every queue.
    pub queues: Vec<String>,
    /// Registration labels of this worker; both must be valid keys.
    pub worker: String,
    pub host: String,
    /// The capability document this worker measured (canonical JSON), stored
    /// with its registration. `None` registers the empty document.
    pub capability: Option<String>,
    /// Serve as this already registered worker incarnation instead of
    /// registering a new one (for a caller that registers first, for
    /// example to report the incarnation before the loop starts).
    pub incarnation: Option<String>,
    /// Set it to drain the worker: it claims nothing new, completes what
    /// runs and returns [`Exit::Drained`]. A drain requested in the
    /// deployment (`Engine::drain_worker`) has the same effect.
    pub drain: Option<Arc<AtomicBool>>,
    /// The artifact stores this worker can read; it publishes to the first.
    /// Their identities are registered with the capability document. Empty
    /// means every value must fit inline and no external input is dispatched
    /// to this worker.
    pub artifacts: flow_artifacts::Stores,
    /// Called once, from a guard thread, when the worker's coordinator has
    /// been inside one step for a whole lease while it held a lease that
    /// ended [`STALL_GRACE`] ago. Each body has stopped at its own lease end
    /// by then. A store call that never returns (an unresponsive backend)
    /// cannot be interrupted, so this is how an embedder ends the process;
    /// if the hook returns, the worker goes on waiting for the store.
    pub on_stall: Option<StallHook>,
    /// [`serve`] only: the maintenance duties this worker takes when it is
    /// idle and before it exits idle. `None` takes none.
    pub maintenance: Option<Maintenance>,
    /// The clock lease renewals are scheduled on and each body's local lease
    /// end, attempt timeout and deadline stop are checked against: the
    /// monotonic clock unless a test sets [`LeaseClock::manual`].
    pub lease_clock: LeaseClock,
}

/// Maintenance a serving worker performs; see [`ExecOptions::maintenance`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Maintenance {
    /// The kinds of job this worker claims. Empty claims none.
    pub kinds: Vec<MaintenanceKind>,
    /// The thresholds the job steps apply.
    pub settings: MaintenanceSettings,
    /// Test ordering hook: after each claim, write the claim as JSON to
    /// `<hold>.claimed` and complete only once `hold` exists, without renewing.
    pub hold: Option<PathBuf>,
    /// With `hold`: the first claim of this worker that the hook stops; the
    /// claims before it complete at once. `1` (and `0`) stop every claim.
    pub hold_from: u32,
    /// The `catalog.export` step, done outside the store. Without one this
    /// worker never claims `catalog.export`.
    pub catalog: Option<CatalogHook>,
    /// The `lineage.emit` step, done outside the store. Without one this
    /// worker never claims `lineage.emit`.
    pub lineage: Option<LineageHook>,
    /// The `history.export` step, done outside the store. Without one this
    /// worker never claims `history.export`.
    pub history: Option<HistoryHook>,
    /// The `lineage.import` step, done outside the store. Without one this
    /// worker never claims `lineage.import`.
    pub imports: Option<ImportHook>,
}

/// The external step of `catalog.export` ([`flow_engine::catalog`]): the
/// worker probes it before it claims, so an unchanged store gives no claim
/// and no write, and publishes under the claim's fence.
pub trait CatalogPublisher: Send + Sync {
    /// Whether publishing `export` now would change any destination. Reads
    /// only; an error is reported as `true`, so the step records it.
    fn pending(&self, export: &CatalogExport) -> bool;
    /// Publish `export` to every destination: the generations published
    /// (none when every destination already serves the store's content),
    /// or a stable error code.
    fn publish(&self, export: &CatalogExport) -> Result<Vec<String>, String>;
}

/// See [`Maintenance::catalog`].
#[derive(Clone)]
pub struct CatalogHook(pub Arc<dyn CatalogPublisher>);

impl fmt::Debug for CatalogHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CatalogHook")
    }
}

impl PartialEq for CatalogHook {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for CatalogHook {}

/// The external step of `lineage.emit` ([`flow_engine::lineage`]): the
/// worker probes it before it claims, so a deployment with nothing new to
/// emit gives no claim and no write, and emits under the claim's fence.
pub trait LineageEmitter: Send + Sync {
    /// Whether emitting `emit` now would write a batch: one is open or an
    /// event is not reserved yet. Reads only; an error is reported as
    /// `true`, so the step records it.
    fn pending(&self, emit: &LineageEmit) -> bool;
    /// Emit every pending batch to every destination: the batches
    /// acknowledged, or a stable error code.
    fn emit(&self, emit: &LineageEmit) -> Result<Vec<String>, String>;
}

/// See [`Maintenance::lineage`].
#[derive(Clone)]
pub struct LineageHook(pub Arc<dyn LineageEmitter>);

impl fmt::Debug for LineageHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("LineageHook")
    }
}

impl PartialEq for LineageHook {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for LineageHook {}

/// The external step of `lineage.import` ([`flow_engine::lineage_import`]):
/// the worker probes it before it claims, so imports with nothing new to
/// read give no claim and no write, and reads under the claim's fence.
pub trait LineageImporter: Send + Sync {
    /// Whether a step would record anything: an acknowledged record is not
    /// projected yet, or an import's location holds bytes past its
    /// progress. An error is reported as `true`, so the step records it.
    fn pending(&self, imports: &LineageImports) -> bool;
    /// Read every import: the objects that advanced, or a stable error
    /// code.
    fn import(&self, imports: &LineageImports) -> Result<Vec<String>, String>;
}

/// See [`Maintenance::imports`].
#[derive(Clone)]
pub struct ImportHook(pub Arc<dyn LineageImporter>);

impl fmt::Debug for ImportHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ImportHook")
    }
}

impl PartialEq for ImportHook {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for ImportHook {}

/// The external step of `history.export` ([`flow_engine::history`]): the
/// worker probes it before it claims, so a deployment with nothing new to
/// export gives no claim and no write, and exports under the claim's fence.
pub trait HistoryExporter: Send + Sync {
    /// Whether exporting now would write a batch: one is open, an outcome
    /// is not reserved yet, or a finished run's manifest is not. Reads
    /// only; an error is reported as `true`, so the step records it.
    fn pending(&self, export: &HistoryExport) -> bool;
    /// Export every pending batch to the destination: the batches
    /// acknowledged, or a stable error code.
    fn export(&self, export: &HistoryExport) -> Result<Vec<String>, String>;
}

/// See [`Maintenance::history`].
#[derive(Clone)]
pub struct HistoryHook(pub Arc<dyn HistoryExporter>);

impl fmt::Debug for HistoryHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HistoryHook")
    }
}

impl PartialEq for HistoryHook {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for HistoryHook {}

impl Default for Maintenance {
    fn default() -> Self {
        Self {
            kinds: MaintenanceKind::ALL.to_vec(),
            settings: MaintenanceSettings::default(),
            hold: None,
            hold_from: 1,
            catalog: None,
            lineage: None,
            history: None,
            imports: None,
        }
    }
}

/// One maintenance step this worker claimed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaintenanceOutcome {
    pub kind: MaintenanceKind,
    pub epoch: i64,
    /// Items the step removed or processed; empty when it was refused.
    pub items: Vec<String>,
    /// The completion arrived after the lease had passed to a later epoch
    /// and changed nothing.
    pub refused: bool,
}

/// How long after a held lease ended a stalled coordinator is reported.
pub const STALL_GRACE: Duration = Duration::from_secs(5);

/// See [`ExecOptions::on_stall`].
#[derive(Clone)]
pub struct StallHook(pub Arc<dyn Fn() + Send + Sync>);

impl fmt::Debug for StallHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("StallHook")
    }
}

impl Default for ExecOptions {
    fn default() -> Self {
        Self {
            slots: 1,
            lease_ms: 15_000,
            poll: Duration::from_millis(50),
            deadline: None,
            max_attempts: None,
            idle_exit: None,
            await_run: None,
            await_backfill: None,
            stop: None,
            queues: Vec::new(),
            worker: "local".into(),
            host: "localhost".into(),
            capability: None,
            incarnation: None,
            drain: None,
            artifacts: flow_artifacts::Stores::default(),
            on_stall: None,
            maintenance: None,
            lease_clock: LeaseClock::default(),
        }
    }
}

/// Invocations of one run per state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    pub waiting: u64,
    pub ready: u64,
    pub running: u64,
    pub deferred: u64,
    pub retry_wait: u64,
    pub succeeded: u64,
    pub failed: u64,
    pub skipped: u64,
    pub upstream_failed: u64,
    pub cancelled: u64,
    pub held: u64,
}

impl Counts {
    /// Work a worker can still move without an operator.
    pub fn active(&self) -> u64 {
        self.ready + self.running + self.deferred + self.retry_wait
    }

    /// Invocations without a terminal state.
    pub fn unsettled(&self) -> u64 {
        self.active() + self.waiting + self.held
    }

    pub fn total(&self) -> u64 {
        self.unsettled()
            + self.succeeded
            + self.failed
            + self.skipped
            + self.upstream_failed
            + self.cancelled
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunState {
    /// Submission is unfinished, or work can still move.
    Active,
    /// Every invocation succeeded or was skipped.
    Succeeded,
    /// Every invocation is terminal and at least one is `failed` or `upstream_failed`.
    Failed,
    /// A cancellation was requested and nothing can move any more; or every
    /// invocation is terminal and at least one is `cancelled`.
    Cancelled,
    /// Nothing can move without an operator: held work, and whatever waits
    /// behind it.
    Blocked,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunStatus {
    pub run: String,
    pub revision: String,
    pub state: RunState,
    pub sealed: bool,
    pub cancel_requested: bool,
    /// Declared tasks of the plan.
    pub tasks: u64,
    pub counts: Counts,
}

impl RunStatus {
    fn of(summary: &RunSummary) -> Self {
        let mut counts = Counts::default();
        for (state, count) in &summary.states {
            let count = u64::try_from(*count).unwrap_or(0);
            *match state {
                InvocationState::Waiting => &mut counts.waiting,
                InvocationState::Ready => &mut counts.ready,
                InvocationState::Running => &mut counts.running,
                InvocationState::Deferred => &mut counts.deferred,
                InvocationState::RetryWait => &mut counts.retry_wait,
                InvocationState::Succeeded => &mut counts.succeeded,
                InvocationState::Failed => &mut counts.failed,
                InvocationState::Skipped => &mut counts.skipped,
                InvocationState::UpstreamFailed => &mut counts.upstream_failed,
                InvocationState::Cancelled => &mut counts.cancelled,
                InvocationState::Held => &mut counts.held,
            } += count;
        }
        let cancel_requested = summary.run.cancel_requested_at_ms.is_some();
        // Waiting work with nothing active and nothing held is waiting for
        // a readiness update that control work still has to deliver.
        let state = if !summary.run.sealed || counts.active() > 0 {
            RunState::Active
        } else if counts.held > 0 {
            if cancel_requested {
                RunState::Cancelled
            } else {
                RunState::Blocked
            }
        } else if counts.waiting > 0 {
            RunState::Active
        } else if counts.cancelled > 0 {
            RunState::Cancelled
        } else if counts.failed + counts.upstream_failed
            > u64::try_from(summary.failed_hooks).unwrap_or(0)
        {
            // A failed hook is not the run's failure.
            RunState::Failed
        } else {
            RunState::Succeeded
        };
        Self {
            run: summary.run.run.clone(),
            revision: summary.run.revision.clone(),
            state,
            sealed: summary.run.sealed,
            cancel_requested,
            tasks: u64::try_from(summary.run.tasks).unwrap_or(0),
            counts,
        }
    }
}

/// Why the worker returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    /// The followed run is settled and this worker's bodies have finished.
    Settled,
    Deadline,
    Interrupted,
    /// [`serve`] found no work for `idle_exit`.
    Idle,
    /// `max_attempts` attempts were claimed and have finished.
    AttemptLimit,
    /// A drain was requested (`drain`, or in the deployment) and every
    /// attempt this worker held has completed or was lost.
    Drained,
    /// A bound of the worker's capability (`max_wall_ms`, `max_items`) was
    /// reached: it claimed nothing more and every attempt it held finished.
    Bounded,
}

/// What this worker did. Counts are of this call only.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkerReport {
    pub incarnation: String,
    /// On an idle exit with [`ExecOptions::await_run`]: the limits paused
    /// with no end that tasks of that run are parked for.
    pub awaited_paused: Vec<String>,
    /// Likewise: the limits whose every slot a recovery hold retains.
    pub awaited_held: Vec<String>,
    /// Times this worker, idle, slept until a stored time of the run
    /// ([`ExecOptions::await_run`]) or campaign
    /// ([`ExecOptions::await_backfill`]) it awaits instead of exiting.
    pub awaits: u64,
    pub claimed: u64,
    /// Completions accepted as a success.
    pub succeeded: u64,
    /// Completions accepted as a failure, whether or not a retry follows.
    pub failed: u64,
    /// Attempts whose fence was lost before they could complete.
    pub lost: u64,
    /// Attempts released unstarted: their lease ended before the body
    /// started, and the store accepted the release because no recovery had
    /// settled them; the task was claimable again at once.
    pub released: u64,
    /// Of `lost`: completions the deployment refused (a stale fence, for
    /// example of a worker that returned after its lease was recovered).
    pub rejected: u64,
    /// Attempts stopped and left to the loss policy because this worker stopped.
    pub abandoned: u64,
    pub renewals: u64,
    /// Expired attempts of any worker this one settled, by result.
    pub recovered_ready: u64,
    pub recovered_held: u64,
    /// Completions whose commit was unknown and was decided through lookup.
    pub unknown_commits: u64,
    /// Claims whose commit was unknown. A claim of a commit group whose
    /// commit was unknown is confirmed by renewing its fence and started
    /// when it took effect; any other claim that did take effect runs out
    /// its lease and follows the loss policy.
    pub unknown_claims: u64,
    /// Attempts returned before their body started because committed input
    /// bytes were missing or corrupt in their artifact store.
    pub inputs_unavailable: u64,
    /// Attempts that ended with a committed checkpoint and a wake time.
    pub deferred: u64,
    /// Times this worker looked for a due maintenance job.
    pub maintenance_checks: u64,
    /// Maintenance jobs it claimed, in order.
    pub maintenance: Vec<MaintenanceOutcome>,
    /// Automation passes that found something due (a worker holding the
    /// `automation` role that follows no run).
    pub automation_passes: u64,
    /// Requests its evaluations created that will run.
    pub automation_requested: u64,
    /// Requests it dispatched (or found dispatched and marked).
    pub automation_dispatched: u64,
    /// Requests a dispatch refusal recorded `skipped`.
    pub automation_skipped: u64,
    /// When automation is next due, on the database clock, as its last
    /// probe read it.
    pub next_automation_ms: Option<i64>,
    /// The runs this worker claimed a task of or recovered an attempt of,
    /// at most [`MAX_REPORTED_RUNS`]; `runs_untracked` counts the further
    /// runs it worked on. `rflow run --target` reads their states to
    /// decide its exit status.
    pub runs: std::collections::BTreeSet<String>,
    pub runs_untracked: u64,
}

/// The most runs a [`WorkerReport`] names.
pub const MAX_REPORTED_RUNS: usize = 4096;

impl WorkerReport {
    /// Note that this worker worked on `run`.
    pub(crate) fn worked_on(&mut self, run: &str) {
        if self.runs.contains(run) {
            return;
        }
        if self.runs.len() < MAX_REPORTED_RUNS {
            self.runs.insert(run.to_owned());
        } else {
            self.runs_untracked += 1;
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunReport {
    pub status: RunStatus,
    pub exit: Exit,
    pub worker: WorkerReport,
}

#[derive(Debug)]
pub enum ExecError {
    /// An option is out of range (`slots`, `lease_ms`, labels, queues).
    Options(&'static str),
    RunNotFound(String),
    /// The run's submission did not finish; submit it again to continue it.
    RunNotSealed(String),
    /// The deployment was deactivated or activated under a new incarnation.
    Inactive,
    Engine(flow_engine::Error),
}

impl fmt::Display for ExecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Options(what) => write!(f, "invalid worker option: {what}"),
            Self::RunNotFound(run) => write!(f, "run {run} does not exist in this deployment"),
            Self::RunNotSealed(run) => {
                write!(f, "run {run} was not completely submitted; submit it again")
            }
            Self::Inactive => f.write_str("the deployment is not active under this incarnation"),
            Self::Engine(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for ExecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Engine(error) => Some(error),
            _ => None,
        }
    }
}

impl From<flow_engine::Error> for ExecError {
    fn from(error: flow_engine::Error) -> Self {
        match error {
            flow_engine::Error::Rejected(flow_model::native_task::Rejection::Inactive) => {
                Self::Inactive
            }
            other => Self::Engine(other),
        }
    }
}

/// The run's summary: one read. `None` when the run does not exist.
pub fn run_status<S: Store>(
    engine: &mut Engine<S>,
    run: &str,
) -> Result<Option<RunStatus>, ExecError> {
    let summary = loop {
        match engine.run_summary(run) {
            Err(flow_engine::Error::Store(flow_store_api::StoreError::Transient(_))) => {
                std::thread::sleep(Duration::from_millis(10));
            }
            other => break other?,
        }
    };
    Ok(summary.map(|summary| RunStatus::of(&summary)))
}

/// Run a worker until `run` is settled. The run must already be submitted.
pub fn execute<S: Store>(
    engine: &mut Engine<S>,
    programs: &dyn Programs,
    run: &str,
    options: &ExecOptions,
) -> Result<RunReport, ExecError> {
    let status = run_status(engine, run)?.ok_or_else(|| ExecError::RunNotFound(run.to_owned()))?;
    if !status.sealed {
        return Err(ExecError::RunNotSealed(run.to_owned()));
    }
    worker::reverify_inputs(engine, &options.artifacts)?;
    let (exit, status, worker) = worker::run(engine, programs, Some(run), options)?;
    Ok(RunReport {
        status: status.expect("a followed run has a status"),
        exit,
        worker,
    })
}

/// Continue an existing run: the same loop as [`execute`], which never
/// submits and never resets anything. Attempts left by a dead worker are
/// settled by the engine's recovery rule once their lease has ended.
pub fn resume<S: Store>(
    engine: &mut Engine<S>,
    programs: &dyn Programs,
    run: &str,
    options: &ExecOptions,
) -> Result<RunReport, ExecError> {
    execute(engine, programs, run, options)
}

/// Run a worker that follows no run, until `stop`, `deadline` or `idle_exit`.
pub fn serve<S: Store>(
    engine: &mut Engine<S>,
    programs: &dyn Programs,
    options: &ExecOptions,
) -> Result<WorkerReport, ExecError> {
    serve_with_exit(engine, programs, options).map(|(_, report)| report)
}

/// [`serve`], also saying why the worker returned: `stop`, `deadline`,
/// `idle_exit` or a drain ([`Exit::Drained`]).
pub fn serve_with_exit<S: Store>(
    engine: &mut Engine<S>,
    programs: &dyn Programs,
    options: &ExecOptions,
) -> Result<(Exit, WorkerReport), ExecError> {
    worker::run(engine, programs, None, options).map(|(exit, _, report)| (exit, report))
}
