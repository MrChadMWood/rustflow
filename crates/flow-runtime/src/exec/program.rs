//! What a worker runs: programs, one attempt's inputs, its outcome and the
//! stop signal a body must obey.

use flow_engine::limits::Held;
use flow_engine::partition::RunSelection;
use flow_engine::{BodyStarted, OutputSlices, PlanSpec, ReportedCheck, SlotContract};
use flow_model::native_lifecycle::{AttemptReport, redact_failure};
use flow_model::native_task::Fence;
use flow_store_api::partitions::{AssetInputState, SliceWindow};
use flow_store_api::{EdgeKind, InvocationState};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// The clock of an attempt's local bounds: a worker schedules lease
/// renewals on it and checks the local end of each lease, the attempt
/// timeout and the stop before the deadline against it. The default is the
/// monotonic clock.
///
/// [`LeaseClock::manual`] is a test control: it stands still until
/// [`LeaseClock::advance`], so a case that keeps a body running across many
/// leases, or stops one at its timeout or deadline, does not depend on how
/// promptly a loaded host schedules the worker. Polling and the stall guard
/// stay on the monotonic clock, and a child-process body is not driven by it.
#[derive(Debug, Clone, Default)]
pub struct LeaseClock(Option<Arc<ManualClock>>);

#[derive(Debug)]
struct ManualClock {
    base: Instant,
    advanced_nanos: AtomicU64,
}

impl LeaseClock {
    /// A clock that reads the monotonic clock at its creation until advanced.
    pub fn manual() -> Self {
        Self(Some(Arc::new(ManualClock {
            base: Instant::now(),
            advanced_nanos: AtomicU64::new(0),
        })))
    }

    /// Move a manual clock forward. Panics on the monotonic clock.
    pub fn advance(&self, by: Duration) {
        let manual = self.0.as_ref().expect("only a manual lease clock advances");
        let nanos = u64::try_from(by.as_nanos()).unwrap_or(u64::MAX);
        manual.advanced_nanos.fetch_add(nanos, Ordering::SeqCst);
    }

    pub(crate) fn is_manual(&self) -> bool {
        self.0.is_some()
    }

    pub fn now(&self) -> Instant {
        match &self.0 {
            None => Instant::now(),
            Some(manual) => {
                manual.base + Duration::from_nanos(manual.advanced_nanos.load(Ordering::SeqCst))
            }
        }
    }
}

/// The single output slot of a task that returns one value.
pub const RETURN_SLOT: &str = "return";

/// Failure classes the worker itself reports. A retry policy classifies them
/// like any class a body returns.
pub mod class {
    /// The body raised, or returned a value the program cannot encode.
    pub const TASK: &str = "task";
    /// The body asked to be retried.
    pub const RETRYABLE: &str = "retryable";
    /// The body raised `rflow.Throttled`: the engine's
    /// `flow_engine::limits::FAILURE_THROTTLED`.
    pub const THROTTLED: &str = flow_engine::limits::FAILURE_THROTTLED;
    /// The per-attempt timeout elapsed and the body was stopped.
    pub const TIMEOUT: &str = "timeout";
    /// The absolute deadline was about to pass and the body was stopped.
    pub const DEADLINE: &str = flow_engine::decide::FAILURE_DEADLINE;
    /// The child ended without a well-formed reply.
    pub const CHILD_PROTOCOL: &str = "child_protocol";
    /// A required input had no accepted value. The body did not start.
    pub const INPUT_UNAVAILABLE: &str = "input_unavailable";
    /// A returned value could not be made durable in the artifact store.
    /// Nothing was committed.
    pub const ARTIFACT_STORE: &str = "artifact_store";
    /// The committed checkpoint of a re-entry could not be read. The body
    /// did not start.
    pub const CHECKPOINT_UNAVAILABLE: &str = "checkpoint_unavailable";
    /// The body asked to defer and the deployment refused: the task declares
    /// no checkpoint, the request is malformed, or the wake would not come
    /// before the task's deadline.
    pub const DEFERRAL_REFUSED: &str = "deferral_refused";
    /// The plan's program could not be loaded. The body did not start.
    pub const PROGRAM_UNAVAILABLE: &str = "program_unavailable";
    /// The child process could not be started. The body did not start.
    pub const LAUNCH: &str = "launch";
    /// A returned value has no encoding under its slot's codec, or a task
    /// with named outputs did not return exactly those slots.
    pub const OUTPUT_CODEC: &str = "output_codec";
    /// An accepted input could not be decoded by its codec. The body did
    /// not start.
    pub const INPUT_CODEC: &str = "input_codec";
    /// A pickle or custom codec without the worker's trust policy. The body
    /// did not start.
    pub const CODEC_UNTRUSTED: &str = "codec_untrusted";
    /// A resource the task binds (`@task(resources=...)`) could not be
    /// opened. Its factories are user code, so effects may exist; the body
    /// did not run and nothing was written.
    pub const RESOURCE_SETUP: &str = "resource_setup";
    /// The body ended but a resource could not be closed. No output was
    /// written; effects of the body may exist.
    pub const RESOURCE_CLEANUP: &str = "resource_cleanup";
    /// A resource could not be opened and an already-open one could not be
    /// closed.
    pub const RESOURCE_SETUP_AND_CLEANUP: &str = "resource_setup_and_cleanup";
}

/// One edge of the attempt as pinned at admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputValue {
    pub predecessor: String,
    pub kind: EdgeKind,
    /// The parameter a data edge binds. `None` for a control edge.
    pub parameter: Option<String>,
    pub slot: Option<String>,
    pub optional: bool,
    /// The codec contract of the accepted output `value` holds, as its
    /// `output` row records it.
    pub codec: Option<String>,
    /// The predecessor's state when the attempt was admitted.
    pub state: InvocationState,
    /// The predecessor's accepted output bytes for `slot`, read and verified
    /// by the worker whether they were inline or external. `None` for a
    /// control edge, and for an optional data edge whose predecessor did not
    /// succeed: the parameter then receives the program's "no value".
    pub value: Option<Vec<u8>>,
}

/// One pinned slice of an asset input port (guard 8's pin), with its
/// value when it is `bound`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AssetInputValue {
    /// The task parameter the port fills.
    pub parameter: String,
    pub asset: String,
    /// `""` for an unpartitioned asset.
    pub key: String,
    pub window: Option<SliceWindow>,
    /// `bound` (a value), `empty` (intentionally empty: delivered as
    /// absent), `missing` (admitted under `missing: allow`) or
    /// `out_of_range`.
    pub state: AssetInputState,
    /// The codec contract of `value`, as its `output` row records it.
    pub codec: Option<String>,
    /// The bytes of a `bound` slice, read and verified by the worker.
    pub value: Option<Vec<u8>>,
}

/// One admitted attempt, ready to run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Attempt {
    pub fence: Fence,
    /// Accepted failures of this invocation before this attempt.
    pub retries_used: i64,
    /// Every edge, ordered by predecessor task.
    pub inputs: Vec<InputValue>,
    /// The declared output slots.
    pub outputs: Vec<SlotContract>,
    /// Whether the task declares a checkpoint, and so may return
    /// [`Outcome::Deferred`].
    pub resumable: bool,
    /// The latest committed checkpoint of this invocation, read and
    /// verified by the worker. `None` on a dispatch that no deferral
    /// preceded; never `None` after one.
    pub checkpoint: Option<Vec<u8>>,
    /// The run's context document (`run.context`, canonical JSON), or
    /// `None` for a run without one.
    pub context: Option<String>,
    /// The registered flow the run was submitted as, or `None` for a run of
    /// a plan submitted directly.
    pub flow: Option<String>,
    /// Every pinned asset input slice, in port then key order.
    pub asset_inputs: Vec<AssetInputValue>,
    /// The requested slices of each partitioned output: a keyed slot's
    /// instances are `SLOT@KEY` for these keys (any key of the domain on a
    /// `reported` port).
    pub output_slices: Vec<OutputSlices>,
    /// The run's resolved selection, for a run that pins partition domains:
    /// what `partition_keys` reads in any task of the run.
    pub selection: Option<Arc<RunSelection>>,
    /// The named limits the dispatch holds a slot of, each with how the
    /// body may pace itself by it (`rflow.local.limit`).
    pub limits: Vec<Held>,
    /// The source a capturing task polls, with the revision and cursor
    /// its claim read (`flow_engine::sources::Grant`).
    pub source: Option<flow_engine::sources::Grant>,
    /// What each consumer port receives: its consumer, operation identity
    /// and versions, in delivery order (their values are the bound
    /// `asset_inputs` of the same parameter, in the same order).
    pub consumers: Vec<flow_engine::consumers::Delivery>,
}

impl Attempt {
    pub fn run(&self) -> &str {
        &self.fence.invocation.run
    }

    pub fn task(&self) -> &str {
        &self.fence.invocation.task
    }
}

/// What a body produced. The worker adds the fence, the commit id and each
/// slot's declared codec contract. The report is stored with the attempt and
/// never decides an outcome (the worker reads only its `limits`, for the
/// pacing its envelope reports); failure text in it must already be redacted
/// ([`worker_note`] and `flow_model::native_lifecycle::redact_failure`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Succeeded {
        /// `(slot, bytes)`: each value encoded once. The worker stores a
        /// small one inline and a large one in its artifact store.
        outputs: Vec<(String, Vec<u8>)>,
        report: AttemptReport,
        /// The verdicts the body reported for the checks its plan declares
        /// over its assets (`flow_engine::assets`); empty otherwise.
        checks: Vec<ReportedCheck>,
        /// The slot instances (`SLOT` or `SLOT@KEY`) the body reported
        /// intentionally empty (`rflow.local.EMPTY`): asset slices recorded
        /// with `coverage = empty` and no value.
        empty: Vec<String>,
        /// What a capturing task's body reported of its poll
        /// (`flow_engine::sources`); `None` for any other task.
        capture: Option<flow_engine::sources::Capture>,
        /// The children a producer's result declares (`super::expansion`);
        /// `None` for any other task.
        expanded: Option<flow_engine::expansion::Expanded>,
    },
    Failed {
        class: String,
        body_started: BodyStarted,
        report: AttemptReport,
    },
    /// The body reports that the service it calls throttled it
    /// (`rflow.Throttled`): a failure of class [`class::THROTTLED`] that
    /// asks not to run again before `retry_after_ms`. A dispatch that
    /// holds limits waits by their `on-throttle` policies and spends no
    /// retry; any other needs the task's own `retry`.
    Throttled {
        retry_after_ms: Option<u64>,
        report: AttemptReport,
    },
    /// A cooperative end of a task that declares a checkpoint: commit the
    /// checkpoint and dispatch the body again, with it, no earlier than
    /// `delay_ms` from the commit on the deployment's clock. The worker
    /// stores a small checkpoint inline and a large one in its artifact
    /// store. Not an outcome of the task: nothing is accepted and no retry
    /// is spent.
    Deferred {
        delay_ms: u32,
        checkpoint: Vec<u8>,
        report: AttemptReport,
    },
    /// An evaluator task's success (a sensor's body): its result is
    /// the evaluation the completion applies, not an output.
    Evaluated {
        evaluation: flow_engine::Evaluation,
        report: AttemptReport,
    },
    /// The body stopped because [`Stop::reason`] told it to. `Timeout` and
    /// `Deadline` are recorded as failures of those classes; after
    /// `LeaseLost` or `Interrupted` nothing is completed.
    Stopped(StopReason),
    /// The attempt's lease ended before its body started: the worker ran
    /// no task code and started no process for it, and releases the
    /// attempt unstarted. Only the worker reports it, never a program.
    LeaseEndedBeforeStart,
}

impl Outcome {
    /// Success with one value in the `return` slot.
    pub fn value(bytes: impl Into<Vec<u8>>) -> Self {
        Self::Succeeded {
            outputs: vec![(RETURN_SLOT.to_owned(), bytes.into())],
            report: AttemptReport::default(),
            checks: Vec::new(),
            empty: Vec::new(),
            capture: None,
            expanded: None,
        }
    }

    /// A failure of the body itself.
    pub fn failed(class: &str) -> Self {
        Self::Failed {
            class: class.to_owned(),
            body_started: BodyStarted::Yes,
            report: AttemptReport::default(),
        }
    }

    /// A failure established before the body could start.
    pub fn not_started(class: &str, why: &str) -> Self {
        Self::Failed {
            class: class.to_owned(),
            body_started: BodyStarted::No,
            report: worker_note(why),
        }
    }
}

/// A report carrying only the worker's own explanation of a failure.
pub fn worker_note(why: &str) -> AttemptReport {
    AttemptReport {
        failure_message: Some(redact_failure("flow.Worker", why)),
        ..AttemptReport::default()
    }
}

/// Why a running body must stop now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopReason {
    /// The per-attempt timeout elapsed.
    Timeout,
    /// The absolute deadline is about to pass.
    Deadline,
    /// The fence is no longer current (cancellation, recovery by another
    /// worker, a new incarnation) or the lease could not be renewed in time.
    /// Nothing this attempt returns will be accepted.
    LeaseLost,
    /// The worker itself is stopping.
    Interrupted,
}

const LEASE_LOST: u8 = 1;
const INTERRUPTED: u8 = 2;

#[derive(Debug)]
struct StopState {
    flag: AtomicU8,
    deadline: Option<Instant>,
    timeout: Option<Instant>,
    /// The local end of the attempt's lease, in nanoseconds after `base`
    /// (0: no lease). Moved forward by each renewal; once it passes the
    /// body stops even if the worker's coordinator cannot run, so no body
    /// outlives a lease its worker failed to renew.
    base: Instant,
    lease_end: AtomicU64,
    /// The clock `lease_end` is on.
    lease_clock: LeaseClock,
}

/// The stop signal of one attempt. Cheap to poll and to clone.
#[derive(Debug, Clone)]
pub struct Stop(Arc<StopState>);

impl Stop {
    pub(crate) fn new(
        deadline: Option<Instant>,
        timeout: Option<Instant>,
        lease_clock: LeaseClock,
    ) -> Self {
        Self(Arc::new(StopState {
            flag: AtomicU8::new(0),
            deadline,
            timeout,
            base: lease_clock.now(),
            lease_end: AtomicU64::new(0),
            lease_clock,
        }))
    }

    /// The attempt's lease is live until `until` on the lease clock.
    pub(crate) fn lease_until(&self, until: Instant) {
        let nanos = until.saturating_duration_since(self.0.base).as_nanos();
        let nanos = u64::try_from(nanos).unwrap_or(u64::MAX).max(1);
        self.0.lease_end.store(nanos, Ordering::SeqCst);
    }

    /// The local end of the attempt's lease on the worker's [`LeaseClock`];
    /// each renewal moves it forward. `None` before the first lease.
    pub fn lease_end(&self) -> Option<Instant> {
        match self.0.lease_end.load(Ordering::SeqCst) {
            0 => None,
            nanos => self
                .0
                .base
                .checked_add(std::time::Duration::from_nanos(nanos)),
        }
    }

    /// A signal that never fires, for running a program outside a worker.
    pub fn never() -> Self {
        Self::new(None, None, LeaseClock::default())
    }

    pub(crate) fn lease_lost(&self) {
        // Losing the fence outranks an interruption: nothing can be completed.
        self.0.flag.store(LEASE_LOST, Ordering::SeqCst);
    }

    pub(crate) fn interrupt(&self) {
        let _ = self
            .0
            .flag
            .compare_exchange(0, INTERRUPTED, Ordering::SeqCst, Ordering::SeqCst);
    }

    /// `Some` once the body must stop. Bodies poll this; the child launcher
    /// kills the process group when it turns `Some`.
    pub fn reason(&self) -> Option<StopReason> {
        match self.0.flag.load(Ordering::SeqCst) {
            LEASE_LOST => return Some(StopReason::LeaseLost),
            INTERRUPTED => return Some(StopReason::Interrupted),
            _ => {}
        }
        let now = self.0.lease_clock.now();
        let passed = |at: Option<Instant>| at.is_some_and(|at| now >= at);
        // The deadline outranks the local lease end: a body first polled
        // after both is still stopped at its deadline, and the store decides
        // whether that report is accepted. Its lease never outlives the
        // deadline, so a lease that ended earlier stays a lost lease there.
        if passed(self.0.deadline) {
            return Some(StopReason::Deadline);
        }
        if self.lease_end().is_some_and(|end| now >= end) {
            return Some(StopReason::LeaseLost);
        }
        passed(self.0.timeout).then_some(StopReason::Timeout)
    }

    /// The earliest clock bound, so a waiting body need not poll faster than
    /// its own tick to honour it.
    pub fn next_bound(&self) -> Option<Instant> {
        [self.0.deadline, self.0.timeout, self.lease_end()]
            .into_iter()
            .flatten()
            .min()
    }
}

/// The bodies of one plan revision.
pub trait Program: Send + Sync {
    /// Run one attempt body. Called on a slot thread, outside any
    /// transaction, possibly concurrently for different attempts. Must
    /// return [`Outcome::Stopped`] soon after `stop.reason()` becomes `Some`.
    fn run(&self, attempt: &Attempt, stop: &Stop) -> Outcome;
}

impl<F> Program for F
where
    F: Fn(&Attempt, &Stop) -> Outcome + Send + Sync,
{
    fn run(&self, attempt: &Attempt, stop: &Stop) -> Outcome {
        self(attempt, stop)
    }
}

/// Turns a stored plan into its program. Called once per revision a worker
/// meets, on the coordinator thread.
pub trait Programs {
    fn load(&self, plan: &PlanSpec) -> Result<Arc<dyn Program>, String>;
}

impl<F> Programs for F
where
    F: Fn(&PlanSpec) -> Result<Arc<dyn Program>, String>,
{
    fn load(&self, plan: &PlanSpec) -> Result<Arc<dyn Program>, String> {
        self(plan)
    }
}

/// One program for every plan: tests and embedders that run a single plan.
pub struct Fixed(pub Arc<dyn Program>);

impl Programs for Fixed {
    fn load(&self, _: &PlanSpec) -> Result<Arc<dyn Program>, String> {
        Ok(self.0.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn a_body_stops_when_its_lease_ends_without_renewal() {
        let stop = Stop::never();
        assert_eq!(stop.reason(), None);
        let until = Instant::now() + Duration::from_millis(40);
        stop.lease_until(until);
        assert_eq!(stop.next_bound(), Some(until));
        assert_eq!(stop.reason(), None);
        // A renewal moves the end forward.
        let renewed = Instant::now() + Duration::from_millis(80);
        stop.lease_until(renewed);
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(stop.reason(), None);
        std::thread::sleep(Duration::from_millis(40));
        assert_eq!(stop.reason(), Some(StopReason::LeaseLost));
    }

    #[test]
    fn a_manual_lease_clock_ends_a_lease_only_when_advanced() {
        let clock = LeaseClock::manual();
        let stop = Stop::new(None, None, clock.clone());
        let until = clock.now() + Duration::from_millis(40);
        stop.lease_until(until);
        assert_eq!(stop.lease_end(), Some(until));
        std::thread::sleep(Duration::from_millis(60));
        assert_eq!(stop.reason(), None);
        clock.advance(Duration::from_millis(39));
        assert_eq!(stop.reason(), None);
        clock.advance(Duration::from_millis(1));
        assert_eq!(stop.reason(), Some(StopReason::LeaseLost));
    }

    #[test]
    fn a_manual_clock_reaches_the_timeout_and_the_deadline_only_when_advanced() {
        let clock = LeaseClock::manual();
        let timeout = Stop::new(
            None,
            Some(clock.now() + Duration::from_millis(40)),
            clock.clone(),
        );
        let deadline = Stop::new(
            Some(clock.now() + Duration::from_millis(80)),
            None,
            clock.clone(),
        );
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!((timeout.reason(), deadline.reason()), (None, None));
        clock.advance(Duration::from_millis(40));
        assert_eq!(timeout.reason(), Some(StopReason::Timeout));
        assert_eq!(deadline.reason(), None);
        clock.advance(Duration::from_millis(40));
        assert_eq!(deadline.reason(), Some(StopReason::Deadline));
    }
}
