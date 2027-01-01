//! Row types and state vocabularies of the v2 execution schema.
//!
//! One concept set for every backend. The strings returned by `as_str` are the
//! stored spelling; [`crate::schema`] renders its CHECK constraints from them.

use flow_model::native_task::{Fence, InvocationId, LossPolicy, OutcomeStatus};

macro_rules! vocabulary {
    ($(#[$doc:meta])* $name:ident { $($variant:ident => $text:literal),+ $(,)? }) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum $name { $($variant),+ }

        impl $name {
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];
            pub const NAMES: &'static [&'static str] = &[$($text),+];

            pub const fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $text),+ }
            }

            pub fn parse(text: &str) -> Option<Self> {
                match text { $($text => Some(Self::$variant),)+ _ => None }
            }
        }
    };
}

// The vocabularies of `crate::partitions`, `crate::orders` and `crate::limits`.
pub(crate) use vocabulary;

vocabulary! {
    /// Invocation lifecycle state. `Held` is the durable "unknown effects"
    /// state and is not terminal: dependants wait on it.
    InvocationState {
        Waiting => "waiting",
        Ready => "ready",
        Running => "running",
        Deferred => "deferred",
        RetryWait => "retry_wait",
        Succeeded => "succeeded",
        Failed => "failed",
        Skipped => "skipped",
        UpstreamFailed => "upstream_failed",
        Cancelled => "cancelled",
        Held => "held",
    }
}

impl InvocationState {
    /// Decided for dependants: a trigger rule may count this state.
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Skipped | Self::UpstreamFailed | Self::Cancelled
        )
    }

    /// Selected by claim discovery once `not_before_ms` is reached. A
    /// `deferred` invocation is claimable from its wake time: the claim is
    /// the re-entry.
    pub const fn is_claimable(self) -> bool {
        matches!(self, Self::Ready | Self::RetryWait | Self::Deferred)
    }
}

vocabulary! {
    /// `Expired` is a lost attempt whose invocation was allowed to repeat;
    /// `Held` is a lost or cancelled attempt whose effects are unknown;
    /// `Deferred` is a segment its own fenced worker ended cooperatively
    /// with a committed checkpoint.
    AttemptState {
        Running => "running",
        Succeeded => "succeeded",
        Failed => "failed",
        Expired => "expired",
        Held => "held",
        Deferred => "deferred",
    }
}

vocabulary! {
    /// `OnSuccess` and `OnFailure` are follow-up hooks: after every
    /// predecessor settled, the task runs when all succeeded (`on_success`)
    /// or when at least one failed (`on_failure`), and is `skipped`
    /// otherwise. A hook's own failure does not fail its run
    /// ([`TriggerRule::is_hook`]).
    TriggerRule {
        AllSuccess => "all_success",
        AllDone => "all_done",
        OneSuccess => "one_success",
        NoneFailed => "none_failed",
        NoneFailedMinOneSuccess => "none_failed_min_one_success",
        OnSuccess => "on_success",
        OnFailure => "on_failure",
    }
}

impl TriggerRule {
    /// A follow-up hook: its failure is its own history, not its run's
    /// outcome. A task that lists the hook in `after` makes the hook's
    /// success part of the run's success condition (it is then
    /// `upstream_failed` or `skipped`).
    pub const fn is_hook(self) -> bool {
        matches!(self, Self::OnSuccess | Self::OnFailure)
    }

    /// SQL over invocation alias `i`: the invocation is a failed hook, which
    /// does not count toward its run's outcome.
    pub const FAILED_HOOK_SQL: &'static str =
        "(i.\"state\" = 'failed' AND i.\"trigger_rule\" IN ('on_success', 'on_failure'))";
}

vocabulary! {
    /// `Asset` (reserved for asset input ports): an edge the engine
    /// derives from an asset input port; it orders, but does not count in
    /// the trigger rule. `Expansion`: an edge to the producer of an
    /// expansion, "after the producer and every child it seals": it counts
    /// as the producer until the producer succeeds and for nothing
    /// afterwards, when the `control` edges to the sealed children count.
    EdgeKind {
        Data => "data",
        Control => "control",
        Asset => "asset",
        Expansion => "expansion",
    }
}

vocabulary! {
    /// How one predecessor counts in its dependant's trigger rule:
    /// `failed` stands for `failed`, `upstream_failed` and `cancelled`, and
    /// `open` for every state that is not terminal. A first edge
    /// (`binding = 0`) stores the outcome its dependant's
    /// [`PredecessorCounts`] last counted for it (`edge.seen`).
    PredecessorOutcome {
        Open => "open",
        Succeeded => "succeeded",
        Failed => "failed",
        Skipped => "skipped",
        // Only as `edge.seen`: an edge an expansion's sealing inserted that
        // no count includes yet. The first readiness load of its dependant
        // returns it ([`crate::Dependent`]) and counts it.
        Pending => "pending",
    }
}

impl PredecessorOutcome {
    pub const fn of(state: InvocationState) -> Self {
        use InvocationState as S;
        match state {
            S::Succeeded => Self::Succeeded,
            S::Failed | S::UpstreamFailed | S::Cancelled => Self::Failed,
            S::Skipped => Self::Skipped,
            S::Waiting | S::Ready | S::Running | S::Deferred | S::RetryWait | S::Held => Self::Open,
        }
    }
}

/// What a dependant's trigger rule reads, kept on its invocation row
/// (`invocation.predecessors_*`) so that a predecessor's terminal state is
/// one counter move, not a read of every predecessor. It is the sum, over
/// the dependant's first edges, of each edge's `seen` outcome: `data` and
/// `control` edges count by outcome, an `asset` edge only orders while its
/// producer is open, an `expansion` edge counts as its producer until the
/// producer succeeds and for nothing afterwards (the `control` edges to the
/// sealed children count then), and a `pending` edge counts for nothing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PredecessorCounts {
    pub open: i64,
    pub succeeded: i64,
    pub failed: i64,
    pub skipped: i64,
    /// `asset` edges whose producer is open.
    pub ordering: i64,
}

impl PredecessorCounts {
    /// The counts of `edges`, each `(kind, outcome)`.
    pub fn of(edges: impl IntoIterator<Item = (EdgeKind, PredecessorOutcome)>) -> Self {
        let mut counts = Self::default();
        for (kind, outcome) in edges {
            counts.add(kind, outcome);
        }
        counts
    }

    pub fn add(&mut self, kind: EdgeKind, outcome: PredecessorOutcome) {
        self.shift(kind, outcome, 1);
    }

    pub fn remove(&mut self, kind: EdgeKind, outcome: PredecessorOutcome) {
        self.shift(kind, outcome, -1);
    }

    /// The counted edges (`data` and `control`).
    pub fn total(&self) -> i64 {
        self.open + self.succeeded + self.failed + self.skipped
    }

    fn shift(&mut self, kind: EdgeKind, outcome: PredecessorOutcome, by: i64) {
        use PredecessorOutcome as O;
        let slot = match (kind, outcome) {
            (_, O::Pending) => return,
            (EdgeKind::Asset, O::Open) => &mut self.ordering,
            // A producer that is no longer open orders nothing.
            (EdgeKind::Asset, _) => return,
            (EdgeKind::Expansion, O::Succeeded) => return,
            (_, O::Open) => &mut self.open,
            (_, O::Succeeded) => &mut self.succeeded,
            (_, O::Failed) => &mut self.failed,
            (_, O::Skipped) => &mut self.skipped,
        };
        *slot += by;
    }
}

vocabulary! {
    /// What an `event_outbox` row reports. One row per transition, never per replay.
    EventKind {
        Succeeded => "succeeded",
        Failed => "failed",
        RetryScheduled => "retry_scheduled",
        Skipped => "skipped",
        UpstreamFailed => "upstream_failed",
        Cancelled => "cancelled",
        Held => "held",
        Recovered => "recovered",
        // A dispatch was returned before its body started because the
        // bytes of a committed input were not available to its worker.
        InputUnavailable => "input_unavailable",
        // A dispatch ended cooperatively with a committed checkpoint; the
        // invocation waits for its wake time.
        Deferred => "deferred",
        // An accepted poll reported that its source no longer holds data
        // between its cursor and the oldest data it gave ([`crate::sources`]).
        SourceGap => "source_gap",
    }
}

vocabulary! {
    /// Where the bytes of an output value are. A representation, not a route:
    /// both are the same accepted value to every command.
    Representation {
        // In the `output` row itself.
        Inline => "inline",
        // In an artifact store, addressed by the row's content digest.
        External => "external",
    }
}

vocabulary! {
    /// What a worker found when it read the bytes of a committed output.
    InputFault {
        // The store answered that it holds no object for the digest.
        Missing => "missing",
        // The store returned bytes of another size or digest.
        Corrupt => "corrupt",
        // Value retention let the bytes go (`retention.values`); the
        // output's head and its acceptance stay.
        Expired => "expired",
    }
}

vocabulary! {
    InputFaultState {
        // Consumers of the output are not dispatched.
        Open => "open",
        // The bytes were verified present again.
        Cleared => "cleared",
    }
}

vocabulary! {
    /// What a scope names. An asset scope may carry a slice (a partition);
    /// a resource is always whole, and so is a source: the one scope a
    /// capturing task derives for the source it polls ([`crate::sources`]).
    ScopeKind {
        Asset => "asset",
        Resource => "resource",
        Source => "source",
    }
}

vocabulary! {
    /// `Reserved` belongs to a running attempt. `Held` is retained by an
    /// unresolved hold. Only these two exclude other writers.
    ReservationState {
        Reserved => "reserved",
        Held => "held",
        Released => "released",
    }
}

vocabulary! {
    /// `Admitted`: execution may have started. `Completed`: an accepted
    /// outcome exists and the admission is history that still forbids an
    /// automatic repeat. `Void`: execution is established not to have started.
    OnceState {
        Admitted => "admitted",
        Completed => "completed",
        Void => "void",
    }
}

vocabulary! {
    HoldReason {
        PriorDispatchUnresolved => "prior_dispatch_unresolved",
        CancelledAfterAdmission => "cancelled_after_admission",
        AcceptedFailure => "accepted_failure",
    }
}

vocabulary! {
    /// `Open` holds are what `recovery list` shows.
    HoldState {
        Open => "open",
        Closed => "closed",
    }
}

vocabulary! {
    ResolutionAction {
        ReconcileCompletion => "reconcile_completion",
        EstablishedNonStart => "established_non_start",
        ReleaseExclusion => "release_exclusion",
        AuthoriseRepeat => "authorise_repeat",
        Abandon => "abandon",
    }
}

vocabulary! {
    /// A duty of engine maintenance: native housekeeping claimed like a
    /// task but never a task (`flow-engine/src/maintenance.rs`).
    MaintenanceKind {
        // In stored-name order, so the enum's order is the rows' order.
        ArtifactsSweep => "artifacts.sweep",
        CatalogExport => "catalog.export",
        ContractsGenerate => "contracts.generate",
        HistoryCompact => "history.compact",
        HistoryExport => "history.export",
        LineageEmit => "lineage.emit",
        LineageImport => "lineage.import",
        RetentionAutomation => "retention.automation",
        RetentionRuns => "retention.runs",
        RetentionValues => "retention.values",
        WorkersReap => "workers.reap",
    }
}

impl MaintenanceKind {
    /// The engine has a step for this kind. A kind without one is seeded
    /// like every other but is never due and never claimed.
    pub const fn implemented(self) -> bool {
        matches!(
            self,
            Self::ArtifactsSweep
                | Self::CatalogExport
                | Self::HistoryExport
                | Self::LineageEmit
                | Self::LineageImport
                | Self::RetentionAutomation
                | Self::RetentionRuns
                | Self::RetentionValues
                | Self::WorkersReap
        )
    }

    /// The step deletes what the deployment's retention rules let go:
    /// worker registrations, runs and plan revisions, values, artifact
    /// objects, or automation records. Only these are held back while a
    /// deployment's maintenance is not automatic (the `auto-maintenance`
    /// target setting); the others only produce (`catalog.export`,
    /// `history.export`, `lineage.emit`, `lineage.import`) or have no step
    /// yet.
    pub const fn deletes(self) -> bool {
        matches!(
            self,
            Self::ArtifactsSweep
                | Self::RetentionAutomation
                | Self::RetentionRuns
                | Self::RetentionValues
                | Self::WorkersReap
        )
    }

    /// The step's work is done by the worker outside the store (it writes
    /// files elsewhere) and is reported back under the job's fence; the
    /// engine decides only whether it is due and who may claim it.
    pub const fn external(self) -> bool {
        matches!(
            self,
            Self::ArtifactsSweep
                | Self::CatalogExport
                | Self::HistoryExport
                | Self::LineageEmit
                | Self::LineageImport
        )
    }
}

vocabulary! {
    /// A removed run's tombstone. `Expiring`: removal is decided and its
    /// rows may be deleted (the schema's delete guards admit exactly
    /// those); readers answer from the tombstone. `Removed`: every row of
    /// the run is gone.
    TombstoneState {
        Expiring => "expiring",
        Removed => "removed",
    }
}

vocabulary! {
    /// How a terminal run ended: `failed` when any task failed or failed
    /// upstream, else `cancelled` when any was cancelled, else `succeeded`.
    RunOutcome {
        Cancelled => "cancelled",
        Failed => "failed",
        Succeeded => "succeeded",
    }
}

impl RunOutcome {
    /// The outcome of a run from its seal, cancel intent and invocation
    /// counts by state, as `inspect` names it, or `None` while any task can
    /// still move: `cancelled` when cancellation was requested and a task
    /// was cancelled, else `failed` when any task failed or failed
    /// upstream, else `succeeded`.
    pub fn of(
        sealed: bool,
        cancel_requested: bool,
        states: &[(InvocationState, i64)],
    ) -> Option<Self> {
        let has = |state: InvocationState| states.iter().any(|(s, n)| *s == state && *n > 0);
        if !sealed || states.iter().any(|(s, n)| *n > 0 && !s.is_terminal()) {
            return None;
        }
        Some(if cancel_requested && has(InvocationState::Cancelled) {
            Self::Cancelled
        } else if has(InvocationState::Failed) || has(InvocationState::UpstreamFailed) {
            Self::Failed
        } else {
            Self::Succeeded
        })
    }
}

vocabulary! {
    /// A run's state, as `inspect` and `runs list` name it: `active` while a
    /// task can move (`cancelling` once cancellation was requested),
    /// `blocked` when nothing moves until a hold is resolved or an input's
    /// bytes are put back, then the outcome `cancelled`, `failed` or
    /// `succeeded`; `expiring` while retention removes the run.
    RunState {
        Active => "active",
        Cancelling => "cancelling",
        Blocked => "blocked",
        Cancelled => "cancelled",
        Failed => "failed",
        Succeeded => "succeeded",
        Expiring => "expiring",
    }
}

impl RunState {
    /// The state of a run without a tombstone. `has(state)`: whether any of
    /// its tasks is in `state`; `ready_blocked`: some task is `ready` and
    /// every `ready` task waits for an input whose bytes are unavailable (an
    /// open `input_unavailable` record of that task), which moves no more
    /// than a hold does. A `waiting` task waits on an unfinished
    /// predecessor; when nothing else can move, that predecessor is held.
    /// [`crate::run_list`] renders the same rule in SQL.
    pub fn of(
        has: impl Fn(InvocationState) -> bool,
        ready_blocked: bool,
        cancel_requested: bool,
    ) -> Self {
        use InvocationState as I;
        let held = has(I::Held) || ready_blocked;
        let active = (has(I::Ready) && !ready_blocked)
            || has(I::Running)
            || has(I::Deferred)
            || has(I::RetryWait)
            || (has(I::Waiting) && !held);
        if active {
            if cancel_requested {
                Self::Cancelling
            } else {
                Self::Active
            }
        } else if held {
            Self::Blocked
        } else if cancel_requested && has(I::Cancelled) {
            // A cancellation that cancelled nothing (every task had already
            // settled) does not relabel a succeeded or failed run.
            Self::Cancelled
        } else if has(I::Failed) || has(I::UpstreamFailed) {
            Self::Failed
        } else {
            Self::Succeeded
        }
    }
}

/// The order of a run listing ([`crate::Tx::list_runs`]) and where its page
/// starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunOrder<'a> {
    /// Ascending by run key, after this key.
    Key { after: Option<&'a str> },
    /// Newest first: descending by `(created_at_ms, run)`, strictly before
    /// this position (index `run_created`, or `run_flow_created` for one
    /// flow's runs). A position is fixed when its
    /// run was created, so a page never repeats or skips a run because
    /// others were created or removed meanwhile.
    Newest { before: Option<(i64, &'a str)> },
}

/// One page of a deployment's runs: optionally of one registered flow
/// and in one state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunQuery<'a> {
    pub flow: Option<&'a str>,
    pub state: Option<RunState>,
    pub order: RunOrder<'a>,
    pub limit: u32,
}

/// A listed run and its state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedRun {
    pub run: RunRow,
    pub state: RunState,
}

vocabulary! {
    /// A recorded check's verdict over one materialization: `Pass` and
    /// `Fail` were evaluated; `Error` is a check the task reported it could
    /// not evaluate, `NotRun` one it reported nothing for. Neither of the
    /// last two is a pass.
    CheckVerdict {
        Pass => "pass",
        Fail => "fail",
        Error => "error",
        NotRun => "not_run",
    }
}

impl CheckVerdict {
    /// Whether the check was evaluated: a pass or a fail.
    pub const fn evaluated(self) -> bool {
        matches!(self, Self::Pass | Self::Fail)
    }
}

vocabulary! {
    /// The declared severity of a check: a failed `Warn` check is a
    /// warning. A verdict never decides the task's outcome.
    CheckSeverity {
        Error => "error",
        Warn => "warn",
    }
}

vocabulary! {
    /// What a retention pin holds. Only runs so far.
    PinKind {
        Run => "run",
    }
}

vocabulary! {
    /// The tables that hold a run's rows, in the order a removal deletes
    /// them: rows found through a commit id (`output`, `input_unavailable`)
    /// before the attempts that name the commit, the run row last.
    RunTable {
        Output => "output",
        InputUnavailable => "input_unavailable",
        Acceptance => "acceptance",
        Checkpoint => "checkpoint",
        Binding => "binding",
        RunLink => "run_link",
        Expansion => "expansion",
        OutputSchema => "output_schema",
        CheckResult => "check_result",
        Materialization => "materialization",
        LineageEvent => "lineage_event",
        HistoryRun => "history_run",
        // Partitions and ordering.
        RunPartition => "run_partition",
        AssetInput => "asset_input",
        OrderMember => "order_member",
        OrderDecision => "order_decision",
        // Named limits.
        LimitWaiter => "limit_waiter",
        LimitReservation => "limit_reservation",
        LimitThrottle => "limit_throttle",
        EventOutbox => "event_outbox",
        Edge => "edge",
        Reservation => "reservation",
        Hold => "hold",
        Propagation => "propagation",
        Attempt => "attempt",
        Invocation => "invocation",
        Run => "run",
    }
}

vocabulary! {
    /// `Leased` while a worker holds the job's lease; a leased job whose
    /// lease has ended is claimable again without any recovery step.
    MaintenanceState {
        Idle => "idle",
        Leased => "leased",
    }
}

vocabulary! {
    /// Whether a registered flow accepts new runs. Only `Active` exists
    /// before pruning; a `Retired` flow keeps its revision for the runs that
    /// still use it.
    FlowState {
        Active => "active",
        Retired => "retired",
    }
}

vocabulary! {
    /// A kind of desired-state resource a project applies, other than a
    /// flow (which has its own table). The engine stores a resource's
    /// document and digest; later work interprets the settings kinds.
    ResourceKind {
        Generation => "generation",
        Limit => "limit",
        Maintenance => "maintenance",
        RetentionPolicy => "retention_policy",
        RoutePolicy => "route_policy",
        WorkerProfile => "worker_profile",
    }
}

vocabulary! {
    /// How an automation's evaluations are computed. `Recovery` is a
    /// recovery evaluator over open holds (`flow-engine` `automation::recovery`).
    AutomationKind {
        Backfill => "backfill",
        Condition => "condition",
        Recovery => "recovery",
        Schedule => "schedule",
        Sensor => "sensor",
    }
}

vocabulary! {
    /// An automation's operational state. `Active` and `Paused` keep its
    /// records; the others have ended and may be removed by
    /// `retention.automation`.
    AutomationState {
        Active => "active",
        Paused => "paused",
        Retired => "retired",
        Completed => "completed",
        Cancelled => "cancelled",
    }
}

impl AutomationState {
    /// States whose automation and records are kept by the schema's guards.
    pub const LIVE: &'static [&'static str] = &["active", "paused"];

    pub const fn ended(self) -> bool {
        !matches!(self, Self::Active | Self::Paused)
    }
}

vocabulary! {
    /// A request's state: `Pending` until its run is submitted,
    /// `Dispatched` once its run exists, `Skipped` with a reason when it
    /// never runs.
    RequestState {
        Pending => "pending",
        Dispatched => "dispatched",
        Skipped => "skipped",
    }
}

vocabulary! {
    /// Why a request is skipped, or was moved without running.
    /// `HoldClosed` (a recovery evaluator's hold was resolved before its run
    /// was dispatched) is reserved for recovery evaluators.
    RequestReason {
        AlreadySucceeded => "already_succeeded",
        Cancelled => "cancelled",
        FlowRetired => "flow_retired",
        HoldClosed => "hold_closed",
        MissedDeadline => "missed_deadline",
        Operator => "operator",
        // A submission refused the request's partition selection itself
        //: final, never tried again. Each is its refusal code in
        // lower case ([`RequestReason::refusal_code`]).
        PartitionKeyInvalid => "partition_key_invalid",
        PartitionRangeUnordered => "partition_range_unordered",
        PartitionSelectionInvalid => "partition_selection_invalid",
        PartitionSelectionRequired => "partition_selection_required",
        PartitionSelectionTooLarge => "partition_selection_too_large",
        PartitionSelectionUnbounded => "partition_selection_unbounded",
        PredecessorFailed => "predecessor_failed",
        RunConflict => "run_conflict",
        RunExpired => "run_expired",
        RunLimit => "run_limit",
        // Reserved for partitions: a due tick whose
        // selection another tick covers, and a slice whose current record
        // already answers.
        SamePartition => "same_partition",
        SliceCurrent => "slice_current",
    }
}

impl RequestReason {
    /// The submission refusals of a request's partition selection itself,
    /// by code: dispatch records the request `skipped` with this reason
    /// instead of trying it again. A refusal a later state can clear (a
    /// run limit, an unregistered or retired domain, a binding to apply, an
    /// unknown dynamic key, a key past the pinned calendar) is not one.
    pub const SELECTION_REFUSALS: &'static [(&'static str, Self)] = &[
        ("PARTITION_KEY_INVALID", Self::PartitionKeyInvalid),
        ("PARTITION_RANGE_UNORDERED", Self::PartitionRangeUnordered),
        (
            "PARTITION_SELECTION_INVALID",
            Self::PartitionSelectionInvalid,
        ),
        (
            "PARTITION_SELECTION_REQUIRED",
            Self::PartitionSelectionRequired,
        ),
        (
            "PARTITION_SELECTION_TOO_LARGE",
            Self::PartitionSelectionTooLarge,
        ),
        (
            "PARTITION_SELECTION_UNBOUNDED",
            Self::PartitionSelectionUnbounded,
        ),
    ];

    /// The reason a final selection refusal `code` records.
    pub fn of_refusal(code: &str) -> Option<Self> {
        Self::SELECTION_REFUSALS
            .iter()
            .find(|(known, _)| *known == code)
            .map(|(_, reason)| *reason)
    }

    /// The refusal code of a selection-refusal reason.
    pub fn refusal_code(self) -> Option<&'static str> {
        Self::SELECTION_REFUSALS
            .iter()
            .find(|(_, reason)| *reason == self)
            .map(|(code, _)| *code)
    }
}

vocabulary! {
    /// What one evaluation of an automation decided (`automation.last_result`
    /// and `automation_evaluation.result`). `Resolved`, `NoAction` and
    /// `ResolutionRefused` (a recovery evaluator's action recorded, declined
    /// or refused by the engine) are reserved for recovery evaluators.
    EvaluationResult {
        Advanced => "advanced",
        BacklogFull => "backlog_full",
        CursorSuperseded => "cursor_superseded",
        Failed => "failed",
        MembershipUnsupported => "membership_unsupported",
        NoAction => "no_action",
        Requested => "requested",
        RequestConflict => "request_conflict",
        Resolved => "resolved",
        ResolutionRefused => "resolution_refused",
        TargetMissing => "target_missing",
        TargetRetired => "target_retired",
    }
}

/// `managed_by` of a resource no project applied.
pub const MANAGED_DIRECT: &str = "direct";

/// The one scope of a deployment-wide maintenance job.
pub const MAINTENANCE_SCOPE: &str = "deployment";

pub const LOSS_POLICY_NAMES: &[&str] = &["hold", "retry_safe"];
pub const OUTCOME_STATUS_NAMES: &[&str] = &["succeeded", "failed"];

pub const fn loss_policy_str(policy: LossPolicy) -> &'static str {
    match policy {
        LossPolicy::Hold => "hold",
        LossPolicy::RetrySafe => "retry_safe",
    }
}

pub fn parse_loss_policy(text: &str) -> Option<LossPolicy> {
    match text {
        "hold" => Some(LossPolicy::Hold),
        "retry_safe" => Some(LossPolicy::RetrySafe),
        _ => None,
    }
}

pub const fn outcome_status_str(status: OutcomeStatus) -> &'static str {
    match status {
        OutcomeStatus::Succeeded => "succeeded",
        OutcomeStatus::Failed => "failed",
    }
}

pub fn parse_outcome_status(text: &str) -> Option<OutcomeStatus> {
    match text {
        "succeeded" => Some(OutcomeStatus::Succeeded),
        "failed" => Some(OutcomeStatus::Failed),
        _ => None,
    }
}

/// The singleton deployment row. `format` is the on-disk format marker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeploymentRow {
    pub namespace: String,
    pub incarnation: String,
    pub active: bool,
    pub format: i64,
    /// Whether the deployment has named-limit rows at all, retired ones
    /// included: set with the first one and never cleared. A claim reads
    /// the limits only when it is set.
    pub limits: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerRow {
    pub incarnation: String,
    pub deployment_incarnation: String,
    pub logical_id: String,
    pub host: String,
    pub registered_at_ms: i64,
    /// The worker's current accepted capability: a `capability` row. A
    /// capability change is a new revision; claims read the current one and
    /// attempts record the one they were admitted under.
    pub capability_revision: String,
    /// Backend time at which a drain was requested. A draining worker
    /// admits nothing new; attempts it holds keep their fences.
    pub drain_requested_at_ms: Option<i64>,
    /// Backend time this incarnation was last seen: its registration, then
    /// claims and renewals, recorded at most once per resolution
    /// (`flow_engine::MaintenanceSettings`), and the worker loop's
    /// heartbeat (`flow_engine::WORKER_HEARTBEAT_MS`). What `workers.reap`
    /// and the liveness of `flow_engine::worker_live` read.
    pub last_seen_at_ms: i64,
    /// The worker named its logical slot (`rflow worker --logical-id`): a
    /// second live, admitting incarnation of the same `logical_id` is
    /// refused. Automatically named workers hold no slot.
    pub named: bool,
    /// Backend time at which this incarnation stopped admitting for good:
    /// its own exit, or a later registration of its named slot after its
    /// heartbeat expired. An exited worker admits nothing (guard 1) and is
    /// not a candidate in `tasks explain`; attempts it holds keep their
    /// fences. Not a drain: `workers.reap` does not read it.
    pub exited_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunRow {
    /// Generated at admission, or the caller's idempotency key.
    pub run: String,
    pub revision: String,
    pub parameters: String,
    pub created_at_ms: i64,
    pub deadline_at_ms: Option<i64>,
    /// Most invocations of this run that may be `running` at once.
    pub max_running: Option<i64>,
    /// Number of invocations the plan declares; the run seals at this count.
    pub tasks: i64,
    /// Claimable only once every page of the submission has committed.
    pub sealed: bool,
    pub cancel_requested_at_ms: Option<i64>,
    /// The registered flow this run was submitted as (`rflow deploy submit
    /// --flow`), or `None` for a run of a plan submitted directly. The
    /// stable rflow identity: the name a project derives for the flow.
    pub flow: Option<String>,
    /// Why the run started: canonical JSON, immutable, `None`
    /// for a run without one. `parameters` is its digest when present.
    pub context: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvocationRow {
    pub id: InvocationId,
    pub state: InvocationState,
    /// Number of dispatches so far; the fence epoch of the latest attempt.
    pub epoch: i64,
    /// Retry budget consumed by accepted failures.
    pub retries_used: i64,
    /// Time the invocation became, or becomes, eligible. Claim order key.
    pub not_before_ms: i64,
    pub deadline_at_ms: Option<i64>,
    pub attempt_timeout_ms: Option<i64>,
    pub definition: String,
    pub inputs: String,
    pub output_contract: String,
    /// Canonical declared output slots; `output_contract` is its digest.
    pub output_slots: String,
    pub loss_policy: LossPolicy,
    pub queue: String,
    pub trigger_rule: TriggerRule,
    /// Canonical retry policy, absent when no retry is configured.
    pub retry: Option<String>,
    /// Why a terminal state without an accepted success was reached.
    pub failure: Option<String>,
    pub cancel_requested: bool,
    /// Canonical declared write scopes (`[]` when none), fixed at submission.
    pub writes: String,
    /// Every asset scope of `writes` is a once-only target.
    pub once: bool,
    /// Canonical eligibility declarations of the task (`{}` when none):
    /// required capability facts and plan-declared task groups. Fixed at
    /// submission; guards 5 and 6 read it with the current policy.
    pub placement: String,
    /// Codec contract of the checkpoint this task may defer with. `None`:
    /// the task cannot defer. Fixed at submission.
    pub checkpoint: Option<String>,
    /// Canonical asset declarations of the task (`{}` when none): which
    /// output slot materializes which asset, and the checks over them.
    /// Fixed at submission; the completion records from it.
    pub assets: String,
    /// Canonical gate of the task (`{}` when none): guard 9's
    /// expression, relation, response, unit kind and resolved previous
    /// position. Fixed at submission.
    pub gate: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeRow {
    pub run: String,
    pub task: String,
    pub predecessor: String,
    pub kind: EdgeKind,
    /// Producer output slot bound by a data edge.
    pub slot: Option<String>,
    /// Consumer parameter bound by a data edge.
    pub parameter: Option<String>,
    pub optional: bool,
    /// Ordinal of this edge among the task's edges from one predecessor:
    /// 0, or 1, 2, ... for further parameters bound to the same producer.
    pub binding: i64,
    /// On a first edge (`binding = 0`), the predecessor's outcome as the
    /// task's [`PredecessorCounts`] count it; it moves only with them
    /// ([`crate::Mutation::CountPredecessors`]). Further bindings keep the
    /// value they were inserted with and are never read.
    pub seen: PredecessorOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptRow {
    pub id: String,
    pub invocation: InvocationId,
    pub epoch: i64,
    pub worker_incarnation: String,
    pub deployment_incarnation: String,
    pub state: AttemptState,
    pub lease_until_ms: i64,
    pub started_at_ms: i64,
    pub ended_at_ms: Option<i64>,
    /// Replay key of the completion that ended this attempt.
    pub commit: Option<String>,
    pub status: Option<OutcomeStatus>,
    pub outcome: Option<String>,
    pub failure_class: Option<String>,
    /// Bounded worker diagnostics. Never decides an outcome.
    pub report: Vec<u8>,
    /// Canonical record of what admitted this dispatch: the worker's
    /// capability revision, the policy generation and revision, and the
    /// owned domain with its generation. Policy edits never revoke it.
    pub placement: String,
}

impl AttemptRow {
    pub fn fence(&self, namespace: &str) -> Fence {
        Fence {
            deployment: flow_model::native_task::Deployment {
                namespace: namespace.to_owned(),
                incarnation: self.deployment_incarnation.clone(),
            },
            invocation: self.invocation.clone(),
            worker_incarnation: self.worker_incarnation.clone(),
            attempt: self.id.clone(),
            epoch: self.epoch,
        }
    }
}

/// The one outcome of an invocation that dependants and readers bind to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcceptanceRow {
    pub commit: String,
    pub invocation: InvocationId,
    pub epoch: i64,
    pub attempt: String,
    pub status: OutcomeStatus,
    pub outcome: String,
    pub accepted_at_ms: i64,
}

/// One asset materialization: the value an accepted success stored in
/// the slot its plan declares for the asset. Written in the acceptance's
/// transaction; immutable. `digest` and `size` are the value's, kept here
/// so the history outlives value retention; exports publish the keyed
/// version ID of `digest`, never the digest itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaterializationRow {
    pub commit: String,
    pub asset: String,
    /// The partition key; `None` for the whole asset.
    pub partition: Option<String>,
    pub run: String,
    pub task: String,
    pub epoch: i64,
    pub attempt: String,
    pub slot: String,
    pub size: i64,
    pub digest: String,
    pub accepted_at_ms: i64,
    /// A stored value, or accepted evidence that the slice is
    /// intentionally empty (`slot` is `""` and `size` 0).
    pub coverage: crate::partitions::Coverage,
    /// The slice's order in its domain (a time window's start
    /// in seconds, a member's ordinal), 0 for the whole asset.
    pub order_key: i64,
}

/// One check verdict over the materialization `(commit, asset,
/// partition)` of the same acceptance. Immutable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckResultRow {
    pub commit: String,
    /// The check's name as the plan declares it.
    pub check: String,
    pub asset: String,
    pub partition: Option<String>,
    pub run: String,
    pub task: String,
    pub severity: CheckSeverity,
    pub verdict: CheckVerdict,
    pub accepted_at_ms: i64,
}

/// One observed schema: the field names and types an encoded
/// `arrow/1` value states in its IPC schema message, or the dtype of an
/// `npy/1` value, as canonical JSON `body`. Stored once per `digest` (the
/// digest of the body) and shared by every output that has it; immutable.
/// Holds names and types, never a value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedSchemaRow {
    pub digest: String,
    /// `arrow/1` or `npy/1`.
    pub format: String,
    pub body: String,
}

/// The observed schema of one accepted output, written in its
/// acceptance's transaction: which schema, and the counts the encoded
/// value's metadata states (an Arrow value's rows, an npy value's shape).
/// Immutable; deleted with its run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputSchemaRow {
    pub commit: String,
    pub slot: String,
    pub run: String,
    pub task: String,
    /// [`ObservedSchemaRow::digest`].
    pub schema: String,
    /// The rows an `arrow/1` value's record batches state; `None` for npy.
    pub rows: Option<i64>,
    /// An `npy/1` value's shape as a JSON array (`[2,3]`); `None` for Arrow.
    pub shape: Option<String>,
}

/// Bytes in an artifact store: which store, and the content address there.
/// The store is named by its identity, never by a path or an endpoint.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ArtifactRef {
    /// Identity of the artifact store (`ArtifactStore::identity`).
    pub store: String,
    /// `sha256:<hex>` of the bytes; the address in the store.
    pub digest: String,
    pub size: i64,
}

/// One output value of an accepted success.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputRow {
    pub commit: String,
    pub slot: String,
    pub codec_contract: String,
    pub representation: Representation,
    /// The artifact store holding an external value; absent when inline.
    pub store: Option<String>,
    /// The value itself when inline; empty when external.
    pub bytes: Vec<u8>,
    /// Size and content digest of the encoded value, whatever its representation.
    pub size: i64,
    pub digest: String,
    /// When value retention let the value go: an inline value's bytes are
    /// then empty, an external value's object is no longer named by this
    /// row. Cleared by a restore.
    pub expired_at_ms: Option<i64>,
}

impl OutputRow {
    /// The reference of an external value.
    pub fn artifact(&self) -> Option<ArtifactRef> {
        self.head().artifact()
    }

    pub fn head(&self) -> OutputHead {
        OutputHead {
            commit: self.commit.clone(),
            slot: self.slot.clone(),
            codec_contract: self.codec_contract.clone(),
            representation: self.representation,
            store: self.store.clone(),
            size: self.size,
            digest: self.digest.clone(),
            expired_at_ms: self.expired_at_ms,
        }
    }
}

/// An output row without its value: what a decision or a passive reader needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputHead {
    pub commit: String,
    pub slot: String,
    pub codec_contract: String,
    pub representation: Representation,
    pub store: Option<String>,
    pub size: i64,
    pub digest: String,
    pub expired_at_ms: Option<i64>,
}

impl OutputHead {
    pub fn artifact(&self) -> Option<ArtifactRef> {
        match (self.representation, &self.store) {
            (Representation::External, Some(store)) => Some(ArtifactRef {
                store: store.clone(),
                digest: self.digest.clone(),
                size: self.size,
            }),
            _ => None,
        }
    }
}

/// The checkpoint one dispatch committed when it deferred. Immutable: a
/// later deferral of the same invocation is a new row at its own epoch, and
/// every re-entry receives the row of the greatest epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointRow {
    pub run: String,
    pub task: String,
    /// The dispatch that committed it.
    pub epoch: i64,
    /// Replay key of the deferral.
    pub commit: String,
    pub codec_contract: String,
    pub representation: Representation,
    /// The artifact store holding an external checkpoint; absent when inline.
    pub store: Option<String>,
    /// The encoded checkpoint when inline; empty when external.
    pub bytes: Vec<u8>,
    pub size: i64,
    pub digest: String,
    /// The delay the body asked for and the wake time the backend clock
    /// made of it at commit.
    pub delay_ms: i64,
    pub wake_at_ms: i64,
    pub committed_at_ms: i64,
}

impl CheckpointRow {
    /// The reference of an external checkpoint.
    pub fn artifact(&self) -> Option<ArtifactRef> {
        match (self.representation, &self.store) {
            (Representation::External, Some(store)) => Some(ArtifactRef {
                store: store.clone(),
                digest: self.digest.clone(),
                size: self.size,
            }),
            _ => None,
        }
    }
}

/// The recorded condition "the bytes of this committed output were found
/// unavailable". One row per output; it is opened by a fenced worker that
/// could not read the bytes and cleared only by a recorded verification.
/// It never changes the output or its acceptance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InputUnavailableRow {
    pub commit: String,
    pub slot: String,
    pub state: InputFaultState,
    pub fault: InputFault,
    /// The consumer dispatch that last reported it.
    pub run: String,
    pub task: String,
    pub epoch: i64,
    pub reported_at_ms: i64,
    /// Number of reports so far.
    pub reports: i64,
    pub cleared_at_ms: Option<i64>,
    /// For an `expired` record: the project generation of the value
    /// retention policy that let the value go. Absent for every other fault.
    pub policy_generation: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventRow {
    pub run: String,
    pub task: String,
    pub epoch: i64,
    pub kind: EventKind,
    pub commit: Option<String>,
    pub at_ms: i64,
}

/// Durable "evaluate the dependants of this task" work. `after` is the last
/// dependant already examined.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PropagationRow {
    pub run: String,
    pub task: String,
    pub after: Option<String>,
}

/// A named thing admission is serialised or remembered on. `slice` is empty
/// for a whole asset and for every resource.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ScopeKey {
    pub kind: ScopeKind,
    pub name: String,
    pub slice: String,
}

impl ScopeKey {
    /// Same kind and name, and either side is whole or the slices are equal.
    pub fn overlaps(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.name == other.name
            && (self.slice.is_empty() || other.slice.is_empty() || self.slice == other.slice)
    }
}

/// Write exclusion of one scope by one dispatch of one invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReservationRow {
    pub run: String,
    pub task: String,
    pub epoch: i64,
    pub scope: ScopeKey,
    /// The scope generation this reservation took.
    pub generation: i64,
    pub state: ReservationState,
}

/// The durable memory that execution against a once-only target may have
/// started. Keyed by the target alone: it survives its run, attempt and worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnceRow {
    /// An asset scope.
    pub scope: ScopeKey,
    pub run: String,
    pub task: String,
    /// The dispatch that last consumed the admission.
    pub epoch: i64,
    pub state: OnceState,
    /// One recorded operator permission to dispatch the owner again.
    pub repeat_authorised: bool,
    pub admitted_at_ms: i64,
}

/// One per `held` invocation and epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HoldRow {
    pub run: String,
    pub task: String,
    pub epoch: i64,
    pub reason: HoldReason,
    /// The accepted failure that caused an `accepted_failure` hold.
    pub commit: Option<String>,
    pub opened_at_ms: i64,
    pub state: HoldState,
}

/// One recorded operator action on a hold. At most one per action and hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolutionRow {
    pub run: String,
    pub task: String,
    pub epoch: i64,
    pub action: ResolutionAction,
    pub actor: String,
    pub explanation: String,
    /// Digest of the operator's assessment evidence.
    pub evidence: Option<String>,
    /// The completion a reconciliation accepted.
    pub commit: Option<String>,
    /// Canonical affected scopes with their new generations.
    pub scopes: String,
    /// Digest of the canonical audit record; identifies an exact replay.
    pub digest: String,
    pub at_ms: i64,
}

/// One accepted capability document. Content-addressed: the revision is the
/// digest of the document, so the row never changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapabilityRow {
    pub revision: String,
    /// Canonical JSON, bounded by the engine.
    pub document: String,
}

/// One published routing policy. The current policy is the one with the
/// greatest generation; publications never change an earlier row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyRow {
    pub generation: i64,
    /// Digest of the whole policy, groups included.
    pub revision: String,
    /// Canonical JSON of routes, requirements, strictness and domains.
    pub document: String,
    pub published_at_ms: i64,
}

/// One task group of a published policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskGroupRow {
    /// The policy generation this membership belongs to.
    pub policy: i64,
    pub name: String,
    /// Canonical JSON array of member task names, ascending.
    pub tasks: String,
    /// Canonical JSON array of child group names, ascending.
    pub children: String,
}

/// The current owner of an owned scheduling domain. Also the shape of one
/// `domain_generation` history row. `owner` is `None` while unassigned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DomainRow {
    pub name: String,
    /// Strictly increases with every assignment or release.
    pub generation: i64,
    /// Worker incarnation that admits the domain's tasks.
    pub owner: Option<String>,
    pub changed_at_ms: i64,
}

/// The link of a run to the run it re-executes (a linked rerun). Written in
/// the first page of the linked run's submission and never changed: the
/// decision stored here is the one every later page of that submission uses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunLinkRow {
    pub run: String,
    /// The parent run, in the same deployment.
    pub parent: String,
    /// Canonical JSON of the request: seeds and closure flags.
    pub request: String,
    /// Canonical JSON of the per-task decision the engine took.
    pub decision: Vec<u8>,
}

/// The sealed expansion of one producer: the children its accepted success
/// created, written once in the transaction that accepted it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpansionRow {
    pub run: String,
    /// The task whose accepted success sealed the children.
    pub producer: String,
    /// The plan's template the children are invocations of.
    pub template: String,
    /// The commit of the accepted success.
    pub commit: String,
    pub children: i64,
    /// Canonical JSON `{KEY: CHILD TASK}`, ascending by key.
    pub manifest: String,
    pub sealed_at_ms: i64,
}

/// An invocation of a linked run that binds the accepted outcome of its
/// parent's invocation instead of running: `commit` names that acceptance.
/// Readers of the run's predecessors see the bound acceptance as the
/// invocation's own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindingRow {
    pub run: String,
    pub task: String,
    /// The run whose acceptance is bound (the parent, or an earlier ancestor
    /// when the parent itself bound it).
    pub source_run: String,
    pub commit: String,
}

/// One maintenance duty: updated in place, never deleted. `epoch` fences
/// every claim as an attempt's epoch does; `cursor` is where the next
/// bounded step continues.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaintenanceJobRow {
    pub kind: MaintenanceKind,
    pub scope: String,
    pub state: MaintenanceState,
    /// Strictly increases with every claim; 0 before the first.
    pub epoch: i64,
    /// The worker incarnation holding the lease, while `Leased`.
    pub owner: Option<String>,
    pub lease_until_ms: Option<i64>,
    /// Backend time from which the job may be claimed.
    pub due_at_ms: i64,
    pub cursor: Option<String>,
    /// Backend time of the last completed step.
    pub last_success_at_ms: Option<i64>,
    /// Items the last completed step removed or produced.
    pub last_items: i64,
    /// Items every completed step together removed or produced.
    pub total_items: i64,
    pub last_error: Option<String>,
    pub changed_at_ms: i64,
}

impl MaintenanceJobRow {
    /// The row a new deployment starts with: due at once, never claimed.
    pub fn initial(kind: MaintenanceKind, now_ms: i64) -> Self {
        Self {
            kind,
            scope: MAINTENANCE_SCOPE.to_owned(),
            state: MaintenanceState::Idle,
            epoch: 0,
            owner: None,
            lease_until_ms: None,
            due_at_ms: now_ms,
            cursor: None,
            last_success_at_ms: None,
            last_items: 0,
            total_items: 0,
            last_error: None,
            changed_at_ms: now_ms,
        }
    }
}

/// The small indexed summary a removed run leaves (`run_tombstone`). Its
/// run identifier is never reused: a submission of it answers
/// `RUN_EXPIRED`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunTombstoneRow {
    pub run: String,
    pub flow: Option<String>,
    pub revision: String,
    pub outcome: RunOutcome,
    pub tasks: i64,
    pub created_at_ms: i64,
    pub finished_at_ms: i64,
    /// The keep rule under which the run became removable.
    pub rule: String,
    /// `changed_generation` of the `retention_policy` resource applied.
    pub policy_generation: i64,
    pub decided_at_ms: i64,
    pub state: TombstoneState,
    pub removed_at_ms: Option<i64>,
    /// The history batch holding the run's events (history export).
    pub archive_batch: Option<String>,
}

vocabulary! {
    /// An unreferenced artifact object on its way out (`artifacts.sweep`).
    /// `Condemned`: no output names the digest and the object is older
    /// than the orphan grace; a completion that names it is told to store
    /// it again. `Deleting`: a later sweep pass decided the removal; the
    /// object may already be gone. `Deleted`: the object is gone; the row
    /// stays one grace so a late completion is told to store again.
    CondemnedState {
        Condemned => "condemned",
        Deleted => "deleted",
        Deleting => "deleting",
    }
}

/// One object of one artifact store that the orphan sweep is removing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CondemnedRow {
    pub store: String,
    pub digest: String,
    pub size: i64,
    pub state: CondemnedState,
    pub condemned_at_ms: i64,
    pub changed_at_ms: i64,
}

/// One output of one accepted outcome of a run, as value retention sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunValue {
    pub task: String,
    /// The dispatch whose outcome was accepted.
    pub epoch: i64,
    pub accepted_at_ms: i64,
    /// The producing invocation's stored write scopes (`invocation.writes`).
    pub writes: String,
    pub output: OutputHead,
    /// Whether the output is an asset materialization, and if so whether it
    /// is its asset's (and partition's) current one: no materialization of
    /// the same asset and partition was accepted after it. `None` for an
    /// output that materializes no asset.
    pub materialization: Option<bool>,
    /// An unfinished run without a tombstone pinned this output as a
    /// `bound` asset input (`asset_input`): its admission's inputs, which
    /// every later dispatch of that invocation reads.
    pub consumed: bool,
    /// A consumer of the asset has not consumed this materialization yet
    /// ([`crate::consumers`]): it is pending for it or admitted to an
    /// unfinished dispatch.
    pub unconsumed: bool,
}

/// A plan revision no run row and no flow names, with what is left of
/// its use: the tombstones of removed runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanCandidate {
    pub revision: String,
    /// The flow of its newest removed run, when that run had one.
    pub flow: Option<String>,
    /// When its newest removed run finished.
    pub last_finished_at_ms: i64,
}

/// An operator's retention pin: the item is kept whatever the rules say.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionPinRow {
    pub kind: PinKind,
    pub name: String,
    pub reason: Option<String>,
    pub pinned_at_ms: i64,
}

/// What retention needs to know about one run without a tombstone: every
/// fact a guard or a keep rule reads, from one load.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionFacts {
    pub run: RunRow,
    /// Invocation count per state, ascending by state, positive only.
    pub states: Vec<(InvocationState, i64)>,
    /// The time of the run's last event, else its creation time.
    pub finished_at_ms: i64,
    pub open_holds: i64,
    /// Reservations in `reserved` or `held`.
    pub active_reservations: i64,
    pub pin: Option<RetentionPinRow>,
    /// Runs without a tombstone that link to this run as their parent or
    /// bind one of its accepted outcomes.
    pub linked_runs: i64,
    /// The acknowledged history run batch holding the run's manifest
    /// (`history_run`); `None` until one does.
    pub archive_batch: Option<String>,
    /// The run's terminal OpenLineage event is in an acknowledged lineage
    /// batch (`lineage_event.last`): the emitter has nothing more of it.
    pub lineage_emitted: bool,
    /// An automation names the run as its latest evaluator run
    /// (`automation.evaluation_run`).
    pub automation_evaluator: bool,
    /// Slices whose current record (the newest
    /// `materialization` of `(asset, partition_key)` by `(accepted_at_ms,
    /// commit_id)`) is one of the run's.
    pub current_records: i64,
    /// `asset_input` rows of other unfinished runs bound to a
    /// commit of this run (`source_run`).
    pub pending_consumers: i64,
    /// The run's materializations a consumer has not consumed yet
    /// ([`crate::consumers`]).
    pub unconsumed: i64,
}

/// One applied project plan: append-only; the greatest generation is the
/// deployment's current project state. `document` is the applied plan
/// without its document bodies (which are stored as plan revisions and
/// policy generations).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectRevisionRow {
    pub generation: i64,
    pub project: String,
    pub plan_digest: String,
    pub desired_digest: String,
    pub document: String,
    pub actor: Option<String>,
    pub source_ref: Option<String>,
    pub applied_at_ms: i64,
}

/// A registered flow: the plan revision new runs of it use.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowRow {
    pub name: String,
    pub revision: String,
    pub state: FlowState,
    /// `project:<name>` or [`MANAGED_DIRECT`].
    pub managed_by: String,
    /// Digest of the flow's effective values (`flow_engine::project`).
    pub digest: String,
    /// The effective values with their origins, canonical JSON.
    pub document: String,
    /// The project generation that last changed this row.
    pub changed_generation: i64,
}

/// One desired-state resource of kind [`ResourceKind`] and name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceRow {
    pub kind: ResourceKind,
    pub name: String,
    pub digest: String,
    /// The effective values with their origins, canonical JSON. Opaque to
    /// the store; forward compatible readers ignore what they do not know.
    pub document: String,
    pub managed_by: String,
    pub changed_generation: i64,
}

/// A named automation: its definition and operational state.
/// `name`, `kind`, `flow` and `pinned_revision` never change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutomationRow {
    /// A valid key of at most 63 bytes.
    pub name: String,
    pub kind: AutomationKind,
    /// The target flow; `None` for a sensor whose requests name flows.
    pub flow: Option<String>,
    pub state: AutomationState,
    /// Digest of `document`.
    pub digest: String,
    /// The definition with its origins, canonical JSON.
    pub document: String,
    /// `project:<name>` or [`MANAGED_DIRECT`].
    pub managed_by: String,
    /// The project generation that last changed this row (0: never).
    pub changed_generation: i64,
    /// The plan revision a backfill pinned; `None` for every other kind.
    pub pinned_revision: Option<String>,
    pub cursor: Option<String>,
    /// The cursor's revision: increased by every change of `cursor`.
    pub revision: i64,
    /// The number of the latest evaluation.
    pub evaluation: i64,
    /// A sensor's latest evaluator run.
    pub evaluation_run: Option<String>,
    /// Database time it is next due; `None`: never.
    pub due_at_ms: Option<i64>,
    pub paused_at_ms: Option<i64>,
    pub last_evaluated_at_ms: Option<i64>,
    pub last_result: Option<EvaluationResult>,
    pub changed_at_ms: i64,
}

/// One request of an automation, by `(automation, key)`: the dedup record
/// of its key and, once dispatched, the link to its run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutomationRequestRow {
    pub automation: String,
    /// A valid key of at most 64 bytes.
    pub key: String,
    pub flow: String,
    /// The run context document, canonical JSON.
    pub context: String,
    /// Digest of `context`: the run's `parameters`.
    pub payload_digest: String,
    /// The evaluation that produced it.
    pub evaluation: i64,
    /// A backfill member's ordinal.
    pub member: Option<i64>,
    pub created_at_ms: i64,
    pub state: RequestState,
    pub reason: Option<RequestReason>,
    pub not_before_ms: i64,
    /// The run, present exactly while `dispatched`.
    pub run: Option<String>,
    /// The flow revision dispatched.
    pub revision: Option<String>,
    pub dispatched_at_ms: Option<i64>,
    /// The run's outcome, once it finished.
    pub outcome: Option<RunOutcome>,
    pub finished_at_ms: Option<i64>,
}

/// The mutable part of a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestUpdate {
    pub state: RequestState,
    pub reason: Option<RequestReason>,
    pub not_before_ms: i64,
    pub run: Option<String>,
    pub revision: Option<String>,
    pub dispatched_at_ms: Option<i64>,
    pub outcome: Option<RunOutcome>,
    pub finished_at_ms: Option<i64>,
}

impl AutomationRequestRow {
    pub fn update(&self) -> RequestUpdate {
        RequestUpdate {
            state: self.state,
            reason: self.reason,
            not_before_ms: self.not_before_ms,
            run: self.run.clone(),
            revision: self.revision.clone(),
            dispatched_at_ms: self.dispatched_at_ms,
            outcome: self.outcome,
            finished_at_ms: self.finished_at_ms,
        }
    }

    pub fn apply(&mut self, set: RequestUpdate) {
        self.state = set.state;
        self.reason = set.reason;
        self.not_before_ms = set.not_before_ms;
        self.run = set.run;
        self.revision = set.revision;
        self.dispatched_at_ms = set.dispatched_at_ms;
        self.outcome = set.outcome;
        self.finished_at_ms = set.finished_at_ms;
    }
}

/// One evaluation that decided something. Immutable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutomationEvaluationRow {
    pub automation: String,
    pub evaluation: i64,
    pub at_ms: i64,
    pub result: EvaluationResult,
    pub revision_before: i64,
    pub revision_after: i64,
    /// Requests it produced.
    pub requests: i64,
    /// The cut it read, canonical JSON.
    pub cut: Option<String>,
    /// Its decisions with their reasons, bounded canonical JSON.
    pub explanation: String,
    /// The evaluator run of a sensor evaluation.
    pub run: Option<String>,
}

/// One key of a backfill's listed membership, by ordinal. Immutable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutomationMemberRow {
    pub automation: String,
    pub ordinal: i64,
    pub key: String,
}

/// A finished run of a flow with no request of an automation (the run
/// condition's anti-join).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinishedRun {
    pub run: RunRow,
    pub outcome: RunOutcome,
    /// The time of the run's last event, else its creation time.
    pub finished_at_ms: i64,
}
