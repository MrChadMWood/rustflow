//! The transactional row interface every backend implements.
//!
//! A command is `begin` -> one or two `load_*` calls -> a pure decision in
//! `flow-engine` -> one `apply` -> `commit`. Backends never decide; they
//! lock, load and write exactly what they are told. See `ARCHITECTURE.md` in
//! this crate for the lock order and isolation rules that are part of this
//! contract.

use crate::rows::*;
use flow_model::native_task::{Fence, InvocationId, OutcomeStatus};
use std::fmt;

#[derive(Debug)]
pub enum StoreError {
    /// The database is not a v2 deployment. `found` names what is there.
    Format {
        found: String,
    },
    /// A stored value violates the schema's own vocabulary or shape.
    Corrupt(String),
    /// A mutation's expectation did not hold or a key already exists. The
    /// engine only issues mutations it derived from rows loaded under lock,
    /// so this means a broken lock order or a defect, never ordinary contention.
    Conflict(String),
    /// Lock timeout, deadlock or serialization failure. Nothing was written;
    /// the whole command may be run again from `begin`.
    Transient(String),
    /// The database refused this credential the statement (PostgreSQL
    /// SQLSTATE 42501, insufficient privilege): nothing was written, and
    /// repeating the command with the same login cannot succeed. The text is
    /// the server's message, which names the table or schema.
    Denied(String),
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Format { found } => write!(
                f,
                "unsupported store format: found {found}, this build reads only execution format {}",
                crate::schema::FORMAT
            ),
            Self::Corrupt(what) => write!(f, "stored execution state is invalid: {what}"),
            Self::Conflict(what) => write!(f, "store mutation precondition failed: {what}"),
            Self::Transient(what) => write!(f, "store busy, command may be retried: {what}"),
            Self::Denied(what) => write!(f, "the database refused this login: {what}"),
            Self::Backend(_) => f.write_str("store backend operation failed"),
        }
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Backend(source) => Some(source.as_ref()),
            _ => None,
        }
    }
}

pub type StoreResult<T> = std::result::Result<T, StoreError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Intent {
    /// Loads only. `apply` is a contract violation and `commit` only ends the snapshot.
    Read,
    /// SQLite: `BEGIN IMMEDIATE`. PostgreSQL: READ COMMITTED with row locks.
    Write,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitOutcome {
    Committed,
    /// The backend cannot tell whether the commit took effect (for example a
    /// connection lost during COMMIT). The caller resolves by identity, with
    /// `load_attempt_by_commit`; it must never assume a rollback.
    Unknown,
}

pub trait Store {
    type Tx<'a>: Tx
    where
        Self: 'a;

    /// Dropping the transaction without `commit` rolls it back.
    fn begin(&mut self, intent: Intent) -> StoreResult<Self::Tx<'_>>;

    /// Start a commit group: until [`Store::commit_group`], the
    /// transactions this handle begins share one durable commit. Each is
    /// still atomic on its own: its `commit` keeps exactly what it applied
    /// and dropping it rolls back exactly that, as without a group, and a
    /// later transaction of the group reads what an earlier one kept. What
    /// the group kept becomes durable, and visible to other handles, only
    /// at `commit_group`, all together or not at all; a handle dropped (a
    /// process that stops) before then loses the whole group, as a crash
    /// before its first commit would.
    ///
    /// Answers `false` when this backend does not group: every transaction
    /// then commits on its own, exactly as without a group, and
    /// `commit_group` has nothing to do. Only a backend whose writers
    /// already hold one lock for the whole deployment may group (SQLite's
    /// writer lock, `ARCHITECTURE.md`): one that takes row locks in the
    /// canonical order would hold a command's locks into the next
    /// command's, and break that order. The caller keeps a group short and
    /// bounded, because the group holds the writer lock from its first
    /// write to `commit_group`.
    fn group(&mut self) -> StoreResult<bool> {
        Ok(false)
    }

    /// Make the open group durable, or nothing when none is open or it wrote
    /// nothing. `Unknown` when the backend cannot tell whether it took
    /// effect: every transaction of the group is then undecided together,
    /// and the caller resolves each by identity, as after an unknown
    /// commit of its own.
    fn commit_group(&mut self) -> StoreResult<CommitOutcome> {
        Ok(CommitOutcome::Committed)
    }

    /// Roll the open group back and end it, as closing the handle would:
    /// nothing of it is ever durable.
    fn abandon_group(&mut self) -> StoreResult<()> {
        Ok(())
    }
}

/// Position in claim order: `(not_before_ms, run, task)` ascending.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ClaimCursor {
    pub not_before_ms: i64,
    pub run: String,
    pub task: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimSelector {
    pub worker_incarnation: String,
    /// Queues this worker serves. Empty means every queue.
    pub queues: Vec<String>,
    /// Load exactly this invocation, whatever its state (targeted claim, explain).
    pub only: Option<InvocationId>,
    /// Resume discovery strictly after this position.
    pub after: Option<ClaimCursor>,
    /// The store time discovery compares `not_before_ms` with; `None` is
    /// the transaction's own `now_ms`. A test clock sets it to the time
    /// its commands see.
    pub due_by_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Predecessor {
    pub edge: EdgeRow,
    pub state: InvocationState,
    /// The predecessor's accepted outcome: its own, or, for an invocation
    /// of a linked run bound by a `binding` row, the bound one.
    pub acceptance: Option<AcceptanceRow>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimContext {
    pub now_ms: i64,
    pub deployment: DeploymentRow,
    /// The selector's worker, when registered at all.
    pub worker: Option<WorkerRow>,
    pub run: RunRow,
    pub invocation: InvocationRow,
    /// Every edge of the invocation, ordered by predecessor task.
    pub predecessors: Vec<Predecessor>,
    /// Invocations of the run currently `running`.
    pub run_running: i64,
    /// What guards 10 and 12 read. A backend returns it empty; the engine
    /// fills it from [`Tx::load_scopes`] for an invocation that declares scopes.
    pub scopes: ScopeContext,
    /// What guard 8 reads. A backend returns it empty; the engine fills it
    /// from [`Tx::load_inputs`] for an invocation with data edges.
    pub inputs: InputContext,
    /// What guards 5 and 6 read. A backend returns it empty; the engine fills
    /// it from [`Tx::load_capability`], [`Tx::load_policy`] and
    /// [`Tx::load_domains`] once per claim transaction.
    pub placement: PlacementContext,
    /// The checkpoint a re-entry receives: the one of the greatest epoch. A
    /// backend returns `None`; the engine fills it from
    /// [`Tx::load_checkpoint`] for an invocation that declares a checkpoint.
    pub checkpoint: Option<CheckpointRow>,
    /// What guard 7 reads of the active-run limit of the run's flow. A
    /// backend returns `None`; the engine fills it from
    /// [`Tx::load_run_admission`] for a run of a flow that has a limit.
    pub run_limit: Option<RunLimitContext>,
    /// What guard 9 reads. A backend returns it empty; the engine fills it
    /// from [`Tx::load_gate`] and [`Tx::load_asset_records`] for an
    /// invocation whose `gate` is not `{}`.
    pub gate: crate::orders::GateEvidence,
    /// What guard 8 reads of asset input ports. A backend returns it
    /// empty; the engine fills it from [`Tx::load_asset_inputs`] (pins of
    /// an earlier admission) or [`Tx::load_slice_records`] (a first
    /// admission) for an invocation whose partition document has inputs.
    pub asset_inputs: crate::partitions::AssetInputContext,
    /// What guard 7 reads of named limits. A backend returns it empty; the
    /// engine fills it ([`crate::limits::LimitEvidence`]).
    pub limits: crate::limits::LimitEvidence,
    /// What guard 8 reads of consumer ports. A backend returns it empty;
    /// the engine fills it ([`crate::consumers::ConsumerContext`]) for an
    /// invocation whose partition document declares consumer ports.
    pub consumers: crate::consumers::ConsumerContext,
}

/// The active-run limit of a run's flow and the run's place under it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunLimitContext {
    pub flow: String,
    /// The applied `max-active-runs` of the flow.
    pub max_active: i64,
    /// `None`: another transaction is deciding an admission of this flow
    /// right now (the claim does not wait for it).
    pub admission: Option<RunAdmission>,
}

/// What [`Tx::load_flow_usage`] counts for one flow: what a plan that
/// retires the flow reports, never an input to a decision.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FlowUsage {
    /// Runs of the flow that are unsealed, or with an invocation in a state
    /// that is not terminal.
    pub unfinished_runs: i64,
    /// Open recovery holds of the flow's runs.
    pub open_holds: i64,
    /// Once-only admissions the flow's runs own that are neither completed
    /// nor void.
    pub once_admissions: i64,
    /// `ready` invocations of the flow's runs that carry a
    /// gate (`invocation.gate` is not `{}`), which guard 9 may be parking.
    pub gate_waiting: i64,
}

/// What [`Tx::load_run_admission`] counts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RunAdmission {
    /// Active runs of the flow, other than the run asked about, that have
    /// started (hold an attempt) or come before it in creation order
    /// (`created_at_ms`, then run key). Without a run: every active run.
    /// A run is active while its submission is unfinished and not
    /// cancelled, or while an invocation is in a state that is not
    /// terminal (waiting, ready, running, deferred, waiting to retry,
    /// held).
    pub ahead: i64,
    /// Whether the run asked about holds an attempt.
    pub started: bool,
}

/// The output rows, without their values, and the unavailability records of
/// a set of accepted commits.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InputContext {
    /// Every output of the commits, ordered by `(commit, slot)`.
    pub outputs: Vec<OutputHead>,
    /// Every unavailability record of those outputs, in any state, ordered
    /// by `(commit, slot)`.
    pub unavailable: Vec<InputUnavailableRow>,
}

impl InputContext {
    pub fn output(&self, commit: &str, slot: &str) -> Option<&OutputHead> {
        self.outputs
            .iter()
            .find(|head| head.commit == commit && head.slot == slot)
    }

    /// The open unavailability record of an output.
    pub fn open(&self, commit: &str, slot: &str) -> Option<&InputUnavailableRow> {
        self.unavailable.iter().find(|row| {
            row.commit == commit && row.slot == slot && row.state == InputFaultState::Open
        })
    }
}

/// The current policy head with its task groups.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PolicyHead {
    pub policy: PolicyRow,
    /// Ordered by name.
    pub groups: Vec<TaskGroupRow>,
}

/// The accepted placement rows a claim decides eligibility and ownership with.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PlacementContext {
    /// The document of the worker's current capability revision.
    pub capability: Option<String>,
    /// `None` when no policy was ever published: the implicit policy that
    /// covers everything (shared mode).
    pub policy: Option<PolicyHead>,
    /// Every owned domain row, ordered by name.
    pub domains: Vec<DomainRow>,
}

/// The head of a deployment's applied project state: every registered flow
/// and resource, and the last applied project revision without its document.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProjectState {
    /// `None` before the first apply; its `document` is empty here.
    pub head: Option<ProjectRevisionRow>,
    /// Ordered by name.
    pub flows: Vec<FlowRow>,
    /// Ordered by `(kind, name)`.
    pub resources: Vec<ResourceRow>,
}

/// Most once admissions a backend returns for one scope key, ascending by
/// slice, so the admission of the key itself is always among them.
pub const SCOPE_PAGE: usize = 256;

/// The protection rows that overlap a set of scope keys.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScopeContext {
    /// Another transaction holds one of the scope locks; nothing was loaded.
    pub contended: bool,
    /// Current generation of each distinct `(kind, name)` of the keys, in order.
    pub generations: Vec<(ScopeKind, String, i64)>,
    /// Every `reserved` or `held` reservation overlapping a key.
    pub reservations: Vec<ReservationRow>,
    /// Every once admission overlapping an asset key, in any state.
    pub once: Vec<OnceRow>,
}

/// A hold with everything recorded against it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HoldDetail {
    pub hold: HoldRow,
    /// Reservations of the held dispatch, in any state, ordered by scope.
    pub reservations: Vec<ReservationRow>,
    /// Ordered by action.
    pub resolutions: Vec<ResolutionRow>,
    /// The limit slots the held dispatch still holds: its active limit
    /// reservations at the hold's epoch, ordered by limit.
    pub limits: Vec<crate::limits::LimitReservationRow>,
}

/// A waiting invocation with what its trigger rule reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dependent {
    pub invocation: InvocationRow,
    /// Its stored predecessor counts.
    pub counts: PredecessorCounts,
    /// The first edges (`binding = 0`) the load examined, ordered by
    /// predecessor: the one from the predecessor that names the load (a
    /// completion's task, a propagation row's task), or every one for
    /// [`Tx::load_waiting`]. The per-predecessor loads therefore read one
    /// edge per dependant, whatever its number of predecessors.
    pub edges: Vec<DependentEdge>,
}

/// One first edge of a [`Dependent`] with its predecessor's current state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DependentEdge {
    pub predecessor: String,
    pub kind: EdgeKind,
    /// What the dependant's counts count for it (`edge.seen`).
    pub seen: PredecessorOutcome,
    /// The predecessor's state, read after the dependant's lock.
    pub state: InvocationState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Dependents {
    /// Every `waiting` direct successor, ordered by task.
    Loaded(Vec<Dependent>),
    /// More direct successors than the requested bound; none were loaded or locked.
    Deferred,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletionContext {
    pub now_ms: i64,
    pub deployment: DeploymentRow,
    pub run: Option<RunRow>,
    pub invocation: Option<InvocationRow>,
    /// The attempt named by the fence's attempt id, whatever its state.
    pub attempt: Option<AttemptRow>,
    /// The attempt already ended by the requested commit id, if any.
    pub prior: Option<AttemptRow>,
    pub dependents: Dependents,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettleContext {
    pub now_ms: i64,
    pub deployment: DeploymentRow,
    pub run: Option<RunRow>,
    pub invocation: Option<InvocationRow>,
    /// The attempt at the invocation's current epoch, if it was ever dispatched.
    pub attempt: Option<AttemptRow>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubmitContext {
    pub now_ms: i64,
    pub deployment: DeploymentRow,
    pub run: Option<RunRow>,
    /// Invocations of the run already stored.
    pub submitted: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunPage {
    pub now_ms: i64,
    pub deployment: DeploymentRow,
    pub run: Option<RunRow>,
    /// Invocations in task order with the attempt at their current epoch.
    pub tasks: Vec<(InvocationRow, Option<AttemptRow>)>,
}

/// A run and how many of its invocations are in each state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunSummary {
    pub run: RunRow,
    /// States that occur, ascending by state, each with a positive count.
    pub states: Vec<(InvocationState, i64)>,
    /// How many of the `failed` invocations are follow-up hooks
    /// ([`crate::TriggerRule::is_hook`]), whose failure is not the run's.
    pub failed_hooks: i64,
}

impl RunSummary {
    /// `states` without the failed hooks: what decides the run's outcome
    /// ([`crate::RunOutcome::of`], [`crate::RunState::of`]). A failed hook is
    /// terminal, so leaving it out never makes unfinished work look settled.
    pub fn outcome_states(&self) -> Vec<(InvocationState, i64)> {
        self.states
            .iter()
            .map(|&(state, count)| match state {
                InvocationState::Failed => (state, count - self.failed_hooks),
                _ => (state, count),
            })
            .filter(|(_, count)| *count > 0)
            .collect()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PropagationPage {
    pub row: PropagationRow,
    /// The `waiting` ones among the examined successors.
    pub dependents: Vec<Dependent>,
    /// Last examined successor when more remain; `None` when the row is drained.
    pub next: Option<String>,
    /// Another transaction moved this row's cursor (or drained it) after it
    /// was read: that transaction evaluated these successors, so the page
    /// names none and nothing is to be written. The next step reads again.
    pub moved: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitingPage {
    pub dependents: Vec<Dependent>,
    pub next: Option<InvocationId>,
}

/// New values of every mutable invocation column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvocationUpdate {
    pub state: InvocationState,
    pub epoch: i64,
    pub retries_used: i64,
    pub not_before_ms: i64,
    pub failure: Option<String>,
    pub cancel_requested: bool,
}

impl InvocationUpdate {
    /// Start from the row's current values.
    pub fn of(row: &InvocationRow) -> Self {
        Self {
            state: row.state,
            epoch: row.epoch,
            retries_used: row.retries_used,
            not_before_ms: row.not_before_ms,
            failure: row.failure.clone(),
            cancel_requested: row.cancel_requested,
        }
    }
}

/// New values of every mutable attempt column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptUpdate {
    pub state: AttemptState,
    pub lease_until_ms: i64,
    pub ended_at_ms: Option<i64>,
    pub commit: Option<String>,
    pub status: Option<OutcomeStatus>,
    pub outcome: Option<String>,
    pub failure_class: Option<String>,
    pub report: Vec<u8>,
}

impl AttemptUpdate {
    pub fn of(row: &AttemptRow) -> Self {
        Self {
            state: row.state,
            lease_until_ms: row.lease_until_ms,
            ended_at_ms: row.ended_at_ms,
            commit: row.commit.clone(),
            status: row.status,
            outcome: row.outcome.clone(),
            failure_class: row.failure_class.clone(),
            report: row.report.clone(),
        }
    }
}

/// A typed write. Inserts fail with [`StoreError::Conflict`] on an existing
/// key unless stated otherwise; updates fail with it unless exactly one row
/// matches the stated expectation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mutation {
    /// Expects the stored incarnation; replaces incarnation and active flag.
    SetDeployment {
        expect_incarnation: String,
        incarnation: String,
        active: bool,
    },
    /// Appends to the incarnation history.
    InsertIncarnation {
        incarnation: String,
        at_ms: i64,
    },
    /// No effect when the revision already holds the identical document.
    InsertPlan {
        revision: String,
        document: Vec<u8>,
    },
    InsertRun(RunRow),
    /// Expects the run unsealed.
    SealRun {
        run: String,
    },
    /// Expects no cancellation intent yet.
    RequestRunCancel {
        run: String,
        at_ms: i64,
    },
    /// Inserts the invocation with zero [`PredecessorCounts`].
    InsertInvocation(InvocationRow),
    InsertEdge(EdgeRow),
    /// Record what a task's trigger rule counts: each named first edge
    /// (`binding = 0`, from the predecessor task named) of `(run, task)`
    /// takes its `seen` outcome and the invocation takes `counts`.
    /// Expects the invocation's stored counts to be `expect` and every
    /// named edge to exist. Written only under the task's own row lock
    /// (it is the command's invocation or a locked dependant), so the
    /// edge rows need no lock of their own.
    CountPredecessors {
        run: String,
        task: String,
        expect: PredecessorCounts,
        counts: PredecessorCounts,
        seen: Vec<(String, PredecessorOutcome)>,
    },
    InsertWorker(WorkerRow),
    /// No effect when the revision already holds the identical document.
    InsertCapability(CapabilityRow),
    /// Expects the worker's stored capability revision.
    SetWorkerCapability {
        incarnation: String,
        expect_revision: String,
        revision: String,
    },
    InsertPolicy(PolicyRow),
    InsertTaskGroup(TaskGroupRow),
    /// With `expect_generation` `None` inserts the domain row; otherwise
    /// replaces it, expecting the stored generation.
    PutDomain {
        expect_generation: Option<i64>,
        row: DomainRow,
    },
    /// Appends to the domain's generation history.
    InsertDomainGeneration(DomainRow),
    /// Sets `drain_requested_at_ms`. Expects the worker without a drain request.
    DrainWorker {
        incarnation: String,
        at_ms: i64,
    },
    /// Sets `exited_at_ms`. No effect when the worker is absent or has
    /// already exited.
    ExitWorker {
        incarnation: String,
        at_ms: i64,
    },
    /// Raises `last_seen_at_ms` to `at_ms`. No effect when the worker is
    /// absent or was already seen at or after `at_ms`.
    TouchWorker {
        incarnation: String,
        at_ms: i64,
    },
    /// Deletes one worker registration. Expects the row; the schema's guard
    /// refuses (as [`StoreError::Conflict`]) a worker that an attempt names
    /// or that owns a domain.
    DeleteWorker {
        incarnation: String,
    },
    /// Replaces every mutable column of a maintenance job, expecting its
    /// stored epoch.
    UpdateMaintenanceJob {
        expect_epoch: i64,
        row: MaintenanceJobRow,
    },
    UpdateInvocation {
        id: InvocationId,
        expect_state: InvocationState,
        expect_epoch: i64,
        set: InvocationUpdate,
    },
    InsertAttempt(AttemptRow),
    UpdateAttempt {
        attempt: String,
        expect_state: AttemptState,
        set: AttemptUpdate,
    },
    InsertAcceptance(AcceptanceRow),
    InsertOutput(OutputRow),
    /// One materialization of an accepted success. Never replaced.
    InsertMaterialization(MaterializationRow),
    /// One check verdict of an accepted success. Never replaced.
    InsertCheckResult(CheckResultRow),
    /// One observed schema, stored once per digest: inserted when absent,
    /// kept when the same digest already holds the same body, refused when
    /// it holds another.
    InsertObservedSchema(ObservedSchemaRow),
    /// The observed schema of one accepted output. Never replaced.
    InsertOutputSchema(OutputSchemaRow),
    /// The checkpoint of a deferral. Never replaced.
    InsertCheckpoint(CheckpointRow),
    /// Insert, or replace every mutable column of, the unavailability
    /// record of an output.
    PutInputUnavailable(InputUnavailableRow),
    InsertEvent(EventRow),
    /// Insert, or replace the cursor of, the propagation row of `(run, task)`.
    PutPropagation(PropagationRow),
    /// No effect when absent.
    DeletePropagation {
        run: String,
        task: String,
    },
    /// Sets the generation of a scope anchor, creating it when absent.
    PutScopeGeneration {
        kind: ScopeKind,
        name: String,
        generation: i64,
    },
    InsertReservation(ReservationRow),
    /// Every reservation of the dispatch that is not `released` takes
    /// `state`. No effect when there is none.
    SetReservations {
        run: String,
        task: String,
        epoch: i64,
        state: ReservationState,
    },
    /// Insert, or replace every mutable column of, the admission of a target.
    PutOnce(OnceRow),
    InsertHold(HoldRow),
    /// Expects the hold `open`.
    CloseHold {
        run: String,
        task: String,
        epoch: i64,
    },
    InsertResolution(ResolutionRow),
    /// The link of a linked run; written with its first submission page.
    InsertRunLink(RunLinkRow),
    /// The sealed expansion of a producer; written with the acceptance of
    /// its success and the children's invocations. Fails on an existing one.
    /// Adds its `children` to the run's `tasks`: the run's task count is
    /// its invocations.
    InsertExpansion(ExpansionRow),
    /// One applied project plan. Fails on an existing generation or plan
    /// digest.
    InsertProjectRevision(ProjectRevisionRow),
    /// With `expect_generation` `None` inserts the flow; otherwise replaces
    /// every mutable column, expecting the stored `changed_generation`.
    PutFlow {
        expect_generation: Option<i64>,
        row: FlowRow,
    },
    /// As [`Mutation::PutFlow`], for the resource `(kind, name)`.
    PutResource {
        expect_generation: Option<i64>,
        row: ResourceRow,
    },
    /// One bound invocation of a linked run.
    InsertBinding(BindingRow),
    /// The tombstone of a run whose removal is decided, in state
    /// `expiring`. Fails on an existing tombstone.
    InsertTombstone(RunTombstoneRow),
    /// Expects the tombstone `expiring`; sets `removed` and the time.
    SetTombstoneRemoved {
        run: String,
        at_ms: i64,
    },
    /// Deletes at most `limit` rows of `run` from `table`, in key order. No
    /// effect when none is left. The schema's guard refuses (as
    /// [`StoreError::Conflict`]) unless the run's tombstone is `expiring`.
    DeleteRunRows {
        run: String,
        table: RunTable,
        limit: u32,
    },
    /// Insert, or replace the reason and time of, a retention pin.
    PutPin(RetentionPinRow),
    /// No effect when absent.
    DeletePin {
        kind: PinKind,
        name: String,
    },
    /// Value retention lets an output's value go: sets `expired_at_ms` and
    /// empties inline bytes. Fails unless the output exists unexpired.
    ExpireOutput {
        commit: String,
        slot: String,
        at_ms: i64,
    },
    /// A restore of an expired output: clears `expired_at_ms` and puts the
    /// inline bytes back (empty for an external value). Fails unless the
    /// output exists expired.
    RestoreOutput {
        commit: String,
        slot: String,
        bytes: Vec<u8>,
    },
    /// Insert or replace the sweep row of `(store, digest)`.
    PutCondemned(CondemnedRow),
    /// No effect when absent.
    DeleteCondemned {
        store: String,
        digest: String,
    },
    /// Remove a plan revision. The schema's guard refuses (as
    /// [`StoreError::Conflict`]) while a run, a flow or a backfill
    /// (`automation.pinned_revision`) names it.
    DeletePlan {
        revision: String,
    },
    /// A new automation. Fails on an existing name.
    InsertAutomation(AutomationRow),
    /// Replaces every mutable column of the automation `row.name`,
    /// expecting its stored `revision` and `evaluation`.
    UpdateAutomation {
        expect_revision: i64,
        expect_evaluation: i64,
        row: AutomationRow,
    },
    /// No effect when absent. The schema's guard refuses (as
    /// [`StoreError::Conflict`]) while the automation is `active` or
    /// `paused`, or any request, evaluation or member of it is left.
    DeleteAutomation {
        name: String,
    },
    /// Fails on an existing `(automation, key)` or an existing `run`.
    InsertRequest(AutomationRequestRow),
    /// Replaces the request's mutable columns, expecting its stored state.
    UpdateRequest {
        automation: String,
        key: String,
        expect_state: RequestState,
        set: RequestUpdate,
    },
    /// No effect when absent. The schema's guard refuses while the request
    /// is `pending` or its run exists.
    DeleteRequest {
        automation: String,
        key: String,
    },
    /// Fails on an existing `(automation, evaluation)`.
    InsertEvaluation(AutomationEvaluationRow),
    /// No effect when absent. The schema's guard refuses while the
    /// automation is `active` or `paused` and its `evaluation` is this one.
    DeleteEvaluation {
        automation: String,
        evaluation: i64,
    },
    /// Fails on an existing ordinal or key of the automation.
    InsertMember(AutomationMemberRow),
    /// Deletes at most `limit` members of `automation`, in ordinal order.
    /// The schema's guard refuses while the automation is `active` or
    /// `paused`.
    DeleteMembers {
        automation: String,
        limit: u32,
    },
    /// Partitions and the evaluation export.
    Partitions(crate::partitions::PartitionMutation),
    /// Ordering.
    Orders(crate::orders::OrderMutation),
    /// A named-limit write ([`crate::limits::LimitMutation`]).
    Limits(crate::limits::LimitMutation),
    /// A source write ([`crate::sources::CaptureMutation`]).
    Capture(crate::sources::CaptureMutation),
    /// A consumer or application write ([`crate::consumers`]).
    Consumers(crate::consumers::ConsumerMutation),
}

/// One transaction. Loads observe this transaction's own applied mutations.
///
/// Every `load_*` that returns a `DeploymentRow` first takes the deployment
/// lock (lock 1) and fails with [`StoreError::Format`] unless the store
/// carries the v2 marker. Loads return rows as stored; they never filter on
/// lifecycle rules beyond what their documentation states.
pub trait Tx {
    /// The deployment row and the backend clock in Unix milliseconds. The
    /// clock is constant within a transaction and is the only use a backend
    /// makes of time: no load filters on it.
    fn load_deployment(&mut self) -> StoreResult<(DeploymentRow, i64)>;

    /// `load_deployment` with lock 1 taken exclusively, for a transaction
    /// that applies `Mutation::SetDeployment`. Backends whose write
    /// transaction already excludes every other writer keep the default.
    fn lock_deployment(&mut self) -> StoreResult<(DeploymentRow, i64)> {
        self.load_deployment()
    }

    /// A new identifier, unique in the deployment: 32 lowercase hex digits.
    fn fresh_id(&mut self) -> StoreResult<String>;

    /// Locks the run row exclusively when it exists.
    fn load_submit_context(&mut self, run: &str) -> StoreResult<SubmitContext>;

    /// With `selector.only`: that invocation, in any state, or `None` when it
    /// does not exist. Otherwise the first invocation in claim order after
    /// `selector.after` that is claimable (`ready`, `retry_wait` or
    /// `deferred`), is due (`not_before_ms` at most `selector.due_by_ms`, or
    /// the transaction's `now_ms`), is in a served queue and belongs to a
    /// sealed run; PostgreSQL may skip candidates locked by another
    /// transaction. A candidate that is not due yet is never returned, so
    /// discovery never locks one: a parked limit waiter stays unlocked for
    /// the wake that makes it due. Under `Intent::Write` the run, worker
    /// and invocation are locked.
    fn load_claim_context(&mut self, selector: &ClaimSelector)
    -> StoreResult<Option<ClaimContext>>;

    /// Locks the fence's invocation and attempt, then, when `commit` is given,
    /// the `waiting` direct successors, provided there are at most `fanout`
    /// direct successors in any state. Each dependant carries its counts and
    /// its one edge from the fence's task, read only after its lock is
    /// held. Without `commit` (renewal)
    /// `prior` is `None` and `dependents` is `Loaded(vec![])`.
    fn load_completion_context(
        &mut self,
        fence: &Fence,
        commit: Option<&str>,
        fanout: u32,
    ) -> StoreResult<CompletionContext>;

    fn load_settle_context(&mut self, id: &InvocationId) -> StoreResult<SettleContext>;

    /// The protection rows overlapping `keys`, which are distinct and
    /// ascending. Under `Intent::Write` the scope lock of every distinct
    /// `(kind, name)` is taken in that order, after every other lock of the
    /// transaction. With `wait` false a backend that would block on another
    /// transaction's scope lock returns `contended` and loads nothing.
    fn load_scopes(&mut self, keys: &[ScopeKey], wait: bool) -> StoreResult<ScopeContext>;

    /// The hold of `(run, task, epoch)` with its reservations and
    /// resolutions. Call after `load_settle_context` has locked the invocation.
    fn load_hold(&mut self, run: &str, task: &str, epoch: i64) -> StoreResult<Option<HoldDetail>>;

    /// Up to `limit` `open` holds after `after`, in `(run, task, epoch)`
    /// order. Locks nothing; for listing, not for decisions.
    fn load_holds(
        &mut self,
        after: Option<&(String, String, i64)>,
        limit: u32,
    ) -> StoreResult<Vec<HoldRow>>;

    /// Up to `limit` invocations of the run with task greater than `after`.
    /// Locks the run row exclusively.
    fn load_run_page(&mut self, run: &str, after: Option<&str>, limit: u32)
    -> StoreResult<RunPage>;

    /// One propagation row (the smallest `(run, task)`; PostgreSQL may skip
    /// locked rows) and up to `limit` successors of its task after its cursor;
    /// each `waiting` one carries its counts, its edge from that task and its
    /// `pending` edges. A backend whose writers run concurrently reports a
    /// row another transaction moved meanwhile as [`PropagationPage::moved`],
    /// never as an error.
    fn load_propagation(&mut self, limit: u32) -> StoreResult<Option<PropagationPage>>;

    /// Up to `limit` `waiting` invocations of sealed runs after `after`, in
    /// `(run, task)` order, each with its counts and every first edge.
    fn load_waiting(
        &mut self,
        after: Option<&InvocationId>,
        limit: u32,
    ) -> StoreResult<WaitingPage>;

    fn load_attempt_by_commit(&mut self, commit: &str) -> StoreResult<Option<AttemptRow>>;

    fn load_outputs(&mut self, commit: &str) -> StoreResult<Vec<OutputRow>>;

    /// The materializations and check results an acceptance recorded,
    /// ascending by `(asset, partition)` and by check name. Rows are
    /// immutable; takes no lock.
    fn load_asset_records(
        &mut self,
        commit: &str,
    ) -> StoreResult<(Vec<MaterializationRow>, Vec<CheckResultRow>)>;

    /// The observed schemas an acceptance recorded for its outputs, each with
    /// its schema row, ascending by slot. Rows are immutable; takes no lock.
    fn load_output_schemas(
        &mut self,
        commit: &str,
    ) -> StoreResult<Vec<(OutputSchemaRow, ObservedSchemaRow)>>;

    /// The checkpoint an invocation committed at `epoch`, or with `None`
    /// the one of its greatest epoch. Takes no lock of its own: rows are
    /// immutable, and a decision reads it after the invocation is locked.
    fn load_checkpoint(
        &mut self,
        run: &str,
        task: &str,
        epoch: Option<i64>,
    ) -> StoreResult<Option<CheckpointRow>>;

    /// The output rows of `commits`, without their values, and the
    /// unavailability records of those outputs. Takes no lock: output rows
    /// are immutable, and an unavailability record that opens after this
    /// read is met by the consumer's own verified read of the bytes.
    fn load_inputs(&mut self, commits: &[String]) -> StoreResult<InputContext>;

    /// Up to `limit` `open` unavailability records after `after`, in
    /// `(commit, slot)` order. Locks nothing; for listing.
    fn load_unavailable(
        &mut self,
        after: Option<&(String, String)>,
        limit: u32,
    ) -> StoreResult<Vec<InputUnavailableRow>>;

    /// Up to `limit` invocations with a `running` attempt and that attempt's
    /// lease end, earliest lease first, whether or not the lease has ended.
    /// Discovery only: the engine compares with the clock and recovery
    /// revalidates under lock.
    fn load_expiring(&mut self, limit: u32) -> StoreResult<Vec<(InvocationId, i64)>>;

    /// Up to `limit` runs with key greater than `after`, ascending by key.
    /// Locks nothing; for listing, not for decisions.
    fn load_runs(&mut self, after: Option<&str>, limit: u32) -> StoreResult<Vec<RunRow>>;

    /// Up to `limit` runs in the query's order, each with its
    /// [`RunState`], only of registered flow `flow` (index `run_flow`) and
    /// in state `state` when given. Locks nothing; for listing, not for
    /// decisions. The SQL backends answer with [`crate::run_list::list`].
    fn list_runs(&mut self, query: &RunQuery<'_>) -> StoreResult<Vec<ListedRun>>;

    /// One registered worker incarnation, without lock: for its own drain
    /// check and for listing, never an input to a claim decision (the claim
    /// context carries the locked row).
    fn load_worker(&mut self, incarnation: &str) -> StoreResult<Option<WorkerRow>>;

    /// Up to `limit` worker incarnations with key greater than `after`,
    /// ascending by key. Locks nothing; for listing.
    fn load_workers(&mut self, after: Option<&str>, limit: u32) -> StoreResult<Vec<WorkerRow>>;

    /// Up to `limit` incarnations of `logical_id` that have not exited,
    /// with key greater than `after`, ascending by key: what a registration of that logical slot decides
    /// from. Read under the deployment lock the registration holds.
    fn load_open_workers(
        &mut self,
        logical_id: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<WorkerRow>>;

    /// Up to `limit` worker incarnations with key greater than `after`,
    /// ascending by key, that no attempt names and that own no domain: the
    /// registrations the schema would let `DeleteWorker` remove. Locks
    /// nothing; the caller holds the deployment lock exclusively.
    fn load_unreferenced_workers(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<WorkerRow>>;

    /// Every maintenance job, ordered by `(kind, scope)`. Under
    /// `Intent::Write` each row is locked exclusively, after the
    /// deployment lock and before any other lock of the transaction.
    fn load_maintenance(&mut self) -> StoreResult<Vec<MaintenanceJobRow>>;

    /// The document of a capability revision. Rows are immutable; takes no lock.
    fn load_capability(&mut self, revision: &str) -> StoreResult<Option<String>>;

    /// The published policy with the greatest generation and its groups,
    /// or `None` before the first publication. Takes no lock of its own:
    /// publications take lock 1 exclusively, so the deployment lock a
    /// claim already holds orders them.
    fn load_policy(&mut self) -> StoreResult<Option<PolicyHead>>;

    /// Every owned domain row, ordered by name. Writers take lock 1
    /// exclusively, like policy publications.
    fn load_domains(&mut self) -> StoreResult<Vec<DomainRow>>;

    /// Oldest `limit` rows of the event outbox, in insertion order.
    fn load_events(&mut self, limit: u32) -> StoreResult<Vec<EventRow>>;

    /// The stored plan document of a revision. Takes no lock.
    fn load_plan(&mut self, revision: &str) -> StoreResult<Option<Vec<u8>>>;

    /// The run row and its invocation count per state, or `None` when the
    /// run does not exist. Takes no lock: a summary for following and
    /// listing, never an input to a decision.
    fn load_run_summary(&mut self, run: &str) -> StoreResult<Option<RunSummary>>;

    /// The link of a linked run, or `None` for a run submitted without one.
    /// Takes no lock: the row is immutable once written.
    fn load_run_link(&mut self, run: &str) -> StoreResult<Option<RunLinkRow>>;

    /// The sealed expansions of a run, ascending by producer. Takes no
    /// lock: a row is immutable once written.
    fn load_expansions(&mut self, run: &str) -> StoreResult<Vec<ExpansionRow>>;

    /// The binding of one invocation of a linked run, if it is bound.
    /// Takes no lock: the row is immutable once written.
    fn load_binding(&mut self, run: &str, task: &str) -> StoreResult<Option<BindingRow>>;

    /// The deployment's project state: the greatest project revision
    /// (without its document), every flow and every resource. Takes no lock
    /// of its own: `rflow project apply` takes lock 1 exclusively, so a reader
    /// that holds the deployment lock sees one applied state.
    fn load_project(&mut self) -> StoreResult<ProjectState>;

    /// The applied project revision with this plan digest, with its
    /// document. Takes no lock: rows are immutable.
    fn load_project_revision(
        &mut self,
        plan_digest: &str,
    ) -> StoreResult<Option<ProjectRevisionRow>>;

    /// One registered flow. Takes no lock of its own (see `load_project`).
    fn load_flow(&mut self, name: &str) -> StoreResult<Option<FlowRow>>;

    /// One resource. Takes no lock of its own (see `load_project`).
    fn load_resource(&mut self, kind: ResourceKind, name: &str)
    -> StoreResult<Option<ResourceRow>>;

    /// The unfinished runs, open holds and unresolved once admissions of
    /// the runs of `flow` ([`FlowUsage`]). Locks nothing; counts for a
    /// plan's warning or retirement, never an input to a decision.
    fn load_flow_usage(&mut self, flow: &str) -> StoreResult<FlowUsage>;

    /// The admission counts of the active-run limit of `flow` (see
    /// [`RunAdmission`]) for `run`, or for a new run when `run` is `None`.
    /// Under `Intent::Write` it first takes the flow's admission anchor, so
    /// two transactions deciding an admission of one flow are ordered; with
    /// `wait` false it does not wait for that anchor and returns `None` when
    /// another transaction holds it. A backend whose write transaction
    /// already excludes every other writer takes no anchor.
    fn load_run_admission(
        &mut self,
        flow: &str,
        run: Option<&RunRow>,
        wait: bool,
    ) -> StoreResult<Option<RunAdmission>>;

    /// The tombstone of `run`, or `None`. Takes no lock: a tombstone is
    /// written under the exclusive deployment lock, which every writer that
    /// could reference the run orders behind.
    fn load_tombstone(&mut self, run: &str) -> StoreResult<Option<RunTombstoneRow>>;

    /// The acknowledged pin of history run batch `batch`
    /// ([`crate::history::runs_pin`]), or `None` while it is open or
    /// unknown, or on a store without history export. Locks nothing.
    fn load_history_runs_pin(
        &mut self,
        batch: &str,
    ) -> StoreResult<Option<crate::history::HistoryRunsPin>>;

    /// Up to `limit` tombstones with run greater than `after`, ascending,
    /// only those in `state` when given. Locks nothing.
    fn load_tombstones(
        &mut self,
        after: Option<&str>,
        state: Option<TombstoneState>,
        limit: u32,
    ) -> StoreResult<Vec<RunTombstoneRow>>;

    /// The retention facts of up to `limit` runs without a tombstone with
    /// key greater than `after`, ascending; with `only`, of that run alone
    /// (none when it has a tombstone or does not exist). Locks nothing; a
    /// removal reads it under the exclusive deployment lock.
    fn load_retention_facts(
        &mut self,
        after: Option<&str>,
        only: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<RetentionFacts>>;

    /// The keys of the newest `limit` terminal runs without a tombstone of
    /// one group, newest first by `(created_at_ms, run)`: the runs of
    /// registered flow `flow`, or with `flow` `None` the runs of plan
    /// `revision` submitted without a flow. A run is terminal when sealed
    /// and every invocation is terminal. Locks nothing.
    fn load_newest_terminal(
        &mut self,
        flow: Option<&str>,
        revision: &str,
        limit: u32,
    ) -> StoreResult<Vec<String>>;

    /// How many rows `run` has in each [`RunTable`], in removal order, only
    /// tables with rows. Locks nothing.
    fn load_run_extent(&mut self, run: &str) -> StoreResult<Vec<(RunTable, i64)>>;

    /// One retention pin. Takes no lock.
    fn load_pin(&mut self, kind: PinKind, name: &str) -> StoreResult<Option<RetentionPinRow>>;

    /// Every output of every accepted outcome of `run`, expired or not,
    /// ascending by `(task, slot)`. Locks nothing.
    fn load_run_values(&mut self, run: &str) -> StoreResult<Vec<RunValue>>;

    /// Up to `limit` sweep rows of `store` with digest greater than
    /// `after`, ascending. Locks nothing.
    fn load_condemned(
        &mut self,
        store: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<CondemnedRow>>;

    /// The sweep row of one object, or `None`. Locks nothing.
    fn load_condemned_object(
        &mut self,
        store: &str,
        digest: &str,
    ) -> StoreResult<Option<CondemnedRow>>;

    /// The digests among `digests` that an unexpired output or a
    /// checkpoint of `store` names, ascending. Locks nothing.
    fn load_referenced(&mut self, store: &str, digests: &[String]) -> StoreResult<Vec<String>>;

    /// Up to `limit` plan revisions with key greater than `after` that no
    /// run, no flow and no backfill names and that a tombstone names,
    /// ascending.
    fn load_plan_candidates(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<PlanCandidate>>;

    /// The newest `limit` plan revisions registered flow `flow` used, by
    /// the newest creation time of a run or tombstone naming each, newest
    /// first. Locks nothing.
    fn load_flow_revisions(&mut self, flow: &str, limit: u32) -> StoreResult<Vec<String>>;

    // Automation. Lock order after the deployment row (share):
    // the `automation` row, then its `automation_request` rows in key
    // order. No automation load locks an invocation or attempt.

    /// One automation. Under `Intent::Write` it row-locks it (PostgreSQL
    /// `FOR UPDATE`; SQLite's writer lock).
    fn load_automation(&mut self, name: &str) -> StoreResult<Option<AutomationRow>>;

    /// Up to `limit` `active` automations of one of `kinds` with a due
    /// time, ascending by `(due_at_ms, name)`, whatever that time is: the
    /// engine compares it with `now_ms`. Rows of other kinds or states are
    /// passed over in the query, so they never use up the limit (no kind
    /// can hide another's due rows). Under `Intent::Write` PostgreSQL locks each
    /// `FOR UPDATE SKIP LOCKED`, so a row another transaction holds is
    /// passed over rather than waited for.
    fn load_due_automations(
        &mut self,
        kinds: &[AutomationKind],
        limit: u32,
    ) -> StoreResult<Vec<AutomationRow>>;

    /// Up to `limit` automations with name greater than `after`, ascending.
    /// Locks nothing.
    fn load_automations(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationRow>>;

    /// Up to `limit` `pending` requests in dispatch order
    /// `(not_before_ms, created_at_ms, automation, key)`, whatever their
    /// `not_before_ms`. Locks nothing: discovery; a dispatch marks a request
    /// with an `UpdateRequest` that expects it still `pending`.
    fn load_pending_requests(&mut self, limit: u32) -> StoreResult<Vec<AutomationRequestRow>>;

    /// One request. Under `Intent::Write` it row-locks it, after its
    /// automation's row.
    fn load_request(
        &mut self,
        automation: &str,
        key: &str,
    ) -> StoreResult<Option<AutomationRequestRow>>;

    /// Up to `limit` outstanding requests of `automation` (`pending` or
    /// `dispatched`, without an outcome), ascending by key. Under
    /// `Intent::Write` it row-locks them in key order, after the
    /// automation's row.
    fn load_open_requests(
        &mut self,
        automation: &str,
        limit: u32,
    ) -> StoreResult<Vec<AutomationRequestRow>>;

    /// Up to `limit` requests of `automation` with key greater than
    /// `after`, ascending. Locks nothing.
    fn load_requests(
        &mut self,
        automation: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationRequestRow>>;

    /// Up to `limit` evaluations of `automation` with number greater than
    /// `after`, ascending. Locks nothing.
    fn load_evaluations(
        &mut self,
        automation: &str,
        after: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationEvaluationRow>>;

    /// Up to `limit` members of `automation` with ordinal greater than
    /// `after`, ascending. Locks nothing.
    fn load_members(
        &mut self,
        automation: &str,
        after: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<AutomationMemberRow>>;

    /// Up to `limit` finished runs (sealed, every invocation terminal) of
    /// registered flow `flow` without a tombstone, created at or after
    /// `created_from_ms`, with key greater than `after`, whose outcome is one
    /// of `outcomes`, that no request of `automation` has as its key
    /// [`crate::automation::run_key`]; ascending by run. The anti-join of a
    /// run condition: no watermark over a serial. Locks nothing.
    fn load_finished_runs(
        &mut self,
        flow: &str,
        automation: &str,
        created_from_ms: i64,
        outcomes: &[RunOutcome],
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<FinishedRun>>;

    /// The newest materialization of `asset`, of any partition, by
    /// `(accepted_at_ms, commit, partition)`, or `None` when it has none.
    /// Rows are immutable; takes no lock.
    fn load_latest_materialization(
        &mut self,
        asset: &str,
    ) -> StoreResult<Option<MaterializationRow>>;

    // Partitions. Lock 10, last: `partition_domain` rows
    // ascending by name, exclusive, taken only by a definition or
    // membership change. Readers take no lock: a membership change writes
    // its member rows and the raised revision in one commit.

    /// One domain. Under `Intent::Write` it row-locks it (lock 10).
    fn load_partition_domain(
        &mut self,
        name: &str,
    ) -> StoreResult<Option<crate::partitions::PartitionDomainRow>>;

    /// Up to `limit` domains with name greater than `after`, ascending.
    /// Locks nothing.
    fn load_partition_domains(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::PartitionDomainRow>>;

    /// The newest definition of `domain` at or before `at_or_before`.
    fn load_partition_domain_revision(
        &mut self,
        domain: &str,
        at_or_before: i64,
    ) -> StoreResult<Option<crate::partitions::DomainRevisionRow>>;

    /// Up to `limit` members of `domain` at `revision` with ordinal greater
    /// than `after_ordinal`, ascending by `(ordinal, key)`.
    fn load_partition_members(
        &mut self,
        domain: &str,
        revision: i64,
        after_ordinal: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::PartitionMemberRow>>;

    /// The newest membership row of `key` (by `added_revision`), live or
    /// retired.
    fn load_partition_member(
        &mut self,
        domain: &str,
        key: &str,
    ) -> StoreResult<Option<crate::partitions::PartitionMemberRow>>;

    /// The row of `key` that is a member of `domain` at `revision`, if any.
    fn load_partition_member_at(
        &mut self,
        domain: &str,
        key: &str,
        revision: i64,
    ) -> StoreResult<Option<crate::partitions::PartitionMemberRow>>;

    /// The `limit` members of `domain` at `revision` with the greatest
    /// ordinals, ascending by `(ordinal, key)`.
    fn load_partition_members_last(
        &mut self,
        domain: &str,
        revision: i64,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::PartitionMemberRow>>;

    /// The highest revision a member row of `domain` names (its
    /// `retired_revision`, else its `added_revision`), for restore.
    fn load_partition_member_revision(&mut self, domain: &str) -> StoreResult<Option<i64>>;

    /// The highest ordinal any member row of `domain` has, live or retired:
    /// a new key takes the next one. Under the domain lock (10) it is
    /// stable for the transaction.
    fn load_partition_max_ordinal(&mut self, domain: &str) -> StoreResult<Option<i64>>;

    fn load_asset_partition(
        &mut self,
        asset: &str,
    ) -> StoreResult<Option<crate::partitions::AssetPartitionRow>>;

    /// Up to `limit` asset bindings with asset greater than `after`.
    fn load_asset_partitions(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::AssetPartitionRow>>;

    /// Every selection of `run`, by domain.
    fn load_run_partitions(
        &mut self,
        run: &str,
    ) -> StoreResult<Vec<crate::partitions::RunPartitionRow>>;

    /// Up to `limit` selections in `domain` of unfinished runs (unsealed,
    /// or with an invocation not terminal; no tombstone) with run greater
    /// than `after`, ascending by run.
    fn load_open_run_partitions(
        &mut self,
        domain: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::RunPartitionRow>>;

    /// The pinned input slices of `run` (of `task` only, when given), by
    /// `(task, parameter, partition_key)`.
    fn load_asset_inputs(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<crate::partitions::AssetInputRow>>;

    /// The newest record (by `(accepted_at_ms, commit)`) of each slice of
    /// `asset` among `keys` (`""` for the whole asset) that has one,
    /// ascending by key.
    fn load_slice_records(
        &mut self,
        asset: &str,
        keys: &[String],
    ) -> StoreResult<Vec<MaterializationRow>>;

    /// Up to `limit` newest records, one per slice, of the slices of `asset`
    /// with `from_order <= order_key < to_order` after `(order_key, key)`
    /// `after`, ascending by `(order_key, key)`.
    fn load_slice_range(
        &mut self,
        asset: &str,
        from_order: i64,
        to_order: i64,
        after: Option<(i64, &str)>,
        limit: u32,
    ) -> StoreResult<Vec<MaterializationRow>>;

    /// Up to `limit` records of `asset` accepted at or after `from_ms`
    /// that no request of `automation` has as its key
    /// [`crate::partitions::record_key`], ascending by
    /// `(accepted_at_ms, commit, partition)`. An anti-join: no watermark.
    fn load_unrequested_materializations(
        &mut self,
        automation: &str,
        asset: &str,
        from_ms: i64,
        limit: u32,
    ) -> StoreResult<Vec<MaterializationRow>>;

    /// Up to `limit` assets, ascending, whose records disagree with their
    /// binding: a keyed record without an `asset_partition`, or a
    /// whole-asset record with one. For restore.
    fn load_slice_mismatches(&mut self, limit: u32) -> StoreResult<Vec<String>>;

    /// An automation's evaluation number and export watermark.
    fn load_evaluation_export(
        &mut self,
        automation: &str,
    ) -> StoreResult<Option<crate::partitions::EvaluationExport>>;

    fn load_evaluation_batch(
        &mut self,
        batch: &str,
    ) -> StoreResult<Option<crate::partitions::EvaluationBatchRow>>;

    /// Up to `limit` batches without a manifest, ascending.
    fn load_open_evaluation_batches(
        &mut self,
        limit: u32,
    ) -> StoreResult<Vec<crate::partitions::EvaluationBatchRow>>;

    // Ordering. Lock 9: `order_unit` rows a transaction
    // writes, ascending by `(stream, position)`, then `order_stream`,
    // exclusive. No ordering load locks; a claim only reads `load_gate`.

    /// One standing per leaf, in query order: for a stream leaf the stream
    /// row, the unit asked about and its occupancy per invocation state in
    /// one statement; for an asset leaf the slice's newest record and an
    /// active overlapping reservation in one statement, then that record's
    /// checks. Locks nothing.
    fn load_gate(
        &mut self,
        query: &crate::orders::GateQuery,
    ) -> StoreResult<crate::orders::GateContext>;

    fn load_order_stream(
        &mut self,
        stream: &str,
    ) -> StoreResult<Option<crate::orders::OrderStreamRow>>;

    /// Up to `limit` streams with name greater than `after`, ascending.
    fn load_order_streams(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::orders::OrderStreamRow>>;

    /// Up to `limit` distinct stream names greater than `after` that a unit
    /// or mark row names, ascending, whether or not the stream row exists.
    /// For restore.
    fn load_order_stream_names(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<String>>;

    /// Up to `limit` units of `stream` with position greater than `after`.
    fn load_order_units(
        &mut self,
        stream: &str,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::orders::OrderUnitRow>>;

    /// The newest unit of `stream` that has facts, by position.
    fn load_order_latest(
        &mut self,
        stream: &str,
    ) -> StoreResult<Option<crate::orders::OrderUnitRow>>;

    /// Up to `limit` invocations that occupy a unit of `stream` and are not
    /// terminal, by `(position, run, task)` after `after`.
    fn load_order_occupants(
        &mut self,
        stream: &str,
        after: Option<(&str, &str, &str)>,
        limit: u32,
    ) -> StoreResult<Vec<crate::orders::OrderOccupant>>;

    /// One unit, row-locked (lock 9: PostgreSQL `FOR UPDATE`; SQLite's
    /// writer lock) for a writer that replaces its facts expecting its
    /// revision. Take several in ascending `(stream, position)`.
    fn lock_order_unit(
        &mut self,
        stream: &str,
        position: &str,
    ) -> StoreResult<Option<crate::orders::OrderUnitRow>>;

    /// Every mark of `stream`, by `(at_ms, position, action, digest)`.
    fn load_order_marks(&mut self, stream: &str) -> StoreResult<Vec<crate::orders::OrderMarkRow>>;

    /// The units `run` (`task`, when given) occupies, by
    /// `(task, stream, position)`.
    fn load_order_members(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<crate::orders::OrderMemberRow>>;

    /// Guard 9's decisions of `run` (`task`, when given), by
    /// `(task, epoch, kind)`.
    fn load_order_decisions(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<crate::orders::OrderDecisionRow>>;

    // Sources. A source row is written only under its scope
    // anchor (lock 8 of `(source, NAME)`, taken by `load_scopes`); on
    // PostgreSQL `load_source` with `lock` also locks the row.

    /// One source, or `None` before its first poll or reset.
    fn load_source(
        &mut self,
        name: &str,
        lock: bool,
    ) -> StoreResult<Option<crate::sources::SourceRow>>;

    /// Up to `limit` sources named after `after`, ascending.
    fn load_sources(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::sources::SourceRow>>;

    /// Up to `limit` polls of `source` below revision `before` (from the
    /// newest when `None`), newest first.
    fn load_source_polls(
        &mut self,
        source: &str,
        before: Option<i64>,
        limit: u32,
    ) -> StoreResult<Vec<crate::sources::SourcePollRow>>;

    /// The poll the acceptance of `commit` wrote, if any.
    fn load_source_poll(
        &mut self,
        commit: &str,
    ) -> StoreResult<Option<crate::sources::SourcePollRow>>;

    /// One stored observed schema by digest. Immutable; takes no lock.
    fn load_observed_schema(&mut self, digest: &str) -> StoreResult<Option<ObservedSchemaRow>>;

    // Named limits. Lock 11: the `named_limit` row. A claim tries it and
    // never waits; a wake (`LimitMutation::Wake`) waits for it, after every
    // other lock of its transaction, in ascending name order. A project
    // apply writes the rows under the exclusive deployment lock.

    /// Every limit row, ascending by name. Takes no lock of its own
    /// (see `load_project`).
    fn load_limits(&mut self) -> StoreResult<Vec<crate::limits::LimitRow>>;

    /// The row of limit `name`, if any. Takes no lock of its own.
    fn load_limit(&mut self, name: &str) -> StoreResult<Option<crate::limits::LimitRow>>;

    /// Guard 7's read of `names` (distinct, ascending, each a row this
    /// transaction read with `load_limits`) for the invocation `(run,
    /// task)`: the active reservations other invocations hold in each, and
    /// every active reservation of the invocation itself. Under
    /// `Intent::Write` it takes lock 11 of each name first; with `wait`
    /// false a backend that would block returns `contended` and loads
    /// nothing.
    fn load_limit_slots(
        &mut self,
        names: &[String],
        run: &str,
        task: &str,
        wait: bool,
    ) -> StoreResult<crate::limits::LimitSlots>;

    /// Every active (`reserved` or `held`) limit reservation of one
    /// invocation, by `(limit, epoch)`. Locks nothing.
    fn load_limit_reservations(
        &mut self,
        run: &str,
        task: &str,
    ) -> StoreResult<Vec<crate::limits::LimitReservationRow>>;

    /// Up to `most` active reservations of `limit`, oldest first by
    /// `(reserved_at_ms, run, task, epoch)`. Locks nothing.
    fn load_limit_holders(
        &mut self,
        limit: &str,
        most: u32,
    ) -> StoreResult<Vec<crate::limits::LimitReservationRow>>;

    /// Up to `most` waiters of `limit` whose invocation is `ready` or
    /// `retry_wait`, in wake order `(parked_at_ms, run, task)`. Locks
    /// nothing.
    fn load_limit_waiters(
        &mut self,
        limit: &str,
        most: u32,
    ) -> StoreResult<Vec<crate::limits::LimitWaiter>>;

    /// The reservation and waiter counts of `limit`. Locks nothing; a
    /// report, never an input to a decision.
    fn load_limit_usage(&mut self, limit: &str) -> StoreResult<crate::limits::LimitUsage>;

    /// The throttle waits of one invocation: how many it has, and the one
    /// its dispatch at `epoch` ended in. Locks nothing.
    fn load_limit_throttles(
        &mut self,
        run: &str,
        task: &str,
        epoch: i64,
    ) -> StoreResult<crate::limits::LimitThrottles>;

    /// Each task of `run` that has throttle waits, ascending, with their
    /// count and the latest. Locks nothing; a report.
    fn load_run_throttles(&mut self, run: &str) -> StoreResult<Vec<crate::limits::TaskThrottles>>;

    /// The waiter rows of one invocation, ascending by limit. Locks nothing.
    fn load_limit_waits(
        &mut self,
        run: &str,
        task: &str,
    ) -> StoreResult<Vec<crate::limits::LimitWaiterRow>>;

    // Consumers ([`crate::consumers`]). The consumer lock is a scope
    // anchor of kind `consumer` (lock 8): a selection tries it and never
    // waits; an operator command waits for it.

    /// Take the consumer lock of `name` until this transaction ends.
    /// With `wait` false returns `false`, taking nothing, when a backend
    /// would block. Under `Intent::Read` takes nothing and returns `true`.
    fn lock_consumer(&mut self, name: &str, wait: bool) -> StoreResult<bool>;

    fn load_consumer(&mut self, name: &str) -> StoreResult<Option<crate::consumers::ConsumerRow>>;

    /// Up to `limit` consumers named after `after`, ascending.
    fn load_consumers(
        &mut self,
        after: Option<&str>,
        limit: u32,
    ) -> StoreResult<Vec<crate::consumers::ConsumerRow>>;

    /// The oldest `limit` versions pending for `consumer` in its current
    /// generation, by `(accepted_at_ms, commit_id, partition_key)`.
    fn load_pending(
        &mut self,
        consumer: &str,
        limit: u32,
    ) -> StoreResult<Vec<crate::consumers::Pending>>;

    /// The applications of `consumer` at `generation`, newest admission
    /// first; with `owner`, only the `admitted` ones of that invocation.
    fn load_applications(
        &mut self,
        consumer: &str,
        generation: i64,
        owner: Option<(&str, &str)>,
        limit: u32,
    ) -> StoreResult<Vec<crate::consumers::ApplicationRow>>;

    /// Every `admitted` application of one invocation, or of every
    /// invocation of `run` when `task` is `None`.
    fn load_owned_applications(
        &mut self,
        run: &str,
        task: Option<&str>,
    ) -> StoreResult<Vec<crate::consumers::ApplicationRow>>;

    /// Up to `most` `admitted` applications of `consumer` at `generation`
    /// another invocation than `(run, task)` owns, oldest first.
    fn load_consumer_holders(
        &mut self,
        consumer: &str,
        generation: i64,
        run: &str,
        task: &str,
        most: u32,
    ) -> StoreResult<Vec<crate::consumers::ApplicationRow>>;

    /// The counts of the consumer's current generation. A report.
    fn load_consumer_counts(
        &mut self,
        consumer: &str,
    ) -> StoreResult<crate::consumers::ConsumerCounts>;

    /// Applies in order. Any failure poisons the transaction: drop it.
    fn apply(&mut self, mutations: Vec<Mutation>) -> StoreResult<()>;

    fn commit(self) -> StoreResult<CommitOutcome>;
}
