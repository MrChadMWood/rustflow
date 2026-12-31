//! One native source of a multi-run workspace catalog (R32-M5-02 / M5-04).
//!
//! Every invocation and attempt (accepted or not), the worker registry, the
//! accepted materializations, completed-empty outputs and check proposals of
//! accepted bundles (with the human asset and partition keys the route
//! retained), retained DATA bindings, recovery holds and trigger evaluations
//! are read in one read-only SQLite snapshot. Nothing here is scheduling
//! authority: supplied bindings do not prove reads, and absent evidence is not
//! settlement. Native table states are normalized here once per backend;
//! the public lifecycle mapping belongs to the read-model projector.
use super::*;
use flow_model::result_bundle::{
    AssetOutputContract, CheckSeverity, Coverage, NativeMaterialization, ProposedOutcome,
};
use serde::Serialize;
use std::collections::BTreeMap;

mod capture;
pub use capture::*;

/// Bounded discovery: refuse rather than truncate. Each bound protects the
/// exporter's memory for one source (about 300 bytes per retained row) and is
/// above the read model's beta scale (1,000,000 attempts in a window).
pub const MAX_WORKSPACE_INVOCATIONS: usize = 1 << 21;
pub const MAX_WORKSPACE_ATTEMPTS: usize = 1 << 21;
pub const MAX_WORKSPACE_WORKERS: usize = 8192;
pub const MAX_WORKSPACE_OUTPUTS: usize = 1 << 21;
pub const MAX_WORKSPACE_HOLDS: usize = 65_536;
pub const MAX_WORKSPACE_EVALUATIONS: usize = 1 << 20;

/// Native invocation state, normalized across backends (SQLite `claimed` and
/// PostgreSQL `active` are both `Claimed`; `accepted`/`complete` are
/// `Accepted`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceInvocationState {
    Ready,
    RetryWaiting,
    DeferralWaiting,
    Claimed,
    Held,
    Accepted,
    Cancelled,
    CancelHeld,
    // Settled states the v2 execution store records directly; the projector
    // maps them without re-deriving them from predecessors (which would be
    // wrong for tolerant trigger rules).
    /// v2 `waiting`: a predecessor is not yet decided.
    Waiting,
    /// v2 `ready`: the trigger rule is satisfied; claimable.
    Eligible,
    /// v2 `skipped`.
    Skipped,
    /// v2 `upstream_failed`.
    UpstreamFailed,
    /// v2 `failed` without an accepted attempt (no receipt).
    Failed,
    /// v2 `succeeded` by a binding: a linked run reuses another run's
    /// accepted success, so this invocation has no attempt or receipt.
    Bound,
}

impl WorkspaceInvocationState {
    pub fn from_sqlite(state: &str) -> Option<Self> {
        Some(match state {
            "ready" => Self::Ready,
            "claimed" => Self::Claimed,
            "held" => Self::Held,
            "accepted" => Self::Accepted,
            "cancelled" => Self::Cancelled,
            "cancel_held" => Self::CancelHeld,
            _ => return None,
        })
    }

    pub fn from_postgres(state: &str) -> Option<Self> {
        Some(match state {
            "ready" => Self::Ready,
            "retry_waiting" => Self::RetryWaiting,
            "deferral_waiting" => Self::DeferralWaiting,
            "active" => Self::Claimed,
            "held" => Self::Held,
            "complete" => Self::Accepted,
            "cancelled" => Self::Cancelled,
            "cancel_held" => Self::CancelHeld,
            _ => return None,
        })
    }
}

/// Native attempt state, normalized across backends (SQLite `dispatch` and
/// PostgreSQL `active` are `Dispatch`; `retry_failed`/`retry_scheduled` are
/// `RetryFailed`; `accepted`/`complete` are `Accepted`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceAttemptState {
    Dispatch,
    Expired,
    Held,
    Accepted,
    RetryFailed,
    Deferred,
}

impl WorkspaceAttemptState {
    pub fn from_sqlite(state: &str) -> Option<Self> {
        Some(match state {
            "dispatch" => Self::Dispatch,
            "expired" => Self::Expired,
            "held" => Self::Held,
            "accepted" => Self::Accepted,
            "retry_failed" => Self::RetryFailed,
            "deferred" => Self::Deferred,
            _ => return None,
        })
    }

    pub fn from_postgres(state: &str) -> Option<Self> {
        Some(match state {
            "active" => Self::Dispatch,
            "expired" => Self::Expired,
            "held" => Self::Held,
            "complete" => Self::Accepted,
            "retry_scheduled" => Self::RetryFailed,
            "deferred" => Self::Deferred,
            _ => return None,
        })
    }
}

/// One retained invocation, accepted or not.
#[derive(Debug, Clone, Serialize)]
pub struct CatalogWorkspaceInvocation {
    pub id: InvocationId,
    /// Native definition digest of the task this invocation runs.
    pub definition: String,
    pub state: WorkspaceInvocationState,
    pub epoch: i64,
    /// Task names in the same (run, revision) that must succeed first.
    pub predecessors: Vec<String>,
    /// Pinned classified-retry budget, when the route pins one.
    pub retry_max: Option<i64>,
    /// Coordinator instant of submission; `None` when not recorded.
    pub submitted_at_ms: Option<i64>,
}

/// One retained attempt (claim). `invocation` indexes
/// [`CatalogWorkspaceSource::invocations`].
#[derive(Debug, Clone, Serialize)]
pub struct CatalogWorkspaceAttempt {
    pub id: String,
    pub invocation: usize,
    pub epoch: i64,
    /// Incarnation of the worker that claimed the attempt.
    pub worker: String,
    pub state: WorkspaceAttemptState,
    /// Retained classified-failure instants of a retry-scheduled attempt.
    pub retry_failed_at_ms: Option<i64>,
    pub retry_eligible_at_ms: Option<i64>,
    /// Lifecycle record; every field is `None` when the store does not record it.
    pub lifecycle: CatalogWorkspaceLifecycle,
}

/// Recorded attempt lifecycle (coordinator clock unless named `worker_*`).
#[derive(Debug, Clone, Default, Serialize)]
pub struct CatalogWorkspaceLifecycle {
    pub ready_at_ms: Option<i64>,
    pub claimed_at_ms: Option<i64>,
    pub ended_at_ms: Option<i64>,
    pub last_renewed_at_ms: Option<i64>,
    /// Lease renewals of the live dispatch.
    pub renewals: Option<i64>,
    /// Native state the attempt entered first when its dispatch ended.
    pub ended_as: Option<String>,
    /// Whether the worker's own report (worker clock) was recorded.
    pub reported: Option<bool>,
    pub worker_started_at_ms: Option<i64>,
    pub worker_finished_at_ms: Option<i64>,
    pub cpu_ms: Option<i64>,
    pub peak_rss_bytes: Option<i64>,
    /// Bounded, redacted failure text (`Class: message`).
    pub failure: Option<String>,
}

/// The accepted receipt of one invocation.
#[derive(Debug, Clone, Serialize)]
pub struct CatalogWorkspaceReceipt {
    pub invocation: InvocationId,
    pub attempt: String,
    pub epoch: i64,
    pub commit: String,
    pub outcome: String,
    pub succeeded: bool,
    /// Worker incarnation in the accepted attempt's fence.
    pub worker: String,
    /// Retained acceptance instant of a deadline-bounded route.
    pub cutoff_accepted_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CatalogWorkspaceWorker {
    pub incarnation: String,
    pub logical_id: String,
    pub host: Option<String>,
    pub slot: Option<i64>,
    pub slots: Option<i64>,
    pub registered_at_ms: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceOutputKind {
    Materialized,
    CompletedEmpty,
}

/// One accepted output. `asset`/`partition` are the human keys the native
/// route retained; `None` asset means only the native binding is known, and
/// `None` partition with a known asset means the whole (unpartitioned) asset.
#[derive(Debug, Clone, Serialize)]
pub struct CatalogWorkspacePartition {
    pub asset: Option<String>,
    pub partition: Option<String>,
    pub kind: WorkspaceOutputKind,
    /// `materialization:sha256:...`, or `completed_empty:sha256:...` derived
    /// the same way from the accepted commit and coordinate.
    pub materialization: String,
    pub commit: String,
    pub binding: String,
    pub coordinate: String,
    pub producer: InvocationId,
    /// Artifact content digest and size of a materialized output.
    pub version: Option<String>,
    pub bytes: Option<u64>,
    /// Calendar contract of a civil-day partition dimension, when retained.
    pub calendar_contract: Option<String>,
}

/// One check proposal of an accepted bundle, against an exact materialization.
#[derive(Debug, Clone, Serialize)]
pub struct CatalogWorkspaceCheck {
    pub commit: String,
    pub evaluator: InvocationId,
    pub contract: String,
    pub materialization: String,
    /// `pass`, `fail`, `error` or `not_run`.
    pub verdict: &'static str,
    /// The authored check name and severity, when the route retained the
    /// declaration (an ordinary asset task). Absent from the evidence cut
    /// when unknown, so a route without them keeps its cut.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub severity: Option<CheckSeverity>,
}

/// One retained edge between two accepted receipts of the same run.
/// `input` names the DATA parameter, or is `None` for a retained predecessor
/// whose kind (DATA input or ordering) the route did not keep.
#[derive(Debug, Clone, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct CatalogWorkspaceEdge {
    pub consumer: InvocationId,
    pub consumer_commit: String,
    pub input: Option<String>,
    pub upstream: InvocationId,
    pub upstream_commit: String,
}

/// One write reservation that is, or was, a recovery hold.
#[derive(Debug, Clone, Serialize)]
pub struct CatalogWorkspaceHold {
    pub generation: i64,
    pub invocation: InvocationId,
    pub attempt: String,
    /// `prior_dispatch_unresolved`, `cancelled_after_admission` or
    /// `accepted_failure`.
    pub reason: &'static str,
    /// Released by a recorded native release decision.
    pub release: Option<CatalogWorkspaceHoldRelease>,
    /// Declared writes: (kind `asset`|`resource`, name, slice).
    pub writes: Vec<(String, String, String)>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CatalogWorkspaceHoldRelease {
    pub generation: i64,
    pub authority: String,
    pub actor: String,
    pub reason: String,
    /// An assessed release binds an adapter assessment digest; otherwise it is
    /// an exclusion-only release without repeat.
    pub assessed: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct CatalogWorkspaceTrigger {
    pub key: String,
    /// `schedule` (registered daily schedule) or `sensor` (fenced sensor
    /// acceptance); `None` when the store does not say which.
    pub kind: Option<&'static str>,
    /// Target task of a registered schedule.
    pub target_task: Option<String>,
    pub evaluations: Vec<CatalogWorkspaceEvaluation>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CatalogWorkspaceEvaluation {
    pub id: String,
    pub revision: i64,
    /// Requested logical runs: (request key, native run ID once dispatched).
    pub requests: Vec<(String, Option<String>)>,
}

/// The separately configured budgets recorded beside an ordinary plan
/// (SQLite `preview_budgets`, PostgreSQL `local_preview_v1`): the plan
/// revision of the stock run.
#[derive(Debug, Clone, Serialize)]
pub struct CatalogWorkspacePlanBudgets {
    pub run: String,
    pub revision: String,
    pub task_ms: u32,
    pub exchange_ms: u32,
    pub staging_ms: u32,
}

/// The declared roles of one asset in one stored plan revision, and the
/// task parameters of that plan bound to it (structural columns), with what
/// the plan says the asset is and who owns it. Read from the plan document;
/// nothing is inferred from task code.
#[derive(Debug, Clone, Serialize)]
pub struct CatalogWorkspaceStructure {
    pub asset: String,
    pub revision: String,
    /// Role to its columns, in declared order.
    pub roles: BTreeMap<String, Vec<String>>,
    pub bound: Vec<CatalogWorkspaceBinding>,
    /// The declared description; `None` when not declared.
    pub description: Option<String>,
    /// Declared owners as (name, ownership type), in declared order.
    pub owners: Vec<(String, Option<String>)>,
    /// Declared tags as (key, value), in declared order.
    pub tags: Vec<(String, Option<String>)>,
}

impl CatalogWorkspaceStructure {
    /// Whether the plan declares a description, owners or tags.
    pub fn is_described(&self) -> bool {
        self.description.is_some() || !self.owners.is_empty() || !self.tags.is_empty()
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct CatalogWorkspaceBinding {
    pub task: String,
    pub parameter: String,
    /// Clause to roles; empty when no uses were declared.
    pub uses: BTreeMap<String, Vec<String>>,
    /// `python`, `yaml` or `none`.
    pub uses_origin: &'static str,
}

/// What the stored plans and accepted output rows of an engine source state
/// beyond its run graph: names, digests, sizes and line numbers, never a
/// value or source text. Empty for a source that does not record them.
#[derive(Debug, Clone, Default, Serialize)]
pub struct CatalogWorkspaceFacts {
    /// Whether accepted values are recorded: then `values` lists every one.
    pub values_recorded: bool,
    /// Accepted values' metadata, sorted by (commit, slot).
    pub values: Vec<CatalogWorkspaceValue>,
    /// Declared task facts per plan revision, sorted by (revision, task).
    pub tasks: Vec<CatalogWorkspaceTask>,
    /// Native run ID to its job: the registered flow, else the plan's module.
    pub run_jobs: BTreeMap<String, String>,
    /// Engine automations, by name. Absent from the
    /// evidence cut when empty.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub automations: Vec<CatalogWorkspaceAutomation>,
    /// Native run ID to what started it, for a run an automation started.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub run_started: BTreeMap<String, CatalogWorkspaceStartedBy>,
    /// Ordered streams with their units and marks, by name. Absent from
    /// the evidence cut when empty.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub streams: Vec<CatalogWorkspaceStream>,
    /// The stream units and guard 9 decisions of each gated or ordered
    /// invocation, by (run, task).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub gates: Vec<CatalogWorkspaceGate>,
    /// Partition domains the source's assets bind and its runs pin, by
    /// name. Absent from the evidence cut when empty, like the three below.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub domains: Vec<CatalogWorkspaceDomain>,
    /// Asset key to the domain it is bound to.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub asset_domains: BTreeMap<String, String>,
    /// Each run's pinned selection per domain, by (run, domain).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub selections: Vec<CatalogWorkspaceSelection>,
    /// Each invocation's pinned asset input slices, by (run, task,
    /// parameter, key).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub slice_pins: Vec<CatalogWorkspaceSlicePin>,
    /// Sources, consumers and imported lineage. Absent from the evidence
    /// cut when empty.
    #[serde(skip_serializing_if = "CatalogWorkspaceCapture::is_empty")]
    pub capture: CatalogWorkspaceCapture,
}

impl CatalogWorkspaceFacts {
    pub fn is_empty(&self) -> bool {
        !self.values_recorded
            && self.tasks.is_empty()
            && self.run_jobs.is_empty()
            && self.automations.is_empty()
            && self.run_started.is_empty()
            && self.streams.is_empty()
            && self.gates.is_empty()
            && self.domains.is_empty()
            && self.asset_domains.is_empty()
            && self.selections.is_empty()
            && self.slice_pins.is_empty()
            && self.capture.is_empty()
    }

    /// One partition domain.
    pub fn domain(&self, name: &str) -> Option<&CatalogWorkspaceDomain> {
        self.domains
            .binary_search_by(|d| d.name.as_str().cmp(name))
            .ok()
            .map(|at| &self.domains[at])
    }

    /// One run's pinned selections, by domain.
    pub fn selections_of(&self, run: &str) -> &[CatalogWorkspaceSelection] {
        let start = self.selections.partition_point(|p| p.run.as_str() < run);
        let end = self.selections.partition_point(|p| p.run.as_str() <= run);
        &self.selections[start..end]
    }

    /// One invocation's pinned asset input slices.
    pub fn slice_pins_of(&self, run: &str, task: &str) -> &[CatalogWorkspaceSlicePin] {
        let key = |p: &CatalogWorkspaceSlicePin| (p.run.as_str(), p.task.as_str()) < (run, task);
        let start = self.slice_pins.partition_point(key);
        let end = self
            .slice_pins
            .partition_point(|p| (p.run.as_str(), p.task.as_str()) <= (run, task));
        &self.slice_pins[start..end]
    }

    /// The units and decisions of one invocation.
    pub fn gate(&self, run: &str, task: &str) -> Option<&CatalogWorkspaceGate> {
        self.gates
            .binary_search_by(|g| (g.run.as_str(), g.task.as_str()).cmp(&(run, task)))
            .ok()
            .map(|at| &self.gates[at])
    }

    /// The accepted values of one commit, by slot.
    pub fn values_of(&self, commit: &str) -> &[CatalogWorkspaceValue] {
        let start = self.values.partition_point(|v| v.commit.as_str() < commit);
        let end = self.values.partition_point(|v| v.commit.as_str() <= commit);
        &self.values[start..end]
    }

    /// The declared facts of one task in one plan revision.
    pub fn task(&self, revision: &str, task: &str) -> Option<&CatalogWorkspaceTask> {
        self.tasks
            .binary_search_by(|t| (t.revision.as_str(), t.task.as_str()).cmp(&(revision, task)))
            .ok()
            .map(|at| &self.tasks[at])
    }
}

/// One engine automation as the catalog shows it: its stored definition and
/// state, its recent evaluations and requests. Names, instants and
/// outcomes, never a parameter value.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceAutomation {
    pub name: String,
    /// `schedule`, `sensor`, `condition`, `backfill` or `recovery`.
    pub kind: String,
    /// `active`, `paused`, `retired`, `completed` or `cancelled`.
    pub state: String,
    /// The target flow (a sensor has none).
    pub flow: Option<String>,
    /// The applied definition: `(path, value as JSON)` in path order.
    pub definition: Vec<(String, String)>,
    pub managed_by: String,
    pub next_due_at_ms: Option<i64>,
    pub last_evaluated_at_ms: Option<i64>,
    pub last_result: Option<String>,
    pub paused_at_ms: Option<i64>,
    /// The newest evaluations, oldest first.
    pub evaluations: Vec<CatalogWorkspaceAutomationEvaluation>,
    /// Evaluations recorded in all (`automation.evaluation`).
    pub evaluation_count: i64,
    /// The newest requests by creation, newest first.
    pub requests: Vec<CatalogWorkspaceAutomationRequest>,
    /// Requests per `state` (and `outcome` once finished), over every
    /// request the store still holds: a backfill's coverage.
    pub request_counts: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceAutomationEvaluation {
    pub evaluation: i64,
    pub at_ms: i64,
    /// `requested`, `nothing_due`, `skipped`, `failed` ...
    pub result: String,
    pub requests: i64,
    /// The stored explanation (canonical JSON).
    pub explanation: String,
    /// A sensor's evaluator run.
    pub run: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceAutomationRequest {
    pub key: String,
    pub evaluation: i64,
    /// `pending`, `dispatched` or `skipped`.
    pub state: String,
    pub reason: Option<String>,
    pub run: Option<String>,
    pub created_at_ms: i64,
    pub outcome: Option<String>,
    pub finished_at_ms: Option<i64>,
}

/// One ordered stream as the catalog shows it: its start boundary (operator
/// state), every unit with the facts its latest accepted success
/// established and the invocations that occupy it, and its marks.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceStream {
    pub name: String,
    /// `None` until a start is set: the stream admits nothing below none.
    pub start: Option<String>,
    /// The stream row's revision and instants; `None` for a stream whose
    /// units exist but whose row does not (no start was ever set).
    pub revision: Option<i64>,
    pub created_at_ms: Option<i64>,
    pub changed_at_ms: Option<i64>,
    /// Ascending by position.
    pub units: Vec<CatalogWorkspaceUnit>,
    /// Oldest first.
    pub marks: Vec<CatalogWorkspaceMark>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceUnit {
    pub position: String,
    pub label: String,
    pub revision: i64,
    /// Fact names, sorted; empty when no accepted success owns the unit.
    pub facts: Vec<String>,
    pub grouped: bool,
    /// The accepted success that owns the facts: commit, run, task and
    /// acceptance instant, present together.
    pub commit: Option<String>,
    pub run: Option<String>,
    pub task: Option<String>,
    pub accepted_at_ms: Option<i64>,
    pub changed_at_ms: i64,
    /// The retained invocations occupying the unit: (run, revision, task,
    /// engine state), by (run, task).
    pub occupants: Vec<(String, String, String, String)>,
}

/// One operator mark: a start (`position` empty, `value` the start) or a
/// pass of one unit.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceMark {
    pub position: String,
    pub action: String,
    pub value: Option<String>,
    pub actor: String,
    pub explanation: String,
    pub at_ms: i64,
}

/// One partition domain as the source holds it now.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceDomain {
    pub name: String,
    /// `static`, `dynamic`, `time` or `multi`.
    pub kind: String,
    /// `active` or `retired`.
    pub state: String,
    /// The domain revision the source was read at.
    pub revision: i64,
    /// A static domain's declared keys, in order; `None` otherwise.
    pub keys: Option<Vec<String>>,
    /// A time domain's timezone; `None` otherwise.
    pub timezone: Option<String>,
}

/// A run's selection in one domain, pinned at submission.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceSelection {
    pub run: String,
    pub domain: String,
    /// The domain revision the selection was read at.
    pub revision: i64,
    /// Canonical JSON as stored: `{"keys": [...]}`, `{"range": [FIRST,
    /// LAST]}`, `"all"` or `null`.
    pub selection: String,
    pub count: i64,
}

/// One input slice of an invocation, pinned at its first admission.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceSlicePin {
    pub run: String,
    pub task: String,
    pub parameter: String,
    /// `None` for the whole asset.
    pub key: Option<String>,
    pub asset: String,
    /// `bound`, `empty`, `missing` or `out_of_range`.
    pub state: String,
    /// The record's commit, for `bound` and `empty`.
    pub commit: Option<String>,
    /// The run that produced the record.
    pub source_run: Option<String>,
    /// The invocation's epoch at the admission that pinned it.
    pub epoch: i64,
}

/// The order and gate record of one invocation.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceGate {
    pub run: String,
    pub task: String,
    /// The units it occupies: (stream, position), ascending.
    pub units: Vec<(String, String)>,
    /// Guard 9's retained decisions, by epoch.
    pub decisions: Vec<CatalogWorkspaceDecision>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceDecision {
    pub epoch: i64,
    /// `admitted`, `skipped` or `failed`.
    pub kind: String,
    /// The stored gate tree with its evidence (canonical JSON).
    pub gates: String,
    pub cut_ms: i64,
    pub decided_at_ms: i64,
}

/// What started a run: its automation, the request key and, for a tick,
/// the scheduled instant; for a run condition the upstream run.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceStartedBy {
    pub automation: String,
    pub kind: String,
    pub key: Option<String>,
    /// RFC 3339.
    pub scheduled_at: Option<String>,
    pub upstream_run: Option<String>,
    /// A sensor's evaluator run.
    pub evaluation: bool,
}

/// One accepted value: where it is, how big and which version, never its
/// bytes or its content digest.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceValue {
    pub commit: String,
    pub slot: String,
    pub bytes: u64,
    /// The deployment's keyed version ID of the value
    /// ([`flow_store_api::read::VersionKey::id`]): equal values of one
    /// deployment share it; it reveals nothing about the bytes.
    pub version: String,
    /// The codec descriptor's `id/version` (`default/1`, `json/1`, ...).
    pub codec: Option<String>,
    /// `inline` (in the store) or `external` (in an artifact store).
    pub representation: &'static str,
    /// The encoding a default-codec value announces (`arrow/1`, `npy/1`,
    /// `value/1`); `None` when its bytes were not read (external) or a
    /// declared codec names it.
    pub format: Option<String>,
    /// The schema the worker observed when it encoded the value, when it
    /// observed one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema: Option<CatalogWorkspaceSchema>,
}

/// An observed schema: field names and types an `arrow/1` value stated, or
/// an `npy/1` value's dtype, with the counts its metadata stated. Never a
/// value.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceSchema {
    /// The digest of the canonical schema text: names and types only.
    pub digest: String,
    /// `arrow/1` or `npy/1`.
    pub format: String,
    /// Arrow fields as `{name, type, nullable, fields?}`; empty for npy.
    pub fields: serde_json::Value,
    /// The npy dtype (`<i8`); `None` for Arrow.
    pub dtype: Option<String>,
    /// The rows of an Arrow value.
    pub rows: Option<u64>,
    /// The shape of an npy value.
    pub shape: Option<Vec<u64>>,
}

/// One task as one plan revision declares it.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceTask {
    pub revision: String,
    pub task: String,
    pub code: Option<CatalogWorkspaceCode>,
    /// The function's docstring, cleaned as `inspect.cleandoc` does.
    pub description: Option<String>,
    /// The function's source text, bounded; a catalog export keeps it only
    /// with `generate.source-in-exports` (`--source`), and a source without
    /// it serializes as before.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// The declared retry policy as stored; `None` means none (no retries).
    pub retry_policy: Option<serde_json::Value>,
    /// DATA inputs, in plan order.
    pub inputs: Vec<CatalogWorkspaceInput>,
    pub outputs: Vec<CatalogWorkspaceOutput>,
}

/// Where a task's function is: names, a bundle-relative file and line, and
/// the code identity; never a local path or source text.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceCode {
    /// `python-bundle/1` or `python-installed/1`.
    pub kind: String,
    pub module: String,
    pub function: String,
    /// Relative to the bundle root; `None` when the function is not a
    /// top-level definition of the module's own file, or the module is
    /// installed.
    pub file: Option<String>,
    /// 1-based line of the `def`.
    pub line: Option<u32>,
    /// The source bundle's digest; `None` for an installed module.
    pub bundle: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceInput {
    pub parameter: String,
    /// The producing task and its slot.
    pub task: String,
    pub slot: Option<String>,
    pub optional: bool,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct CatalogWorkspaceOutput {
    pub slot: String,
    pub required: bool,
    pub codec: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct CatalogWorkspaceSource {
    pub deployment: Deployment,
    /// Native store kind: `sqlite` or `postgres`.
    pub backend: &'static str,
    /// Read time (Unix milliseconds); excluded from the evidence cut.
    #[serde(skip)]
    pub captured_at_ms: u64,
    /// Whether the store records attempt lifecycle instants.
    pub lifecycle: bool,
    pub workers: Vec<CatalogWorkspaceWorker>,
    /// Sorted by (run, revision, task).
    pub invocations: Vec<CatalogWorkspaceInvocation>,
    /// Sorted by (run, revision, task, epoch).
    pub attempts: Vec<CatalogWorkspaceAttempt>,
    /// Sorted by (run, revision, task).
    pub receipts: Vec<CatalogWorkspaceReceipt>,
    pub partitions: Vec<CatalogWorkspacePartition>,
    pub checks: Vec<CatalogWorkspaceCheck>,
    pub edges: Vec<CatalogWorkspaceEdge>,
    /// Which retained route supplied the edges: `mapped_window_sink`,
    /// `materialization_dag` or `ordinary_inputs` (named DATA inputs), else
    /// `retained_predecessors` (unnamed). `not_retained` is reserved for a
    /// source that keeps neither.
    pub data_bindings: &'static str,
    pub holds: Vec<CatalogWorkspaceHold>,
    pub triggers: Vec<CatalogWorkspaceTrigger>,
    /// Native run ID to the trigger key that requested it.
    pub trigger_runs: BTreeMap<String, String>,
    /// Recorded plan budgets (at most one per run and revision).
    pub plan_budgets: Vec<CatalogWorkspacePlanBudgets>,
    /// Declared asset roles per plan revision, sorted by (asset, revision).
    /// Absent from the evidence cut when empty, so a source without
    /// structure keeps its cut.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub structures: Vec<CatalogWorkspaceStructure>,
    /// Native run ID to the registered flow it was submitted as. A run
    /// that is absent was submitted as a plan and is grouped by its plan
    /// revision. Absent from the evidence cut when empty.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub run_flows: BTreeMap<String, String>,
    /// Plan and output facts (engine sources). Absent from the evidence cut
    /// when empty, so a source without them keeps its cut.
    #[serde(skip_serializing_if = "CatalogWorkspaceFacts::is_empty")]
    pub facts: CatalogWorkspaceFacts,
}

impl CatalogWorkspaceSource {
    fn receipt(&self, id: &InvocationId) -> Option<&CatalogWorkspaceReceipt> {
        let at = self
            .receipts
            .binary_search_by(|r| r.invocation.cmp(id))
            .ok()?;
        Some(&self.receipts[at])
    }

    fn receipt_by_task(&self, run: &str, task: &str) -> Option<&CatalogWorkspaceReceipt> {
        let mut found = self
            .receipts
            .iter()
            .filter(|r| r.invocation.run == run && r.invocation.task == task);
        let first = found.next()?;
        // One accepted revision per (run, task) for a route that names tasks only.
        found.next().is_none().then_some(first)
    }

    fn edge(
        &self,
        consumer: &Completion,
        input: &str,
        upstream: &Completion,
    ) -> Result<CatalogWorkspaceEdge> {
        self.data_edge(
            &consumer.fence.invocation,
            &consumer.commit,
            input,
            &upstream.fence.invocation,
            &upstream.commit,
        )
        .ok_or(CommandError::Format)
    }

    /// One named DATA edge between two selected accepted successes of the
    /// same run and revision; `None` when either endpoint is not one.
    fn data_edge(
        &self,
        c: &InvocationId,
        consumer_commit: &str,
        input: &str,
        u: &InvocationId,
        upstream_commit: &str,
    ) -> Option<CatalogWorkspaceEdge> {
        let accepted = |id: &InvocationId, commit: &str| {
            self.receipt(id)
                .is_some_and(|r| r.succeeded && r.commit == commit)
        };
        (c.run == u.run
            && c.revision == u.revision
            && c != u
            && valid_key(input)
            && accepted(c, consumer_commit)
            && accepted(u, upstream_commit))
        .then(|| CatalogWorkspaceEdge {
            consumer: c.clone(),
            consumer_commit: consumer_commit.into(),
            input: Some(input.into()),
            upstream: u.clone(),
            upstream_commit: upstream_commit.into(),
        })
    }

    /// The named DATA edge of a retained ordinary input binding: `input` of
    /// task `consumer` reads the output of task `upstream`, both of `run`
    /// with one accepted revision each. `Ok(None)` when the consumer has no
    /// accepted success; an accepted consumer whose upstream is not an
    /// accepted success of the same revision is contradictory.
    pub fn ordinary_input_edge(
        &self,
        run: &str,
        consumer: &str,
        input: &str,
        upstream: &str,
    ) -> std::result::Result<Option<CatalogWorkspaceEdge>, flow_model::Error> {
        let invalid = flow_model::Error("CATALOG_SELECTION_UNAVAILABLE");
        let Some(c) = self.receipt_by_task(run, consumer) else {
            return Ok(None);
        };
        if !c.succeeded {
            return Ok(None);
        }
        let u = self.receipt_by_task(run, upstream).ok_or(invalid)?;
        self.data_edge(&c.invocation, &c.commit, input, &u.invocation, &u.commit)
            .map(Some)
            .ok_or(invalid)
    }

    /// Retained predecessor lists as unnamed (`declared`) edges between
    /// exact accepted successes, for a source whose route keeps no named
    /// DATA bindings: they do not distinguish DATA inputs from ordering.
    /// An accepted success was admitted only after each predecessor
    /// succeeded, or (a tolerant join) was accepted as a failure, which is
    /// no edge; an accepted consumer of an unaccepted predecessor is
    /// contradictory.
    pub fn retained_predecessor_edges(
        &self,
    ) -> std::result::Result<Vec<CatalogWorkspaceEdge>, flow_model::Error> {
        let mut edges = Vec::new();
        for consumer in self.receipts.iter().filter(|r| r.succeeded) {
            let id = &consumer.invocation;
            let invocation = self
                .invocations
                .binary_search_by(|i| i.id.cmp(id))
                .map(|n| &self.invocations[n])
                .map_err(|_| flow_model::Error("CATALOG_SELECTION_UNAVAILABLE"))?;
            for task in &invocation.predecessors {
                let upstream = self
                    .receipt(&InvocationId {
                        run: id.run.clone(),
                        revision: id.revision.clone(),
                        task: task.clone(),
                    })
                    .ok_or(flow_model::Error("CATALOG_SELECTION_UNAVAILABLE"))?;
                if !upstream.succeeded {
                    continue;
                }
                edges.push(CatalogWorkspaceEdge {
                    consumer: id.clone(),
                    consumer_commit: consumer.commit.clone(),
                    input: None,
                    upstream: upstream.invocation.clone(),
                    upstream_commit: upstream.commit.clone(),
                });
            }
        }
        Ok(edges)
    }

    /// Label the accepted materialization of one asset of a retained
    /// dependent materialization DAG with its asset key, and add the named
    /// DATA edge of each supplied input between the exact receipts the
    /// report names (by task and commit). A report without an accepted
    /// materialization adds nothing.
    pub fn add_dag_report(
        &mut self,
        report: &preview_materialization::PreviewMaterializationReport,
    ) -> std::result::Result<(), flow_model::Error> {
        let invalid = flow_model::Error("CATALOG_SELECTION_UNAVAILABLE");
        let Some(m) = &report.materialization else {
            return Ok(());
        };
        self.label(&m.id, &report.asset, None, None)
            .map_err(|_| invalid)?;
        let by_commit = |task: &str, commit: &str| {
            let mut found = self.receipts.iter().filter(|r| r.commit == commit);
            let first = found.next()?;
            (found.next().is_none() && first.invocation.task == task).then_some(first)
        };
        let mut edges = Vec::new();
        for input in report.supplied_inputs.iter().flatten() {
            let (c, u) = by_commit(&input.consumer, &input.consumer_commit)
                .zip(by_commit(&input.upstream, &input.upstream_commit))
                .ok_or(invalid)?;
            edges.push(
                self.data_edge(
                    &c.invocation,
                    &c.commit,
                    &input.input,
                    &u.invocation,
                    &u.commit,
                )
                .ok_or(invalid)?,
            );
        }
        self.edges.extend(edges);
        Ok(())
    }

    fn label(
        &mut self,
        materialization: &str,
        asset: &str,
        partition: Option<String>,
        calendar_contract: Option<&str>,
    ) -> Result<()> {
        let row = self
            .partitions
            .iter_mut()
            .find(|row| row.materialization == materialization)
            .ok_or(CommandError::Format)?;
        // A second, different label for one materialization is contradictory.
        require(row.asset.is_none() || row.asset.as_deref() == Some(asset))?;
        row.asset = Some(asset.into());
        row.partition = partition;
        row.calendar_contract = calendar_contract.map(Into::into);
        Ok(())
    }

    /// Label the accepted outputs and checks of one ordinary asset task with
    /// its retained declaration: each output's authored key (by its declared
    /// coordinate) and each check's name and severity (by its contract on
    /// that output). A label that contradicts one already known refuses;
    /// an output or check the declaration does not name keeps its identity.
    pub fn add_asset_contract(
        &mut self,
        producer: &InvocationId,
        contract: &AssetOutputContract,
    ) -> std::result::Result<(), flow_model::Error> {
        let keys: Vec<_> = self
            .partitions
            .iter()
            .filter(|r| &r.producer == producer)
            .filter_map(|r| Some((r.coordinate.clone(), contract.key_of(&r.coordinate)?.into())))
            .collect();
        self.add_asset_keys(producer, &keys)?;
        for check in self.checks.iter_mut().filter(|c| &c.evaluator == producer) {
            let Some(coordinate) = self
                .partitions
                .iter()
                .find(|r| r.materialization == check.materialization)
                .map(|r| &r.coordinate)
            else {
                continue;
            };
            if let Some(declared) = contract
                .checks()
                .iter()
                .find(|d| d.contract == check.contract && &d.coordinate == coordinate)
            {
                check.name = Some(declared.name.clone());
                check.severity = Some(declared.severity);
            }
        }
        Ok(())
    }

    /// Label the accepted outputs of one producer with the authored keys it
    /// retained, as `(coordinate, key)`. A key that contradicts one already
    /// known refuses; an output it does not name keeps its identity.
    pub fn add_asset_keys(
        &mut self,
        producer: &InvocationId,
        keys: &[(String, String)],
    ) -> std::result::Result<(), flow_model::Error> {
        for row in self
            .partitions
            .iter_mut()
            .filter(|r| &r.producer == producer)
        {
            let Some((_, key)) = keys.iter().find(|(c, _)| *c == row.coordinate) else {
                continue;
            };
            if row.asset.as_deref().is_some_and(|known| known != key) {
                return Err(flow_model::Error("CATALOG_SELECTION_UNAVAILABLE"));
            }
            row.asset = Some(key.clone());
        }
        Ok(())
    }

    /// Project accepted outputs and check proposals of one accepted bundle.
    pub fn add_bundle(
        &mut self,
        receipt: &CatalogWorkspaceReceipt,
        bundle: &flow_model::result_bundle::ResultBundle,
    ) -> std::result::Result<(), flow_model::Error> {
        let invalid = flow_model::Error("CATALOG_SELECTION_UNAVAILABLE");
        if bundle.outcome_digest() != receipt.outcome {
            return Err(invalid);
        }
        let commit = &receipt.commit;
        for m in NativeMaterialization::from_accepted_bundle(commit, bundle) {
            self.partitions.push(CatalogWorkspacePartition {
                asset: None,
                partition: None,
                kind: WorkspaceOutputKind::Materialized,
                version: Some(m.artifact.blob_digest().to_owned()),
                bytes: Some(m.artifact.byte_count()),
                materialization: m.id,
                commit: m.commit,
                binding: m.binding,
                coordinate: m.coordinate,
                producer: receipt.invocation.clone(),
                calendar_contract: None,
            });
        }
        if let ProposedOutcome::Succeeded {
            outputs, checks, ..
        } = bundle.proposal()
        {
            for output in outputs {
                if output.coverage != Coverage::CompletedEmpty {
                    continue;
                }
                let id = flow_model::identity::blob_digest(
                    format!(
                        "rustflow/native-completed-empty/v1\0{}\0{}\0{}",
                        bundle.workspace(),
                        commit,
                        output.coordinate
                    )
                    .as_bytes(),
                );
                self.partitions.push(CatalogWorkspacePartition {
                    asset: None,
                    partition: None,
                    kind: WorkspaceOutputKind::CompletedEmpty,
                    materialization: format!("completed_empty:{id}"),
                    commit: commit.clone(),
                    binding: output.binding.clone(),
                    coordinate: output.coordinate.clone(),
                    producer: receipt.invocation.clone(),
                    version: None,
                    bytes: None,
                    calendar_contract: None,
                });
            }
            for check in checks {
                use flow_model::check::Verdict;
                self.checks.push(CatalogWorkspaceCheck {
                    commit: commit.clone(),
                    evaluator: receipt.invocation.clone(),
                    contract: check.contract.clone(),
                    materialization: check.subject.materialization_id.clone(),
                    verdict: match check.verdict {
                        Verdict::Pass => "pass",
                        Verdict::Fail => "fail",
                        Verdict::Error => "error",
                        Verdict::NotRun => "not_run",
                    },
                    name: None,
                    severity: None,
                });
            }
        }
        if self.partitions.len() > MAX_WORKSPACE_OUTPUTS
            || self.checks.len() > MAX_WORKSPACE_OUTPUTS
        {
            return Err(invalid);
        }
        Ok(())
    }

    /// Check the source's own structure: sorted unique identities, attempts
    /// joined to their invocations, receipts joined to their attempts. Both
    /// backends call this before returning a source.
    pub fn validate(&self) -> bool {
        let ids = |a: &CatalogWorkspaceInvocation, b: &CatalogWorkspaceInvocation| a.id < b.id;
        self.invocations.windows(2).all(|w| ids(&w[0], &w[1]))
            && self.invocations.iter().all(|i| {
                i.id.is_valid()
                    && i.epoch >= 0
                    && i.predecessors.iter().all(|p| valid_key(p))
                    && !i.definition.is_empty()
                    && i.definition.len() <= 256
            })
            && self.attempts.iter().all(|a| {
                valid_key(&a.id)
                    && valid_key(&a.worker)
                    && a.epoch > 0
                    && self
                        .invocations
                        .get(a.invocation)
                        .is_some_and(|i| a.epoch <= i.epoch)
            })
            && self
                .attempts
                .windows(2)
                .all(|w| (w[0].invocation, w[0].epoch) < (w[1].invocation, w[1].epoch))
            && self
                .receipts
                .windows(2)
                .all(|w| w[0].invocation < w[1].invocation)
            && self.receipts.iter().all(|r| {
                valid_key(&r.commit)
                    // An engine source publishes the keyed outcome ID.
                    && (valid_digest(&r.outcome) || keyed_id(&r.outcome))
                    && self
                        .invocations
                        .binary_search_by(|i| i.id.cmp(&r.invocation))
                        .is_ok_and(|n| {
                            self.invocations[n].state == WorkspaceInvocationState::Accepted
                                && self
                                    .attempts
                                    .binary_search_by(|a| {
                                        (a.invocation, a.epoch).cmp(&(n, r.epoch))
                                    })
                                    .is_ok_and(|k| {
                                        let a = &self.attempts[k];
                                        a.id == r.attempt
                                            && a.worker == r.worker
                                            && a.state == WorkspaceAttemptState::Accepted
                                    })
                        })
            })
            && self
                .workers
                .windows(2)
                .all(|w| w[0].incarnation < w[1].incarnation)
            && self.workers.iter().all(|w| valid_key(&w.incarnation))
    }
}

fn bounded<T>(rows: Vec<T>, max: usize) -> Result<Vec<T>> {
    require(rows.len() <= max)?;
    Ok(rows)
}

fn table(tx: &Connection, name: &str) -> Result<bool> {
    Ok(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        [name],
        |row| row.get(0),
    )?)
}

impl SqliteTaskStore {
    /// Read one workspace catalog source in a single read-only snapshot.
    pub fn read_workspace_catalog_source(&self) -> Result<CatalogWorkspaceSource> {
        require(self.conn.is_readonly(rusqlite::MAIN_DB)?)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let source = self.read_workspace_catalog_at(&tx)?;
        tx.commit()?;
        Ok(source)
    }

    fn read_workspace_catalog_at(
        &self,
        tx: &rusqlite::Transaction<'_>,
    ) -> Result<CatalogWorkspaceSource> {
        let namespace = &self.deployment.namespace;
        let incarnation = &self.deployment.incarnation;
        let captured_at_ms = u64::try_from(now(tx)?).map_err(|_| CommandError::Format)?;
        let workers = tx
            .prepare(
                "SELECT incarnation, logical_id, host, slot, slots, registered_at_ms
                 FROM worker ORDER BY incarnation LIMIT ?1",
            )?
            .query_map([MAX_WORKSPACE_WORKERS as i64 + 1], |row| {
                Ok(CatalogWorkspaceWorker {
                    incarnation: row.get(0)?,
                    logical_id: row.get(1)?,
                    host: row.get(2)?,
                    slot: row.get(3)?,
                    slots: row.get(4)?,
                    registered_at_ms: row.get(5)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let workers = bounded(workers, MAX_WORKSPACE_WORKERS)?;
        let mut invocations = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT i.run, i.revision, i.task, i.definition, i.state, i.epoch, i.predecessors,
                        i.retry_max, l.submitted_at_ms
                 FROM invocation i LEFT JOIN invocation_lifecycle l USING (run, revision, task)
                 ORDER BY i.run, i.revision, i.task LIMIT ?1",
            )?;
            let mut rows = stmt.query([MAX_WORKSPACE_INVOCATIONS as i64 + 1])?;
            while let Some(row) = rows.next()? {
                let state: String = row.get(4)?;
                let predecessors: String = row.get(6)?;
                invocations.push(CatalogWorkspaceInvocation {
                    id: read_id(row)?,
                    definition: row.get(3)?,
                    state: WorkspaceInvocationState::from_sqlite(&state)
                        .ok_or(CommandError::Format)?,
                    epoch: row.get(5)?,
                    predecessors: serde_json::from_str(&predecessors)
                        .map_err(|_| CommandError::Format)?,
                    retry_max: row.get(7)?,
                    submitted_at_ms: row.get(8)?,
                });
                require(invocations.len() <= MAX_WORKSPACE_INVOCATIONS)?;
            }
        }
        let mut attempts = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT a.run, a.revision, a.task, a.id, a.epoch, a.worker,
                        a.state, f.failed_at_ms, f.eligible_at_ms, a.deployment,
                        l.ready_at_ms, l.claimed_at_ms, l.ended_at_ms, l.last_renewed_at_ms,
                        l.renewals, l.ended_as, l.reported, l.worker_started_at_ms,
                        l.worker_finished_at_ms, l.cpu_ms, l.peak_rss_bytes, l.failure_message
                 FROM attempt a LEFT JOIN preview_retry_failure f USING (run, revision, task, epoch)
                 LEFT JOIN attempt_lifecycle l ON l.attempt = a.id
                 ORDER BY a.run, a.revision, a.task, a.epoch LIMIT ?1",
            )?;
            let mut rows = stmt.query([MAX_WORKSPACE_ATTEMPTS as i64 + 1])?;
            let mut at = 0;
            while let Some(row) = rows.next()? {
                let id = read_id(row)?;
                // Both listings share the (run, revision, task) order.
                while invocations.get(at).is_some_and(|i| i.id < id) {
                    at += 1;
                }
                require(invocations.get(at).is_some_and(|i| i.id == id))?;
                let state: String = row.get(6)?;
                let deployment: String = row.get(9)?;
                // Attempts of an earlier incarnation would need their own scope.
                require(&deployment == incarnation)?;
                attempts.push(CatalogWorkspaceAttempt {
                    id: row.get(3)?,
                    invocation: at,
                    epoch: row.get(4)?,
                    worker: row.get(5)?,
                    state: WorkspaceAttemptState::from_sqlite(&state)
                        .ok_or(CommandError::Format)?,
                    retry_failed_at_ms: row.get(7)?,
                    retry_eligible_at_ms: row.get(8)?,
                    lifecycle: CatalogWorkspaceLifecycle {
                        ready_at_ms: row.get(10)?,
                        claimed_at_ms: row.get(11)?,
                        ended_at_ms: row.get(12)?,
                        last_renewed_at_ms: row.get(13)?,
                        renewals: row.get(14)?,
                        ended_as: row.get(15)?,
                        reported: row.get(16)?,
                        worker_started_at_ms: row.get(17)?,
                        worker_finished_at_ms: row.get(18)?,
                        cpu_ms: row.get(19)?,
                        peak_rss_bytes: row.get(20)?,
                        failure: row.get(21)?,
                    },
                });
                require(attempts.len() <= MAX_WORKSPACE_ATTEMPTS)?;
            }
        }
        let mut receipts = Vec::new();
        let mut bundled = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT a.run, a.revision, a.task, a.commit_id, a.epoch, a.succeeded, a.digest,
                        t.id, t.worker, a.cutoff_accepted_at_ms, a.bundled
                 FROM accepted a JOIN attempt t USING (run, revision, task, epoch)
                 ORDER BY a.run, a.revision, a.task LIMIT ?1",
            )?;
            let mut rows = stmt.query([MAX_WORKSPACE_INVOCATIONS as i64 + 1])?;
            while let Some(row) = rows.next()? {
                if row.get::<_, bool>(10)? {
                    bundled.push(receipts.len());
                }
                receipts.push(CatalogWorkspaceReceipt {
                    invocation: read_id(row)?,
                    commit: row.get(3)?,
                    epoch: row.get(4)?,
                    succeeded: row.get(5)?,
                    outcome: row.get(6)?,
                    attempt: row.get(7)?,
                    worker: row.get(8)?,
                    cutoff_accepted_at_ms: row.get(9)?,
                });
                require(receipts.len() <= MAX_WORKSPACE_INVOCATIONS)?;
            }
        }
        let trigger_runs: BTreeMap<String, String> = tx
            .prepare(
                "SELECT run_id, trigger_key FROM trigger_logical_run ORDER BY run_id LIMIT ?1",
            )?
            .query_map([MAX_WORKSPACE_EVALUATIONS as i64 + 1], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        require(trigger_runs.len() <= MAX_WORKSPACE_EVALUATIONS)?;
        let mut source = CatalogWorkspaceSource {
            deployment: self.deployment.clone(),
            backend: "sqlite",
            captured_at_ms,
            // Format 102 records lifecycle in the transitions themselves.
            lifecycle: true,
            workers,
            invocations,
            attempts,
            receipts,
            partitions: Vec::new(),
            checks: Vec::new(),
            edges: Vec::new(),
            data_bindings: "not_retained",
            holds: read_holds(tx)?,
            triggers: read_triggers(tx)?,
            trigger_runs,
            plan_budgets: read_plan_budgets(tx)?,
            structures: Vec::new(),
            run_flows: BTreeMap::new(),
            facts: Default::default(),
        };
        require(source.validate())?;
        for n in bundled {
            let receipt = source.receipts[n].clone();
            if !receipt.succeeded {
                continue;
            }
            let Some(bundle) = Self::read_bundle_at(tx, namespace, &receipt.commit)? else {
                continue;
            };
            source
                .add_bundle(&receipt, &bundle)
                .map_err(|_| CommandError::Format)?;
            // Authored keys and check names of an ordinary asset task.
            if let Some(contract) = ordinary_assets::read(tx, &receipt.invocation)? {
                source
                    .add_asset_contract(&receipt.invocation, &contract)
                    .map_err(|_| CommandError::Format)?;
            }
        }
        // Authored keys of a standalone materialization.
        for (producer, keys) in preview_materialization::catalog_standalone_keys(tx)? {
            source
                .add_asset_keys(&producer, &keys)
                .map_err(|_| CommandError::Format)?;
        }
        let mut edges = Vec::new();
        if let Some(evidence) = mapped_window_sink::catalog_two_day(tx, &self.deployment)? {
            source.data_bindings = "mapped_window_sink";
            let pin = &evidence.requested_coverage;
            if let Some(accepted) = &evidence.accepted_coverage {
                for (day, m) in pin.days.iter().zip(&accepted.days) {
                    let key = format!("civil-day:{}", day.day_start_local_seconds);
                    source.label(
                        &m.id,
                        &pin.civil_asset,
                        Some(key),
                        Some(&pin.calendar_contract_id),
                    )?;
                }
                source.label(
                    &accepted.unpartitioned.id,
                    &pin.unpartitioned_asset,
                    None,
                    None,
                )?;
                let consumer = &accepted.receipt.completion;
                for (input, upstream) in &evidence.inputs {
                    // An accepted sink consumed every bound input.
                    let upstream = upstream.as_ref().ok_or(CommandError::Format)?;
                    edges.push(source.edge(consumer, input, upstream)?);
                }
            }
        } else if let Some(assets) = preview_materialization::catalog_dag_assets(tx)? {
            source.data_bindings = "materialization_dag";
            for asset in assets {
                let report = preview_materialization::inspect(tx, &self.deployment, &asset)?;
                require(report.asset == asset)?;
                source
                    .add_dag_report(&report)
                    .map_err(|_| CommandError::Format)?;
            }
            edges.append(&mut source.edges);
        } else if source
            .invocations
            .iter()
            .any(|i| i.id.run == local_preview::RUN)
        {
            // The local preview route retains one canonical keyword-to-producer
            // map per invocation. A route that keeps no such map (or refuses
            // this passive read) keeps its retained predecessors (below),
            // never guessed DATA bindings.
            match Self::read_preview_with_inputs(tx, None, now(tx)?) {
                Ok(read) => {
                    if let Some(inputs) = read.inputs {
                        source.data_bindings = "ordinary_inputs";
                        for (consumer, map) in inputs {
                            let Some(c) = source.receipt_by_task(local_preview::RUN, &consumer)
                            else {
                                continue;
                            };
                            if !c.succeeded {
                                continue;
                            }
                            let c =
                                lookup(tx, namespace, &c.commit)?.ok_or(CommandError::Format)?;
                            for (input, producer) in map {
                                let u = source
                                    .receipt_by_task(local_preview::RUN, &producer)
                                    .ok_or(CommandError::Format)?;
                                let u = lookup(tx, namespace, &u.commit)?
                                    .ok_or(CommandError::Format)?;
                                edges.push(source.edge(&c.completion, &input, &u.completion)?);
                            }
                        }
                    }
                }
                Err(CommandError::Rejected(_)) => {}
                Err(error) => return Err(error),
            }
        }
        if source.data_bindings == "not_retained" {
            source.data_bindings = "retained_predecessors";
            edges = source
                .retained_predecessor_edges()
                .map_err(|_| CommandError::Format)?;
        }
        edges.sort_unstable();
        edges.dedup();
        source.edges = edges;
        Ok(source)
    }
}

/// Unreleased reservations whose invocation is held, cancelled after
/// admission or accepted as a failure, and released reservations with a
/// recorded release decision. Active (claimed) reservations are not holds.
fn read_holds(tx: &Connection) -> Result<Vec<CatalogWorkspaceHold>> {
    let mut stmt = tx.prepare(
        "SELECT r.run, r.revision, r.task, r.generation, a.id, r.released, i.state, c.succeeded,
                h.release_generation, h.authority, h.actor, h.reason, h.evidence IS NOT NULL
         FROM write_reservation r JOIN invocation i USING (run, revision, task)
         JOIN attempt a ON (a.run, a.revision, a.task, a.epoch) = (r.run, r.revision, r.task, r.epoch)
         LEFT JOIN accepted c ON (c.run, c.revision, c.task, c.epoch) = (r.run, r.revision, r.task, r.epoch)
         LEFT JOIN hold_release h ON h.hold_generation = r.generation
         WHERE r.released = 0 OR h.hold_generation IS NOT NULL
         ORDER BY r.generation LIMIT ?1",
    )?;
    let mut rows = stmt.query([MAX_WORKSPACE_HOLDS as i64 + 1])?;
    let mut holds = Vec::new();
    while let Some(row) = rows.next()? {
        let state: String = row.get(6)?;
        let succeeded: Option<bool> = row.get(7)?;
        let released: bool = row.get(5)?;
        let reason = match (state.as_str(), succeeded) {
            ("held", _) => "prior_dispatch_unresolved",
            ("cancel_held", _) => "cancelled_after_admission",
            ("accepted", Some(false)) => "accepted_failure",
            // A live claim keeps its reservation; it is not a hold.
            ("claimed", _) if !released => continue,
            // A released hold keeps the state it was released from, or its
            // accepted outcome; the release decision is the record here.
            (_, _) if released => "released",
            _ => return Err(CommandError::Format),
        };
        let release = match row.get::<_, Option<i64>>(8)? {
            Some(generation) => Some(CatalogWorkspaceHoldRelease {
                generation,
                authority: row.get(9)?,
                actor: row.get(10)?,
                reason: row.get(11)?,
                assessed: row.get(12)?,
            }),
            None => None,
        };
        require(released == release.is_some())?;
        holds.push(CatalogWorkspaceHold {
            generation: row.get(3)?,
            invocation: read_id(row)?,
            attempt: row.get(4)?,
            reason,
            release,
            writes: Vec::new(),
        });
        require(holds.len() <= MAX_WORKSPACE_HOLDS)?;
    }
    let mut writes = tx.prepare(
        "SELECT kind, name, slice FROM declared_write WHERE (run, revision, task) = (?1, ?2, ?3)
         ORDER BY kind, name, slice LIMIT 257",
    )?;
    for hold in &mut holds {
        let id = &hold.invocation;
        hold.writes = writes
            .query_map(params![id.run, id.revision, id.task], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .collect::<rusqlite::Result<_>>()?;
        require(hold.writes.len() <= 256)?;
    }
    Ok(holds)
}

/// The stock ordinary plan's recorded budgets, if any.
fn read_plan_budgets(tx: &Connection) -> Result<Vec<CatalogWorkspacePlanBudgets>> {
    if !table(tx, "preview_budgets")? {
        return Ok(Vec::new());
    }
    let mut stmt =
        tx.prepare("SELECT revision, task_ms, exchange_ms, staging_ms FROM preview_budgets")?;
    let rows = stmt
        .query_map([], |row| {
            Ok(CatalogWorkspacePlanBudgets {
                run: super::super::local_preview::RUN.to_owned(),
                revision: row.get(0)?,
                task_ms: row.get(1)?,
                exchange_ms: row.get(2)?,
                staging_ms: row.get(3)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

fn read_triggers(tx: &Connection) -> Result<Vec<CatalogWorkspaceTrigger>> {
    fn entry(
        triggers: &mut BTreeMap<String, CatalogWorkspaceTrigger>,
        key: String,
    ) -> &mut CatalogWorkspaceTrigger {
        triggers
            .entry(key.clone())
            .or_insert_with(|| CatalogWorkspaceTrigger {
                key,
                kind: None,
                target_task: None,
                evaluations: Vec::new(),
            })
    }
    let mut triggers = BTreeMap::<String, CatalogWorkspaceTrigger>::new();
    let mut evaluations = 0;
    let mut by_id = BTreeMap::<(String, String), usize>::new();
    {
        let mut stmt = tx.prepare(
            "SELECT trigger_key, evaluation_id, revision FROM trigger_evaluation
             ORDER BY trigger_key, revision LIMIT ?1",
        )?;
        let mut rows = stmt.query([MAX_WORKSPACE_EVALUATIONS as i64 + 1])?;
        while let Some(row) = rows.next()? {
            let key: String = row.get(0)?;
            let id: String = row.get(1)?;
            let trigger = entry(&mut triggers, key.clone());
            by_id.insert((key, id.clone()), trigger.evaluations.len());
            trigger.evaluations.push(CatalogWorkspaceEvaluation {
                id,
                revision: row.get(2)?,
                requests: Vec::new(),
            });
            evaluations += 1;
            require(evaluations <= MAX_WORKSPACE_EVALUATIONS)?;
        }
    }
    {
        let mut stmt = tx.prepare(
            "SELECT r.trigger_key, r.evaluation_id, r.request_key, l.run_id
             FROM trigger_evaluation_request r
             LEFT JOIN trigger_logical_run l USING (trigger_key, request_key)
             ORDER BY r.trigger_key, r.evaluation_id, r.ordinal LIMIT ?1",
        )?;
        let mut rows = stmt.query([MAX_WORKSPACE_EVALUATIONS as i64 * 64 + 1])?;
        while let Some(row) = rows.next()? {
            let (key, id): (String, String) = (row.get(0)?, row.get(1)?);
            let n = *by_id.get(&(key.clone(), id)).ok_or(CommandError::Format)?;
            triggers
                .get_mut(&key)
                .ok_or(CommandError::Format)?
                .evaluations[n]
                .requests
                .push((row.get(2)?, row.get(3)?));
        }
    }
    let schedules = tx
        .prepare(
            "SELECT d.trigger_key, c.task FROM daily_schedule_registration d
             JOIN catalog_task_cut c ON c.digest = d.target_digest ORDER BY d.trigger_key",
        )?
        .query_map([], |row| Ok((row.get::<_, String>(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<Vec<(String, String)>>>()?;
    for (key, task) in schedules {
        let trigger = entry(&mut triggers, key);
        trigger.kind = Some("schedule");
        trigger.target_task = Some(task);
    }
    if table(tx, "sensor_acceptance")? {
        let sensors = tx
            .prepare("SELECT DISTINCT trigger_key FROM sensor_acceptance ORDER BY trigger_key")?
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for key in sensors {
            let trigger = triggers.get_mut(&key).ok_or(CommandError::Format)?;
            require(trigger.kind.is_none())?;
            trigger.kind = Some("sensor");
        }
    }
    Ok(triggers.into_values().collect())
}

#[cfg(test)]
mod tests;

/// A keyed version or outcome ID: 32 lowercase hexadecimal digits.
fn keyed_id(text: &str) -> bool {
    text.len() == 32 && text.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}
