//! The single task lifecycle: submit, claim, renew, complete and settle,
//! written once over the row interface of `flow-store-api`.
//!
//! Every command is one short transaction: load a context under the
//! backend's locks, decide with the pure functions of [`decide`], apply the
//! resulting mutations, commit. There is no SQL and no backend name here.
//! See `ARCHITECTURE.md` in this crate.

pub mod assets;
pub mod automation;
pub mod catalog;
#[cfg(feature = "conformance")]
pub mod conformance;
pub mod consumers;
pub mod decide;
pub mod destination;
pub mod eligibility;
pub mod envelope;
pub mod evidence;
pub mod expansion;
pub mod generation;
pub mod history;
pub mod limits;
pub mod lineage;
pub mod lineage_import;
pub mod link;
pub mod maintenance;
pub mod observed;
pub mod order;
pub mod partition;
pub mod partition_domains;
pub mod plan;
pub mod project;
pub mod protect;
mod restore;
pub mod retention;
pub mod retry;
pub mod runs;
pub mod sources;
pub mod streams;
pub mod structure;
pub mod trigger;
pub mod values;
mod workers;

pub use assets::{CheckSpec, ReportedCheck, TaskAssets};
pub use automation::{AutomationPass, AutomationWork, Dispatched, Evaluated};
pub use decide::{
    Admission, AssetInput, CAPABILITY_ARTIFACT_STORES, FAILURE_INPUT_MISSING,
    FAILURE_INPUT_UNAVAILABLE, Input, InputReport, LimitHolder, OutputSlice, OutputSlices, Refusal,
    Settlement, Verdict, Wait, reachable_stores,
};
pub use envelope::{
    BodyStarted, Deferral, Deferred, Envelope, Evaluation, EvaluationRequest, Output, Paced,
    RecoveryDecision, Status, Value,
};
pub use link::{Rerun, RerunDecision};
pub use maintenance::{
    MaintenanceClaim, MaintenanceFence, MaintenanceRefusal, MaintenanceSettings, MaintenanceStatus,
    MaintenanceStep,
};
pub use plan::{
    CONTEXT_BYTES, Diagnostic, EdgeSpec, Evaluator, INVALID_EVALUATOR_PLAN, INVALID_RUN_CONTEXT,
    Limits, PlanSpec, RUN_CONTEXT_TOO_LARGE, RunRequest, SlotContract, TaskSpec, WriteScope,
    context_digest, context_document,
};
pub use protect::{
    MAX_ACTOR_BYTES, MAX_EXPLANATION_BYTES, REPEAT_RISK, Resolve, ResolveRequest, Resolved,
    valid_actor, valid_explanation,
};
pub use restore::RestoreReport;
pub use retry::{Backoff, RetryOn, RetryPolicy};
pub use runs::{OnLimit, RUN_LIMIT_REACHED, RunLimit, RunLimitView};
pub use workers::{Published, TaskExplanation, TaskView, WorkerInspection, WorkerVerdict};

use decide::{ClaimDecision, CompleteDecision, DeferDecision};
use flow_model::native_task::{
    Cancellation, Deployment, Fence, InvocationId, MAX_DISCOVERY_PAGE, MAX_LEASE_MS, Receipt,
    Recovery, Rejection, RunCancellation, valid_key,
};
use flow_store_api::*;
use std::collections::BTreeMap;
use std::fmt;

#[derive(Debug)]
pub enum Error {
    /// A definite refusal. Nothing was written.
    Rejected(Rejection),
    /// The plan or run request is not admissible; each diagnostic has a stable code.
    Invalid(Vec<Diagnostic>),
    /// The commit's fate is unknown. Resolve by identity (`lookup` for a
    /// completion, a repeated idempotent call otherwise); never assume rollback.
    CommitUnknown,
    /// A targeted claim that guard 5 or 6 refuses for this worker. Nothing
    /// was written; the task stays `ready` for an eligible worker.
    Refused(Refusal),
    /// A completion, deferral or restore names objects the orphan sweep is
    /// removing ([`values`]). Nothing was written: store each object again,
    /// record it with [`Engine::stored_again`], then repeat the command.
    StoreAgain(values::StoreAgain),
    /// A capturing task's completion whose source moved since its claim
    /// ([`sources::SOURCE_SUPERSEDED`]). Nothing was written: the worker
    /// fails the attempt with [`sources::FAILURE_SOURCE_SUPERSEDED`].
    SourceSuperseded(String),
    Store(StoreError),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rejected(reason) => write!(f, "command rejected: {reason:?}"),
            Self::Invalid(found) => {
                write!(f, "plan refused:")?;
                found
                    .iter()
                    .try_for_each(|d| write!(f, " [{}] {}", d.code, d.message))
            }
            Self::CommitUnknown => f.write_str("commit outcome unknown; resolve by lookup"),
            Self::Refused(refusal) => write!(f, "claim refused for this worker: {refusal:?}"),
            Self::StoreAgain(rows) => {
                write!(f, "store these objects again:")?;
                rows.iter()
                    .try_for_each(|row| write!(f, " {} ({})", row.digest, row.state.as_str()))
            }
            Self::SourceSuperseded(message) => f.write_str(message),
            Self::Store(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for Error {}

impl From<Rejection> for Error {
    fn from(value: Rejection) -> Self {
        Self::Rejected(value)
    }
}

impl From<StoreError> for Error {
    fn from(value: StoreError) -> Self {
        Self::Store(value)
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// What [`Engine::list_runs`] lists: key order unless `newest`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RunListing<'a> {
    pub flow: Option<&'a str>,
    pub state: Option<RunState>,
    pub newest: bool,
    pub after: Option<&'a str>,
    pub limit: u32,
}

/// Capability document of a worker that measured nothing.
pub const EMPTY_CAPABILITY: &str = "{}";
/// Bound on a stored capability document.
pub const MAX_CAPABILITY_BYTES: usize = 16 * 1024;
/// How often a serving worker's loop raises its `last_seen_at_ms`
/// ([`Engine::heartbeat_worker`]).
pub const WORKER_HEARTBEAT_MS: i64 = 5_000;
/// A worker incarnation unseen this long is no longer live: it does not
/// hold its named logical slot and `tasks explain` does not count it. Six
/// heartbeats, so a busy loop is never mistaken for a dead one.
pub const WORKER_LIVE_MS: i64 = 6 * WORKER_HEARTBEAT_MS;
/// A named registration is refused: another incarnation of its logical slot
/// is live and admitting.
pub const WORKER_SLOT_LIVE: &str = "WORKER_SLOT_LIVE";

/// Whether a worker incarnation is live at backend time `now_ms`: it has not
/// exited and was seen within [`WORKER_LIVE_MS`].
pub fn worker_live(row: &WorkerRow, now_ms: i64) -> bool {
    row.exited_at_ms.is_none() && now_ms - row.last_seen_at_ms < WORKER_LIVE_MS
}

/// A worker registration ([`Engine::register`]).
#[derive(Debug, Clone, Copy)]
pub struct Registration<'a> {
    /// From [`Engine::new_incarnation`]; repeated as is after an unknown
    /// commit.
    pub incarnation: &'a str,
    pub logical_id: &'a str,
    pub host: &'a str,
    /// Canonical JSON of at most [`MAX_CAPABILITY_BYTES`].
    pub capability: &'a str,
    /// The worker named its logical slot (`rflow worker --logical-id`).
    pub named: bool,
    /// An incarnation to drain in the same transaction (`--replace`).
    pub replace: Option<&'a str>,
}

/// What [`Engine::register`] recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Registered {
    pub incarnation: String,
    /// The drain time of the `replace` incarnation, when it is registered.
    pub replaced_drain_requested_at_ms: Option<i64>,
    /// Named incarnations of the slot that were no longer live and were
    /// recorded as exited.
    pub retired: Vec<String>,
}

/// The capability revision of a document: its digest.
pub fn capability_revision(document: &str) -> String {
    flow_model::identity::blob_digest(format!("rustflow/capability/v1\0{document}").as_bytes())
}

fn require(ok: bool) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(Rejection::Invalid.into())
    }
}

fn unknown_parent(rerun: &Rerun) -> Error {
    Error::Invalid(vec![Diagnostic {
        code: "RERUN_UNKNOWN_PARENT",
        task: None,
        message: format!("parent run {} is not in this deployment", rerun.parent),
    }])
}

pub(crate) fn committed<T: Tx>(tx: T) -> Result<()> {
    match tx.commit()? {
        CommitOutcome::Committed => Ok(()),
        CommitOutcome::Unknown => Err(Error::CommitUnknown),
    }
}

/// One page of a claim scan ([`Engine::claim_page`]).
#[derive(Debug)]
pub enum ClaimPage {
    /// This worker holds the admitted invocation.
    Claimed(Box<Admission>),
    /// The scan ended: no candidate is left, or the next is not due yet.
    /// Nothing this worker may run is claimable now.
    Empty,
    /// The page's budget ran out first; the scan goes on strictly after
    /// this cursor, in a new transaction.
    More(ClaimCursor),
}

/// Which work a claim may take.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Selector {
    /// Queues served. Empty serves every queue.
    pub queues: Vec<String>,
    /// Claim exactly this invocation or nothing.
    pub only: Option<InvocationId>,
}

impl Selector {
    pub fn only(id: &InvocationId) -> Self {
        Self {
            queues: Vec::new(),
            only: Some(id.clone()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Submitted {
    pub run: String,
    pub revision: String,
    /// The run already existed, sealed, with identical content.
    pub replayed: bool,
}

/// Why an invocation is or is not running, from the guards that decide.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Explanation {
    pub invocation: InvocationRow,
    /// Each guard's answer for the asking worker, in guard order.
    pub guards: Vec<(&'static str, Verdict)>,
    pub predecessors: Vec<(String, InvocationState)>,
    /// Guard 9's evaluated gate tree at this cut: every node's value, each
    /// leaf's reason and evidence. `None` for a task without a gate.
    pub gate: Option<evidence::Node>,
    /// [`order::ORDER_WAIT_WITH_RUN_LIMIT`] when guard 7 holds the run for
    /// its flow's active-run limit while an active run of the flow has a
    /// gated task waiting: a repair run of the flow queues behind it.
    pub hazard: Option<&'static str>,
    /// Each port's slices at the run's pins, for a task with partitions.
    pub partitions: Option<partition::TaskSlices>,
    /// Guard 8's asset input slices: the pins of an earlier admission, or
    /// what an admission now would pin (a `missing` slice is a required
    /// slice with no record), in port then key order.
    pub asset_inputs: Vec<decide::AssetInput>,
    /// Whether [`Self::asset_inputs`] are an earlier admission's pins.
    pub asset_inputs_pinned: bool,
}

/// Why a claim would leave one ready task of a run waiting now, for the
/// waiting runs of `rflow schedules show` and `rflow backfills show`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskWait {
    pub task: String,
    /// Guard 7's [`Wait::RunLimit`] (the whole run waits), [`Wait::Limit`],
    /// [`Wait::LimitRate`] or [`Wait::LimitPaused`] (a named limit has no
    /// free slot, does not admit a unit yet or is paused), or guard 9's
    /// [`Wait::Gate`].
    pub wait: Wait,
    /// As [`Explanation::hazard`].
    pub hazard: Option<&'static str>,
}

impl Explanation {
    /// The verdict a claim by this worker would act on now.
    pub fn verdict(&self) -> &Verdict {
        self.guards
            .iter()
            .map(|(_, verdict)| verdict)
            .find(|verdict| **verdict != Verdict::Admit)
            .unwrap_or(&Verdict::Admit)
    }
}

/// A hold as `recovery inspect` shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HoldView {
    pub invocation: InvocationRow,
    /// The held dispatch's attempt, while it is the invocation's latest:
    /// the fence a reconciled result is accepted under.
    pub attempt: Option<AttemptRow>,
    pub detail: HoldDetail,
    /// The protection rows overlapping the invocation's declared scopes.
    pub scopes: ScopeContext,
}

/// A handle on one deployment. It pins the incarnation it opened, so a
/// handle that outlives a deactivation or a new incarnation writes nothing.
pub struct Engine<S> {
    store: S,
    deployment: Deployment,
    limits: Limits,
    artifacts: Option<ArtifactCheck>,
    maintenance: MaintenanceSettings,
    /// A transaction of this engine committed a run-end wake of a backfill
    /// (`automation::wake`) since [`Engine::take_woken`] last read it.
    woken: bool,
    /// A claim scan of this engine passed a task whose admission another
    /// transaction was deciding, since [`Engine::take_contended`] last
    /// read it.
    contended: bool,
}

/// Verifies an external value where it lives: `true` only when the store
/// named by the reference holds bytes of exactly that size and digest. The
/// engine has no artifact store of its own; `flow_artifacts::Stores::check`
/// is the implementation.
pub type ArtifactCheck = std::sync::Arc<dyn Fn(&ArtifactRef) -> bool + Send + Sync>;

/// Whether a stored output still has the bytes its row records. An inline
/// value is checked against the row itself; an external one only through
/// `check`, and is not intact when there is none to ask.
pub(crate) fn output_intact(output: &OutputRow, check: Option<&ArtifactCheck>) -> bool {
    if output.expired_at_ms.is_some() {
        return false;
    }
    match output.representation {
        Representation::Inline => {
            output.store.is_none()
                && output.size == output.bytes.len() as i64
                && output.digest == flow_model::identity::blob_digest(&output.bytes)
        }
        Representation::External => match (output.artifact(), check) {
            (Some(artifact), Some(check)) => output.bytes.is_empty() && check(&artifact),
            _ => false,
        },
    }
}

/// The same check for a committed checkpoint.
pub(crate) fn checkpoint_intact(row: &CheckpointRow, check: Option<&ArtifactCheck>) -> bool {
    match row.representation {
        Representation::Inline => {
            row.store.is_none()
                && row.size == row.bytes.len() as i64
                && row.digest == flow_model::identity::blob_digest(&row.bytes)
        }
        Representation::External => match (row.artifact(), check) {
            (Some(artifact), Some(check)) => row.bytes.is_empty() && check(&artifact),
            _ => false,
        },
    }
}

impl<S: Store> Engine<S> {
    /// Refuses any store that does not carry the v2 format marker.
    pub fn open(store: S) -> Result<Self> {
        Self::open_with(store, Limits::default())
    }

    pub fn open_with(mut store: S, limits: Limits) -> Result<Self> {
        let (row, _) = store.begin(Intent::Read)?.load_deployment()?;
        if !valid_key(&row.namespace) || !valid_key(&row.incarnation) {
            return Err(StoreError::Corrupt("deployment identity".into()).into());
        }
        Ok(Self {
            store,
            deployment: Deployment {
                namespace: row.namespace,
                incarnation: row.incarnation,
            },
            limits,
            artifacts: None,
            maintenance: MaintenanceSettings::default(),
            woken: false,
            contended: false,
        })
    }

    /// Whether a transaction of this engine made a backfill due now because
    /// it ended one of its member runs (`automation::wake`), since the last
    /// call. A worker holding `automation` then runs its next automation
    /// pass at once instead of at its next probe.
    pub fn take_woken(&mut self) -> bool {
        std::mem::take(&mut self.woken)
    }

    /// Whether a claim scan of this engine passed a task because another
    /// transaction was deciding its flow's active-run admission, one of its
    /// named limits or one of its scopes at that moment
    /// ([`decide::Wait::RunLimitBusy`], `LimitBusy`, `ScopeBusy`), since
    /// the last call. A scan that found nothing then proves nothing about
    /// that task: a worker looks again before it exits idle.
    pub fn take_contended(&mut self) -> bool {
        std::mem::take(&mut self.contended)
    }

    /// Give the engine the means to verify external values. Linked runs
    /// bind, and restore accepts, an external output only when this check
    /// confirms it; without one every external output counts as damaged.
    pub fn verify_artifacts_with(&mut self, check: ArtifactCheck) {
        self.artifacts = Some(check);
    }

    pub fn deployment(&self) -> &Deployment {
        &self.deployment
    }

    pub fn limits(&self) -> &Limits {
        &self.limits
    }

    pub fn store_mut(&mut self) -> &mut S {
        &mut self.store
    }

    /// Start a commit group ([`Store::group`]): the commands that follow,
    /// until [`Engine::commit_group`], share one durable commit. Each
    /// command decides and applies exactly what it would alone, in the same
    /// order, and sees what the commands before it in the group wrote; a
    /// command that fails keeps nothing, as alone. So a completion and the
    /// claims it makes possible, or several completions, cost one durable
    /// commit instead of one each.
    ///
    /// What a command of the group returns is its decision, not yet its
    /// durable outcome: nothing may act on it (dispatch a claim, report an
    /// outcome) before `commit_group` returns `Ok`. A process that stops
    /// first loses the whole group, exactly as if it had stopped before the
    /// group's first command; recovery finds what it finds today after such
    /// a stop. `false`: this store commits every command on its own, and
    /// the group changes nothing.
    pub fn group(&mut self) -> Result<bool> {
        Ok(self.store.group()?)
    }

    /// Make the open group durable. [`Error::CommitUnknown`] when the store
    /// cannot tell: every command of the group is then undecided, and each
    /// is resolved by identity as after its own unknown commit (a completion
    /// by [`Engine::lookup`], a claim by its lease).
    pub fn commit_group(&mut self) -> Result<()> {
        match self.store.commit_group()? {
            CommitOutcome::Committed => Ok(()),
            CommitOutcome::Unknown => Err(Error::CommitUnknown),
        }
    }

    /// Roll the open group back: none of its commands is ever durable.
    pub fn abandon_group(&mut self) -> Result<()> {
        Ok(self.store.abandon_group()?)
    }

    /// The backend clock every decision of this deployment uses.
    pub fn now_ms(&mut self) -> Result<i64> {
        Ok(self.store.begin(Intent::Read)?.load_deployment()?.1)
    }

    fn active(pinned: &Deployment, row: &DeploymentRow) -> Result<()> {
        if row.active && row.namespace == pinned.namespace && row.incarnation == pinned.incarnation
        {
            Ok(())
        } else {
            Err(Rejection::Inactive.into())
        }
    }

    /// A fresh worker incarnation. Never reused, even for the same logical worker.
    /// Registers the empty capability document `{}`.
    pub fn register_worker(&mut self, logical_id: &str, host: &str) -> Result<String> {
        self.register_worker_with(logical_id, host, EMPTY_CAPABILITY)
    }

    /// A new worker incarnation identifier for [`Self::register`], unique in
    /// the deployment. Writes no row. A commit whose outcome is unknown is
    /// harmless: the identifier is only used once it is returned.
    pub fn new_incarnation(&mut self) -> Result<String> {
        let mut tx = self.store.begin(Intent::Write)?;
        let fresh = tx.fresh_id()?;
        let _ = tx.commit()?;
        Ok(fresh)
    }

    /// Register `registration.incarnation` ([`Self::new_incarnation`]).
    /// Idempotent: repeating a registration whose commit is unknown returns
    /// the same answer.
    ///
    /// A `named` registration holds its logical slot (WORKER-PLACEMENT
    /// section 3): it is refused with [`WORKER_SLOT_LIVE`] and nothing is
    /// written while another named incarnation of the same `logical_id` is
    /// live ([`worker_live`]) and not draining, unless that is the one
    /// `replace` names. Named incarnations of the slot that are no longer
    /// live are recorded as exited in the same transaction, so a dead
    /// incarnation never blocks a restart and admits nothing if it returns.
    ///
    /// `replace` names an incarnation to drain in the same transaction (the
    /// explicit takeover): it admits nothing new from this commit on and
    /// settles what it holds through the drain and lease rules.
    pub fn register(&mut self, registration: &Registration<'_>) -> Result<Registered> {
        let Registration {
            incarnation,
            logical_id,
            host,
            capability,
            named,
            replace,
        } = *registration;
        require(
            valid_key(incarnation)
                && valid_key(logical_id)
                && valid_key(host)
                && replace.is_none_or(valid_key)
                && !capability.is_empty()
                && capability.len() <= MAX_CAPABILITY_BYTES,
        )?;
        let revision = capability_revision(capability);
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &row)?;
        if let Some(existing) = tx.load_worker(incarnation)? {
            // A repeated registration whose first commit was unknown.
            require(
                existing.logical_id == logical_id
                    && existing.host == host
                    && existing.capability_revision == revision
                    && existing.named == named,
            )?;
            let replaced = match replace {
                Some(old) => tx.load_worker(old)?.and_then(|w| w.drain_requested_at_ms),
                None => None,
            };
            return Ok(Registered {
                incarnation: incarnation.to_owned(),
                replaced_drain_requested_at_ms: replaced,
                retired: Vec::new(),
            });
        }
        let mut mutations = vec![
            Mutation::InsertCapability(CapabilityRow {
                revision: revision.clone(),
                document: capability.to_owned(),
            }),
            Mutation::InsertWorker(WorkerRow {
                incarnation: incarnation.to_owned(),
                deployment_incarnation: row.incarnation.clone(),
                logical_id: logical_id.to_owned(),
                host: host.to_owned(),
                registered_at_ms: now_ms,
                capability_revision: revision,
                drain_requested_at_ms: None,
                last_seen_at_ms: now_ms,
                named,
                exited_at_ms: None,
            }),
        ];
        let mut retired = Vec::new();
        if named {
            let mut after: Option<String> = None;
            loop {
                let page =
                    tx.load_open_workers(logical_id, after.as_deref(), MAX_DISCOVERY_PAGE)?;
                for open in page.iter().filter(|open| open.named) {
                    if Some(open.incarnation.as_str()) == replace {
                        continue;
                    }
                    let current = open.deployment_incarnation == row.incarnation;
                    if current && worker_live(open, now_ms) {
                        if open.drain_requested_at_ms.is_some() {
                            // Finishing what it holds; it admits nothing.
                            continue;
                        }
                        return Err(Error::Invalid(vec![Diagnostic {
                            code: WORKER_SLOT_LIVE,
                            task: None,
                            message: format!(
                                "logical worker {logical_id} already has the live incarnation {} \
                                 on {}, seen {} ms ago; stop it, wait {} ms after it stops, or \
                                 start this one with --replace {}",
                                open.incarnation,
                                open.host,
                                now_ms - open.last_seen_at_ms,
                                WORKER_LIVE_MS,
                                open.incarnation,
                            ),
                        }]));
                    }
                    mutations.push(Mutation::ExitWorker {
                        incarnation: open.incarnation.clone(),
                        at_ms: now_ms,
                    });
                    retired.push(open.incarnation.clone());
                }
                match page.last() {
                    Some(last) if page.len() == MAX_DISCOVERY_PAGE as usize => {
                        after = Some(last.incarnation.clone());
                    }
                    _ => break,
                }
            }
        }
        let mut replaced = None;
        if let Some(old) = replace
            && let Some(worker) = tx.load_worker(old)?
        {
            replaced = Some(worker.drain_requested_at_ms.unwrap_or(now_ms));
            if worker.drain_requested_at_ms.is_none() {
                mutations.push(Mutation::DrainWorker {
                    incarnation: old.to_owned(),
                    at_ms: now_ms,
                });
            }
        }
        tx.apply(mutations)?;
        committed(tx)?;
        Ok(Registered {
            incarnation: incarnation.to_owned(),
            replaced_drain_requested_at_ms: replaced,
            retired,
        })
    }

    /// The serving worker loop's heartbeat: raises `last_seen_at_ms` to the
    /// backend's time, so [`worker_live`] holds while the loop runs. Returns
    /// the row as it was, or `None` when the worker is gone (reaped). An
    /// exited worker is not raised.
    pub fn heartbeat_worker(&mut self, incarnation: &str) -> Result<Option<WorkerRow>> {
        require(valid_key(incarnation))?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (_, now_ms) = tx.load_deployment()?;
        let worker = tx.load_worker(incarnation)?;
        if let Some(row) = &worker
            && row.exited_at_ms.is_none()
            && row.last_seen_at_ms < now_ms
        {
            tx.apply(vec![Mutation::TouchWorker {
                incarnation: incarnation.to_owned(),
                at_ms: now_ms,
            }])?;
            committed(tx)?;
        }
        Ok(worker)
    }

    /// Record that a worker incarnation stopped for good: from this commit
    /// on it admits nothing (guard 1) and `tasks explain` no longer counts
    /// it, while every attempt it holds keeps its fence and completes or
    /// expires as usual. Not a drain: `workers.reap` reads only the drain
    /// and `last_seen_at_ms`. Idempotent: returns the exit time already
    /// recorded, or the one just recorded; `None` when no such worker is
    /// registered.
    pub fn exit_worker(&mut self, incarnation: &str) -> Result<Option<i64>> {
        require(valid_key(incarnation))?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (_, now_ms) = tx.load_deployment()?;
        let Some(worker) = tx.load_worker(incarnation)? else {
            return Ok(None);
        };
        if let Some(at_ms) = worker.exited_at_ms {
            return Ok(Some(at_ms));
        }
        tx.apply(vec![Mutation::ExitWorker {
            incarnation: incarnation.to_owned(),
            at_ms: now_ms,
        }])?;
        committed(tx)?;
        Ok(Some(now_ms))
    }

    /// [`Self::register_worker`] with the capability document the worker
    /// measured: canonical JSON of at most [`MAX_CAPABILITY_BYTES`]. The
    /// engine stores it with its digest as the capability revision; it does
    /// not interpret it (eligibility does).
    pub fn register_worker_with(
        &mut self,
        logical_id: &str,
        host: &str,
        capability: &str,
    ) -> Result<String> {
        require(
            valid_key(logical_id)
                && valid_key(host)
                && !capability.is_empty()
                && capability.len() <= MAX_CAPABILITY_BYTES,
        )?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &row)?;
        let incarnation = tx.fresh_id()?;
        let revision = capability_revision(capability);
        tx.apply(vec![
            Mutation::InsertCapability(CapabilityRow {
                revision: revision.clone(),
                document: capability.to_owned(),
            }),
            Mutation::InsertWorker(WorkerRow {
                incarnation: incarnation.clone(),
                deployment_incarnation: row.incarnation,
                logical_id: logical_id.to_owned(),
                host: host.to_owned(),
                registered_at_ms: now_ms,
                capability_revision: revision,
                drain_requested_at_ms: None,
                last_seen_at_ms: now_ms,
                named: false,
                exited_at_ms: None,
            }),
        ])?;
        committed(tx)?;
        Ok(incarnation)
    }

    /// Ask a worker incarnation to drain: from this commit on it admits
    /// nothing new (guard 1), while every attempt it holds keeps its fence
    /// and completes or expires as usual. Idempotent: returns the drain time
    /// already recorded, or the one just recorded. `None` when no such
    /// worker is registered.
    pub fn drain_worker(&mut self, incarnation: &str) -> Result<Option<i64>> {
        require(valid_key(incarnation))?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &row)?;
        let Some(worker) = tx.load_worker(incarnation)? else {
            return Ok(None);
        };
        if let Some(at_ms) = worker.drain_requested_at_ms {
            return Ok(Some(at_ms));
        }
        tx.apply(vec![Mutation::DrainWorker {
            incarnation: incarnation.to_owned(),
            at_ms: now_ms,
        }])?;
        committed(tx)?;
        Ok(Some(now_ms))
    }

    /// One registered worker incarnation, from one read.
    pub fn worker(&mut self, incarnation: &str) -> Result<Option<WorkerRow>> {
        require(valid_key(incarnation))?;
        Ok(self.store.begin(Intent::Read)?.load_worker(incarnation)?)
    }

    /// Registered worker incarnations after `after`, ascending.
    pub fn workers(&mut self, after: Option<&str>, limit: u32) -> Result<Vec<WorkerRow>> {
        require(after.is_none_or(valid_key) && (1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        Ok(self.store.begin(Intent::Read)?.load_workers(after, limit)?)
    }

    /// Admit a run of a plan revision. Idempotent by run key and content: the
    /// same key with the same plan and request replays, anything else
    /// conflicts. Large plans are written in bounded pages; the run is
    /// claimable only once its last page has committed, and a repeated call
    /// continues an interrupted submission.
    pub fn submit(&mut self, plan: &PlanSpec, request: &RunRequest) -> Result<Submitted> {
        refuse_evaluator(plan)?;
        self.submit_linked(plan, request, None, None)
            .map(|(submitted, _)| submitted)
    }

    /// Admit a linked run of `plan` that re-executes the selection of
    /// `rerun` and binds the parent's retained successes for the rest (see
    /// [`link`]). Idempotent like [`Engine::submit`], by run key, plan and
    /// the canonical rerun request; the decision taken by the first page is
    /// stored with the run and every continuation and replay returns it.
    /// The run key is required. The parent run is never changed.
    ///
    /// A request without a context carries the parent run's context (its
    /// schedule tick, backfill key, parameters and exclusions) and its
    /// digest as the linked run's own, so the run's tasks read the same
    /// [`RunRequest::context`] as the parent's. An ordered task's units are
    /// inherited from the parent either way ([`order::inherit`]).
    pub fn rerun(
        &mut self,
        plan: &PlanSpec,
        request: &RunRequest,
        rerun: &Rerun,
    ) -> Result<(Submitted, RerunDecision)> {
        require(request.run.as_ref().is_some_and(|run| *run != rerun.parent))?;
        require(valid_key(&rerun.parent))?;
        let rerun = &Self::canonical_rerun(rerun)?;
        let carried;
        let request = match &request.context {
            Some(_) => request,
            None => match self
                .store
                .begin(Intent::Read)?
                .load_run_summary(&rerun.parent)?
                .and_then(|summary| summary.run.context)
            {
                Some(context) => {
                    carried = RunRequest {
                        parameters: plan::context_digest(&context),
                        context: Some(context),
                        ..request.clone()
                    };
                    &carried
                }
                None => request,
            },
        };
        let narrowed;
        let request = match &rerun.partitions {
            None => request,
            Some(partitions) => {
                narrowed = Self::narrowed(request, partitions)?;
                &narrowed
            }
        };
        self.submit_linked(plan, request, Some(rerun), None)
            .map(|(submitted, decision)| (submitted, decision.expect("linked runs decide")))
    }

    /// `rerun` with its `partitions` as the canonical selection document;
    /// one that does not parse is refused with the library's code.
    fn canonical_rerun(rerun: &Rerun) -> Result<Rerun> {
        let Some(partitions) = &rerun.partitions else {
            return Ok(rerun.clone());
        };
        let selections = flow_core::slices::Selections::parse(partitions).map_err(|error| {
            Error::Invalid(vec![match error {
                flow_core::slices::Error::Diagnostic(why) => partition::diagnostic(None, why),
                flow_core::slices::Error::Membership(why) => partition::diagnostic(
                    None,
                    flow_core::slices::Diagnostic::new(
                        flow_core::slices::Code::SelectionInvalid,
                        why,
                    ),
                ),
            }])
        })?;
        if selections.is_empty() {
            return Err(Error::Invalid(vec![partition::diagnostic(
                None,
                flow_core::slices::Diagnostic::new(
                    flow_core::slices::Code::SelectionInvalid,
                    "a rerun's partitions select at least one domain",
                ),
            )]));
        }
        Ok(Rerun {
            partitions: Some(selections.to_json()),
            ..rerun.clone()
        })
    }

    /// `request` with `partitions` as its context's selection, and its
    /// `parameters` the new context's digest.
    fn narrowed(request: &RunRequest, partitions: &serde_json::Value) -> Result<RunRequest> {
        let mut context = match &request.context {
            Some(text) => serde_json::from_str::<serde_json::Value>(text)
                .ok()
                .filter(serde_json::Value::is_object)
                .ok_or_else(|| {
                    Error::Invalid(vec![Diagnostic {
                        code: plan::INVALID_RUN_CONTEXT,
                        task: None,
                        message: "the run context is not a JSON object".into(),
                    }])
                })?,
            None => serde_json::Value::Object(serde_json::Map::new()),
        };
        context[partition::CONTEXT_FIELD] = partitions.clone();
        let document =
            plan::context_document(&context).map_err(|found| Error::Invalid(vec![found]))?;
        Ok(RunRequest {
            parameters: plan::context_digest(&document),
            context: Some(document),
            ..request.clone()
        })
    }

    /// The decision [`Engine::rerun`] would take now, without writing.
    pub fn preview_rerun(&mut self, plan: &PlanSpec, rerun: &Rerun) -> Result<RerunDecision> {
        let request = RunRequest {
            run: None,
            parameters: flow_model::identity::blob_digest(b"preview"),
            deadline_at_ms: None,
            max_running: None,
            context: None,
        };
        let diagnostics = plan::validate(plan, &request, &self.limits);
        if !diagnostics.is_empty() {
            return Err(Error::Invalid(diagnostics));
        }
        require(valid_key(&rerun.parent))?;
        let mut tx = self.store.begin(Intent::Read)?;
        if tx.load_tombstone(&rerun.parent)?.is_some() {
            return Err(retention::expired(&rerun.parent));
        }
        let rerun = &Self::canonical_rerun(rerun)?;
        let parent = link::load(&mut tx, &rerun.parent, self.artifacts.as_ref())?
            .ok_or_else(|| unknown_parent(rerun))?;
        // A partitioned child is previewed with its parent's pinned
        // revisions and its own selection (the parent's, or the rerun's
        // subset of it).
        let digests = if plan.partitions.is_empty() {
            BTreeMap::new()
        } else {
            let selections = match &rerun.partitions {
                Some(partitions) => flow_core::slices::Selections::parse(partitions)
                    .map_err(|_| StoreError::Corrupt("canonical selection".into()))?,
                None => partition::selections(parent.run.context.as_deref())
                    .map_err(|found| Error::Invalid(vec![found]))?,
            };
            let snapshot = partition::Snapshot::read(&mut tx, plan, Some(&rerun.parent))?;
            let now_ms = tx.load_deployment()?.1;
            let partition::Pinned { pins, .. } = partition::pin(
                &mut tx,
                plan,
                &snapshot,
                &selections,
                &rerun.parent,
                parent.run.flow.is_none(),
                now_ms,
                self.limits.port_slices,
            )
            .map_err(pin_error)?;
            if rerun.partitions.is_some() {
                partition::check_within(&mut tx, &pins, &snapshot, self.limits.port_slices)
                    .map_err(pin_error)?;
            }
            let planned = partition::plan_tasks(
                &mut tx,
                plan,
                &pins,
                &std::collections::BTreeSet::new(),
                self.limits.port_slices,
            )
            .map_err(pin_error)?;
            slice_digests(Some(&planned))
        };
        link::decide(plan, rerun, &parent, &digests).map_err(Error::Invalid)
    }

    /// The binding of a linked run's invocation to an earlier acceptance,
    /// if it is bound. Its outputs are read with [`Engine::outputs`].
    pub fn binding(&mut self, run: &str, task: &str) -> Result<Option<BindingRow>> {
        require(valid_key(run) && valid_key(task))?;
        Ok(self.store.begin(Intent::Read)?.load_binding(run, task)?)
    }

    /// The link of a linked run and its stored decision.
    pub fn run_link(&mut self, run: &str) -> Result<Option<(RunLinkRow, RerunDecision)>> {
        require(valid_key(run))?;
        let Some(row) = self.store.begin(Intent::Read)?.load_run_link(run)? else {
            return Ok(None);
        };
        let decision = RerunDecision::parse(&row.decision)
            .ok_or_else(|| StoreError::Corrupt(format!("link decision of run {run}")))?;
        Ok(Some((row, decision)))
    }

    fn submit_linked(
        &mut self,
        plan: &PlanSpec,
        request: &RunRequest,
        rerun: Option<&Rerun>,
        flow: Option<&str>,
    ) -> Result<(Submitted, Option<RerunDecision>)> {
        let diagnostics = plan::validate(plan, request, &self.limits);
        if !diagnostics.is_empty() {
            return Err(Error::Invalid(diagnostics));
        }
        require(rerun.is_none_or(|rerun| valid_key(&rerun.parent)))?;
        let link_request = rerun.map(Rerun::request);
        // Tasks the context excludes: a fresh run skips them and their
        // dependants; a linked run never re-executes them.
        let exclude = request
            .excluded()
            .map_err(|found| Error::Invalid(vec![found]))?;
        let fresh = match rerun {
            None => fresh_decision(plan, request)?,
            Some(_) => None,
        };
        let mut decision: Option<RerunDecision> = fresh.clone();
        // A fresh run's selection narrows a subsettable producer of a
        // selected asset to the selected keys it declares.
        let narrowed = match (rerun, request.selected()) {
            (None, Ok(Some(select))) => link::narrowed(plan, &select),
            _ => BTreeMap::new(),
        };
        // A fresh run's skipped tasks are not planned: a domain only they
        // use needs no selection.
        let skipped = skipped_tasks(fresh.as_ref());
        let revision = plan.revision();
        // Partitions: the run's selection, and what the first page pins
        // from, read without a lock before it.
        let selections = partition::selections(request.context.as_deref())
            .map_err(|found| Error::Invalid(vec![found]))?;
        let snapshot = if plan.partitions.is_empty() {
            if let Some((domain, _)) = selections.iter().next() {
                return Err(Error::Invalid(vec![partition::diagnostic(
                    None,
                    flow_core::slices::Diagnostic::new(
                        flow_core::slices::Code::SelectionInvalid,
                        format!("the run selects {domain}, but the plan has no partitions"),
                    ),
                )]));
            }
            None
        } else {
            let revisions = partition::context_revisions(request.context.as_deref())
                .map_err(|found| Error::Invalid(vec![found]))?;
            let mut tx = self.store.begin(Intent::Read)?;
            let mut snapshot =
                partition::Snapshot::read(&mut tx, plan, rerun.map(|rerun| rerun.parent.as_str()))?;
            snapshot.pin_revisions(&revisions);
            Some(snapshot)
        };
        let mut planned: Option<BTreeMap<String, partition::Planned>> = None;
        let mut run = request.run.clone();
        // A schedule's spent tick id is refused from its cursor alone, so
        // it needs no tombstone (`automation::retention::spent`).
        if let Some(name) = run.as_deref().filter(|name| name.contains(':')) {
            let mut tx = self.store.begin(Intent::Read)?;
            if tx.load_submit_context(name)?.run.is_none()
                && tx.load_tombstone(name)?.is_none()
                && automation::retention::spent(&mut tx, name)?
            {
                return Err(retention::expired(name));
            }
        }
        // The unit of each ordered task, resolved once: a linked run's task
        // inherits its parent's unit; any other from the run's flow and
        // context. Every page and every replay resolves the same units.
        let units = if plan.order.is_empty() {
            BTreeMap::new()
        } else {
            let mut parents = BTreeMap::new();
            let mut parent_flow = None;
            if let Some(rerun) = rerun {
                let mut tx = self.store.begin(Intent::Read)?;
                if let Some(summary) = tx.load_run_summary(&rerun.parent)? {
                    parent_flow = summary.run.flow.clone();
                    for task in plan.order.keys() {
                        let id = InvocationId {
                            run: rerun.parent.clone(),
                            revision: summary.run.revision.clone(),
                            task: task.clone(),
                        };
                        if let Some(row) = tx.load_settle_context(&id)?.invocation {
                            let members = tx.load_order_members(&rerun.parent, Some(task))?;
                            parents.insert(task.clone(), (row.gate, members));
                        }
                    }
                }
            }
            // A linked run's derived stream is named by its parent's flow.
            let named = flow.or(parent_flow.as_deref());
            order::units(plan, named, request.context.as_deref(), &parents)
                .map_err(Error::Invalid)?
        };
        // The derived source scope of each capturing task; a linked run's
        // derived source is named by its parent's flow.
        let source_scopes = if plan.sources.is_empty() {
            BTreeMap::new()
        } else {
            let parent_flow = match (flow, rerun) {
                (None, Some(rerun)) => self
                    .store
                    .begin(Intent::Read)?
                    .load_run_summary(&rerun.parent)?
                    .and_then(|summary| summary.run.flow),
                _ => None,
            };
            sources::scopes(plan, flow.or(parent_flow.as_deref()))?
        };
        let mut wrote = false;
        loop {
            let mut tx = self.store.begin(Intent::Write)?;
            let name = match &run {
                Some(name) => name.clone(),
                None => format!("run-{}", tx.fresh_id()?),
            };
            let ctx = tx.load_submit_context(&name)?;
            Self::active(&self.deployment, &ctx.deployment)?;
            // A run id retention removed, or is removing, is never reused,
            // and no rerun links to such a run.
            if tx.load_tombstone(&name)?.is_some() {
                return Err(retention::expired(&name));
            }
            if let Some(rerun) = rerun
                && tx.load_tombstone(&rerun.parent)?.is_some()
            {
                return Err(retention::expired(&rerun.parent));
            }
            let run_deadline = request.deadline_at_ms;
            let mut mutations = Vec::new();
            match &ctx.run {
                Some(row) => {
                    if row.revision != revision
                        || row.parameters != request.parameters
                        || row.deadline_at_ms != run_deadline
                        || row.max_running != request.max_running.map(i64::from)
                        || row.cancel_requested_at_ms.is_some()
                        || row.flow.as_deref() != flow
                        || row.context != request.context
                    {
                        return Err(Rejection::Conflict.into());
                    }
                    let stored = tx.load_run_link(&name)?;
                    if stored.as_ref().map(|link| &link.request) != link_request.as_ref() {
                        return Err(Rejection::Conflict.into());
                    }
                    if let Some(stored) = stored {
                        decision =
                            Some(RerunDecision::parse(&stored.decision).ok_or_else(|| {
                                StoreError::Corrupt(format!("link decision of run {name}"))
                            })?);
                    }
                    if row.sealed {
                        return Ok((
                            Submitted {
                                run: name,
                                revision,
                                replayed: !wrote,
                            },
                            decision,
                        ));
                    }
                }
                None => {
                    // A new run of a flow with `on-limit: skip` is refused
                    // at the flow's active-run limit, nothing written.
                    if let Some(flow) = flow {
                        runs::admit_new(&mut tx, flow)?;
                    }
                    let mut pinned = Vec::new();
                    if let Some(snapshot) = &snapshot {
                        let partition::Pinned { pins, mutations } = partition::pin(
                            &mut tx,
                            plan,
                            snapshot,
                            &selections,
                            &name,
                            flow.is_none(),
                            ctx.now_ms,
                            self.limits.port_slices,
                        )
                        .map_err(pin_error)?;
                        if rerun.is_some_and(|rerun| rerun.partitions.is_some()) {
                            partition::check_within(
                                &mut tx,
                                &pins,
                                snapshot,
                                self.limits.port_slices,
                            )
                            .map_err(pin_error)?;
                        }
                        planned = Some(
                            partition::plan_tasks(
                                &mut tx,
                                plan,
                                &pins,
                                &skipped,
                                self.limits.port_slices,
                            )
                            .map_err(pin_error)?,
                        );
                        pinned = mutations;
                    }
                    let digests = slice_digests(planned.as_ref());
                    let linked = match rerun {
                        Some(rerun) => {
                            let parent =
                                link::load(&mut tx, &rerun.parent, self.artifacts.as_ref())?
                                    .ok_or_else(|| unknown_parent(rerun))?;
                            let mut decided = link::decide(plan, rerun, &parent, &digests)
                                .map_err(Error::Invalid)?;
                            if !exclude.is_empty() {
                                link::restrict(plan, &exclude, &mut decided)
                                    .map_err(Error::Invalid)?;
                            }
                            Some(decided)
                        }
                        None => fresh.clone(),
                    };
                    mutations.push(Mutation::InsertPlan {
                        revision: revision.clone(),
                        document: plan.document(),
                    });
                    mutations.push(Mutation::InsertRun(RunRow {
                        run: name.clone(),
                        revision: revision.clone(),
                        parameters: request.parameters.clone(),
                        created_at_ms: ctx.now_ms,
                        deadline_at_ms: run_deadline,
                        max_running: request.max_running.map(i64::from),
                        tasks: plan.tasks.len() as i64,
                        sealed: false,
                        cancel_requested_at_ms: None,
                        flow: flow.map(str::to_owned),
                        context: request.context.clone(),
                    }));
                    mutations.extend(pinned);
                    if let (Some(rerun), Some(linked)) = (rerun, &linked) {
                        mutations.push(Mutation::InsertRunLink(RunLinkRow {
                            run: name.clone(),
                            parent: rerun.parent.clone(),
                            request: rerun.request(),
                            decision: linked.document(),
                        }));
                    }
                    decision = linked;
                }
            }
            let start = usize::try_from(ctx.submitted).unwrap_or(usize::MAX);
            if start > plan.tasks.len() {
                return Err(
                    StoreError::Corrupt("run holds more invocations than its plan".into()).into(),
                );
            }
            let end = plan.tasks.len().min(start + self.limits.submit_page);
            // A continuation in a new call plans from the stored pins.
            if planned.is_none()
                && snapshot.is_some()
                && let Some(row) = &ctx.run
            {
                // A plan whose ports use no domain pins none.
                let pins = partition::Pins::load(&mut tx, row)?
                    .unwrap_or_else(|| partition::Pins::empty(row.created_at_ms));
                planned = Some(
                    partition::plan_tasks(&mut tx, plan, &pins, &skipped, self.limits.port_slices)
                        .map_err(pin_error)?,
                );
            }
            for task in &plan.tasks[start..end] {
                let task_planned = planned.as_ref().and_then(|all| all.get(&task.task));
                let producers: &[String] = task_planned.map_or(&[], |found| &found.producers);
                let writes = match task_planned {
                    Some(found) => partition::merge_scopes(&task.writes, found.slices.scopes()),
                    None => task.writes.clone(),
                };
                let writes = match source_scopes.get(&task.task) {
                    Some(scope) => partition::merge_scopes(&writes, vec![scope.clone()]),
                    None => writes,
                };
                // A consumer task's target write scope: every
                // writer of the target it records is serialized on it,
                // whatever versions each was given.
                let targets = consumers::target_scopes(plan, &task.task);
                let writes = if targets.is_empty() {
                    writes
                } else {
                    partition::merge_scopes(&writes, targets)
                };
                let declared = plan.assets.get(&task.task).cloned().unwrap_or_default();
                let (slots, mut declared) = match narrowed.get(&task.task) {
                    Some(keys) => link::narrow(plan.stored_slots(task), &declared, keys),
                    None => (plan.stored_slots(task), declared),
                };
                if let Some(found) = task_planned {
                    declared.partitions = Some(found.partitions.clone());
                }
                declared.expands = expansion::template_over(plan, &task.task).map(str::to_owned);
                let assets = declared.text();
                let (output_slots, output_contract) = plan::output_contract(&slots);
                let deadline_at_ms = match (task.deadline_at_ms, run_deadline) {
                    (Some(task), Some(run)) => Some(task.min(run)),
                    (task, run) => task.or(run),
                };
                let retry = task
                    .retry
                    .as_ref()
                    .map(|policy| serde_json::to_string(policy).expect("retry policy serializes"));
                mutations.push(Mutation::InsertInvocation(InvocationRow {
                    id: InvocationId {
                        run: name.clone(),
                        revision: revision.clone(),
                        task: task.task.clone(),
                    },
                    // Nothing can complete before the run seals, so only a
                    // task without predecessors starts out ready; in a
                    // linked run, also one whose predecessors are all bound.
                    state: match &decision {
                        Some(decision) => link::initial_state(decision, task, producers),
                        None if task.after.is_empty() && producers.is_empty() => {
                            InvocationState::Ready
                        }
                        None => InvocationState::Waiting,
                    },
                    epoch: 0,
                    retries_used: 0,
                    not_before_ms: ctx.now_ms,
                    deadline_at_ms,
                    attempt_timeout_ms: task.attempt_timeout_ms,
                    definition: task.definition.clone(),
                    inputs: task.inputs.clone(),
                    output_contract,
                    output_slots,
                    loss_policy: task.loss_policy,
                    queue: task.queue.clone(),
                    trigger_rule: task.trigger_rule,
                    retry,
                    failure: decision
                        .as_ref()
                        .and_then(|decision| decision.task(&task.task))
                        .filter(|decided| decided.action == link::Action::Skip)
                        .map(|_| link::NOT_SELECTED.to_owned()),
                    cancel_requested: false,
                    writes: plan::writes_text(&writes),
                    once: task.once,
                    placement: plan.placement_text(&task.task),
                    checkpoint: task.checkpoint.clone(),
                    assets,
                    gate: match units.get(&task.task) {
                        None => plan.gate_text(&task.task),
                        Some((spec, unit)) => order::GateSpec {
                            order: Some(order::OrderGate::of(spec, unit)),
                            ..order::GateSpec::of(plan, &task.task)
                        }
                        .text(),
                    },
                }));
                // Each edge counts its predecessor's state at insert: open,
                // or what a linked run binds or skips it as.
                let seen =
                    |predecessor: &str| link::initial_outcome(decision.as_ref(), predecessor);
                let mut counts = PredecessorCounts::default();
                mutations.extend(task.after.iter().map(|edge| {
                    let seen = seen(&edge.predecessor);
                    if edge.binding == 0 {
                        counts.add(edge.kind, seen);
                    }
                    Mutation::InsertEdge(EdgeRow {
                        run: name.clone(),
                        task: task.task.clone(),
                        predecessor: edge.predecessor.clone(),
                        kind: edge.kind,
                        slot: edge.slot.clone(),
                        parameter: edge.parameter.clone(),
                        optional: edge.optional,
                        binding: edge.binding,
                        seen,
                    })
                }));
                // The derived `asset` edges: they order, the trigger rule
                // ignores them (`partition::asset_edges`).
                mutations.extend(producers.iter().map(|producer| {
                    let seen = seen(producer);
                    counts.add(EdgeKind::Asset, seen);
                    Mutation::InsertEdge(EdgeRow {
                        run: name.clone(),
                        task: task.task.clone(),
                        predecessor: producer.clone(),
                        kind: EdgeKind::Asset,
                        slot: None,
                        parameter: None,
                        optional: false,
                        binding: 0,
                        seen,
                    })
                }));
                if counts != PredecessorCounts::default() {
                    mutations.push(Mutation::CountPredecessors {
                        run: name.clone(),
                        task: task.task.clone(),
                        expect: PredecessorCounts::default(),
                        counts,
                        seen: Vec::new(),
                    });
                }
                if let Some(bound) = decision
                    .as_ref()
                    .and_then(|decision| decision.task(&task.task))
                    .filter(|decided| decided.action == link::Action::Bind)
                {
                    mutations.push(Mutation::InsertBinding(BindingRow {
                        run: name.clone(),
                        task: task.task.clone(),
                        source_run: bound.source_run.clone().unwrap_or_default(),
                        commit: bound.commit.clone().unwrap_or_default(),
                    }));
                }
            }
            // Lock 9 last: the page's members, its absent units, then the
            // absent streams a declared start names.
            mutations.extend(order::submission(
                &name,
                plan.tasks[start..end].iter().filter_map(|task| {
                    let (spec, unit) = units.get(&task.task)?;
                    Some((task.task.clone(), spec.clone(), unit.clone()))
                }),
                ctx.now_ms,
            ));
            if end == plan.tasks.len() {
                mutations.push(Mutation::SealRun { run: name.clone() });
            }
            tx.apply(mutations)?;
            committed(tx)?;
            wrote = true;
            run = Some(name);
        }
    }

    /// Admit one invocation to this worker, or nothing. The claim commits
    /// before any dispatch. Settlements decided on the way (a passed
    /// deadline, a trigger rule that can no longer be met) commit too.
    ///
    /// `None` means a whole scan found nothing this worker may run now:
    /// the scan goes on page by page ([`Engine::claim_page`]), each page
    /// one bounded transaction, until it admits, reaches a candidate that
    /// is not due yet, or runs out of candidates. Waiting runs and tasks
    /// this worker may not run never end it early.
    pub fn claim(
        &mut self,
        worker: &str,
        selector: &Selector,
        lease_ms: u32,
    ) -> Result<Option<Admission>> {
        let mut from = None;
        loop {
            match self.claim_page(worker, selector, lease_ms, from.take())? {
                ClaimPage::Claimed(admission) => return Ok(Some(*admission)),
                ClaimPage::Empty => return Ok(None),
                ClaimPage::More(cursor) => from = Some(cursor),
            }
        }
    }

    /// One bounded transaction of a claim scan, starting strictly after
    /// `from` (from the first candidate when `None`). It examines at most
    /// `Limits::claim_scan` candidates and passes at most
    /// `Limits::eligibility_scan` that wait in place (parked waits, runs
    /// waiting for their flow's limit, tasks this worker may not run).
    /// [`ClaimPage::More`] says the budget ran out before the scan ended:
    /// continue from its cursor; it is never a reason to idle.
    pub fn claim_page(
        &mut self,
        worker: &str,
        selector: &Selector,
        lease_ms: u32,
        from: Option<ClaimCursor>,
    ) -> Result<ClaimPage> {
        require(
            valid_key(worker)
                && (1..=MAX_LEASE_MS).contains(&lease_ms)
                && selector.only.as_ref().is_none_or(InvocationId::is_valid)
                && selector.queues.iter().all(|queue| valid_key(queue)),
        )?;
        let settings = self.maintenance;
        let mut tx = self.store.begin(Intent::Write)?;
        let mut selector = ClaimSelector {
            worker_incarnation: worker.to_owned(),
            queues: selector.queues.clone(),
            only: selector.only.clone(),
            after: from.filter(|_| selector.only.is_none()),
            due_by_ms: None,
        };
        let mut wrote = false;
        let (mut examined, mut skipped) = (0, 0);
        // Whether the scan ended (no candidate, or none due yet) rather
        // than ran out of this page's budget.
        let mut ended = false;
        let mut placement: Option<PlacementContext> = None;
        // The applied `generation` resource, read once in this transaction
        // like the placement rows; each candidate's flow reduces it.
        let mut generation: Option<generation::GenerationSettings> = None;
        let mut limits = runs::ClaimLimits::default();
        let mut named = limits::ClaimNamed::default();
        // `last_seen_at_ms`, decided from the first context's locked worker
        // row, or read on its own when there is no candidate at all.
        let mut seen: Option<Option<Mutation>> = None;
        while examined < self.limits.claim_scan && skipped <= self.limits.eligibility_scan {
            let Some(mut ctx) = tx.load_claim_context(&selector)? else {
                ended = true;
                break;
            };
            Self::active(&self.deployment, &ctx.deployment)?;
            if seen.is_none() {
                seen = Some(maintenance::seen(
                    &settings,
                    ctx.worker.as_ref(),
                    ctx.now_ms,
                ));
            }
            Self::load_inputs(&mut tx, &mut ctx, self.limits.port_slices)?;
            Self::load_gate(&mut tx, &mut ctx)?;
            Self::load_scopes(&mut tx, &mut ctx)?;
            limits.fill(&mut tx, &mut ctx)?;
            // The accepted placement rows are read once, under the
            // deployment lock this transaction holds, so a concurrent policy
            // publication or capability change is ordered before or after
            // the whole claim.
            if placement.is_none() {
                placement = Some(Self::load_placement(&mut tx, ctx.worker.as_ref())?);
            }
            ctx.placement = placement.clone().unwrap_or_default();
            let deployment = match generation.take() {
                Some(deployment) => deployment,
                None => generation::deployment(&mut tx)?,
            };
            let settings = generation::applied(&mut tx, &deployment, ctx.run.flow.as_deref())?;
            generation = Some(deployment);
            let decide = |ctx: &ClaimContext| {
                decide::decide_claim(
                    ctx,
                    lease_ms,
                    &settings,
                    self.limits.gate_recheck_ms,
                    self.limits.limit_recheck_ms,
                )
            };
            let mut decision = decide(&ctx)?;
            // Named limits are read last, and only for a candidate every
            // other guard admits: one that waits for anything else takes
            // no slot and no limit lock.
            let mut locked = false;
            match &mut decision {
                ClaimDecision::Admit(..) => {
                    locked = named.fill(&mut tx, &mut ctx, false, false)?;
                    if ctx.limits.present {
                        decision = decide(&ctx)?;
                    }
                }
                ClaimDecision::Settle(mutations)
                    if ctx.invocation.state == InvocationState::Deferred =>
                {
                    mutations.extend(named.settle(&mut tx, &ctx)?);
                }
                _ => {}
            }
            // A limit lock (lock 11) is never held while this transaction
            // waits for another lock: a claim that took one and admits
            // nothing commits what it decided and goes on in a new
            // transaction.
            if locked && !matches!(decision, ClaimDecision::Admit(..)) {
                let only = selector.only.is_some();
                if let ClaimDecision::Park(_, mutations) = decision {
                    tx.apply(mutations)?;
                    wrote = true;
                    skipped += 1;
                } else {
                    examined += 1;
                }
                if wrote {
                    committed(tx)?;
                } else {
                    drop(tx);
                }
                tx = self.store.begin(Intent::Write)?;
                wrote = false;
                placement = None;
                generation = None;
                limits = runs::ClaimLimits::default();
                named = limits::ClaimNamed::default();
                if only {
                    ended = true;
                    break;
                }
                selector.after = Some(ClaimCursor {
                    not_before_ms: ctx.invocation.not_before_ms,
                    run: ctx.invocation.id.run,
                    task: ctx.invocation.id.task,
                });
                continue;
            }
            match decision {
                // Nothing written: a draining worker simply finds no work.
                ClaimDecision::Refuse(Refusal::WorkerDraining | Refusal::WorkerExited) => {
                    return Ok(ClaimPage::Empty);
                }
                // Not for this worker; the task stays ready for an eligible one.
                ClaimDecision::Refuse(refusal) if refusal.is_per_task() => {
                    if selector.only.is_some() {
                        return Err(Error::Refused(refusal));
                    }
                    skipped += 1;
                    selector.after = Some(ClaimCursor {
                        not_before_ms: ctx.invocation.not_before_ms,
                        run: ctx.invocation.id.run,
                        task: ctx.invocation.id.task,
                    });
                    continue;
                }
                ClaimDecision::Refuse(_) => return Err(Rejection::Stale.into()),
                ClaimDecision::Admit(mut admission, mut mutations) => {
                    admission.output_slices =
                        Self::output_slices(&mut tx, &ctx, self.limits.port_slices)?;
                    admission.source =
                        sources::grant(&mut tx, &ctx.invocation.writes, &mut mutations)?;
                    mutations.extend(seen.flatten());
                    limits::last(&mut mutations);
                    tx.apply(mutations)?;
                    committed(tx)?;
                    return Ok(ClaimPage::Claimed(admission));
                }
                ClaimDecision::Settle(mut mutations) => {
                    let ended = consumers::follow(
                        &mut tx,
                        &mutations,
                        Some(&ctx.invocation),
                        &[],
                        ctx.now_ms,
                    )?;
                    mutations.extend(ended);
                    let wakes =
                        automation::wake::follow(&mut tx, &mutations, Some(&ctx.run), ctx.now_ms)?;
                    let woke = !wakes.is_empty();
                    mutations.extend(wakes);
                    limits::last(&mut mutations);
                    tx.apply(mutations)?;
                    wrote = true;
                    // A backfill row is held: commit before this claim locks
                    // another invocation, and go on in a new transaction.
                    if woke {
                        committed(tx)?;
                        self.woken = true;
                        tx = self.store.begin(Intent::Write)?;
                        wrote = false;
                        placement = None;
                        generation = None;
                        limits = runs::ClaimLimits::default();
                        named = limits::ClaimNamed::default();
                    }
                }
                // A parked gate wait moves out of the way: it counts with
                // the per-task skips, not toward `claim_scan`, so waiting
                // candidates never fill the scan.
                ClaimDecision::Park(_, mutations) => {
                    tx.apply(mutations)?;
                    wrote = true;
                    if selector.only.is_some() {
                        ended = true;
                        break;
                    }
                    skipped += 1;
                    selector.after = Some(ClaimCursor {
                        not_before_ms: ctx.invocation.not_before_ms,
                        run: ctx.invocation.id.run,
                        task: ctx.invocation.id.task,
                    });
                    continue;
                }
                // Candidates come in eligibility order: nothing later is due either.
                ClaimDecision::Wait(Wait::NotBefore(_)) => {
                    ended = true;
                    break;
                }
                // A run waiting for its flow's limit waits with every task:
                // the cursor passes its other tasks of the same instant (a
                // task key is never `~`, which sorts after every key byte).
                // It counts with the waits passed in place, not toward
                // `claim_scan`, so waiting runs never fill the scan.
                ClaimDecision::Wait(wait @ (Wait::RunLimit { .. } | Wait::RunLimitBusy))
                    if selector.only.is_none() =>
                {
                    self.contended |= matches!(wait, Wait::RunLimitBusy);
                    skipped += 1;
                    selector.after = Some(ClaimCursor {
                        not_before_ms: ctx.invocation.not_before_ms,
                        run: ctx.invocation.id.run,
                        task: "~".to_owned(),
                    });
                    continue;
                }
                // Another transaction is deciding a limit or a scope of
                // this task: the task may be claimable once it commits.
                ClaimDecision::Wait(Wait::LimitBusy | Wait::ScopeBusy) => {
                    self.contended = true;
                }
                ClaimDecision::Wait(_) => {}
            }
            examined += 1;
            if selector.only.is_some() {
                ended = true;
                break;
            }
            selector.after = Some(ClaimCursor {
                not_before_ms: ctx.invocation.not_before_ms,
                run: ctx.invocation.id.run,
                task: ctx.invocation.id.task,
            });
        }
        let seen = match seen {
            Some(seen) => seen,
            None => {
                let (_, now_ms) = tx.load_deployment()?;
                let worker = tx.load_worker(worker)?;
                maintenance::seen(&settings, worker.as_ref(), now_ms)
            }
        };
        if let Some(touch) = seen {
            tx.apply(vec![touch])?;
            wrote = true;
        }
        if wrote {
            committed(tx)?;
        }
        Ok(match selector.after {
            Some(cursor) if !ended => ClaimPage::More(cursor),
            _ => ClaimPage::Empty,
        })
    }

    /// Fill what guard 8 reads: the asset input slices
    /// ([`partition::admit::fill`]), and the output rows, without values,
    /// and the unavailability records of every succeeded data predecessor
    /// and every bound asset input.
    fn load_inputs(tx: &mut S::Tx<'_>, ctx: &mut ClaimContext, limit: usize) -> Result<()> {
        partition::admit::fill(tx, ctx, limit)?;
        consumers::fill(tx, ctx)?;
        let mut commits: Vec<String> = ctx
            .predecessors
            .iter()
            .filter(|predecessor| predecessor.edge.kind == EdgeKind::Data)
            .filter_map(|predecessor| predecessor.acceptance.as_ref())
            .map(|accepted| accepted.commit.clone())
            .chain(
                ctx.asset_inputs
                    .rows()
                    .filter(|row| row.state == flow_store_api::partitions::AssetInputState::Bound)
                    .filter_map(|row| row.commit.clone()),
            )
            .chain(consumers::commits(ctx))
            .collect();
        commits.sort();
        commits.dedup();
        if !commits.is_empty() {
            ctx.inputs = tx.load_inputs(&commits)?;
        }
        // The committed checkpoint is an input of every dispatch after a
        // deferral: the re-entry, and any retry or recovery after it.
        let row = &ctx.invocation;
        if row.checkpoint.is_some() && row.epoch > 0 {
            ctx.checkpoint = tx.load_checkpoint(&row.id.run, &row.id.task, None)?;
        }
        Ok(())
    }

    /// The requested slices of each partitioned output of an admitted
    /// invocation, recomputed from its partition document and the run's
    /// pins (as its completion recomputes them).
    fn output_slices(
        tx: &mut S::Tx<'_>,
        ctx: &ClaimContext,
        limit: usize,
    ) -> Result<Vec<OutputSlices>> {
        let Some(stored) = partition::completion::stored(tx, &ctx.run, &ctx.invocation, limit)?
        else {
            return Ok(Vec::new());
        };
        let mut out = Vec::new();
        for (asset, port) in &stored.slices.outputs {
            let Some(domain) = &port.domain else {
                continue;
            };
            let Some(slot) = stored.assets.outputs.get(asset) else {
                continue;
            };
            let time = match stored.pins.domains.get(domain) {
                Ok(flow_core::slices::Domain::Time(time)) => Some(time),
                _ => None,
            };
            out.push(OutputSlices {
                asset: asset.clone(),
                slot: slot.clone(),
                domain: domain.clone(),
                reported: port.reported,
                slices: port
                    .required()
                    .map(|key| OutputSlice {
                        key: key.to_owned(),
                        window: time.and_then(|time| time.window(key).ok()).map(|window| {
                            flow_store_api::partitions::SliceWindow {
                                start_s: window.start_s,
                                end_s: window.end_s,
                            }
                        }),
                    })
                    .collect(),
            });
        }
        Ok(out)
    }

    /// Fill what guard 9 reads: for an invocation with a gate or an order,
    /// the standing of its previous unit and asset subjects (one
    /// `load_gate` statement) and the
    /// records its task subjects' accepted commits wrote.
    fn load_gate(tx: &mut S::Tx<'_>, ctx: &mut ClaimContext) -> Result<()> {
        let Some(spec) = order::stored(ctx)? else {
            return Ok(());
        };
        let query = order::query(&spec);
        if !query.assets.is_empty() || !query.streams.is_empty() {
            ctx.gate.context = tx.load_gate(&query)?;
        }
        for commit in order::commits(&spec, ctx) {
            let records = tx.load_asset_records(&commit)?;
            if let Some(poll) = tx.load_source_poll(&commit)? {
                ctx.gate.polls.insert(commit.clone(), poll);
            }
            ctx.gate.records.insert(commit, records);
        }
        Ok(())
    }

    /// What guards 5 and 6 read: the worker's current capability document,
    /// the policy head and the owned domains.
    fn load_placement(tx: &mut S::Tx<'_>, worker: Option<&WorkerRow>) -> Result<PlacementContext> {
        Ok(PlacementContext {
            capability: match worker {
                Some(worker) => tx.load_capability(&worker.capability_revision)?,
                None => None,
            },
            policy: tx.load_policy()?,
            domains: tx.load_domains()?,
        })
    }

    /// Fill what guards 10 and 12 read. Never waits for another
    /// transaction's scope lock: a contended scope is a `Wait`.
    fn load_scopes(tx: &mut S::Tx<'_>, ctx: &mut ClaimContext) -> Result<()> {
        let scopes = protect::scopes_of(&ctx.invocation)?;
        if !scopes.is_empty() {
            ctx.scopes = tx.load_scopes(&scopes, false)?;
        }
        Ok(())
    }

    /// Extend the lease of the current fence. Returns the new lease end.
    pub fn renew(&mut self, fence: &Fence, lease_ms: u32) -> Result<i64> {
        require(envelope::valid_fence(fence) && (1..=MAX_LEASE_MS).contains(&lease_ms))?;
        let settings = self.maintenance;
        let mut tx = self.store.begin(Intent::Write)?;
        let ctx = tx.load_completion_context(fence, None, 0)?;
        Self::active(&self.deployment, &ctx.deployment)?;
        let (lease_until_ms, mut mutations) =
            decide::decide_renew(&ctx, &self.deployment, fence, lease_ms)?;
        // A renewal is a sighting of the fence's worker. The row is read
        // without a lock; the write is the worker's own.
        if let Some(worker) = tx.load_worker(&fence.worker_incarnation)? {
            mutations.extend(maintenance::seen(&settings, Some(&worker), ctx.now_ms));
        }
        tx.apply(mutations)?;
        committed(tx)?;
        Ok(lease_until_ms)
    }

    /// Accept an outcome envelope under its fence, in one transaction, or
    /// replay the receipt of the identical commit. On [`Error::CommitUnknown`]
    /// call [`Engine::lookup`] with the commit id until it is decided.
    pub fn complete(&mut self, envelope: &Envelope) -> Result<Receipt> {
        self.complete_wake(envelope).map(|(receipt, _)| receipt)
    }

    /// [`Self::complete`], also returning the stored wake of the throttle
    /// wait the completion scheduled: `Some` for an accepted `throttled`
    /// failure of a limit holder that waits to run again
    /// ([`limits`]), and for every replay of that commit, whatever the
    /// invocation did since.
    pub fn complete_wake(&mut self, envelope: &Envelope) -> Result<(Receipt, Option<i64>)> {
        require(envelope.is_well_formed(&self.limits))?;
        let mut tx = self.store.begin(Intent::Write)?;
        let mut ctx = tx.load_completion_context(
            &envelope.fence,
            Some(&envelope.commit),
            self.limits.fanout,
        )?;
        Self::active(&self.deployment, &ctx.deployment)?;
        // The children a producer's success seals: the dependants that
        // join them are advanced over them, not over the producer alone.
        let sealing = match (&ctx.run, &ctx.invocation) {
            (Some(run), Some(invocation)) if ctx.prior.is_none() => {
                expansion::seal(&mut tx, run, invocation, envelope, ctx.now_ms)?
            }
            _ => None,
        };
        if let Some(sealing) = &sealing {
            sealing.overlay(&mut ctx.dependents);
        }
        // The requested slices and the order keys of the reported ones,
        // for a success of an invocation with partitions; a replay needs
        // none.
        let recording = match (&ctx.run, &ctx.invocation) {
            (Some(run), Some(invocation))
                if ctx.prior.is_none() && envelope.status == Status::Succeeded =>
            {
                partition::completion::prepare(
                    &mut tx,
                    run,
                    invocation,
                    envelope,
                    self.limits.port_slices,
                    ctx.now_ms,
                )?
            }
            _ => None,
        };
        let throttle = limits::throttle(&mut tx, &ctx, envelope)?;
        match decide::decide_complete(
            &ctx,
            &self.deployment,
            envelope,
            recording.as_ref(),
            throttle.as_ref(),
        )? {
            CompleteDecision::Replay(receipt) => {
                // The wake is the one stored with the commit.
                let wake = if envelope.failure_class() == Some(limits::FAILURE_THROTTLED)
                    && ctx.deployment.limits
                {
                    let fence = &envelope.fence;
                    tx.load_limit_throttles(
                        &fence.invocation.run,
                        &fence.invocation.task,
                        fence.epoch,
                    )?
                    .at
                    .filter(|row| row.commit == envelope.commit)
                    .map(|row| row.wake_at_ms)
                } else {
                    None
                };
                Ok((receipt, wake))
            }
            CompleteDecision::Accept(receipt, mut mutations) => {
                let wake = mutations.iter().find_map(|mutation| match mutation {
                    Mutation::Limits(flow_store_api::limits::LimitMutation::InsertThrottle(
                        row,
                    )) => Some(row.wake_at_ms),
                    _ => None,
                });
                let condemned = values::condemned_objects(&mut tx, &mutations)?;
                if !condemned.is_empty() {
                    return Err(Error::StoreAgain(condemned));
                }
                // A capturing success advances its source under the
                // source's scope anchor (lock 8), or writes nothing.
                sources::accept(&mut tx, &ctx, envelope.capture.as_ref(), &mut mutations)?;
                let mut reconciled = None;
                // An evaluator's success applies its evaluation in the same
                // transaction; every other outcome adds nothing.
                if envelope.status == Status::Succeeded
                    && let Some(run) = &ctx.run
                {
                    mutations.extend(automation::sensor::accept(
                        &mut tx,
                        run,
                        envelope.evaluation.as_ref(),
                        ctx.now_ms,
                    )?);
                    // Recovery evaluators: begin
                    // A recovery evaluator's action goes through
                    // `decide_resolve` here, after the evaluator's own
                    // invocation, attempt and automation row are locked.
                    let accepted = automation::recovery::accept(
                        &mut tx,
                        &self.deployment,
                        run,
                        envelope.evaluation.as_ref(),
                        ctx.now_ms,
                    )?;
                    mutations.extend(accepted.mutations);
                    reconciled = accepted.reconciled;
                    // Recovery evaluators: end
                }
                // What a consumer port was given ends with the outcome;
                // a consumption an evaluator reconciled ends its hold's.
                let mut reported: Vec<consumers::Reported<'_>> = Vec::new();
                if let (Some(consumption), Some(invocation)) = (
                    envelope
                        .consumption
                        .as_ref()
                        .filter(|_| envelope.status == Status::Succeeded),
                    ctx.invocation.as_ref(),
                ) {
                    reported.push((&invocation.id, consumption));
                }
                if let Some((id, consumption)) = &reconciled {
                    reported.push((id, consumption));
                }
                let ended = consumers::follow(
                    &mut tx,
                    &mutations,
                    ctx.invocation.as_ref(),
                    &reported,
                    ctx.now_ms,
                )?;
                mutations.extend(ended);
                // Unit facts of each accepted success: the completion's, and
                // a reconciliation an evaluator's action applied.
                let facts =
                    order::accept(&mut tx, &mutations, ctx.invocation.as_ref(), ctx.now_ms)?;
                mutations.extend(facts);
                // The expansion row, the children and their edges, first:
                // the dependants' counts above move the edges it inserts.
                mutations.splice(
                    0..0,
                    sealing
                        .map(expansion::Sealing::mutations)
                        .unwrap_or_default(),
                );
                // The backfill whose member run this ends is due now.
                let wakes =
                    automation::wake::follow(&mut tx, &mutations, ctx.run.as_ref(), ctx.now_ms)?;
                let woke = !wakes.is_empty();
                mutations.extend(wakes);
                // New dynamic keys a reported port named: lock 10, last.
                if let Some(recording) = &recording {
                    partition::completion::register_keys(
                        &mut tx,
                        recording,
                        &mut mutations,
                        ctx.now_ms,
                    )?;
                }
                limits::last(&mut mutations);
                tx.apply(mutations)?;
                committed(tx)?;
                self.woken |= woke;
                Ok((receipt, wake))
            }
        }
    }

    /// End the dispatch of `deferral.fence` cooperatively: store its
    /// checkpoint and make the invocation wait until the backend clock
    /// reaches the wake time, in one transaction, or replay the
    /// acknowledgement of the identical deferral. Refused as `Conflict` for
    /// a task that declared no checkpoint or another codec contract, and
    /// for a wake at or after the absolute deadline; the dispatch then stays
    /// live. On [`Error::CommitUnknown`] call it again.
    pub fn defer(&mut self, deferral: &Deferral) -> Result<Deferred> {
        require(deferral.is_well_formed(&self.limits))?;
        let mut tx = self.store.begin(Intent::Write)?;
        let ctx = tx.load_completion_context(&deferral.fence, Some(&deferral.commit), 0)?;
        Self::active(&self.deployment, &ctx.deployment)?;
        let stored = match &ctx.prior {
            Some(prior) => tx.load_checkpoint(
                &prior.invocation.run,
                &prior.invocation.task,
                Some(prior.epoch),
            )?,
            None => None,
        };
        match decide::decide_defer(&ctx, &self.deployment, deferral, stored.as_ref())? {
            DeferDecision::Replay(deferred) => Ok(deferred),
            DeferDecision::Accept(deferred, mutations) => {
                let condemned = values::condemned_objects(&mut tx, &mutations)?;
                if !condemned.is_empty() {
                    return Err(Error::StoreAgain(condemned));
                }
                tx.apply(mutations)?;
                committed(tx)?;
                Ok(deferred)
            }
        }
    }

    /// The checkpoint an invocation committed at `epoch`, or its latest.
    pub fn checkpoint(
        &mut self,
        id: &InvocationId,
        epoch: Option<i64>,
    ) -> Result<Option<CheckpointRow>> {
        require(id.is_valid() && epoch.is_none_or(|epoch| epoch > 0))?;
        Ok(self
            .store
            .begin(Intent::Read)?
            .load_checkpoint(&id.run, &id.task, epoch)?)
    }

    /// The receipt of a commit id, if that completion was accepted.
    pub fn lookup(&mut self, commit: &str) -> Result<Option<Receipt>> {
        require(valid_key(commit))?;
        let mut tx = self.store.begin(Intent::Read)?;
        let attempt = tx.load_attempt_by_commit(commit)?;
        Ok(attempt
            // A deferral's commit id names no accepted outcome.
            .filter(|attempt| attempt.state != AttemptState::Deferred)
            .map(|attempt| decide::receipt(&attempt, &self.deployment.namespace))
            .transpose()?)
    }

    /// Hand back an admitted attempt whose body did not start because the
    /// bytes of committed inputs were missing or corrupt in their artifact
    /// store. Each named input gets an open unavailability record, the
    /// attempt ends without an outcome, and the invocation is `ready` again
    /// but is not dispatched to any worker until [`Engine::restore_input`]
    /// clears the record. No retry budget is used. Repeating the call with
    /// the same fence is a no-op, so an unknown commit is resolved by
    /// calling it again.
    pub fn return_unavailable(&mut self, fence: &Fence, reports: &[InputReport]) -> Result<()> {
        require(
            envelope::valid_fence(fence)
                && reports.iter().all(|report| valid_key(&report.predecessor)),
        )?;
        let mut tx = self.store.begin(Intent::Write)?;
        let claim = tx.load_claim_context(&ClaimSelector {
            worker_incarnation: fence.worker_incarnation.clone(),
            queues: Vec::new(),
            only: Some(fence.invocation.clone()),
            after: None,
            due_by_ms: None,
        })?;
        let Some(mut claim) = claim else {
            return Err(Rejection::Stale.into());
        };
        Self::active(&self.deployment, &claim.deployment)?;
        Self::load_inputs(&mut tx, &mut claim, self.limits.port_slices)?;
        let ctx = tx.load_completion_context(fence, None, 0)?;
        match decide::decide_return(&claim, &ctx, &self.deployment, fence, reports)? {
            decide::ReturnDecision::Replay => Ok(()),
            decide::ReturnDecision::Record(mutations) => {
                tx.apply(mutations)?;
                committed(tx)
            }
        }
    }

    /// Release an admitted attempt whose body this worker never started,
    /// because the attempt's lease ended before the body could start
    /// ([`decide::decide_release_unstarted`]). Accepted, in the one
    /// transaction that reads it, only while the attempt is still current
    /// and unsettled; after a recovery, hold or later claim took it the
    /// fence is stale. The task is ready again at once and spends no retry.
    /// Repeating the call with the same fence is a no-op, so an unknown
    /// commit is resolved by calling it again.
    pub fn release_unstarted(&mut self, fence: &Fence) -> Result<()> {
        require(envelope::valid_fence(fence))?;
        let mut tx = self.store.begin(Intent::Write)?;
        let ctx = tx.load_completion_context(fence, None, 0)?;
        Self::active(&self.deployment, &ctx.deployment)?;
        match decide::decide_release_unstarted(&ctx, &self.deployment, fence)? {
            decide::ReturnDecision::Replay => Ok(()),
            decide::ReturnDecision::Record(mutations) => {
                tx.apply(mutations)?;
                committed(tx)
            }
        }
    }

    /// Record that the bytes of an output were verified present again, so
    /// its consumers may be dispatched. The caller verifies first (read the
    /// bytes back from the artifact store against the row's size and
    /// digest); this command only records it. Returns whether an open
    /// record was cleared. An `expired` record is cleared only by
    /// [`Engine::restore_value`], which also puts the value back.
    pub fn restore_input(&mut self, commit: &str, slot: &str) -> Result<bool> {
        require(valid_key(commit) && valid_key(slot))?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &row)?;
        let inputs = tx.load_inputs(&[commit.to_owned()])?;
        let Some(open) = inputs
            .open(commit, slot)
            .filter(|open| open.fault != InputFault::Expired)
        else {
            return Ok(false);
        };
        tx.apply(vec![Mutation::PutInputUnavailable(InputUnavailableRow {
            state: InputFaultState::Cleared,
            cleared_at_ms: Some(now_ms),
            ..open.clone()
        })])?;
        committed(tx)?;
        Ok(true)
    }

    /// Up to `limit` open unavailability records after `after`, in
    /// `(commit, slot)` order.
    pub fn unavailable_inputs(
        &mut self,
        after: Option<&(String, String)>,
        limit: u32,
    ) -> Result<Vec<InputUnavailableRow>> {
        require((1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        Ok(self
            .store
            .begin(Intent::Read)?
            .load_unavailable(after, limit)?)
    }

    /// The output rows of a commit without their values: what a passive
    /// command reads. Never touches an artifact store.
    pub fn output_heads(&mut self, commit: &str) -> Result<Vec<OutputHead>> {
        require(valid_key(commit))?;
        Ok(self
            .store
            .begin(Intent::Read)?
            .load_inputs(&[commit.to_owned()])?
            .outputs)
    }

    /// Output rows of an accepted success, ordered by slot. An inline row
    /// carries its value; an external row carries its artifact reference.
    pub fn outputs(&mut self, commit: &str) -> Result<Vec<OutputRow>> {
        require(valid_key(commit))?;
        Ok(self.store.begin(Intent::Read)?.load_outputs(commit)?)
    }

    /// The asset materializations and check results an accepted success
    /// recorded ([`assets`]), by asset and by check name.
    pub fn asset_records(
        &mut self,
        commit: &str,
    ) -> Result<(Vec<MaterializationRow>, Vec<CheckResultRow>)> {
        require(valid_key(commit))?;
        Ok(self.store.begin(Intent::Read)?.load_asset_records(commit)?)
    }

    /// An invocation's requested coverage (each output port's slices at the
    /// run's pins) beside its actual coverage (the records its accepted
    /// success wrote, values and accepted empty slices), or `None` for an
    /// unknown invocation. They are read separately and never conflated:
    /// before a success, or for a requested slice an optional slot left
    /// out, a slice is requested and unfilled. One passive read.
    pub fn slice_coverage(
        &mut self,
        id: &InvocationId,
    ) -> Result<Option<partition::completion::SliceCoverage>> {
        require(id.is_valid())?;
        let mut tx = self.store.begin(Intent::Read)?;
        let settle = tx.load_settle_context(id)?;
        let (Some(run), Some(invocation)) = (&settle.run, &settle.invocation) else {
            return Ok(None);
        };
        let requested =
            match Self::stored_slices(&mut tx, run, invocation, self.limits.port_slices)? {
                Some(slices) => slices.outputs,
                None => BTreeMap::new(),
            };
        let actual = match &settle.attempt {
            Some(attempt) if invocation.state == InvocationState::Succeeded => {
                match &attempt.commit {
                    Some(commit) => tx.load_asset_records(commit)?.0,
                    None => Vec::new(),
                }
            }
            _ => Vec::new(),
        };
        Ok(Some(partition::completion::SliceCoverage {
            requested,
            actual,
        }))
    }

    /// The unfinished runs, open recovery holds and unresolved once-only
    /// admissions of the runs of `flow`: what an operator reads to see why
    /// a flow at its active-run limit starts nothing. Never a decision input.
    pub fn flow_usage(&mut self, flow: &str) -> Result<flow_store_api::FlowUsage> {
        Ok(self.store.begin(Intent::Read)?.load_flow_usage(flow)?)
    }

    /// The newest materialization of `asset` (of any partition) and the
    /// check verdicts its acceptance recorded over that asset, or `None`
    /// when the asset has none. Rows are immutable; a passive read.
    pub fn latest_materialization(
        &mut self,
        asset: &str,
    ) -> Result<Option<(MaterializationRow, Vec<CheckResultRow>)>> {
        require(structure::valid_asset_key(asset))?;
        let mut tx = self.store.begin(Intent::Read)?;
        let Some(row) = tx.load_latest_materialization(asset)? else {
            return Ok(None);
        };
        let (_, checks) = tx.load_asset_records(&row.commit)?;
        let checks = checks
            .into_iter()
            .filter(|check| check.asset == row.asset && check.partition == row.partition)
            .collect();
        Ok(Some((row, checks)))
    }

    /// The observed schemas an acceptance recorded for its outputs, each
    /// with its schema row, ascending by slot ([`observed`]).
    pub fn output_schemas(
        &mut self,
        commit: &str,
    ) -> Result<Vec<(OutputSchemaRow, ObservedSchemaRow)>> {
        require(valid_key(commit))?;
        Ok(self
            .store
            .begin(Intent::Read)?
            .load_output_schemas(commit)?)
    }

    /// Invocations whose running attempt's lease has ended, oldest first.
    /// A hint: `recover_expired` revalidates under lock.
    pub fn expired(&mut self, limit: u32) -> Result<Vec<InvocationId>> {
        require((1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        let mut tx = self.store.begin(Intent::Read)?;
        let (_, now_ms) = tx.load_deployment()?;
        let expiring = tx.load_expiring(limit)?;
        Ok(expiring
            .into_iter()
            .take_while(|(_, lease_until_ms)| *lease_until_ms <= now_ms)
            .map(|(id, _)| id)
            .collect())
    }

    /// Settle an attempt whose lease ended: `Ready` under `RetrySafe`,
    /// otherwise `Held`. An unexpired or absent claim is `NotExpired`.
    pub fn recover_expired(&mut self, id: &InvocationId) -> Result<Recovery> {
        require(id.is_valid())?;
        let mut tx = self.store.begin(Intent::Write)?;
        let ctx = tx.load_settle_context(id)?;
        Self::active(&self.deployment, &ctx.deployment)?;
        let checkpointed = Self::checkpointed(&mut tx, &ctx)?;
        let (recovery, mut mutations) = decide::decide_recover(&ctx, checkpointed)?;
        if !mutations.is_empty() {
            let ended = consumers::follow(
                &mut tx,
                &mutations,
                ctx.invocation.as_ref(),
                &[],
                ctx.now_ms,
            )?;
            mutations.extend(ended);
            let wakes =
                automation::wake::follow(&mut tx, &mutations, ctx.run.as_ref(), ctx.now_ms)?;
            let woke = !wakes.is_empty();
            mutations.extend(wakes);
            tx.apply(mutations)?;
            committed(tx)?;
            self.woken |= woke;
        }
        Ok(recovery)
    }

    /// Whether the invocation of a settle context has a committed
    /// checkpoint. Read only for a task that declared one.
    fn checkpointed<T: Tx + ?Sized>(tx: &mut T, ctx: &SettleContext) -> Result<bool> {
        Ok(match &ctx.invocation {
            Some(row) if row.checkpoint.is_some() && row.epoch > 1 => tx
                .load_checkpoint(&row.id.run, &row.id.task, None)?
                .is_some(),
            _ => false,
        })
    }

    /// Up to `limit` open holds after `after`, in `(run, task, epoch)` order.
    pub fn holds(
        &mut self,
        after: Option<&(String, String, i64)>,
        limit: u32,
    ) -> Result<Vec<HoldRow>> {
        require((1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        Ok(self.store.begin(Intent::Read)?.load_holds(after, limit)?)
    }

    /// The hold of an invocation at `epoch`, or at its current epoch, with
    /// its reservations, once admissions and recorded resolutions.
    pub fn hold(&mut self, id: &InvocationId, epoch: Option<i64>) -> Result<Option<HoldView>> {
        require(id.is_valid())?;
        let mut tx = self.store.begin(Intent::Read)?;
        let ctx = tx.load_settle_context(id)?;
        let Some(invocation) = ctx.invocation else {
            return Ok(None);
        };
        let epoch = epoch.unwrap_or(invocation.epoch);
        let Some(detail) = tx.load_hold(&id.run, &id.task, epoch)? else {
            return Ok(None);
        };
        let scopes = protect::scopes_of(&invocation)?;
        let scopes = if scopes.is_empty() {
            ScopeContext::default()
        } else {
            tx.load_scopes(&scopes, true)?
        };
        let attempt = ctx
            .attempt
            .filter(|attempt| attempt.epoch == detail.hold.epoch);
        Ok(Some(HoldView {
            invocation,
            attempt,
            detail,
            scopes,
        }))
    }

    /// Record one operator action on a hold, atomically with everything it
    /// changes. The identical request replays its retained record; a
    /// different request for an action already recorded conflicts. A hold
    /// that does not exist or is closed is `Stale`.
    pub fn resolve(&mut self, request: &ResolveRequest) -> Result<Resolved> {
        require(
            request.id.is_valid()
                && request.epoch > 0
                && protect::valid_actor(&request.actor)
                && protect::valid_explanation(&request.explanation)
                && request
                    .evidence
                    .as_deref()
                    .is_none_or(flow_model::native_task::valid_digest),
        )?;
        if let Resolve::ReconcileCompletion(envelope) = &request.action {
            require(envelope.is_well_formed(&self.limits))?;
        }
        // Recovery evaluators: begin
        automation::recovery::refuse_evaluator_actor(&request.actor)?;
        // Recovery evaluators: end
        let mut tx = self.store.begin(Intent::Write)?;
        let settle = tx.load_settle_context(&request.id)?;
        Self::active(&self.deployment, &settle.deployment)?;
        let Some(row) = &settle.invocation else {
            return Err(Rejection::Stale.into());
        };
        let Some(detail) = tx.load_hold(&request.id.run, &request.id.task, request.epoch)? else {
            return Err(Rejection::Stale.into());
        };
        let declared = protect::scopes_of(row)?;
        let scopes = if declared.is_empty() {
            ScopeContext::default()
        } else {
            tx.load_scopes(&declared, true)?
        };
        let commit_owner = match &request.action {
            Resolve::ReconcileCompletion(envelope) => {
                tx.load_attempt_by_commit(&envelope.commit)?
            }
            _ => None,
        };
        let recording = match (&request.action, &settle.run) {
            (Resolve::ReconcileCompletion(envelope), Some(run)) => partition::completion::prepare(
                &mut tx,
                run,
                row,
                envelope,
                self.limits.port_slices,
                settle.now_ms,
            )?,
            _ => None,
        };
        let sealing = match (&request.action, &settle.run) {
            (Resolve::ReconcileCompletion(envelope), Some(run)) => {
                expansion::seal(&mut tx, run, row, envelope, settle.now_ms)?
            }
            _ => None,
        };
        let ctx = protect::ResolveContext {
            recording: recording.as_ref(),
            pinned: &self.deployment,
            settle: &settle,
            detail: &detail,
            scopes: &scopes,
            commit_owner: commit_owner.as_ref(),
        };
        match protect::decide_resolve(&ctx, request)? {
            protect::ResolveDecision::Replay(record) => Ok(Resolved {
                record,
                replayed: true,
            }),
            protect::ResolveDecision::Record(record, mut mutations) => {
                let reconciled = match &request.action {
                    Resolve::ReconcileCompletion(envelope) => envelope.consumption.as_ref(),
                    _ => None,
                };
                let reported: Vec<consumers::Reported<'_>> = reconciled
                    .map(|consumption| (&request.id, consumption))
                    .into_iter()
                    .collect();
                let ended = consumers::follow(
                    &mut tx,
                    &mutations,
                    settle.invocation.as_ref(),
                    &reported,
                    settle.now_ms,
                )?;
                mutations.extend(ended);
                // A reconciled completion writes its unit facts as a
                // completion does.
                let facts = order::accept(
                    &mut tx,
                    &mutations,
                    settle.invocation.as_ref(),
                    settle.now_ms,
                )?;
                mutations.extend(facts);
                // A reconciled producer seals its children as a completion
                // does; its dependants follow by propagation.
                mutations.extend(
                    sealing
                        .map(expansion::Sealing::mutations)
                        .unwrap_or_default(),
                );
                let wakes = automation::wake::follow(
                    &mut tx,
                    &mutations,
                    settle.run.as_ref(),
                    settle.now_ms,
                )?;
                let woke = !wakes.is_empty();
                mutations.extend(wakes);
                if let Some(recording) = &recording {
                    partition::completion::register_keys(
                        &mut tx,
                        recording,
                        &mut mutations,
                        settle.now_ms,
                    )?;
                }
                limits::last(&mut mutations);
                tx.apply(mutations)?;
                committed(tx)?;
                self.woken |= woke;
                Ok(Resolved {
                    record,
                    replayed: false,
                })
            }
        }
    }

    /// Record a cancellation intent for one invocation.
    pub fn cancel(&mut self, id: &InvocationId) -> Result<Cancellation> {
        require(id.is_valid())?;
        let mut tx = self.store.begin(Intent::Write)?;
        let ctx = tx.load_settle_context(id)?;
        Self::active(&self.deployment, &ctx.deployment)?;
        let Some(row) = &ctx.invocation else {
            return Ok(Cancellation::NotFound);
        };
        let (outcome, mut mutations) =
            decide::decide_cancel(row, ctx.attempt.as_ref(), ctx.now_ms)?;
        if !mutations.is_empty() {
            let ended = consumers::follow(&mut tx, &mutations, Some(row), &[], ctx.now_ms)?;
            mutations.extend(ended);
            let wakes =
                automation::wake::follow(&mut tx, &mutations, ctx.run.as_ref(), ctx.now_ms)?;
            let woke = !wakes.is_empty();
            mutations.extend(wakes);
            tx.apply(mutations)?;
            committed(tx)?;
            self.woken |= woke;
        }
        Ok(outcome)
    }

    /// Record a run-wide cancellation intent and settle every invocation, in
    /// bounded transactions. The intent commits first, so no further claim
    /// of the run is admitted even if this call is interrupted; repeating it
    /// finishes the sweep and reports the same per-task results.
    pub fn cancel_run(&mut self, run: &str) -> Result<RunCancellation> {
        require(valid_key(run))?;
        let mut cancellation = RunCancellation {
            tasks: Default::default(),
        };
        let mut after: Option<String> = None;
        loop {
            let mut tx = self.store.begin(Intent::Write)?;
            let page = tx.load_run_page(run, after.as_deref(), self.limits.cancel_page)?;
            Self::active(&self.deployment, &page.deployment)?;
            let Some(row) = &page.run else {
                return Ok(cancellation);
            };
            let mut mutations = Vec::new();
            if row.cancel_requested_at_ms.is_none() {
                mutations.push(Mutation::RequestRunCancel {
                    run: run.to_owned(),
                    at_ms: page.now_ms,
                });
            }
            for (invocation, attempt) in &page.tasks {
                let (outcome, settle) =
                    decide::decide_cancel(invocation, attempt.as_ref(), page.now_ms)?;
                mutations.extend(settle);
                cancellation
                    .tasks
                    .insert(invocation.id.task.clone(), outcome);
            }
            if !mutations.is_empty() {
                let ended = consumers::follow(&mut tx, &mutations, None, &[], page.now_ms)?;
                mutations.extend(ended);
                let wakes = automation::wake::follow(&mut tx, &mutations, Some(row), page.now_ms)?;
                let woke = !wakes.is_empty();
                mutations.extend(wakes);
                limits::last(&mut mutations);
                tx.apply(mutations)?;
                committed(tx)?;
                self.woken |= woke;
            }
            match page.tasks.last() {
                Some((last, _)) if page.tasks.len() == self.limits.cancel_page as usize => {
                    after = Some(last.id.task.clone());
                }
                _ => return Ok(cancellation),
            }
        }
    }

    /// One bounded control step: evaluate the dependants named by up to
    /// `steps` propagation pages. Returns whether propagation rows may remain.
    pub fn propagate(&mut self, steps: u32) -> Result<bool> {
        for _ in 0..steps {
            let mut tx = self.store.begin(Intent::Write)?;
            let (deployment, now_ms) = tx.load_deployment()?;
            Self::active(&self.deployment, &deployment)?;
            let Some(page) = tx.load_propagation(self.limits.propagation_batch)? else {
                return Ok(false);
            };
            // Another step moved this row first and evaluated its page:
            // nothing to write, and the next step reads again.
            if page.moved {
                drop(tx);
                continue;
            }
            let mut mutations = decide::advance_dependents(&page.dependents, None, now_ms);
            mutations.push(match page.next {
                Some(after) => Mutation::PutPropagation(PropagationRow {
                    after: Some(after),
                    ..page.row
                }),
                None => Mutation::DeletePropagation {
                    run: page.row.run,
                    task: page.row.task,
                },
            });
            // A dependant skipped here may end its run.
            let wakes = automation::wake::follow(&mut tx, &mutations, None, now_ms)?;
            let woke = !wakes.is_empty();
            mutations.extend(wakes);
            tx.apply(mutations)?;
            committed(tx)?;
            self.woken |= woke;
        }
        Ok(true)
    }

    /// One page of the reconcile sweep: re-evaluate waiting invocations from
    /// the authoritative predecessor states, repairing any lost readiness
    /// update. Pass the returned position to continue; `None` ends the sweep.
    pub fn reconcile(&mut self, after: Option<&InvocationId>) -> Result<Option<InvocationId>> {
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let page = tx.load_waiting(after, self.limits.propagation_batch)?;
        let mut mutations = decide::advance_dependents(&page.dependents, None, now_ms);
        if !mutations.is_empty() {
            let wakes = automation::wake::follow(&mut tx, &mutations, None, now_ms)?;
            let woke = !wakes.is_empty();
            mutations.extend(wakes);
            tx.apply(mutations)?;
            committed(tx)?;
            self.woken |= woke;
        }
        Ok(page.next)
    }

    /// Why `id` is or is not running, for `worker`, using the claim guards
    /// themselves in a read-only transaction.
    pub fn explain(&mut self, id: &InvocationId, worker: &str) -> Result<Option<Explanation>> {
        require(id.is_valid())?;
        let mut tx = self.store.begin(Intent::Read)?;
        let mut ctx = Self::load_only(&mut tx, id, worker)?;
        if let Some(ctx) = &mut ctx {
            Self::load_inputs(&mut tx, ctx, self.limits.port_slices)?;
            Self::load_gate(&mut tx, ctx)?;
            Self::load_scopes(&mut tx, ctx)?;
            runs::ClaimLimits::default().fill(&mut tx, ctx)?;
            ctx.placement = Self::load_placement(&mut tx, ctx.worker.as_ref())?;
            // Read-only: the limits are read, never locked, and each full
            // one names its holders.
            limits::ClaimNamed::default().fill(&mut tx, ctx, true, true)?;
        }
        let gate = match &ctx {
            Some(ctx) => order::evaluate(ctx)?.map(|(_, node)| node),
            None => None,
        };
        let hazard = match &ctx {
            Some(ctx)
                if matches!(
                    decide::guard_budget(ctx),
                    Verdict::Wait(Wait::RunLimit { .. })
                ) =>
            {
                let page = tx.load_run_page(&id.run, None, MAX_DISCOVERY_PAGE)?;
                Self::run_limit_hazard(&mut tx, ctx, &page.tasks)?
            }
            _ => None,
        };
        let partitions = match &ctx {
            Some(ctx) => {
                Self::stored_slices(&mut tx, &ctx.run, &ctx.invocation, self.limits.port_slices)?
            }
            None => None,
        };
        Ok(ctx.map(|ctx| Explanation {
            gate,
            hazard,
            guards: decide::verdicts(&ctx),
            predecessors: ctx
                .predecessors
                .iter()
                .filter(|predecessor| predecessor.edge.binding == 0)
                .map(|predecessor| (predecessor.edge.predecessor.clone(), predecessor.state))
                .collect(),
            asset_inputs: decide::AssetInput::of_context(&ctx.asset_inputs),
            asset_inputs_pinned: ctx.asset_inputs.pinned,
            invocation: ctx.invocation,
            partitions,
        }))
    }

    /// One invocation's claim context as `worker` would read it, in any
    /// state, without the loads a claim adds.
    fn load_only(
        tx: &mut S::Tx<'_>,
        id: &InvocationId,
        worker: &str,
    ) -> Result<Option<ClaimContext>> {
        Ok(tx.load_claim_context(&ClaimSelector {
            worker_incarnation: worker.to_owned(),
            queues: Vec::new(),
            only: Some(id.clone()),
            after: None,
            due_by_ms: None,
        })?)
    }

    /// [`order::ORDER_WAIT_WITH_RUN_LIMIT`] for a run that guard 7 holds
    /// (`ctx`, one of its invocations; `tasks`, its first page) when the
    /// flow has more `ready` gated invocations than the run's own: another
    /// active run of the flow may be waiting at guard 9.
    fn run_limit_hazard(
        tx: &mut S::Tx<'_>,
        ctx: &ClaimContext,
        tasks: &[(InvocationRow, Option<AttemptRow>)],
    ) -> Result<Option<&'static str>> {
        let Some(flow) = &ctx.run.flow else {
            return Ok(None);
        };
        let own = tasks
            .iter()
            .filter(|(row, _)| row.state == InvocationState::Ready && row.gate != "{}")
            .count() as i64;
        let usage = tx.load_flow_usage(flow)?;
        Ok((usage.gate_waiting > own).then_some(order::ORDER_WAIT_WITH_RUN_LIMIT))
    }

    /// Why the ready tasks of `run` (its first page) wait now: guard 7's
    /// active-run limit, once for the whole run, else each gated task that
    /// guard 9 holds. Read-only; nothing is parked.
    pub(crate) fn run_waits(tx: &mut S::Tx<'_>, run: &str) -> Result<Vec<TaskWait>> {
        let page = tx.load_run_page(run, None, MAX_DISCOVERY_PAGE)?;
        let mut limits = runs::ClaimLimits::default();
        let mut named = limits::ClaimNamed::default();
        let limited = named.any(tx)?;
        let mut placement: Option<PlacementContext> = None;
        let mut out = Vec::new();
        for (row, _) in &page.tasks {
            // A task parked for a named limit while it waits to retry has
            // a waiter row; any other `retry_wait` waits for its time.
            let retrying = limited
                && row.state == InvocationState::RetryWait
                && !tx.load_limit_waits(&row.id.run, &row.id.task)?.is_empty();
            if row.state != InvocationState::Ready && !retrying {
                continue;
            }
            let Some(mut ctx) = Self::load_only(tx, &row.id, "-")? else {
                continue;
            };
            limits.fill(tx, &mut ctx)?;
            if let Verdict::Wait(wait @ Wait::RunLimit { .. }) = decide::guard_budget(&ctx) {
                let hazard = Self::run_limit_hazard(tx, &ctx, &page.tasks)?;
                return Ok(vec![TaskWait {
                    task: row.id.task.clone(),
                    wait,
                    hazard,
                }]);
            }
            if limited {
                if placement.is_none() {
                    placement = Some(Self::load_placement(tx, None)?);
                }
                ctx.placement = placement.clone().unwrap_or_default();
                named.fill(tx, &mut ctx, true, true)?;
                if let Verdict::Wait(
                    wait @ (Wait::Limit { .. } | Wait::LimitRate { .. } | Wait::LimitPaused { .. }),
                ) = decide::guard_limits(&ctx)
                {
                    out.push(TaskWait {
                        task: row.id.task.clone(),
                        wait,
                        hazard: None,
                    });
                    continue;
                }
            }
            if retrying {
                continue;
            }
            if row.gate == "{}" {
                continue;
            }
            Self::load_gate(tx, &mut ctx)?;
            if let Verdict::Wait(wait @ Wait::Gate { .. }) = decide::guard_gate(&ctx) {
                out.push(TaskWait {
                    task: row.id.task.clone(),
                    wait,
                    hazard: None,
                });
            }
        }
        Ok(out)
    }

    /// Why the ready tasks of `run` (its first page) wait now, as
    /// `run_waits` answers for `rflow schedules show`: for the run
    /// `rflow run --target` leaves active. Read-only; nothing is parked.
    pub fn task_waits(&mut self, run: &str) -> Result<Vec<TaskWait>> {
        require(valid_key(run))?;
        let mut tx = self.store.begin(Intent::Read)?;
        Self::run_waits(&mut tx, run)
    }

    /// Each task of `run` that a claim would leave waiting for a named
    /// limit now, by task: [`Wait::Limit`] with the limit and its holders,
    /// [`Wait::LimitRate`] with the time or [`Wait::LimitPaused`].
    /// Empty for a deployment without limits and for a run that waits for
    /// its flow's active-run limit, and for an inactive deployment.
    /// Read-only; nothing is parked.
    pub fn limit_waits(&mut self, run: &str) -> Result<Vec<TaskWait>> {
        require(valid_key(run))?;
        let mut tx = self.store.begin(Intent::Read)?;
        // A report, as the run page is: an inactive deployment (a copy
        // not activated) is read too, and nothing claims there.
        let (deployment, _) = tx.load_deployment()?;
        if Self::active(&self.deployment, &deployment).is_err() {
            return Ok(Vec::new());
        }
        let mut named = limits::ClaimNamed::default();
        if !named.any(&mut tx)? {
            return Ok(Vec::new());
        }
        let mut limits = runs::ClaimLimits::default();
        let placement = Self::load_placement(&mut tx, None)?;
        let mut out = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let page = tx.load_run_page(run, after.as_deref(), MAX_DISCOVERY_PAGE)?;
            for (row, _) in &page.tasks {
                let parked = match row.state {
                    InvocationState::Ready => true,
                    InvocationState::RetryWait => {
                        !tx.load_limit_waits(&row.id.run, &row.id.task)?.is_empty()
                    }
                    _ => false,
                };
                if !parked {
                    continue;
                }
                let Some(mut ctx) = Self::load_only(&mut tx, &row.id, "-")? else {
                    continue;
                };
                limits.fill(&mut tx, &mut ctx)?;
                if matches!(
                    decide::guard_budget(&ctx),
                    Verdict::Wait(Wait::RunLimit { .. })
                ) {
                    return Ok(Vec::new());
                }
                ctx.placement = placement.clone();
                named.fill(&mut tx, &mut ctx, true, true)?;
                if let Verdict::Wait(
                    wait @ (Wait::Limit { .. } | Wait::LimitRate { .. } | Wait::LimitPaused { .. }),
                ) = decide::guard_limits(&ctx)
                {
                    out.push(TaskWait {
                        task: row.id.task.clone(),
                        wait,
                        hazard: None,
                    });
                }
            }
            match page.tasks.last() {
                Some((last, _)) if page.tasks.len() == MAX_DISCOVERY_PAGE as usize => {
                    after = Some(last.id.task.clone());
                }
                _ => break,
            }
        }
        Ok(out)
    }

    /// An invocation's port slices at its run's pins: the requirements its
    /// submission fixed, recomputed from the stored rows.
    fn stored_slices<T: Tx + ?Sized>(
        tx: &mut T,
        run: &RunRow,
        invocation: &InvocationRow,
        limit: usize,
    ) -> Result<Option<partition::TaskSlices>> {
        Ok(partition::completion::stored(tx, run, invocation, limit)?.map(|stored| stored.slices))
    }

    /// The port slices of every partitioned task a run of `plan` with
    /// `request` would have now, without writing (a dry run). Refuses as
    /// [`Engine::submit`] would.
    pub fn plan_slices(
        &mut self,
        plan: &PlanSpec,
        request: &RunRequest,
    ) -> Result<BTreeMap<String, partition::TaskSlices>> {
        let diagnostics = plan::validate(plan, request, &self.limits);
        if !diagnostics.is_empty() {
            return Err(Error::Invalid(diagnostics));
        }
        if plan.partitions.is_empty() {
            return Ok(BTreeMap::new());
        }
        let skipped = skipped_tasks(fresh_decision(plan, request)?.as_ref());
        let selections = partition::selections(request.context.as_deref())
            .map_err(|found| Error::Invalid(vec![found]))?;
        let revisions = partition::context_revisions(request.context.as_deref())
            .map_err(|found| Error::Invalid(vec![found]))?;
        let mut tx = self.store.begin(Intent::Read)?;
        let now_ms = tx.load_deployment()?.1;
        let mut snapshot = partition::Snapshot::read(&mut tx, plan, None)?;
        snapshot.pin_revisions(&revisions);
        let partition::Pinned { pins, .. } = partition::pin(
            &mut tx,
            plan,
            &snapshot,
            &selections,
            request.run.as_deref().unwrap_or("dry-run"),
            true,
            now_ms,
            self.limits.port_slices,
        )
        .map_err(pin_error)?;
        // A subsettable producer of a selected asset produces only the
        // selected keys it declares, as the run narrows its invocation.
        let narrowed = match request.selected() {
            Ok(Some(select)) => link::narrowed(plan, &select),
            _ => BTreeMap::new(),
        };
        let planned =
            partition::plan_tasks(&mut tx, plan, &pins, &skipped, self.limits.port_slices)
                .map_err(pin_error)?;
        let mut out = BTreeMap::new();
        for (task, found) in planned {
            let slices = match narrowed.get(&task) {
                Some(keys) => {
                    let outputs: Vec<&str> = keys.iter().map(String::as_str).collect();
                    partition::narrowed_slices(
                        &mut tx,
                        &found,
                        &outputs,
                        &pins,
                        self.limits.port_slices,
                    )
                    .map_err(pin_error)?
                }
                None => found.slices,
            };
            out.insert(task, slices);
        }
        Ok(out)
    }

    /// The resolved selection of `run` for any of its tasks: each domain
    /// it pins and each of `bindings` (the plan's partitioned assets) on
    /// one, the selected keys at the run's pins; `None` for a run that
    /// pins no domain ([`partition::run_selection`]). Reads history only.
    pub fn run_selection(
        &mut self,
        run: &str,
        bindings: &BTreeMap<String, partition::AssetPartitionSpec>,
    ) -> Result<Option<partition::RunSelection>> {
        require(valid_key(run))?;
        let mut tx = self.store.begin(Intent::Read)?;
        Ok(partition::run_selection(
            &mut tx,
            run,
            bindings,
            self.limits.port_slices,
        )?)
    }

    /// The stored plan document of a revision; `PlanSpec::parse` reads it.
    pub fn plan_document(&mut self, revision: &str) -> Result<Option<Vec<u8>>> {
        require(flow_model::native_task::valid_digest(revision))?;
        Ok(self.store.begin(Intent::Read)?.load_plan(revision)?)
    }

    /// The sealed expansions of a run, ascending by producer: each
    /// producer's template and the immutable manifest of its children
    /// ([`expansion::parse_manifest`]).
    pub fn expansions(&mut self, run: &str) -> Result<Vec<flow_store_api::ExpansionRow>> {
        require(valid_key(run))?;
        Ok(self.store.begin(Intent::Read)?.load_expansions(run)?)
    }

    /// The run row and its invocation count per state. A summary for
    /// following and listing a run; no decision reads it.
    /// `None` also for a run with a tombstone ([`Engine::tombstone`]): what
    /// is left of a run being removed is never summarized.
    pub fn run_summary(&mut self, run: &str) -> Result<Option<RunSummary>> {
        require(valid_key(run))?;
        let mut tx = self.store.begin(Intent::Read)?;
        let summary = tx.load_run_summary(run)?;
        if summary.is_some() && tx.load_tombstone(run)?.is_some() {
            return Ok(None);
        }
        Ok(summary)
    }

    /// Up to `limit` runs of this deployment with key after `after`, in key
    /// order. A read: it locks nothing and decides nothing.
    pub fn runs(&mut self, after: Option<&str>, limit: u32) -> Result<Vec<RunRow>> {
        require(after.is_none_or(valid_key) && (1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        Ok(self.store.begin(Intent::Read)?.load_runs(after, limit)?)
    }

    /// One page of `rflow runs list`: up to `listing.limit` runs, each with
    /// its [`RunState`], in key order or newest first (by creation time,
    /// then key), optionally only of registered flow `flow` and in one
    /// state, from one read snapshot. A page continues after run
    /// `listing.after`, the last run of the previous page; newest first,
    /// that run's creation time fixes the position, so a run created or
    /// removed between pages is neither repeated nor skipped. A newest-first
    /// `after` names a run of the deployment, or one retention removed
    /// (its tombstone keeps the creation time); any other is rejected
    /// ([`Rejection::Invalid`]). A read: it locks nothing and decides
    /// nothing.
    pub fn list_runs(&mut self, listing: &RunListing<'_>) -> Result<Vec<ListedRun>> {
        require(
            listing.flow.is_none_or(valid_key)
                && listing.after.is_none_or(valid_key)
                && (1..=MAX_DISCOVERY_PAGE).contains(&listing.limit),
        )?;
        let mut tx = self.store.begin(Intent::Read)?;
        let order = match (listing.newest, listing.after) {
            (false, after) => RunOrder::Key { after },
            (true, None) => RunOrder::Newest { before: None },
            (true, Some(after)) => {
                let created_at_ms = match tx.load_run_summary(after)? {
                    Some(summary) => summary.run.created_at_ms,
                    None => match tx.load_tombstone(after)? {
                        Some(tombstone) => tombstone.created_at_ms,
                        None => return Err(Rejection::Invalid.into()),
                    },
                };
                RunOrder::Newest {
                    before: Some((created_at_ms, after)),
                }
            }
        };
        Ok(tx.list_runs(&RunQuery {
            flow: listing.flow,
            state: listing.state,
            order,
            limit: listing.limit,
        })?)
    }

    /// One page of a run's invocations in task order, each with the attempt
    /// at its current epoch, from one read snapshot.
    pub fn run_page(&mut self, run: &str, after: Option<&str>, limit: u32) -> Result<RunPage> {
        require(
            valid_key(run)
                && after.is_none_or(valid_key)
                && (1..=MAX_DISCOVERY_PAGE).contains(&limit),
        )?;
        Ok(self
            .store
            .begin(Intent::Read)?
            .load_run_page(run, after, limit)?)
    }

    /// The oldest rows of the event outbox.
    pub fn events(&mut self, limit: u32) -> Result<Vec<EventRow>> {
        Ok(self.store.begin(Intent::Read)?.load_events(limit)?)
    }

    /// Stop every write through any handle of this deployment.
    pub fn deactivate(&mut self) -> Result<()> {
        self.set_deployment(false)
    }

    /// Activate an inactive deployment under a fresh incarnation. Every
    /// fence and worker registration of an earlier incarnation is stale
    /// afterwards, and this handle pins the new incarnation.
    pub fn activate(&mut self) -> Result<()> {
        self.set_deployment(true)
    }

    fn set_deployment(&mut self, activate: bool) -> Result<()> {
        let mut tx = self.store.begin(Intent::Write)?;
        let (row, now_ms) = tx.lock_deployment()?;
        // Deactivation needs the pinned, active incarnation; activation an inactive one.
        require(row.namespace == self.deployment.namespace && row.active != activate)?;
        let incarnation = if activate {
            tx.fresh_id()?
        } else {
            Self::active(&self.deployment, &row)?;
            row.incarnation.clone()
        };
        let mut mutations = vec![Mutation::SetDeployment {
            expect_incarnation: row.incarnation,
            incarnation: incarnation.clone(),
            active: activate,
        }];
        if activate {
            mutations.push(Mutation::InsertIncarnation {
                incarnation: incarnation.clone(),
                at_ms: now_ms,
            });
        }
        tx.apply(mutations)?;
        committed(tx)?;
        self.deployment.incarnation = incarnation;
        Ok(())
    }
}

/// A plan with an evaluator mark is never submitted by hand: only its
/// automation starts its runs ([`Engine::submit_flow`] of the automation's
/// current evaluation).
fn pin_error(error: partition::PinError) -> Error {
    match error {
        partition::PinError::Invalid(found) => Error::Invalid(found),
        partition::PinError::Store(error) => Error::Store(error),
    }
}

/// A fresh run's decision from its context: its selection runs the seeds
/// and what they need, and its exclusion then removes work from it; `None`
/// when the context does neither (every task runs).
fn fresh_decision(plan: &PlanSpec, request: &RunRequest) -> Result<Option<RerunDecision>> {
    let exclude = request
        .excluded()
        .map_err(|found| Error::Invalid(vec![found]))?;
    let select = request
        .selected()
        .map_err(|found| Error::Invalid(vec![found]))?;
    Ok(match select {
        Some(select) => {
            let mut decided = RerunDecision {
                parent: String::new(),
                parent_revision: String::new(),
                tasks: link::select(plan, &select).map_err(Error::Invalid)?,
            };
            if !exclude.is_empty() {
                link::restrict(plan, &exclude, &mut decided).map_err(Error::Invalid)?;
            }
            Some(decided)
        }
        None if !exclude.is_empty() => Some(RerunDecision {
            parent: String::new(),
            parent_revision: String::new(),
            tasks: link::exclude(plan, &exclude).map_err(Error::Invalid)?,
        }),
        None => None,
    })
}

/// The tasks a fresh run's decision skips (`not_selected`).
fn skipped_tasks(decision: Option<&RerunDecision>) -> std::collections::BTreeSet<String> {
    decision
        .into_iter()
        .flat_map(|decision| &decision.tasks)
        .filter(|task| task.action == link::Action::Skip)
        .map(|task| task.task.clone())
        .collect()
}

/// Task to its port-slices digest, for a linked run's decision.
fn slice_digests(
    planned: Option<&BTreeMap<String, partition::Planned>>,
) -> BTreeMap<String, String> {
    planned
        .into_iter()
        .flatten()
        .map(|(task, found)| (task.clone(), found.partitions.digest.clone()))
        .collect()
}

pub(crate) fn refuse_evaluator(plan: &PlanSpec) -> Result<()> {
    match plan.evaluator {
        Some(evaluator) => Err(project::refusal(
            automation::sensor::FLOW_IS_EVALUATOR,
            format!(
                "a {} evaluator plan runs only as its automation's evaluation \
                 (rflow {} evaluate NAME --dry-run runs the body without recording anything)",
                evaluator.as_str(),
                // Recovery evaluators.
                match evaluator {
                    Evaluator::Sensor => "sensors",
                    Evaluator::Recovery => "recovery",
                }
            ),
        )),
        None => Ok(()),
    }
}
