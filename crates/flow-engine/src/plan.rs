//! What the lifecycle needs to know about a plan, and its validation.
//!
//! [`PlanSpec`] is the kernel's view of a plan revision: tasks, edges and the
//! core facets. The authored plan document lowers to it. Its canonical JSON
//! is stored once per revision and its digest is the revision.

use crate::eligibility::TaskPlacement;
use crate::retry::RetryPolicy;
pub use crate::structure::{AssetBinding, AssetStructure, Structure, UsesOrigin};
use flow_model::identity::blob_digest;
use flow_model::native_task::{LossPolicy, valid_digest, valid_key};
use flow_store_api::{AutomationKind, EdgeKind, ScopeKey, ScopeKind, TriggerRule};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

macro_rules! text_serde {
    ($module:ident, $ty:ty) => {
        mod $module {
            use serde::{Deserialize, Deserializer, Serializer, de::Error};

            pub fn serialize<S: Serializer>(value: &$ty, to: S) -> Result<S::Ok, S::Error> {
                to.serialize_str(value.as_str())
            }

            pub fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<$ty, D::Error> {
                let text = String::deserialize(from)?;
                <$ty>::parse(&text).ok_or_else(|| D::Error::custom("unknown name"))
            }
        }
    };
}
text_serde!(trigger_rule_text, flow_store_api::TriggerRule);
text_serde!(edge_kind_text, flow_store_api::EdgeKind);
text_serde!(scope_kind_text, flow_store_api::ScopeKind);

fn is_false(value: &bool) -> bool {
    !*value
}

/// Most write scopes one task declares.
pub const MAX_WRITE_SCOPES: usize = 256;

/// A declared write scope: an asset, one slice (partition) of an asset, or a
/// resource. `slice` is empty for a whole asset and for every resource.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WriteScope {
    #[serde(with = "scope_kind_text")]
    pub kind: ScopeKind,
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub slice: String,
}

impl WriteScope {
    pub fn asset(name: &str, partition: Option<&str>) -> Self {
        Self {
            kind: ScopeKind::Asset,
            name: name.to_owned(),
            slice: partition.unwrap_or_default().to_owned(),
        }
    }

    pub fn resource(name: &str) -> Self {
        Self {
            kind: ScopeKind::Resource,
            name: name.to_owned(),
            slice: String::new(),
        }
    }

    pub fn key(&self) -> ScopeKey {
        ScopeKey {
            kind: self.kind,
            name: self.name.clone(),
            slice: self.slice.clone(),
        }
    }
}

/// Canonical stored text of a task's write scopes.
pub fn writes_text(writes: &[WriteScope]) -> String {
    serde_json::to_string(writes).expect("write scopes serialize")
}

/// The scope keys of a stored invocation, ascending.
pub fn stored_writes(text: &str) -> Option<Vec<ScopeKey>> {
    let scopes: Vec<WriteScope> = serde_json::from_str(text).ok()?;
    Some(scopes.iter().map(WriteScope::key).collect())
}

fn default_queue() -> String {
    DEFAULT_QUEUE.to_owned()
}

fn all_success() -> TriggerRule {
    TriggerRule::AllSuccess
}

fn hold() -> LossPolicy {
    LossPolicy::Hold
}

pub const DEFAULT_QUEUE: &str = "default";
/// A once-only consumer task that also declares once asset scopes: its
/// once targets are the versions it is given (CAP-04).
pub const ONCE_CONSUMER_TARGETS: &str = "ONCE_CONSUMER_TARGETS";
/// Most codec descriptors one plan names, and the longest descriptor text.
pub const MAX_PLAN_CODECS: usize = 1024;
pub const MAX_CODEC_TEXT: usize = 1024;

/// One declared output slot. `codec_contract` is an opaque digest here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlotContract {
    pub slot: String,
    pub codec_contract: String,
    /// A success must carry the slot. For a keyed slot: every requested
    /// slice, as a value or reported empty.
    pub required: bool,
    /// The slot holds a partitioned asset: a success carries any number of
    /// instances `SLOT@KEY`, one per slice it reports
    /// ([`crate::envelope::instance`]). Derived at submission from the
    /// plan's partition facet ([`PlanSpec::stored_slots`]); a plan need not
    /// state it.
    #[serde(default, skip_serializing_if = "is_false")]
    pub keyed: bool,
}

/// Canonical text of a slot list and its digest, the invocation's `output_contract`.
pub fn output_contract(slots: &[SlotContract]) -> (String, String) {
    let text = serde_json::to_string(slots).expect("slot contracts serialize");
    let digest = blob_digest(format!("rustflow/output-contract/v2\0{text}").as_bytes());
    (text, digest)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EdgeSpec {
    pub predecessor: String,
    #[serde(with = "edge_kind_text")]
    pub kind: EdgeKind,
    #[serde(default)]
    pub slot: Option<String>,
    #[serde(default)]
    pub parameter: Option<String>,
    #[serde(default)]
    pub optional: bool,
    /// Ordinal among this task's edges from one predecessor: 0, then 1, 2,
    /// ... for further parameters bound to the same producer. Only the first
    /// edge counts toward the trigger rule; the plan text omits 0.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub binding: i64,
}

fn is_zero(binding: &i64) -> bool {
    *binding == 0
}

impl EdgeSpec {
    pub fn control(predecessor: &str) -> Self {
        Self {
            predecessor: predecessor.to_owned(),
            kind: EdgeKind::Control,
            slot: None,
            parameter: None,
            optional: false,
            binding: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TaskSpec {
    pub task: String,
    pub definition: String,
    pub inputs: String,
    pub outputs: Vec<SlotContract>,
    #[serde(default = "hold")]
    pub loss_policy: LossPolicy,
    #[serde(default = "default_queue")]
    pub queue: String,
    #[serde(default = "all_success", with = "trigger_rule_text")]
    pub trigger_rule: TriggerRule,
    #[serde(default)]
    pub retry: Option<RetryPolicy>,
    /// Absolute task deadline, Unix milliseconds.
    #[serde(default)]
    pub deadline_at_ms: Option<i64>,
    /// Per-attempt timeout the worker enforces and reports as a failure.
    #[serde(default)]
    pub attempt_timeout_ms: Option<i64>,
    /// Edges, strictly ascending by predecessor.
    #[serde(default)]
    pub after: Vec<EdgeSpec>,
    /// Write scopes reserved while the task runs or is held, strictly
    /// ascending and not overlapping each other.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub writes: Vec<WriteScope>,
    /// Once-only: every asset scope of `writes` is a target that is never
    /// dispatched a second time without a recorded resolution.
    #[serde(default, skip_serializing_if = "is_false")]
    pub once: bool,
    /// The task may defer: end a dispatch cooperatively with a committed
    /// checkpoint and be re-entered with it at a wake time. The value is the
    /// codec contract of the checkpoint, an opaque digest here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<String>,
}

/// Tasks strictly ascending by task key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlanSpec {
    pub tasks: Vec<TaskSpec>,
    /// How a worker obtains the task bodies of this revision. Opaque to the
    /// kernel: it is stored with the plan, covered by the revision digest and
    /// interpreted only by the worker's program loader. Code references
    /// replace it when tasks name importable or bundled code.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    /// Eligibility declarations by task: required capabilities and task
    /// groups (guards 5 and 6). A task without an entry declares none.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub placement: BTreeMap<String, TaskPlacement>,
    /// Structural columns: the roles of bound assets and which task
    /// parameters receive them. Absent when the plan declares none.
    #[serde(default, skip_serializing_if = "Structure::is_empty")]
    pub structure: Structure,
    /// Codec descriptors by codec contract digest: what a worker and a
    /// passive reader need to know of each slot's codec without importing
    /// project code. Opaque to the kernel beyond its keys being digests; the
    /// program loader checks that each key is its descriptor's contract.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub codecs: BTreeMap<String, String>,
    /// Asset declarations by task: which output slot materializes which
    /// asset, and the checks over them ([`crate::assets`]). A task without
    /// an entry materializes nothing. Absent when no task declares any, so
    /// a plan without assets keeps its revision.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub assets: BTreeMap<String, crate::assets::TaskAssets>,
    /// The evaluator mark: this plan is the one-task evaluator flow of an
    /// automation of that kind, whose success carries an
    /// [`crate::Evaluation`] instead of outputs. Only that automation
    /// submits its runs (`FLOW_IS_EVALUATOR`). Absent for every other plan,
    /// so a plan without it keeps its revision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evaluator: Option<Evaluator>,
    /// Guard 9's gates by task (R32-M4-04): what the task's predecessors'
    /// facts or an asset's current evidence must show before it runs, and
    /// what it does when they definitively do not
    /// ([`crate::evidence::Gate`], validated by [`crate::order::problem`]).
    /// A task without an entry has no gate. Absent when no task declares
    /// one, so a plan without gates keeps its revision.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub requires: BTreeMap<String, serde_json::Value>,
    /// Ordered tasks: each task's order, the wire's resolved
    /// `order` with every field filled ([`crate::order::OrderSpec`]); an
    /// absent `stream` is `task:FLOW.TASK` of the run's registered flow.
    /// Guard 9 admits the task only after the previous unit of its stream.
    /// Absent when no task is ordered, so other plans keep their revision.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub order: BTreeMap<String, serde_json::Value>,
    /// The partition facet ([`crate::partition`]): the domains the plan
    /// names, the bindings of its partitioned assets and the ports that
    /// declare more than code expresses. Absent when empty, so an
    /// unpartitioned plan keeps its revision.
    #[serde(
        default,
        skip_serializing_if = "crate::partition::PlanPartitions::is_empty"
    )]
    pub partitions: crate::partition::PlanPartitions,
    /// Capturing tasks (CAP-01): the source each polls
    /// ([`crate::sources`]). Submission derives the task's `source` write
    /// scope from it. Absent when no task captures, so other plans keep
    /// their revision.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub sources: BTreeMap<String, crate::sources::SourceSpec>,
    /// Templates by name ([`crate::expansion`]): the accepted success of
    /// each one's producer creates one child invocation of the template
    /// per key it reports. A template is not a task of `tasks` and has no
    /// invocation of its own. Absent when the plan expands nothing, so
    /// other plans keep their revision.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub expand: BTreeMap<String, crate::expansion::ExpandSpec>,
}

/// The kinds of evaluator plan. A sensor's body reads its cursor and
/// returns requests and a new cursor; a recovery evaluator's body (AU-11)
/// reads one hold and returns one resolution action or none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Evaluator {
    Sensor,
    Recovery,
}

impl Evaluator {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sensor => "sensor",
            Self::Recovery => "recovery",
        }
    }

    /// The automation kind whose evaluations this evaluator computes.
    pub const fn automation(self) -> AutomationKind {
        match self {
            Self::Sensor => AutomationKind::Sensor,
            Self::Recovery => AutomationKind::Recovery,
        }
    }
}

/// A plan marked as an evaluator must be one task, with no edges and no
/// output slots: its result is the evaluation.
pub const INVALID_EVALUATOR_PLAN: &str = "INVALID_EVALUATOR_PLAN";

impl PlanSpec {
    pub fn new(tasks: Vec<TaskSpec>) -> Self {
        Self {
            tasks,
            code: None,
            placement: BTreeMap::new(),
            structure: Structure::default(),
            codecs: BTreeMap::new(),
            assets: BTreeMap::new(),
            evaluator: None,
            requires: BTreeMap::new(),
            order: BTreeMap::new(),
            partitions: crate::partition::PlanPartitions::default(),
            sources: Default::default(),
            expand: Default::default(),
        }
    }

    /// The stored `invocation.gate` of a task: `{}` when it declares none.
    pub fn gate_text(&self, task: &str) -> String {
        crate::order::GateSpec::of(self, task).text()
    }

    /// The output slots an invocation of `task` stores: the declared ones,
    /// each keyed when it holds an asset the partition facet binds.
    pub fn stored_slots(&self, task: &TaskSpec) -> Vec<SlotContract> {
        let assets = self.assets.get(&task.task);
        task.outputs
            .iter()
            .map(|slot| SlotContract {
                keyed: slot.keyed
                    || assets
                        .and_then(|assets| assets.asset_of(&slot.slot))
                        .is_some_and(|asset| self.partitions.assets.contains_key(asset)),
                ..slot.clone()
            })
            .collect()
    }

    /// A plan of no tasks: the base of a literal that names what it has.
    pub fn empty() -> Self {
        Self {
            tasks: Vec::new(),
            code: None,
            placement: BTreeMap::new(),
            structure: Structure::default(),
            codecs: BTreeMap::new(),
            assets: BTreeMap::new(),
            evaluator: None,
            requires: BTreeMap::new(),
            order: BTreeMap::new(),
            partitions: Default::default(),
            sources: BTreeMap::new(),
            expand: BTreeMap::new(),
        }
    }

    /// The stored `invocation.assets` of a task: `{}` when it declares none.
    pub fn assets_text(&self, task: &str) -> String {
        self.assets.get(task).cloned().unwrap_or_default().text()
    }

    /// The stored `invocation.placement` of a task.
    pub fn placement_text(&self, task: &str) -> String {
        self.placement.get(task).cloned().unwrap_or_default().text()
    }

    /// Parse a stored plan document.
    pub fn parse(document: &[u8]) -> Option<Self> {
        serde_json::from_slice(document).ok()
    }

    /// The stored plan document.
    pub fn document(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("plan spec serializes")
    }

    pub fn revision(&self) -> String {
        let mut bytes = b"rustflow/plan-spec/v2\0".to_vec();
        bytes.extend(self.document());
        blob_digest(&bytes)
    }
}

/// One admission of a plan revision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunRequest {
    /// Idempotency key and run id. Generated at admission when absent.
    pub run: Option<String>,
    /// Digest of the run-scoped parameters. With a `context`, exactly
    /// [`context_digest`] of it, so the replay comparison of `parameters`
    /// makes a changed context under the same run key a conflict.
    pub parameters: String,
    /// Absolute run deadline; bounds every task deadline.
    pub deadline_at_ms: Option<i64>,
    /// Most invocations of the run that may be running at once.
    pub max_running: Option<u32>,
    /// Why the run started: a canonical JSON object of at most
    /// [`CONTEXT_BYTES`] ([`context_document`]), stored immutably as
    /// `run.context` and handed to every admission of the run. `None` for
    /// a run without one. The engine reads only its `exclude`
    /// ([`RunRequest::excluded`]) and an ordered task's position
    /// (`scheduled_at`, `interval.start`, `key` or `keys`, [`crate::order::resolve`]).
    pub context: Option<String>,
}

impl RunRequest {
    /// A request carrying the run context `context` (canonical JSON, as
    /// [`context_document`] gives it), with `parameters` its digest.
    pub fn with_context(run: Option<String>, context: String) -> Self {
        Self {
            run,
            parameters: context_digest(&context),
            deadline_at_ms: None,
            max_running: None,
            context: Some(context),
        }
    }

    /// The tasks the context excludes (`context.exclude`, a list of task
    /// names; see [`crate::link::exclude`]): empty without one. A context
    /// that is not JSON is the validator's to refuse.
    pub fn excluded(&self) -> Result<Vec<String>, Diagnostic> {
        let Some(context) = &self.context else {
            return Ok(Vec::new());
        };
        let Ok(value) = serde_json::from_str::<serde_json::Value>(context) else {
            return Ok(Vec::new());
        };
        match value.get(crate::link::EXCLUDE) {
            None => Ok(Vec::new()),
            Some(names) => serde_json::from_value(names.clone()).map_err(|error| {
                diagnostic(
                    INVALID_RUN_CONTEXT,
                    None,
                    format!("the run context's exclude is not a list of tasks: {error}"),
                )
            }),
        }
    }
}

impl RunRequest {
    /// The fresh-run selection of the context (`context.select`; see
    /// [`crate::link::select`]), or `None` without one.
    pub fn selected(&self) -> Result<Option<crate::link::Select>, Diagnostic> {
        let Some(context) = &self.context else {
            return Ok(None);
        };
        let Ok(value) = serde_json::from_str::<serde_json::Value>(context) else {
            return Ok(None);
        };
        match value.get(crate::link::SELECT) {
            None => Ok(None),
            Some(select) => serde_json::from_value(select.clone()).map(Some).map_err(|error| {
                diagnostic(
                    INVALID_RUN_CONTEXT,
                    None,
                    format!("the run context's select is not {{\"tasks\": [..], \"assets\": [..]}}: {error}"),
                )
            }),
        }
    }
}

/// Largest run context document, in bytes (`run.context`).
pub const CONTEXT_BYTES: usize = 4096;
/// A run context that is not a canonical JSON object, or whose digest is
/// not the request's `parameters`.
pub const INVALID_RUN_CONTEXT: &str = "INVALID_RUN_CONTEXT";
/// A run context larger than [`CONTEXT_BYTES`].
pub const RUN_CONTEXT_TOO_LARGE: &str = "RUN_CONTEXT_TOO_LARGE";

/// The `parameters` digest of the run context document `context`.
pub fn context_digest(context: &str) -> String {
    let mut bytes = b"rustflow/run-context/v1\0".to_vec();
    bytes.extend_from_slice(context.as_bytes());
    blob_digest(&bytes)
}

/// The canonical document of a run context: a JSON object, keys sorted,
/// no insignificant whitespace, at most [`CONTEXT_BYTES`].
pub fn context_document(value: &serde_json::Value) -> Result<String, Diagnostic> {
    if !value.is_object() {
        return Err(diagnostic(
            INVALID_RUN_CONTEXT,
            None,
            "the run context is not a JSON object",
        ));
    }
    let document = crate::project::canonical(value);
    if document.len() > CONTEXT_BYTES {
        return Err(context_too_large(document.len()));
    }
    Ok(document)
}

fn context_too_large(bytes: usize) -> Diagnostic {
    diagnostic(
        RUN_CONTEXT_TOO_LARGE,
        None,
        format!("the run context is {bytes} bytes; at most {CONTEXT_BYTES} are stored"),
    )
}

/// The checks of `RunRequest::context`: bounded, a canonical JSON object,
/// and `parameters` its digest.
fn context_diagnostic(request: &RunRequest) -> Option<Diagnostic> {
    let context = request.context.as_deref()?;
    if context.len() > CONTEXT_BYTES {
        return Some(context_too_large(context.len()));
    }
    let canonical = serde_json::from_str::<serde_json::Value>(context)
        .ok()
        .and_then(|value| context_document(&value).ok());
    if canonical.as_deref() != Some(context) {
        return Some(diagnostic(
            INVALID_RUN_CONTEXT,
            None,
            "the run context is not a canonical JSON object",
        ));
    }
    (request.parameters != context_digest(context)).then(|| {
        diagnostic(
            INVALID_RUN_CONTEXT,
            None,
            "run parameters are not the digest of the run context",
        )
    })
}

/// Edges (data and control predecessors) of one task: the default
/// [`Limits::max_edges_per_task`]. `rflow plan`, `rflow project plan`, apply
/// and run refuse a task above it with `TASK_PREDECESSORS_LIMIT` before
/// submission.
pub const MAX_EDGES_PER_TASK: usize = 10_000;

/// Finite limits. Named settings with placeholder defaults (D11), applied to
/// every plan alike.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limits {
    pub max_plan_tasks: usize,
    pub max_edges_per_task: usize,
    pub max_output_slots: usize,
    /// Largest output value stored inline in its `output` row. A larger
    /// value is external: its bytes are in an artifact store.
    pub inline_bytes: usize,
    /// Largest external output value.
    pub object_bytes: usize,
    pub report_bytes: usize,
    /// Largest `PlanSpec::code`.
    pub code_bytes: usize,
    /// Invocations inserted per submit transaction.
    pub submit_page: usize,
    /// Candidates one claim transaction (`Engine::claim_page`) examines
    /// before it commits and the claim goes on in the next one.
    pub claim_scan: u32,
    /// Further candidates one claim transaction may pass in place: refused
    /// for this worker by guard 5 or 6 (they stay `ready` for eligible
    /// workers), parked waits, and runs waiting for their flow's limit.
    pub eligibility_scan: u32,
    /// Direct successors a completion evaluates itself; more become a propagation row.
    pub fanout: u32,
    /// Successors one propagation step or reconcile page examines.
    pub propagation_batch: u32,
    /// Invocations one run-cancellation transaction settles.
    pub cancel_page: u32,
    /// Longest delay one deferral may ask for.
    pub defer_ms: u32,
    /// How long a claim parks a `ready` invocation whose gate (guard 9)
    /// waits: its `not_before_ms` moves this far ahead, so waiting
    /// candidates do not fill every claim scan. The recheck is what
    /// guarantees progress.
    pub gate_recheck_ms: u32,
    /// How long a claim parks an invocation that finds no free slot in a
    /// named limit (guard 7). The transaction that frees a slot wakes the
    /// oldest waiters; the recheck bounds how long a woken waiter that no
    /// worker could claim leaves the others parked.
    pub limit_recheck_ms: u32,
    /// Most slices one port of one invocation requires or produces, and
    /// most keys one run selects in one domain; more is
    /// `PARTITION_SELECTION_TOO_LARGE`, split with backfills. It bounds the
    /// work and the documents of one submission page, admission and
    /// completion.
    pub port_slices: usize,
    /// Most children one expansion seals ([`crate::expansion`]): it bounds
    /// the sealing transaction and its manifest.
    pub expansion_children: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_plan_tasks: 100_000,
            max_edges_per_task: MAX_EDGES_PER_TASK,
            max_output_slots: 64,
            inline_bytes: 16 * 1024,
            object_bytes: 64 * 1024 * 1024,
            report_bytes: 4096,
            code_bytes: 8 * 1024 * 1024,
            submit_page: 256,
            claim_scan: 32,
            eligibility_scan: 512,
            fanout: 64,
            propagation_batch: 256,
            cancel_page: 256,
            defer_ms: 30 * 24 * 60 * 60 * 1000,
            gate_recheck_ms: 10_000,
            limit_recheck_ms: 60_000,
            port_slices: flow_core::slices::PORT_SLICES,
            expansion_children: 1024,
        }
    }
}

/// A structured refusal. `code` is stable; `message` is for people.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Diagnostic {
    pub code: &'static str,
    pub task: Option<String>,
    pub message: String,
}

fn diagnostic(code: &'static str, task: Option<&str>, message: impl Into<String>) -> Diagnostic {
    Diagnostic {
        code,
        task: task.map(str::to_owned),
        message: message.into(),
    }
}

/// Pure validation. `submit` runs it inside the store boundary, so no caller
/// can skip it. Empty means admissible.
pub fn validate(plan: &PlanSpec, request: &RunRequest, limits: &Limits) -> Vec<Diagnostic> {
    let mut found = Vec::new();
    if request.run.as_deref().is_some_and(|run| !valid_key(run)) {
        found.push(diagnostic(
            "INVALID_KEY",
            None,
            "run key is not a valid key",
        ));
    }
    if !valid_digest(&request.parameters) {
        found.push(diagnostic(
            "INVALID_DIGEST",
            None,
            "run parameters digest is malformed",
        ));
    }
    found.extend(context_diagnostic(request));
    found.extend(crate::sources::problems(plan));
    if request.deadline_at_ms.is_some_and(|at| at <= 0) || request.max_running == Some(0) {
        found.push(diagnostic(
            "INVALID_RUN_REQUEST",
            None,
            "deadline and max_running must be positive",
        ));
    }
    if plan.tasks.is_empty() {
        found.push(diagnostic(
            "EMPTY_PLAN",
            None,
            "a plan needs at least one task",
        ));
    }
    if let Some(evaluator) = plan.evaluator
        && (plan.tasks.len() != 1
            || plan
                .tasks
                .iter()
                .any(|task| !task.after.is_empty() || !task.outputs.is_empty())
            || !plan.assets.is_empty()
            || !plan.requires.is_empty()
            || !plan.order.is_empty())
    {
        found.push(diagnostic(
            INVALID_EVALUATOR_PLAN,
            None,
            format!(
                "a {} evaluator plan is one task without edges, outputs, assets, gates or order",
                evaluator.as_str()
            ),
        ));
    }
    if plan.tasks.len() > limits.max_plan_tasks {
        found.push(diagnostic(
            "LIMIT_EXCEEDED",
            None,
            format!(
                "{} tasks exceed max_plan_tasks = {}",
                plan.tasks.len(),
                limits.max_plan_tasks
            ),
        ));
        return found;
    }
    if plan
        .code
        .as_ref()
        .is_some_and(|code| code.len() > limits.code_bytes)
    {
        found.push(diagnostic(
            "LIMIT_EXCEEDED",
            None,
            format!("plan code exceeds code_bytes = {}", limits.code_bytes),
        ));
    }
    if plan.codecs.len() > MAX_PLAN_CODECS
        || plan
            .codecs
            .iter()
            .any(|(contract, text)| !valid_digest(contract) || text.len() > MAX_CODEC_TEXT)
    {
        found.push(diagnostic(
            "INVALID_CODECS",
            None,
            format!(
                "at most {MAX_PLAN_CODECS} codec descriptors of at most {MAX_CODEC_TEXT} bytes, \
                 each keyed by its contract digest"
            ),
        ));
    }
    if plan
        .tasks
        .windows(2)
        .any(|pair| pair[0].task >= pair[1].task)
    {
        found.push(diagnostic(
            "TASK_ORDER",
            None,
            "tasks must be unique and ascending by key",
        ));
        return found;
    }
    let index: BTreeMap<&str, usize> = plan
        .tasks
        .iter()
        .enumerate()
        .map(|(position, task)| (task.task.as_str(), position))
        .collect();
    let mut once_targets: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for task in &plan.tasks {
        let name = Some(task.task.as_str());
        if !valid_key(&task.task) || !valid_key(&task.queue) {
            found.push(diagnostic(
                "INVALID_KEY",
                name,
                "task and queue must be valid keys",
            ));
        }
        if !valid_digest(&task.definition) || !valid_digest(&task.inputs) {
            found.push(diagnostic(
                "INVALID_DIGEST",
                name,
                "definition or inputs digest is malformed",
            ));
        }
        if task.outputs.len() > limits.max_output_slots {
            found.push(diagnostic(
                "LIMIT_EXCEEDED",
                name,
                format!(
                    "{} output slots exceed max_output_slots = {}",
                    task.outputs.len(),
                    limits.max_output_slots
                ),
            ));
        }
        if task
            .outputs
            .windows(2)
            .any(|pair| pair[0].slot >= pair[1].slot)
            || task
                .outputs
                .iter()
                .any(|slot| !valid_key(&slot.slot) || !valid_digest(&slot.codec_contract))
        {
            found.push(diagnostic(
                "INVALID_OUTPUT_SLOTS",
                name,
                "output slots must be valid, unique and ascending, each with a codec contract digest",
            ));
        }
        if task.retry.as_ref().is_some_and(|policy| !policy.is_valid()) {
            found.push(diagnostic(
                "INVALID_RETRY_POLICY",
                name,
                "retry policy is out of range",
            ));
        }
        if task.deadline_at_ms.is_some_and(|at| at <= 0)
            || task.attempt_timeout_ms.is_some_and(|ms| ms <= 0)
        {
            found.push(diagnostic(
                "INVALID_DEADLINE",
                name,
                "deadline and timeout must be positive",
            ));
        }
        let scopes_valid = task.writes.len() <= MAX_WRITE_SCOPES
            && task.writes.windows(2).all(|pair| pair[0] < pair[1])
            && task.writes.iter().all(|scope| {
                valid_key(&scope.name)
                    && (scope.slice.is_empty()
                        || (scope.kind == ScopeKind::Asset
                            && flow_core::slices::key::valid_slice(&scope.slice)))
            })
            && task.writes.iter().enumerate().all(|(position, scope)| {
                task.writes[..position]
                    .iter()
                    .all(|earlier| !earlier.key().overlaps(&scope.key()))
            });
        if !scopes_valid {
            found.push(diagnostic(
                "INVALID_WRITE_SCOPES",
                name,
                "write scopes must be valid keys, unique, ascending and not overlapping",
            ));
        }
        if let Some(contract) = &task.checkpoint {
            if !valid_digest(contract) {
                found.push(diagnostic(
                    "INVALID_CHECKPOINT",
                    name,
                    "the checkpoint codec contract is not a digest",
                ));
            }
            if task.once {
                found.push(diagnostic(
                    "CHECKPOINT_WITH_ONCE",
                    name,
                    "a once-only task is dispatched once; a deferral would dispatch it again",
                ));
            }
        }
        if task.once {
            // A consumer task's once targets are its applications (CAP-04):
            // each version it is given is admitted to it at most once.
            let consumes = plan
                .partitions
                .ports
                .get(&task.task)
                .is_some_and(|ports| !ports.consumes.is_empty());
            let targets = task
                .writes
                .iter()
                .any(|scope| scope.kind == ScopeKind::Asset);
            if consumes && targets {
                found.push(diagnostic(
                    ONCE_CONSUMER_TARGETS,
                    name,
                    "a consumer task's once targets are the versions it is given; declare \
                     once=True without asset scopes",
                ));
            } else if !consumes && !targets {
                found.push(diagnostic(
                    "ONCE_WITHOUT_TARGET",
                    name,
                    "a once-only task must declare at least one asset write scope or read a \
                     consumer port",
                ));
            }
            if task.loss_policy == LossPolicy::RetrySafe {
                found.push(diagnostic(
                    "LOSS_RETRY_SAFE_WITH_ONCE",
                    name,
                    "retry_safe repeats after a lost attempt; once-only never repeats without a resolution",
                ));
            }
            for scope in task.writes.iter().filter(|s| s.kind == ScopeKind::Asset) {
                let claimed = once_targets.entry(scope.name.as_str()).or_default();
                if claimed.iter().any(|slice: &&str| {
                    slice.is_empty() || scope.slice.is_empty() || *slice == scope.slice
                }) {
                    found.push(diagnostic(
                        "ONCE_TARGET_OVERLAP",
                        name,
                        format!(
                            "once-only target {} overlaps a once-only target of another task of this plan",
                            scope.name
                        ),
                    ));
                }
                claimed.push(scope.slice.as_str());
            }
        }
        if task.after.len() > limits.max_edges_per_task {
            found.push(diagnostic(
                "LIMIT_EXCEEDED",
                name,
                format!(
                    "{} edges exceed max_edges_per_task = {}",
                    task.after.len(),
                    limits.max_edges_per_task
                ),
            ));
        }
        if task
            .after
            .windows(2)
            .any(|pair| match pair[0].predecessor.cmp(&pair[1].predecessor) {
                std::cmp::Ordering::Less => pair[1].binding != 0,
                std::cmp::Ordering::Equal => pair[1].binding != pair[0].binding + 1,
                std::cmp::Ordering::Greater => true,
            })
            || task.after.first().is_some_and(|edge| edge.binding != 0)
        {
            found.push(diagnostic(
                "EDGE_ORDER",
                name,
                "edges must be ascending by predecessor, then numbered 0, 1, ... per predecessor",
            ));
        }
        for edge in &task.after {
            let Some(producer) = index.get(edge.predecessor.as_str()) else {
                found.push(diagnostic(
                    "UNKNOWN_PREDECESSOR",
                    name,
                    format!(
                        "predecessor {} is not a task of this plan",
                        edge.predecessor
                    ),
                ));
                continue;
            };
            let slot_known = |slot: &String| {
                plan.tasks[*producer]
                    .outputs
                    .iter()
                    .any(|known| &known.slot == slot)
            };
            let well_formed = match edge.kind {
                EdgeKind::Control => {
                    edge.slot.is_none() && edge.parameter.is_none() && !edge.optional
                }
                EdgeKind::Data => {
                    edge.slot.as_ref().is_some_and(slot_known)
                        && edge.parameter.as_deref().is_some_and(valid_key)
                }
                // Derived by the engine from an asset input port (PT-04a),
                // never declared.
                EdgeKind::Asset => false,
                // After the producer of an expansion and every child it
                // seals: the task's only edge to that producer.
                EdgeKind::Expansion => {
                    edge.slot.is_none()
                        && edge.parameter.is_none()
                        && !edge.optional
                        && crate::expansion::template_over(plan, &edge.predecessor).is_some()
                        && task
                            .after
                            .iter()
                            .filter(|other| other.predecessor == edge.predecessor)
                            .count()
                            == 1
                }
            };
            if !well_formed {
                found.push(diagnostic(
                    "INVALID_EDGE",
                    name,
                    format!(
                        "edge from {} does not bind a declared slot to a parameter",
                        edge.predecessor
                    ),
                ));
            }
        }
    }
    found.extend(crate::expansion::problems(plan, limits));
    for (task, placement) in &plan.placement {
        if !index.contains_key(task.as_str()) && !plan.expand.contains_key(task) {
            found.push(diagnostic(
                "INVALID_PLACEMENT",
                Some(task),
                "placement names a task that is not in this plan",
            ));
        }
        found.extend(placement.diagnostics(task));
    }
    for (task, assets) in &plan.assets {
        let slots: Option<Vec<&str>> = index.get(task.as_str()).map(|at| {
            plan.tasks[*at]
                .outputs
                .iter()
                .map(|o| o.slot.as_str())
                .collect()
        });
        let problem = match &slots {
            None => Some("asset declarations name a task that is not in this plan".to_owned()),
            Some(_) if assets.is_empty() => Some("an empty asset declaration".to_owned()),
            Some(slots) => crate::assets::problem(assets, slots),
        };
        if let Some(message) = problem {
            found.push(diagnostic("INVALID_TASK_ASSETS", Some(task), message));
        }
    }
    for (task, declared) in &plan.requires {
        let problem = match index.get(task.as_str()) {
            None => Some(diagnostic(
                crate::order::GATE_UNKNOWN_TASK,
                Some(task),
                "a gate is declared for a task that is not in this plan",
            )),
            Some(at) => crate::order::problem(plan, &plan.tasks[*at], declared),
        };
        found.extend(problem);
    }
    for (task, declared) in &plan.order {
        let problem = match index.get(task.as_str()) {
            None => Some(diagnostic(
                crate::order::ORDER_INVALID,
                Some(task),
                "an order is declared for a task that is not in this plan",
            )),
            Some(at) => crate::order::order_problem(&plan.tasks[*at], declared),
        };
        found.extend(problem);
    }
    for refusal in crate::structure::validate(
        &plan.structure,
        plan.tasks.iter().map(|task| task.task.as_str()),
    ) {
        found.push(Diagnostic {
            code: refusal.code,
            task: refusal.task,
            message: refusal.message,
        });
    }
    found.extend(crate::partition::validate(plan));
    if plan.evaluator.is_some() && !plan.partitions.is_empty() {
        found.push(diagnostic(
            INVALID_EVALUATOR_PLAN,
            None,
            "an evaluator plan has no partitions",
        ));
    }
    if found.is_empty() && has_cycle(plan, &index) {
        found.push(diagnostic(
            "DEPENDENCY_CYCLE",
            None,
            "task dependencies form a cycle",
        ));
    }
    found
}

fn has_cycle(plan: &PlanSpec, index: &BTreeMap<&str, usize>) -> bool {
    let mut blocked: Vec<usize> = plan.tasks.iter().map(|task| task.after.len()).collect();
    let mut successors = vec![Vec::new(); plan.tasks.len()];
    for (position, task) in plan.tasks.iter().enumerate() {
        for edge in &task.after {
            successors[index[edge.predecessor.as_str()]].push(position);
        }
    }
    let mut free: Vec<usize> = (0..blocked.len())
        .filter(|task| blocked[*task] == 0)
        .collect();
    let mut ordered = 0;
    while let Some(task) = free.pop() {
        ordered += 1;
        for successor in &successors[task] {
            blocked[*successor] -= 1;
            if blocked[*successor] == 0 {
                free.push(*successor);
            }
        }
    }
    ordered != plan.tasks.len()
}
