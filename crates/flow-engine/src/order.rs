//! Guard 9's gate as a plan declares it, as an invocation stores it and as
//! a claim reads it (R32-M4-04): `task` and `asset` subjects.
//!
//! - A plan declares a task's gate in [`crate::PlanSpec::requires`]; the
//!   [`problem`] of each is a plan diagnostic. A `task` subject is a
//!   predecessor of the gated task (the lowering adds the control edge),
//!   so guard 4 normally waits for it before guard 9 reads it.
//! - Submission stores [`GateSpec::text`] as `invocation.gate`: `{}`
//!   without a gate, else `{"requires": GATE}` with every default spelled
//!   out. It is fixed with the invocation.
//! - A claim fills [`flow_store_api::ClaimContext::gate`] ([`query`] and
//!   [`commits`] say what to read), and [`evaluate`] judges the gate from
//!   it, purely. `decide::guard_gate` turns the value into a verdict; an
//!   admission or a settlement keeps the evaluated tree as one
//!   `order_decision` row ([`decision`]) in the claim transaction.
//!
//! Facts of a subject at the cut:
//! - **task**: pending (unknown) while not terminal, held while `held`.
//!   A terminal task has `succeeded` when its accepted (or bound) outcome
//!   succeeded, `materialized` when that commit recorded a
//!   materialization, and `checked` when it did and every `error`-severity
//!   check of each of its materializations passed in that same commit. Any
//!   other terminal state has no facts.
//! - **asset**: pending while an active (`reserved` or `held`) write
//!   reservation overlaps it; else `materialized` while it has a
//!   whole-asset materialization and `checked` while that
//!   materialization's own commit passed every `error`-severity check. A
//!   verdict of an earlier version never answers for a newer one (S08).
//! - **previous** (an ordered task's order, [`OrderSpec`] in
//!   [`crate::PlanSpec::order`]): the previous unit of the task's stream.
//!   Submission resolves the unit the invocation occupies ([`resolve`],
//!   or [`inherit`] in a linked run) and stores it in `invocation.gate`
//!   with the predecessor's position; it writes the `order_member` row and
//!   the absent `order_unit` row. The leaf's [`standing`] is, in this
//!   order: no stream start, wait (`no_start_boundary`); a predecessor
//!   before the start, or none, admit (`start_boundary`); unit facts that
//!   satisfy the requirement, admit, even while someone re-runs the unit;
//!   an occupant not terminal, wait (`pending`, `held`); no occupant at
//!   all, wait whatever `otherwise` says (`missing`); every occupant
//!   terminal without the facts, false.
//! - An accepted success writes its facts on every unit its invocation
//!   occupies ([`accept`]): from a completion and from a reconciling
//!   resolution alike, in the same transaction. The latest acceptance by
//!   `(accepted_at_ms, commit)` owns the facts; marks are kept. The ready
//!   occupants of later positions are woken (a hint: the park recheck is
//!   the guarantee).
//! - A **strict** unit (the default) is one position: a run covering
//!   several positions of its stream (an explicit `keys` list) is refused
//!   at submission, `ORDER_UNIT_GROUPED`. A **group** (`unit: group`)
//!   occupies all of them, at most [`MAX_GROUP`], as one invocation: guard
//!   9 checks only the predecessor of its first position, the members'
//!   order is the task's own, and no member has facts until its one
//!   success is accepted; then every member receives them, marked
//!   `grouped`. Until then an outside successor sees a live occupant and
//!   waits, so an unexecuted member is never a successful predecessor.

use crate::evidence::{
    self, Checks, Fact, Gate, GateSubjects, Leaf, Node, Requirement, Response, Standing, Subject,
};
use crate::plan::{Diagnostic, PlanSpec, TaskSpec};
use flow_core::tick;
use flow_model::native_task::OutcomeStatus;
use flow_store_api::orders::{
    AssetLeaf, AssetStanding, GateQuery, MAX_GATE_DECISION, OrderDecisionKind, OrderDecisionRow,
    OrderFact, OrderMarkAction, OrderMarkRow, OrderMemberRow, OrderMutation, OrderStreamRow,
    OrderUnitRow, StreamLeaf, StreamStanding, UnitLookup,
};
use flow_store_api::{
    CheckResultRow, ClaimContext, InvocationRow, InvocationState, MaterializationRow, Mutation,
    StoreError, Tx,
};
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, BTreeSet};

/// A gate naming a task that is not in the plan, or one that is not a
/// predecessor of the gated task.
pub const GATE_UNKNOWN_TASK: &str = "GATE_UNKNOWN_TASK";

/// A malformed or unavailable order declaration.
pub const ORDER_INVALID: &str = "ORDER_INVALID";
/// An ordered task whose run carries no position: an interval-ordered task
/// of a run without a tick context, or an explicitly positioned one
/// without a context key.
pub const ORDER_POSITION_MISSING: &str = "ORDER_POSITION_MISSING";
/// An ordered task without a named stream in a run of no registered flow,
/// so `task:FLOW.TASK` names nothing.
pub const ORDER_STREAM_REQUIRED: &str = "ORDER_STREAM_REQUIRED";
/// Project plan warning: an ordered task declares (or derives) a start
/// that its stored stream does not have.
pub const ORDER_START_DIFFERS: &str = "ORDER_START_DIFFERS";
/// A run that waits for its flow's active-run limit while an active run of
/// the flow has a gated task waiting: the plan warning of an ordered task
/// under `otherwise: wait` with `max-active-runs`, named at run time by
/// `explain` and by the waiting runs of `schedules show` and `backfills
/// show`. A repair run of the flow queues behind the run waiting for it.
pub const ORDER_WAIT_WITH_RUN_LIMIT: &str = "ORDER_WAIT_WITH_RUN_LIMIT";
/// A strict ordered task of a run that covers several positions of its
/// stream: a strict unit is one position.
pub const ORDER_UNIT_GROUPED: &str = "ORDER_UNIT_GROUPED";
/// A grouped ordered task of a run that covers more than [`MAX_GROUP`]
/// positions.
pub const ORDER_GROUP_TOO_LARGE: &str = "ORDER_GROUP_TOO_LARGE";
/// A grouped ordered task that is once-only: one admission cannot cover
/// several positions honestly.
pub const ORDER_WITH_ONCE_GROUP: &str = "ORDER_WITH_ONCE_GROUP";
/// Most positions one grouped unit occupies.
pub const MAX_GROUP: usize = 256;
/// Ready occupants of later positions one accepted unit wakes.
pub const WAKE_LIMIT: u32 = 64;
/// Longest stream name and position.
const MAX_NAME: usize = 128;

/// `failure` of a task a gate settled `skipped`.
pub const FAILURE_GATE_UNSATISFIED: &str = "gate_unsatisfied";
/// `failure` of a task a gate settled `upstream_failed`.
pub const FAILURE_GATE_FAILED: &str = "gate_failed";

/// What a position is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// The run's tick: `run.context.scheduled_at` as `YYYYMMDDTHHMMSSZ`,
    /// the previous position `run.context.interval.start`.
    Interval,
    /// The run context's `key` as written (a backfill member's key). It has
    /// no calendar, so only `after: recorded` orders by it.
    Explicit,
}

/// Which earlier unit is the predecessor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Relation {
    /// Dense: exactly the previous position, requested or not.
    Previous,
    /// Sparse: the nearest earlier unit work was submitted for.
    Recorded,
}

impl Relation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Previous => "previous",
            Self::Recorded => "recorded",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            "previous" => Some(Self::Previous),
            "recorded" => Some(Self::Recorded),
            _ => None,
        }
    }
}

/// What one invocation of an ordered task occupies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnitKind {
    /// One position, accepted before the next position's task starts.
    Strict,
    /// Every position its run covers, as one unit: guard 9 checks only the
    /// predecessor of the first, the members' order is the task's own, and
    /// no member has facts until the one success is accepted.
    Group,
}

impl UnitKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Strict => "strict",
            Self::Group => "group",
        }
    }

    fn parse(text: &str) -> Option<Self> {
        match text {
            "strict" => Some(Self::Strict),
            "group" => Some(Self::Group),
            _ => None,
        }
    }
}

/// An ordered task as a plan declares it ([`crate::PlanSpec::order`], the
/// wire's resolved `order`): every field filled, `stream` absent for the
/// derived `task:FLOW.TASK`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderSpec {
    pub source: Source,
    pub relation: Relation,
    pub requires: Requirement,
    pub otherwise: Response,
    pub stream: Option<String>,
    pub unit: UnitKind,
    /// The declared start position, which a stream created for this task
    /// starts at.
    pub start: Option<String>,
}

pub(crate) fn valid_name(text: &str) -> bool {
    let mut chars = text.chars();
    chars
        .next()
        .is_some_and(|first| first.is_ascii_alphabetic())
        && text.len() <= MAX_NAME
        && chars.all(|c| c.is_ascii_alphanumeric() || "_.:/=-".contains(c))
}

pub(crate) fn valid_position(text: &str) -> bool {
    !text.is_empty() && text.len() <= MAX_NAME && !text.chars().any(char::is_control)
}

impl OrderSpec {
    /// Parse a declared order. Missing fields take their defaults;
    /// partition dimensions are not available yet.
    pub fn parse(value: &Json) -> Result<Self, String> {
        let Some(object) = value.as_object() else {
            return Err(format!("{value} is not an order mapping"));
        };
        let text = |key: &str, default: &'static str| -> Result<String, String> {
            match object.get(key) {
                None => Ok(default.to_owned()),
                Some(value) => value
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| format!("order {key} is {value}, not a name")),
            }
        };
        if let Some(key) = object.keys().find(|key| {
            !matches!(
                key.as_str(),
                "by" | "after" | "requires" | "otherwise" | "stream" | "unit" | "start"
            )
        }) {
            return Err(if key == "group" {
                "group names partition dimensions, and ordering by a partition dimension \
                 is not available yet"
                    .to_owned()
            } else {
                format!("{key} is not an order field")
            });
        }
        let source = match text("by", "interval")?.as_str() {
            "interval" => Source::Interval,
            "explicit" => Source::Explicit,
            other => {
                return Err(format!(
                    "by {other}: a position is the run's interval (or its explicit key); \
                     ordering by a partition dimension is not available yet"
                ));
            }
        };
        let relation =
            Relation::parse(&text("after", "previous")?).ok_or("after is previous or recorded")?;
        if source == Source::Explicit && relation == Relation::Previous {
            return Err(
                "an explicit position has no previous position: use after: recorded".into(),
            );
        }
        let requires = match object.get("requires") {
            None => Requirement::Fact(Fact::Succeeded),
            Some(value) => Requirement::parse(value)?,
        };
        let otherwise = Response::parse(&text("otherwise", "wait")?)
            .ok_or("otherwise is wait, skip or fail")?;
        let unit = UnitKind::parse(&text("unit", "strict")?).ok_or("unit is strict or group")?;
        let stream = match object.get("stream") {
            None => None,
            Some(value) => Some(
                value
                    .as_str()
                    .filter(|name| valid_name(name))
                    .ok_or("stream is a name of at most 128 letters, digits and _ . : / = -")?
                    .to_owned(),
            ),
        };
        let start = match object.get("start") {
            None | Some(Json::Null) => None,
            Some(value) => {
                let start = value
                    .as_str()
                    .filter(|start| valid_position(start))
                    .ok_or_else(|| format!("start {value} is not a position"))?;
                if source == Source::Interval && tick::parse_key(start).is_none() {
                    return Err(format!(
                        "start {start} is not an interval position YYYYMMDDTHHMMSSZ"
                    ));
                }
                Some(start.to_owned())
            }
        };
        Ok(Self {
            source,
            relation,
            requires,
            otherwise,
            stream,
            unit,
            start,
        })
    }

    /// The task's stream: the declared one, else `task:FLOW.TASK` of the
    /// run's registered flow.
    pub fn stream_of(&self, flow: Option<&str>, task: &str) -> Option<String> {
        self.stream
            .clone()
            .or_else(|| flow.map(|flow| format!("task:{flow}.{task}")))
    }
}

/// One position an invocation occupies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    pub position: String,
    /// Display label of a new unit row.
    pub label: String,
}

/// The units an invocation occupies, resolved once at submission: one
/// position of a strict unit, or every position of a group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unit {
    pub stream: String,
    /// Ascending and distinct; never empty.
    pub members: Vec<Member>,
    /// The dense predecessor of the first member: `run.context.interval.start`
    /// of an interval position; `None` at a schedule's first tick and for an
    /// explicit position.
    pub previous: Option<String>,
}

impl Unit {
    /// The first member's position: the one whose predecessor guard 9
    /// reads.
    pub fn first(&self) -> &str {
        &self.members[0].position
    }

    /// The last member's position.
    pub fn last(&self) -> &str {
        &self.members[self.members.len() - 1].position
    }
}

/// An ordered task's stored order: its unit, its predecessor and what the
/// predecessor's facts must show. Part of `invocation.gate`, fixed at
/// submission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderGate {
    pub stream: String,
    /// The first position the invocation occupies.
    pub position: String,
    pub previous: Option<String>,
    pub relation: Relation,
    pub requires: Requirement,
    pub otherwise: Response,
    pub unit: UnitKind,
    /// The last position a group occupies (`position` of a strict unit).
    pub last: String,
    /// How many positions it occupies (1 for a strict unit).
    pub members: usize,
}

impl OrderGate {
    pub fn of(spec: &OrderSpec, unit: &Unit) -> Self {
        Self {
            stream: unit.stream.clone(),
            position: unit.first().to_owned(),
            previous: unit.previous.clone(),
            relation: spec.relation,
            requires: spec.requires.clone(),
            otherwise: spec.otherwise,
            unit: spec.unit,
            last: unit.last().to_owned(),
            members: unit.members.len(),
        }
    }

    fn canonical(&self) -> Json {
        let mut out = json!({
            "stream": self.stream,
            "position": self.position,
            "previous": self.previous,
            "after": self.relation.as_str(),
            "is": self.requires.canonical(),
            "otherwise": self.otherwise.as_str(),
            "unit": self.unit.as_str(),
        });
        if self.unit == UnitKind::Group {
            out["last"] = json!(self.last);
            out["members"] = json!(self.members);
        }
        out
    }

    fn parse(value: &Json) -> Option<Self> {
        let object = value.as_object()?;
        let unit = UnitKind::parse(object.get("unit")?.as_str()?)?;
        let mut known = vec![
            "stream",
            "position",
            "previous",
            "after",
            "is",
            "otherwise",
            "unit",
        ];
        if unit == UnitKind::Group {
            known.extend(["last", "members"]);
        }
        if object.len() != known.len() || !known.iter().all(|key| object.contains_key(*key)) {
            return None;
        }
        let position = object["position"].as_str()?.to_owned();
        let (last, members) = match unit {
            UnitKind::Strict => (position.clone(), 1),
            UnitKind::Group => (
                object["last"].as_str()?.to_owned(),
                usize::try_from(object["members"].as_u64()?)
                    .ok()
                    .filter(|n| (1..=MAX_GROUP).contains(n))?,
            ),
        };
        Some(Self {
            stream: object["stream"].as_str()?.to_owned(),
            position,
            previous: match &object["previous"] {
                Json::Null => None,
                value => Some(value.as_str()?.to_owned()),
            },
            relation: Relation::parse(object["after"].as_str()?)?,
            requires: Requirement::parse(&object["is"]).ok()?,
            otherwise: Response::parse(object["otherwise"].as_str()?)?,
            unit,
            last,
            members,
        })
    }

    /// The gate leaf of the order: the previous unit of the stream.
    pub fn leaf(&self) -> Gate {
        Gate::Leaf(Leaf {
            subject: Subject::Previous(self.stream.clone()),
            is: self.requires.clone(),
            otherwise: self.otherwise,
        })
    }

    /// Which unit [`flow_store_api::Tx::load_gate`] reads: the dense
    /// predecessor (`""` when there is none: only the stream is read), or
    /// the nearest earlier recorded unit.
    pub fn lookup(&self) -> UnitLookup {
        match self.relation {
            Relation::Previous => UnitLookup::At(self.previous.clone().unwrap_or_default()),
            Relation::Recorded => UnitLookup::Before(self.position.clone()),
        }
    }
}

/// The stored gate of one invocation (`invocation.gate`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GateSpec {
    /// The declared gate, if any.
    pub requires: Option<Gate>,
    /// The ordered task's order, if it is ordered.
    pub order: Option<OrderGate>,
}

impl GateSpec {
    /// The declared gate `plan` gives `task`, without its order. A
    /// declaration that does not parse is the plan validation's to refuse.
    pub fn of(plan: &PlanSpec, task: &str) -> Self {
        Self {
            requires: plan
                .requires
                .get(task)
                .and_then(|declared| Gate::parse(declared).ok()),
            order: None,
        }
    }

    /// The stored text: `{}` without a gate or an order.
    pub fn text(&self) -> String {
        if self.requires.is_none() && self.order.is_none() {
            return "{}".to_owned();
        }
        let mut object = serde_json::Map::new();
        if let Some(gate) = &self.requires {
            object.insert("requires".into(), gate.canonical());
        }
        if let Some(order) = &self.order {
            object.insert("order".into(), order.canonical());
        }
        crate::project::canonical(&Json::Object(object))
    }

    /// Parse a stored `invocation.gate`.
    pub fn parse(text: &str) -> Result<Self, StoreError> {
        let unreadable = || StoreError::Corrupt(format!("stored gate {text:?} does not parse"));
        let value: Json = serde_json::from_str(text).map_err(|_| unreadable())?;
        let Some(object) = value.as_object() else {
            return Err(unreadable());
        };
        let mut spec = Self::default();
        for (key, value) in object {
            match key.as_str() {
                "requires" => {
                    spec.requires = Some(Gate::parse(value).map_err(|_| unreadable())?);
                }
                "order" => spec.order = Some(OrderGate::parse(value).ok_or_else(unreadable)?),
                _ => return Err(unreadable()),
            }
        }
        Ok(spec)
    }

    /// What guard 9 evaluates: the order's leaf, the declared gate, or
    /// both under `all` (order first).
    pub fn gate(&self) -> Option<Gate> {
        match (&self.order, &self.requires) {
            (None, None) => None,
            (Some(order), None) => Some(order.leaf()),
            (None, Some(gate)) => Some(gate.clone()),
            (Some(order), Some(gate)) => Some(Gate::All(vec![order.leaf(), gate.clone()])),
        }
    }
}

fn order_refused(code: &'static str, task: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic {
        code,
        task: Some(task.to_owned()),
        message: message.into(),
    }
}

/// Why the order `declared` of `task` is not admissible.
pub fn order_problem(task: &TaskSpec, declared: &Json) -> Option<Diagnostic> {
    match OrderSpec::parse(declared) {
        Err(message) => Some(order_refused(ORDER_INVALID, &task.task, message)),
        Ok(spec) if spec.unit == UnitKind::Group && task.once => Some(order_refused(
            ORDER_WITH_ONCE_GROUP,
            &task.task,
            format!(
                "{} is ordered with unit group and is once-only: one admission cannot \
                 cover several positions honestly; use unit strict",
                task.task
            ),
        )),
        Ok(_) => None,
    }
}

fn context_field<'a>(context: &'a Json, path: &[&str]) -> Option<&'a str> {
    path.iter()
        .try_fold(context, |value, key| value.get(*key))?
        .as_str()
}

/// The unit `task` of a run of `flow` with `context` occupies.
pub fn resolve(
    spec: &OrderSpec,
    flow: Option<&str>,
    task: &str,
    context: Option<&str>,
) -> Result<Unit, Diagnostic> {
    let stream = spec.stream_of(flow, task).ok_or_else(|| {
        order_refused(
            ORDER_STREAM_REQUIRED,
            task,
            format!(
                "{task} is ordered on the derived stream task:FLOW.{task}, and this run is \
                 of no registered flow: name the stream (order stream), or run the flow \
                 the project applied"
            ),
        )
    })?;
    let context: Json = context
        .and_then(|text| serde_json::from_str(text).ok())
        .unwrap_or(Json::Null);
    let missing = |what: &str| {
        order_refused(
            ORDER_POSITION_MISSING,
            task,
            format!(
                "{task} is ordered by {what}, and this run has none: submit it from a \
                 schedule or a backfill over the schedule's ticks, or run it at one tick \
                 with `rflow run --target T FLOW --schedule NAME --tick INSTANT`"
            ),
        )
    };
    match spec.source {
        Source::Interval => {
            let at = context_field(&context, &["scheduled_at"])
                .and_then(|at| Some((at, tick::parse_rfc3339(at)?)))
                .ok_or_else(|| missing("its run's tick (run context scheduled_at)"))?;
            let previous = match context.get("interval").and_then(|i| i.get("start")) {
                None | Some(Json::Null) => None,
                Some(start) => Some(
                    start
                        .as_str()
                        .and_then(tick::parse_rfc3339)
                        .map(tick::key)
                        .ok_or_else(|| {
                            order_refused(
                                ORDER_POSITION_MISSING,
                                task,
                                format!(
                                    "{task} is ordered by its run's interval, and the run \
                                     context's interval start {start} is not an instant"
                                ),
                            )
                        })?,
                ),
            };
            Ok(Unit {
                stream,
                members: vec![Member {
                    position: tick::key(at.1),
                    label: at.0.to_owned(),
                }],
                previous,
            })
        }
        Source::Explicit => {
            // A run covering several positions lists them as `keys`.
            let keys = match context.get("keys") {
                None => context_field(&context, &["key"]).map(|key| vec![key]),
                Some(Json::Array(keys)) if !keys.is_empty() => {
                    keys.iter().map(Json::as_str).collect::<Option<Vec<_>>>()
                }
                Some(_) => None,
            }
            .filter(|keys| keys.iter().all(|key| valid_position(key)))
            .ok_or_else(|| missing("an explicit position (run context key, or keys)"))?;
            let keys: BTreeSet<&str> = keys.into_iter().collect();
            Ok(Unit {
                stream,
                members: keys
                    .into_iter()
                    .map(|key| Member {
                        position: key.to_owned(),
                        label: key.to_owned(),
                    })
                    .collect(),
                previous: None,
            })
        }
    }
}

/// Why `unit` does not fit `spec`'s unit kind: several positions for a
/// strict unit, or more than [`MAX_GROUP`] for a group.
fn unit_problem(spec: &OrderSpec, task: &str, unit: &Unit) -> Option<Diagnostic> {
    let count = unit.members.len();
    match spec.unit {
        UnitKind::Strict if count > 1 => Some(order_refused(
            ORDER_UNIT_GROUPED,
            task,
            format!(
                "{task} is ordered with unit strict, and this run covers {count} positions of \
                 {} ({} to {}): a strict position is accepted before the next one starts, so \
                 submit one run per position, or declare order unit: group, which checks \
                 only the predecessor of the first position and leaves the order of the \
                 others to the task",
                unit.stream,
                unit.first(),
                unit.last()
            ),
        )),
        UnitKind::Group if count > MAX_GROUP => Some(order_refused(
            ORDER_GROUP_TOO_LARGE,
            task,
            format!(
                "{task} is ordered with unit group, and this run covers {count} positions of \
                 {}: a group covers at most {MAX_GROUP}; split the run",
                unit.stream
            ),
        )),
        _ => None,
    }
}

/// The units a linked run's task inherits from its parent's same task,
/// whose stored gate is `parent` and whose `order_member` rows are
/// `members`: the parent's own units, so a repair occupies the positions it
/// repairs. `None` when the parent's task was not ordered or the
/// declaration names another stream.
pub fn inherit(spec: &OrderSpec, parent: &str, members: &[OrderMemberRow]) -> Option<Unit> {
    let order = GateSpec::parse(parent).ok()?.order?;
    if spec
        .stream
        .as_ref()
        .is_some_and(|stream| *stream != order.stream)
    {
        return None;
    }
    let mut positions: BTreeSet<&str> = members
        .iter()
        .filter(|member| member.stream == order.stream)
        .map(|member| member.position.as_str())
        .collect();
    positions.insert(&order.position);
    Some(Unit {
        members: positions
            .into_iter()
            .map(|position| Member {
                position: position.to_owned(),
                label: position.to_owned(),
            })
            .collect(),
        stream: order.stream.clone(),
        previous: order.previous,
    })
}

/// The units of every ordered task of `plan` for one run: inherited from
/// `parents` (the parent's stored gate and `order_member` rows per task,
/// for a linked run), else resolved from the run's flow and context. A
/// strict task covering several positions is `ORDER_UNIT_GROUPED`.
pub fn units(
    plan: &PlanSpec,
    flow: Option<&str>,
    context: Option<&str>,
    parents: &BTreeMap<String, (String, Vec<OrderMemberRow>)>,
) -> Result<BTreeMap<String, (OrderSpec, Unit)>, Vec<Diagnostic>> {
    let mut out = BTreeMap::new();
    let mut refused = Vec::new();
    for (task, declared) in &plan.order {
        let Ok(spec) = OrderSpec::parse(declared) else {
            continue;
        };
        let inherited = parents
            .get(task)
            .and_then(|(parent, members)| inherit(&spec, parent, members));
        let unit = inherited
            .map_or_else(|| resolve(&spec, flow, task, context), Ok)
            .and_then(|unit| unit_problem(&spec, task, &unit).map_or(Ok(unit), Err));
        match unit {
            Ok(unit) => {
                out.insert(task.clone(), (spec, unit));
            }
            Err(diagnostic) => refused.push(diagnostic),
        }
    }
    if refused.is_empty() {
        Ok(out)
    } else {
        Err(refused)
    }
}

/// The ordering rows of one submitted page: each ordered task's
/// `order_member` rows (one per position it occupies), then the absent `order_unit` rows ascending (lock
/// 9), then the absent streams a declared start names.
pub fn submission(
    run: &str,
    tasks: impl IntoIterator<Item = (String, OrderSpec, Unit)>,
    now_ms: i64,
) -> Vec<Mutation> {
    let mut members = Vec::new();
    let mut units = BTreeMap::new();
    let mut streams = BTreeMap::new();
    for (task, spec, unit) in tasks {
        if let Some(start) = spec.start {
            streams.entry(unit.stream.clone()).or_insert(start);
        }
        for member in unit.members {
            members.push(Mutation::Orders(OrderMutation::InsertOrderMember(
                OrderMemberRow {
                    run: run.to_owned(),
                    task: task.clone(),
                    stream: unit.stream.clone(),
                    position: member.position.clone(),
                },
            )));
            units
                .entry((unit.stream.clone(), member.position))
                .or_insert(member.label);
        }
    }
    let units = units.into_iter().map(|((stream, position), label)| {
        Mutation::Orders(OrderMutation::PutOrderUnit {
            expect_revision: None,
            row: OrderUnitRow {
                stream,
                position,
                label,
                revision: 1,
                facts: Vec::new(),
                grouped: false,
                commit: None,
                run: None,
                task: None,
                accepted_at_ms: None,
                changed_at_ms: now_ms,
            },
        })
    });
    let streams = streams
        .into_iter()
        .map(|(stream, start)| new_stream(stream, Some(start), now_ms));
    members.into_iter().chain(units).chain(streams).collect()
}

/// Insert `stream` with `start` if it is absent; a stored stream keeps its
/// start (operator state).
pub fn new_stream(stream: String, start: Option<String>, now_ms: i64) -> Mutation {
    Mutation::Orders(OrderMutation::PutOrderStream {
        expect_revision: None,
        row: OrderStreamRow {
            stream,
            start,
            revision: 1,
            created_at_ms: now_ms,
            changed_at_ms: now_ms,
        },
    })
}

/// The interval position of an instant in milliseconds.
pub fn position_at(at_ms: i64) -> String {
    tick::key(at_ms.div_euclid(1000))
}

fn to_fact(fact: OrderFact) -> Option<Fact> {
    Fact::parse(fact.as_str())
}

fn of_fact(fact: Fact) -> Option<OrderFact> {
    OrderFact::parse(fact.as_str())
}

/// Why the gate `declared` of `task` is not admissible in `plan`.
pub fn problem(plan: &PlanSpec, task: &TaskSpec, declared: &Json) -> Option<Diagnostic> {
    let refused = |code, message: String| {
        Some(Diagnostic {
            code,
            task: Some(task.task.clone()),
            message,
        })
    };
    let gate = match Gate::parse(declared) {
        Ok(gate) => gate,
        Err(refusal) => return refused(refusal.code, refusal.message),
    };
    for subject in gate.subjects() {
        let Subject::Task(name) = subject else {
            continue;
        };
        if !plan.tasks.iter().any(|known| known.task == name) {
            return refused(
                GATE_UNKNOWN_TASK,
                format!("the gate names task {name}, which is not a task of this plan"),
            );
        }
        if !task.after.iter().any(|edge| edge.predecessor == name) {
            return refused(
                GATE_UNKNOWN_TASK,
                format!(
                    "the gate names task {name}, which is not a predecessor of {}: \
                     a task subject is also an edge in after",
                    task.task
                ),
            );
        }
    }
    None
}

/// The stored gate of the claim's invocation; `None` without a gate or an
/// order.
pub fn stored(ctx: &ClaimContext) -> Result<Option<GateSpec>, StoreError> {
    if ctx.invocation.gate == "{}" {
        return Ok(None);
    }
    Ok(Some(GateSpec::parse(&ctx.invocation.gate)?))
}

/// What [`flow_store_api::Tx::load_gate`] is asked for `spec`: the order's
/// stream leaf, then one whole-asset leaf per asset subject, in subject
/// order.
pub fn query(spec: &GateSpec) -> GateQuery {
    GateQuery {
        streams: spec
            .order
            .iter()
            .map(|order| StreamLeaf {
                stream: order.stream.clone(),
                unit: order.lookup(),
            })
            .collect(),
        assets: spec
            .requires
            .iter()
            .flat_map(Gate::subjects)
            .filter_map(|subject| match subject {
                Subject::Asset(asset) => Some(AssetLeaf {
                    asset,
                    partition: None,
                }),
                Subject::Task(_) | Subject::Previous(_) => None,
            })
            .collect(),
    }
}

/// The accepted commits of the gate's task subjects whose records
/// ([`flow_store_api::Tx::load_asset_records`]) the claim reads.
pub fn commits(spec: &GateSpec, ctx: &ClaimContext) -> Vec<String> {
    let mut out = BTreeSet::new();
    for subject in spec.requires.iter().flat_map(Gate::subjects) {
        if let Subject::Task(name) = subject
            && let Some(accepted) = predecessor(ctx, &name).and_then(|p| p.acceptance.as_ref())
        {
            out.insert(accepted.commit.clone());
        }
    }
    out.into_iter().collect()
}

fn predecessor<'a>(ctx: &'a ClaimContext, task: &str) -> Option<&'a flow_store_api::Predecessor> {
    ctx.predecessors
        .iter()
        .find(|predecessor| predecessor.edge.binding == 0 && predecessor.edge.predecessor == task)
}

fn evidence_of(pairs: &[(&str, Json)]) -> serde_json::Map<String, Json> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_owned(), value.clone()))
        .collect()
}

/// Add `checked` to `facts` when every materialization passed its own
/// commit's `error`-severity checks, or name the first that did not.
fn judge_checks(
    materializations: &[&MaterializationRow],
    checks: &[CheckResultRow],
    facts: &mut BTreeSet<Fact>,
    evidence: &mut serde_json::Map<String, Json>,
) {
    if materializations.is_empty() {
        return;
    }
    facts.insert(Fact::Materialized);
    let unpassed = materializations.iter().find_map(|record| {
        match Checks::of(&record.asset, record.partition.as_deref(), checks) {
            Checks::Passed => None,
            Checks::Unpassed { check, verdict } => Some((check, verdict)),
        }
    });
    match unpassed {
        None => {
            facts.insert(Fact::Checked);
        }
        Some((check, verdict)) => {
            evidence.insert("check".into(), json!(check));
            evidence.insert("verdict".into(), json!(verdict.as_str()));
        }
    }
}

fn task_standing(ctx: &ClaimContext, task: &str) -> Option<Standing> {
    let predecessor = predecessor(ctx, task)?;
    let state = predecessor.state;
    let mut standing = Standing {
        evidence: evidence_of(&[("state", json!(state.as_str()))]),
        ..Standing::default()
    };
    if !state.is_terminal() {
        standing.pending = true;
        standing.held = state == InvocationState::Held;
        return Some(standing);
    }
    match &predecessor.acceptance {
        Some(accepted)
            if state == InvocationState::Succeeded
                && accepted.status == OutcomeStatus::Succeeded =>
        {
            standing.facts.insert(Fact::Succeeded);
            standing
                .evidence
                .insert("commit".into(), json!(accepted.commit));
            // Records not read leave the leaf unknown, never false.
            let (materializations, checks) = ctx.gate.records.get(&accepted.commit)?;
            // An accepted empty slice is not a materialization.
            let own: Vec<&MaterializationRow> = materializations
                .iter()
                .filter(|row| row.coverage == flow_store_api::partitions::Coverage::Value)
                .collect();
            judge_checks(&own, checks, &mut standing.facts, &mut standing.evidence);
            if let Some(poll) = ctx.gate.polls.get(&accepted.commit) {
                standing.facts.extend(crate::sources::facts(poll));
                standing.evidence.insert(
                    "source".into(),
                    json!({"name": poll.source, "revision": poll.revision,
                           "coverage": poll.coverage.as_str()}),
                );
            }
        }
        _ => {}
    }
    Some(standing)
}

fn asset_standing(read: &AssetStanding) -> Standing {
    let mut standing = Standing::default();
    if read.reserved {
        standing.pending = true;
        standing.evidence.insert("reserved".into(), json!(true));
    }
    if let Some(record) = &read.materialization {
        standing.evidence.insert(
            "version".into(),
            json!([record.accepted_at_ms, record.commit]),
        );
        // An accepted empty slice is not a materialization (decision 9.3):
        // the newest record being empty satisfies no `materialized` leaf.
        let own: Vec<&MaterializationRow> = std::iter::once(record)
            .filter(|row| row.coverage == flow_store_api::partitions::Coverage::Value)
            .collect();
        if own.is_empty() {
            standing.evidence.insert("coverage".into(), json!("empty"));
        }
        judge_checks(
            &own,
            &read.checks,
            &mut standing.facts,
            &mut standing.evidence,
        );
    }
    standing
}

/// The standing of the previous unit of `order`'s stream at the cut
/// `read` (what [`flow_store_api::Tx::load_gate`] answered for its leaf).
pub fn standing(order: &OrderGate, read: &StreamStanding) -> Standing {
    let mut standing = Standing::default();
    let evidence = &mut standing.evidence;
    evidence.insert("stream".into(), json!(order.stream));
    evidence.insert("position".into(), json!(order.position));
    if order.unit == UnitKind::Group {
        // The group's contract: only the first member's predecessor is
        // checked; the members' order is the task's own.
        evidence.insert(
            "group".into(),
            json!({"last": order.last, "members": order.members}),
        );
    }
    let Some(start) = read.stream.as_ref().and_then(|row| row.start.clone()) else {
        standing.pending = true;
        standing.reason = Some("no_start_boundary");
        return standing;
    };
    evidence.insert("start".into(), json!(start));
    let predecessor = match order.relation {
        Relation::Previous => order.previous.clone(),
        Relation::Recorded => read.unit.as_ref().map(|unit| unit.position.clone()),
    };
    evidence.insert("predecessor".into(), json!(predecessor));
    let Some(predecessor) = predecessor.filter(|position| *position >= start) else {
        standing.boundary = true;
        return standing;
    };
    if let Some(unit) = read
        .unit
        .as_ref()
        .filter(|unit| unit.position == predecessor)
    {
        standing.facts = unit.facts.iter().copied().filter_map(to_fact).collect();
        evidence.insert("revision".into(), json!(unit.revision));
        if let Some(commit) = &unit.commit {
            evidence.insert("commit".into(), json!(commit));
            evidence.insert("run".into(), json!(unit.run));
        }
    }
    // True wins over live: satisfying facts stand while a unit re-runs.
    if order.requires.satisfied(&standing.facts) {
        return standing;
    }
    if read.occupancy.iter().any(|(state, _)| !state.is_terminal()) {
        standing.pending = true;
        standing.held = read
            .occupancy
            .iter()
            .any(|(state, _)| *state == InvocationState::Held);
    } else if read.occupancy.is_empty() {
        // Nobody requested it (or retention removed every occupant): a
        // position never attempted has not failed, so it always waits.
        standing.pending = true;
        standing.reason = Some("missing");
    }
    standing
}

/// The standing of every subject of `spec`'s gate at the claim's cut.
pub fn subjects(spec: &GateSpec, ctx: &ClaimContext) -> GateSubjects {
    let mut out = GateSubjects::default();
    if let (Some(order), Some(read)) = (&spec.order, ctx.gate.context.streams.first()) {
        out.standings.insert(
            Subject::Previous(order.stream.clone()),
            standing(order, read),
        );
    }
    let mut assets = ctx.gate.context.assets.iter();
    for subject in spec.requires.iter().flat_map(Gate::subjects) {
        let standing = match &subject {
            Subject::Task(task) => task_standing(ctx, task),
            Subject::Asset(_) => assets.next().map(asset_standing),
            Subject::Previous(_) => None,
        };
        if let Some(standing) = standing {
            out.standings.insert(subject, standing);
        }
    }
    out
}

/// The stored gate and its evaluation at the claim's cut; `None` without
/// a gate or an order.
pub fn evaluate(ctx: &ClaimContext) -> Result<Option<(Gate, Node)>, StoreError> {
    let Some(spec) = stored(ctx)? else {
        return Ok(None);
    };
    let Some(gate) = spec.gate() else {
        return Ok(None);
    };
    let node = evidence::evaluate_gate(&gate, &subjects(&spec, ctx));
    Ok(Some((gate, node)))
}

/// The unit writes of every accepted success in `mutations` (a completion,
/// or a resolution that reconciles one): on each unit the invocation
/// occupies, the facts of that acceptance when it is newer by
/// `(accepted_at_ms, commit)` than the one that owns them, keeping marks;
/// then a wake of the ready occupants of later positions. The units are
/// locked ascending (lock 9), after every lock the caller already holds.
/// `known` is the invocation row the caller loaded: its stored gate says
/// whether it is ordered, so an unordered completion reads nothing more.
pub fn accept<T: Tx + ?Sized>(
    tx: &mut T,
    mutations: &[Mutation],
    known: Option<&InvocationRow>,
    now_ms: i64,
) -> Result<Vec<Mutation>, StoreError> {
    type Write<'a> = (BTreeSet<Fact>, &'a flow_store_api::AcceptanceRow, bool);
    let mut writes: BTreeMap<(String, String), Write> = BTreeMap::new();
    for mutation in mutations {
        let Mutation::InsertAcceptance(accepted) = mutation else {
            continue;
        };
        if accepted.status != OutcomeStatus::Succeeded {
            continue;
        }
        let id = &accepted.invocation;
        if let Some(row) = known.filter(|row| row.id == *id)
            && GateSpec::parse(&row.gate)?.order.is_none()
        {
            continue;
        }
        let members = tx.load_order_members(&id.run, Some(&id.task))?;
        if members.is_empty() {
            continue;
        }
        // An accepted empty slice is a success's evidence, not a
        // materialization (R32-M4-01).
        let own: Vec<&MaterializationRow> = mutations
            .iter()
            .filter_map(|mutation| match mutation {
                Mutation::InsertMaterialization(row)
                    if row.commit == accepted.commit
                        && row.coverage == flow_store_api::partitions::Coverage::Value =>
                {
                    Some(row)
                }
                _ => None,
            })
            .collect();
        let checks: Vec<CheckResultRow> = mutations
            .iter()
            .filter_map(|mutation| match mutation {
                Mutation::InsertCheckResult(row) if row.commit == accepted.commit => {
                    Some(row.clone())
                }
                _ => None,
            })
            .collect();
        let mut facts = BTreeSet::from([Fact::Succeeded]);
        judge_checks(&own, &checks, &mut facts, &mut serde_json::Map::new());
        // A poll's `covered` and `changed` (CAP-01).
        if let Some(poll) = crate::sources::written(mutations, &accepted.commit) {
            facts.extend(crate::sources::facts(poll));
        }

        // A success that confirmed a consumer port's versions.
        if crate::consumers::confirms(mutations, &accepted.commit) {
            facts.insert(Fact::Consumed);
        }
        // Every member of a group receives the one success's facts.
        let grouped = members.len() > 1;
        for member in members {
            writes.insert(
                (member.stream, member.position),
                (facts.clone(), accepted, grouped),
            );
        }
    }
    let mut out = Vec::new();
    let mut wakes = BTreeMap::new();
    for ((stream, position), (facts, accepted, grouped)) in writes {
        let unit = tx.lock_order_unit(&stream, &position)?.ok_or_else(|| {
            StoreError::Corrupt(format!(
                "an occupied order unit {stream}/{position} has no row"
            ))
        })?;
        let owned = unit.accepted_at_ms.zip(unit.commit.as_ref());
        if owned.is_some_and(|owned| owned >= (accepted.accepted_at_ms, &accepted.commit)) {
            continue;
        }
        let mut kept: BTreeSet<OrderFact> = facts.into_iter().filter_map(of_fact).collect();
        kept.extend(
            unit.facts
                .iter()
                .copied()
                .filter(|fact| to_fact(*fact).is_some_and(Fact::is_mark)),
        );
        out.push(Mutation::Orders(OrderMutation::PutOrderUnit {
            expect_revision: Some(unit.revision),
            row: OrderUnitRow {
                revision: unit.revision + 1,
                facts: kept.into_iter().collect(),
                grouped,
                commit: Some(accepted.commit.clone()),
                run: Some(accepted.invocation.run.clone()),
                task: Some(accepted.invocation.task.clone()),
                accepted_at_ms: Some(accepted.accepted_at_ms),
                changed_at_ms: now_ms,
                ..unit
            },
        }));
        wakes.entry(stream).or_insert(position);
    }
    out.extend(wakes.into_iter().map(|(stream, after)| {
        Mutation::Orders(OrderMutation::WakeGated {
            stream,
            after,
            limit: WAKE_LIMIT,
            now_ms,
        })
    }));
    Ok(out)
}

/// The order of a held invocation, as a recovery evaluation's hold context
/// carries it: `{stream, position, waiting}`, where `waiting` counts the
/// unfinished occupants of the stream's next recorded position (they wait
/// on this one while it is held). `None` for an unordered invocation. Two
/// reads, no locks; at most a few hundred bytes (names and positions are at
/// most 128 bytes).
pub fn hold_order<T: Tx + ?Sized>(
    tx: &mut T,
    invocation: &InvocationRow,
) -> Result<Option<Json>, StoreError> {
    if invocation.gate == "{}" {
        return Ok(None);
    }
    let Some(order) = GateSpec::parse(&invocation.gate)?.order else {
        return Ok(None);
    };
    let next = tx.load_order_units(&order.stream, Some(&order.position), 1)?;
    let waiting = match next.first() {
        None => 0,
        Some(unit) => tx
            .load_gate(&GateQuery {
                streams: vec![StreamLeaf {
                    stream: order.stream.clone(),
                    unit: UnitLookup::At(unit.position.clone()),
                }],
                assets: Vec::new(),
            })?
            .streams
            .first()
            .map_or(0, |read| {
                read.occupancy
                    .iter()
                    .filter(|(state, _)| !state.is_terminal())
                    .map(|(_, count)| count)
                    .sum()
            }),
    };
    Ok(Some(json!({
        "stream": order.stream,
        "position": order.position,
        "waiting": waiting,
    })))
}

/// The retained text of an evaluated tree, at most [`MAX_GATE_DECISION`]
/// bytes: the whole tree, or, when that is longer, its value and decisive
/// leaf marked `truncated`.
pub fn decision_text(gate: &Gate, node: &Node) -> String {
    let whole = crate::project::canonical(&node.json);
    if whole.len() <= MAX_GATE_DECISION {
        return whole;
    }
    let (_, leaf) = gate.decisive(&node.json);
    let reduced = crate::project::canonical(&json!({
        "value": node.value.as_str(),
        "decisive": leaf,
        "truncated": true,
    }));
    if reduced.len() <= MAX_GATE_DECISION {
        return reduced;
    }
    crate::project::canonical(&json!({"value": node.value.as_str(), "truncated": true}))
}

/// Guard 9's retained decision for the claim's invocation at `epoch` (the
/// new epoch of an admission, the unchanged one of a settlement).
pub fn decision(
    ctx: &ClaimContext,
    kind: OrderDecisionKind,
    epoch: i64,
    gate: &Gate,
    node: &Node,
) -> Mutation {
    Mutation::Orders(OrderMutation::InsertOrderDecision(OrderDecisionRow {
        run: ctx.invocation.id.run.clone(),
        task: ctx.invocation.id.task.clone(),
        epoch,
        kind,
        gates: decision_text(gate, node),
        cut_ms: ctx.now_ms,
        decided_at_ms: ctx.now_ms,
    }))
}

/// An operator mark on a stream ([`decide_mark`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MarkAction {
    /// Set the stream's start boundary: the explicit seed, or the skip-over
    /// of a gap.
    Start { at: String },
    /// Mark one unit `passed`.
    Pass { position: String },
}

/// One operator mark, with its audit text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarkRequest {
    pub stream: String,
    pub action: MarkAction,
    pub actor: String,
    pub explanation: String,
}

impl MarkRequest {
    fn parts(&self) -> (OrderMarkAction, &str, Option<&str>) {
        match &self.action {
            MarkAction::Start { at } => (OrderMarkAction::Start, "", Some(at)),
            MarkAction::Pass { position } => (OrderMarkAction::Pass, position, None),
        }
    }
}

/// A pass of a unit that another pass already marked.
pub const ORDER_UNIT_PASSED: &str = "ORDER_UNIT_PASSED";
/// A start mark repeated after a later start superseded it.
pub const ORDER_MARK_SUPERSEDED: &str = "ORDER_MARK_SUPERSEDED";
/// A pass on a stream that has no row: nothing occupies or starts it.
pub const ORDER_STREAM_UNKNOWN: &str = "ORDER_STREAM_UNKNOWN";

/// The audit record's digest: an identical request replays.
pub fn mark_digest(namespace: &str, request: &MarkRequest) -> String {
    let (action, position, value) = request.parts();
    flow_model::identity::blob_digest(
        format!(
            "rustflow/order-mark/v1\0{namespace}\0{}\0{position}\0{}\0{}\0{}\0{}",
            request.stream,
            action.as_str(),
            value.unwrap_or_default(),
            request.actor,
            request.explanation,
        )
        .as_bytes(),
    )
}

/// What [`decide_mark`] decided.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MarkDecision {
    /// The identical mark is the one in effect: nothing to write.
    Replay(OrderMarkRow),
    /// Write the mark row and what it changes.
    Record(OrderMarkRow, Vec<Mutation>),
}

/// Decide one operator mark from the stream row, the unit a pass names
/// (locked by the caller, lock 9) and the stream's recorded marks.
///
/// - `start` sets the boundary, creating the stream row when there is
///   none (inserted bare, then updated, so a concurrent apply that inserts
///   the same stream cannot swallow the start). Repeating the start in
///   effect replays; repeating one a later start superseded is refused.
/// - `pass` adds the `passed` fact to the unit, creating its row when
///   nobody requested it, and keeps whatever evidence it holds. One pass
///   per unit: the identical one replays, another is refused.
///
/// Neither touches an invocation, a hold, a reservation or a once
/// admission: guards 10 and 12 still decide what is then admitted. Both
/// wake the ready occupants of later positions.
pub fn decide_mark(
    namespace: &str,
    stream: Option<&OrderStreamRow>,
    unit: Option<&OrderUnitRow>,
    marks: &[OrderMarkRow],
    request: &MarkRequest,
    now_ms: i64,
) -> Result<MarkDecision, crate::Error> {
    let digest = mark_digest(namespace, request);
    let (action, position, value) = request.parts();
    let refused = |code, message: String| crate::project::refusal(code, message);
    let mark = OrderMarkRow {
        stream: request.stream.clone(),
        position: position.to_owned(),
        action,
        value: value.map(str::to_owned),
        actor: request.actor.clone(),
        explanation: request.explanation.clone(),
        record_digest: digest.clone(),
        at_ms: now_ms,
    };
    let mut mutations = Vec::new();
    match &request.action {
        MarkAction::Start { at } => {
            let starts: Vec<&OrderMarkRow> = marks
                .iter()
                .filter(|mark| mark.action == OrderMarkAction::Start)
                .collect();
            if let Some(last) = starts.last()
                && last.record_digest == digest
                && stream.is_some_and(|row| row.start.as_deref() == Some(at.as_str()))
            {
                return Ok(MarkDecision::Replay((*last).clone()));
            }
            if starts.iter().any(|mark| mark.record_digest == digest) {
                return Err(refused(
                    ORDER_MARK_SUPERSEDED,
                    format!(
                        "this start of stream {} was recorded before and a later start \
                         replaced it; record it again with another --reason",
                        request.stream
                    ),
                ));
            }
            let (revision, created_at_ms) = match stream {
                Some(row) => (row.revision, row.created_at_ms),
                None => {
                    mutations.push(new_stream(request.stream.clone(), None, now_ms));
                    (1, now_ms)
                }
            };
            mutations.push(Mutation::Orders(OrderMutation::PutOrderStream {
                expect_revision: Some(revision),
                row: OrderStreamRow {
                    stream: request.stream.clone(),
                    start: Some(at.clone()),
                    revision: revision + 1,
                    created_at_ms,
                    changed_at_ms: now_ms,
                },
            }));
        }
        MarkAction::Pass { position } => {
            if stream.is_none() {
                return Err(refused(
                    ORDER_STREAM_UNKNOWN,
                    format!(
                        "no stream {} in this deployment: a project apply, a run of an \
                         ordered task or `rflow streams start` creates it",
                        request.stream
                    ),
                ));
            }
            if let Some(passed) = marks
                .iter()
                .find(|mark| mark.action == OrderMarkAction::Pass && mark.position == *position)
            {
                return if passed.record_digest == digest {
                    Ok(MarkDecision::Replay(passed.clone()))
                } else {
                    Err(refused(
                        ORDER_UNIT_PASSED,
                        format!(
                            "unit {position} of stream {} was already passed by {} ({})",
                            request.stream, passed.actor, passed.explanation
                        ),
                    ))
                };
            }
            let unit = match unit {
                Some(unit) => unit.clone(),
                None => {
                    let bare = OrderUnitRow {
                        stream: request.stream.clone(),
                        position: position.clone(),
                        label: position.clone(),
                        revision: 1,
                        facts: Vec::new(),
                        grouped: false,
                        commit: None,
                        run: None,
                        task: None,
                        accepted_at_ms: None,
                        changed_at_ms: now_ms,
                    };
                    mutations.push(Mutation::Orders(OrderMutation::PutOrderUnit {
                        expect_revision: None,
                        row: bare.clone(),
                    }));
                    bare
                }
            };
            let mut facts: BTreeSet<OrderFact> = unit.facts.iter().copied().collect();
            facts.insert(OrderFact::Passed);
            mutations.push(Mutation::Orders(OrderMutation::PutOrderUnit {
                expect_revision: Some(unit.revision),
                row: OrderUnitRow {
                    revision: unit.revision + 1,
                    facts: facts.into_iter().collect(),
                    changed_at_ms: now_ms,
                    ..unit
                },
            }));
        }
    }
    mutations.push(Mutation::Orders(OrderMutation::InsertOrderMark(
        mark.clone(),
    )));
    mutations.push(Mutation::Orders(OrderMutation::WakeGated {
        stream: request.stream.clone(),
        after: position.to_owned(),
        limit: WAKE_LIMIT,
        now_ms,
    }));
    Ok(MarkDecision::Record(mark, mutations))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evidence::{Response, Truth};

    fn gate(value: Json) -> Gate {
        Gate::parse(&value).unwrap()
    }

    /// An asset gate leaf reading an accepted empty slice as the newest
    /// record is not materialized (decision 9.3); a value record is.
    #[test]
    fn an_empty_newest_record_is_not_a_materialization_of_an_asset_leaf() {
        let record = |coverage| MaterializationRow {
            commit: "c".into(),
            asset: "x".into(),
            partition: Some("2026-12-01".into()),
            run: "run".into(),
            task: "parent".into(),
            epoch: 1,
            attempt: "a".into(),
            slot: String::new(),
            size: 0,
            digest: String::new(),
            accepted_at_ms: 1,
            coverage,
            order_key: 0,
        };
        let read = |coverage| AssetStanding {
            materialization: Some(record(coverage)),
            checks: Vec::new(),
            reserved: false,
        };
        let empty = asset_standing(&read(flow_store_api::partitions::Coverage::Empty));
        assert!(!empty.facts.contains(&Fact::Materialized));
        assert_eq!(empty.evidence.get("coverage"), Some(&json!("empty")));
        let value = asset_standing(&read(flow_store_api::partitions::Coverage::Value));
        assert!(value.facts.contains(&Fact::Materialized));
    }

    use crate::decide::{GUARDS, Settlement, Verdict, Wait, verdicts};
    use flow_model::native_task::{InvocationId, LossPolicy};
    use flow_store_api::{
        AcceptanceRow, DeploymentRow, EdgeKind, EdgeRow, InvocationRow, Predecessor, RunRow,
        TriggerRule,
    };

    fn id(task: &str) -> InvocationId {
        InvocationId {
            run: "run".into(),
            revision: "rev".into(),
            task: task.into(),
        }
    }

    /// A ready `child` of `parent` whose stored gate is `gate`, `parent`
    /// standing in `state` with, when it succeeded, commit `c` that
    /// recorded `materialized` assets.
    fn context(gate: &Gate, state: InvocationState, materialized: bool) -> ClaimContext {
        let accepted = (state == InvocationState::Succeeded).then(|| AcceptanceRow {
            commit: "c".into(),
            invocation: id("parent"),
            epoch: 1,
            attempt: "a".into(),
            status: OutcomeStatus::Succeeded,
            outcome: String::new(),
            accepted_at_ms: 1,
        });
        let mut ctx = ClaimContext {
            now_ms: 100,
            deployment: DeploymentRow {
                namespace: "deployment".into(),
                incarnation: "i".into(),
                active: true,
                format: 222,
                limits: false,
            },
            worker: None,
            run: RunRow {
                run: "run".into(),
                revision: "rev".into(),
                parameters: String::new(),
                created_at_ms: 0,
                deadline_at_ms: None,
                max_running: None,
                tasks: 2,
                sealed: true,
                cancel_requested_at_ms: None,
                flow: None,
                context: None,
            },
            invocation: InvocationRow {
                id: id("child"),
                state: InvocationState::Ready,
                epoch: 0,
                retries_used: 0,
                not_before_ms: 0,
                deadline_at_ms: None,
                attempt_timeout_ms: None,
                definition: String::new(),
                inputs: String::new(),
                output_contract: String::new(),
                output_slots: "[]".into(),
                loss_policy: LossPolicy::Hold,
                queue: "default".into(),
                trigger_rule: TriggerRule::AllDone,
                retry: None,
                failure: None,
                cancel_requested: false,
                writes: "[]".into(),
                once: false,
                placement: "{}".into(),
                checkpoint: None,
                assets: "{}".into(),
                gate: GateSpec {
                    requires: Some(gate.clone()),
                    order: None,
                }
                .text(),
            },
            predecessors: vec![Predecessor {
                edge: EdgeRow {
                    run: "run".into(),
                    task: "child".into(),
                    predecessor: "parent".into(),
                    kind: EdgeKind::Control,
                    slot: None,
                    parameter: None,
                    optional: false,
                    binding: 0,
                    seen: flow_store_api::PredecessorOutcome::of(state),
                },
                state,
                acceptance: accepted,
            }],
            run_running: 0,
            scopes: Default::default(),
            inputs: Default::default(),
            placement: Default::default(),
            checkpoint: None,
            run_limit: None,
            gate: Default::default(),
            asset_inputs: Default::default(),
            limits: Default::default(),
            consumers: Default::default(),
        };
        let spec = GateSpec::parse(&ctx.invocation.gate).unwrap();
        for commit in commits(&spec, &ctx) {
            let records = if materialized {
                vec![MaterializationRow {
                    commit: commit.clone(),
                    asset: "x".into(),
                    partition: None,
                    run: "run".into(),
                    task: "parent".into(),
                    epoch: 1,
                    attempt: "a".into(),
                    slot: "asset.0".into(),
                    size: 1,
                    digest: String::new(),
                    accepted_at_ms: 1,
                    coverage: flow_store_api::partitions::Coverage::Value,
                    order_key: 0,
                }]
            } else {
                Vec::new()
            };
            ctx.gate.records.insert(commit, (records, Vec::new()));
        }
        ctx
    }

    fn guard_9(ctx: &ClaimContext) -> Verdict {
        verdicts(ctx)
            .into_iter()
            .find(|(name, _)| name.starts_with("9 "))
            .map(|(_, verdict)| verdict)
            .unwrap()
    }

    #[test]
    fn guard_9_sits_after_inputs_and_before_scopes_and_once() {
        let names: Vec<&str> = GUARDS.iter().map(|(name, _)| *name).collect();
        let at = |prefix: &str| names.iter().position(|name| name.starts_with(prefix));
        assert!(at("8 ") < at("9 ") && at("9 ") < at("10 ") && at("10 ") < at("12 "));
    }

    #[test]
    fn a_task_subject_waits_while_pending_and_follows_its_response_when_false() {
        use InvocationState::*;
        let wait = |reason, held| {
            Verdict::Wait(Wait::Gate {
                subject: "task:parent".into(),
                reason,
                held,
            })
        };
        for otherwise in [Response::Wait, Response::Skip, Response::Fail] {
            let gate = Gate::Leaf(evidence::Leaf {
                subject: Subject::Task("parent".into()),
                is: evidence::Requirement::Fact(Fact::Materialized),
                otherwise,
            });
            let unsatisfied = match otherwise {
                Response::Wait => wait("unsatisfied", false),
                Response::Skip => Verdict::Settle(Settlement::GateSkipped),
                Response::Fail => Verdict::Settle(Settlement::GateFailed),
            };
            for (state, materialized, expected) in [
                (Waiting, false, wait("pending", false)),
                (Ready, false, wait("pending", false)),
                (Running, false, wait("pending", false)),
                (RetryWait, false, wait("pending", false)),
                (Deferred, false, wait("pending", false)),
                (Held, false, wait("pending", true)),
                (Succeeded, true, Verdict::Admit),
                (Succeeded, false, unsatisfied.clone()),
                (Failed, false, unsatisfied.clone()),
                (Skipped, false, unsatisfied.clone()),
                (UpstreamFailed, false, unsatisfied.clone()),
                (Cancelled, false, unsatisfied.clone()),
            ] {
                let ctx = context(&gate, state, materialized);
                assert_eq!(guard_9(&ctx), expected, "{state:?} under {otherwise:?}");
            }
        }
        // Records not read never read as false.
        let gate =
            Gate::parse(&json!({"task": "parent", "is": "materialized", "otherwise": "fail"}))
                .unwrap();
        let mut ctx = context(&gate, Succeeded, false);
        ctx.gate.records.clear();
        assert_eq!(guard_9(&ctx), wait("pending", false));
    }

    #[test]
    fn the_first_false_leaf_of_an_all_gives_the_response() {
        let gate = Gate::parse(&json!({"all": [
            {"task": "parent", "is": "succeeded", "otherwise": "fail"},
            {"task": "parent", "is": "materialized", "otherwise": "skip"},
        ]}))
        .unwrap();
        let ctx = context(&gate, InvocationState::Succeeded, false);
        assert_eq!(guard_9(&ctx), Verdict::Settle(Settlement::GateSkipped));
        let ctx = context(&gate, InvocationState::Failed, false);
        assert_eq!(guard_9(&ctx), Verdict::Settle(Settlement::GateFailed));
        // `not` decides by the leaf that made its inner gate true.
        let gate = Gate::parse(
            &json!({"not": {"task": "parent", "is": "materialized", "otherwise": "skip"}}),
        )
        .unwrap();
        let ctx = context(&gate, InvocationState::Succeeded, true);
        assert_eq!(guard_9(&ctx), Verdict::Settle(Settlement::GateSkipped));
        let ctx = context(&gate, InvocationState::Succeeded, false);
        assert_eq!(guard_9(&ctx), Verdict::Admit);
    }

    #[test]
    fn the_stored_text_spells_out_defaults_and_round_trips() {
        assert_eq!(GateSpec::default().text(), "{}");
        let spec = GateSpec {
            requires: Some(gate(json!({"task": "extract", "is": "materialized"}))),
            order: None,
        };
        let text = spec.text();
        assert_eq!(
            text,
            r#"{"requires":{"is":"materialized","otherwise":"wait","task":"extract"}}"#
        );
        assert_eq!(GateSpec::parse(&text).unwrap(), spec);
        assert_eq!(GateSpec::parse("{}").unwrap(), GateSpec::default());
        for bad in ["", "[]", r#"{"requires":{"task":"x"}}"#, r#"{"other":1}"#] {
            assert!(GateSpec::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_large_tree_keeps_its_value_and_decisive_leaf() {
        let leaves: Vec<Json> = (0..31)
            .map(|at| json!({"asset": format!("a{at:02}"), "is": "checked", "otherwise": "skip"}))
            .collect();
        let gate = gate(json!({"all": leaves}));
        let mut subjects = GateSubjects::default();
        for (at, subject) in gate.subjects().into_iter().enumerate() {
            let mut standing = Standing {
                evidence: evidence_of(&[("version", json!([at, "c".repeat(64)]))]),
                ..Standing::default()
            };
            standing.facts.insert(Fact::Materialized);
            if at != 3 {
                standing.facts.insert(Fact::Checked);
            }
            subjects.standings.insert(subject, standing);
        }
        let node = evidence::evaluate_gate(&gate, &subjects);
        assert_eq!(node.value, Truth::False);
        let (leaf, _) = gate.decisive(&node.json);
        assert_eq!(leaf.subject, Subject::Asset("a03".into()));
        assert_eq!(leaf.otherwise, Response::Skip);
        let text = decision_text(&gate, &node);
        assert!(text.len() <= MAX_GATE_DECISION);
        let kept: Json = serde_json::from_str(&text).unwrap();
        assert_eq!(kept["truncated"], true);
        assert_eq!(kept["value"], "false");
        assert_eq!(kept["decisive"]["asset"], "a03");
        assert_eq!(kept["decisive"]["lacking"], "checked");
    }

    #[test]
    fn an_order_resolves_its_unit_and_round_trips_in_the_stored_gate() {
        let spec = OrderSpec::parse(&json!({"after": "previous"})).unwrap();
        assert_eq!(
            (
                spec.source,
                spec.relation,
                spec.otherwise,
                spec.stream.as_deref()
            ),
            (Source::Interval, Relation::Previous, Response::Wait, None)
        );
        assert_eq!(spec.requires, Requirement::Fact(Fact::Succeeded));
        let context = json!({"key": "x", "scheduled_at": "2026-01-02T00:00:00Z",
            "interval": {"start": "2026-01-01T00:00:00Z", "end": "2026-01-02T00:00:00Z"}})
        .to_string();
        let unit = resolve(&spec, Some("etl"), "load", Some(&context)).unwrap();
        assert_eq!(
            unit,
            Unit {
                stream: "task:etl.load".into(),
                members: vec![Member {
                    position: "20260102T000000Z".into(),
                    label: "2026-01-02T00:00:00Z".into(),
                }],
                previous: Some("20260101T000000Z".into()),
            }
        );
        let stored = GateSpec {
            requires: None,
            order: Some(OrderGate::of(&spec, &unit)),
        };
        let text = stored.text();
        assert_eq!(GateSpec::parse(&text).unwrap(), stored);
        // A linked run inherits the unit, not the run's own context.
        assert_eq!(
            inherit(&spec, &text, &[]),
            Some(Unit {
                members: vec![Member {
                    position: unit.first().to_owned(),
                    label: unit.first().to_owned(),
                }],
                ..unit.clone()
            })
        );
        let elsewhere = OrderSpec {
            stream: Some("other".into()),
            ..spec.clone()
        };
        assert_eq!(inherit(&elsewhere, &text, &[]), None);
        assert_eq!(inherit(&spec, "{}", &[]), None);
        // The first tick has no previous position.
        let first = json!({"scheduled_at": "2026-01-01T00:00:00Z", "interval": {"start": null}})
            .to_string();
        assert_eq!(
            resolve(&spec, Some("etl"), "load", Some(&first))
                .unwrap()
                .previous,
            None
        );
        assert_eq!(
            resolve(&spec, None, "load", Some(&context))
                .unwrap_err()
                .code,
            ORDER_STREAM_REQUIRED
        );
        assert_eq!(
            resolve(&spec, Some("etl"), "load", None).unwrap_err().code,
            ORDER_POSITION_MISSING
        );
    }

    #[test]
    fn a_previous_unit_stands_by_start_facts_and_occupancy() {
        let gate = OrderGate {
            stream: "s".into(),
            position: "20260103T000000Z".into(),
            previous: Some("20260102T000000Z".into()),
            relation: Relation::Previous,
            requires: Requirement::Fact(Fact::Succeeded),
            otherwise: Response::Skip,
            unit: UnitKind::Strict,
            last: "20260103T000000Z".into(),
            members: 1,
        };
        let started = |start: &str| OrderStreamRow {
            stream: "s".into(),
            start: Some(start.into()),
            revision: 1,
            created_at_ms: 0,
            changed_at_ms: 0,
        };
        let unit = |facts: Vec<OrderFact>| OrderUnitRow {
            stream: "s".into(),
            position: "20260102T000000Z".into(),
            label: "l".into(),
            revision: 2,
            facts,
            grouped: false,
            commit: Some("c".into()),
            run: Some("r".into()),
            task: Some("t".into()),
            accepted_at_ms: Some(1),
            changed_at_ms: 1,
        };
        let read = |stream, unit, occupancy| StreamStanding {
            stream,
            unit,
            occupancy,
        };
        let none = standing(&gate, &read(None, None, Vec::new()));
        assert_eq!(
            (none.pending, none.reason),
            (true, Some("no_start_boundary"))
        );
        let early = standing(
            &gate,
            &read(Some(started("20260103T000000Z")), None, Vec::new()),
        );
        assert!(early.boundary);
        let start = || Some(started("20260101T000000Z"));
        let missing = standing(&gate, &read(start(), None, Vec::new()));
        assert_eq!((missing.pending, missing.reason), (true, Some("missing")));
        // True wins over live.
        let live = vec![(InvocationState::Running, 1)];
        let satisfied = standing(
            &gate,
            &read(
                start(),
                Some(unit(vec![OrderFact::Succeeded])),
                live.clone(),
            ),
        );
        assert!(!satisfied.pending && satisfied.facts.contains(&Fact::Succeeded));
        let held = standing(
            &gate,
            &read(
                start(),
                Some(unit(Vec::new())),
                vec![(InvocationState::Held, 1)],
            ),
        );
        assert!(held.pending && held.held && held.reason.is_none());
        let failed = standing(
            &gate,
            &read(
                start(),
                Some(unit(Vec::new())),
                vec![(InvocationState::Failed, 1)],
            ),
        );
        assert!(!failed.pending && !failed.boundary && failed.facts.is_empty());
    }

    fn explicit(keys: Json) -> String {
        json!({"kind": "manual", "keys": keys}).to_string()
    }

    #[test]
    fn a_run_covering_several_positions_is_a_group_or_refused_when_strict() {
        let group = OrderSpec::parse(&json!({"by": "explicit", "after": "recorded",
            "unit": "group", "stream": "batches"}))
        .unwrap();
        assert_eq!(group.unit, UnitKind::Group);
        let strict = OrderSpec {
            unit: UnitKind::Strict,
            ..group.clone()
        };
        // Members are positions: ascending and distinct, whatever the list.
        let context = explicit(json!(["b3", "b1", "b2", "b1"]));
        let unit = resolve(&group, None, "load", Some(&context)).unwrap();
        assert_eq!(
            unit.members
                .iter()
                .map(|member| member.position.as_str())
                .collect::<Vec<_>>(),
            ["b1", "b2", "b3"]
        );
        assert_eq!((unit.first(), unit.last()), ("b1", "b3"));
        let plan = |declared: &OrderSpec| {
            let mut plan = PlanSpec::new(Vec::new());
            plan.order = BTreeMap::from([(
                "load".to_owned(),
                json!({"by": "explicit", "after": "recorded", "stream": "batches",
                    "unit": declared.unit.as_str()}),
            )]);
            plan
        };
        let none = BTreeMap::new();
        let units_of = |declared: &OrderSpec, context: &str| {
            units(&plan(declared), None, Some(context), &none)
        };
        assert_eq!(units_of(&group, &context).unwrap()["load"].1, unit);
        // A strict unit is one position: the run must be split, or grouped.
        let refused = units_of(&strict, &context).unwrap_err();
        assert_eq!(refused[0].code, ORDER_UNIT_GROUPED);
        assert!(refused[0].message.contains("unit: group"));
        assert!(
            units_of(&strict, &explicit(json!(["b1"])))
                .unwrap()
                .contains_key("load")
        );
        // At most MAX_GROUP positions.
        let wide: Vec<String> = (0..=MAX_GROUP).map(|n| format!("b{n:04}")).collect();
        let refused = units_of(&group, &explicit(json!(wide))).unwrap_err();
        assert_eq!(refused[0].code, ORDER_GROUP_TOO_LARGE);
        assert!(units_of(&group, &explicit(json!(wide[..MAX_GROUP]))).is_ok());
        for bad in [json!([]), json!("b1"), json!(["b1", 2]), json!([""])] {
            assert_eq!(
                resolve(&group, None, "load", Some(&explicit(bad)))
                    .unwrap_err()
                    .code,
                ORDER_POSITION_MISSING
            );
        }
    }

    #[test]
    fn a_group_round_trips_in_its_stored_gate_and_a_linked_run_inherits_every_member() {
        let spec = OrderSpec::parse(&json!({"by": "explicit", "after": "recorded",
            "unit": "group", "stream": "batches"}))
        .unwrap();
        let unit = resolve(&spec, None, "load", Some(&explicit(json!(["b2", "b3"])))).unwrap();
        let stored = GateSpec {
            requires: None,
            order: Some(OrderGate::of(&spec, &unit)),
        };
        let text = stored.text();
        assert_eq!(
            text,
            r#"{"order":{"after":"recorded","is":"succeeded","last":"b3","members":2,"otherwise":"wait","position":"b2","previous":null,"stream":"batches","unit":"group"}}"#
        );
        assert_eq!(GateSpec::parse(&text).unwrap(), stored);
        // A strict gate stores no group bounds; a group's must be whole.
        let strict = OrderGate {
            unit: UnitKind::Strict,
            last: "b2".into(),
            members: 1,
            ..stored.order.clone().unwrap()
        };
        let strict_text = GateSpec {
            requires: None,
            order: Some(strict.clone()),
        }
        .text();
        assert!(!strict_text.contains("last"));
        assert_eq!(GateSpec::parse(&strict_text).unwrap().order, Some(strict));
        for broken in [
            text.replace(r#""members":2,"#, ""),
            text.replace(r#""members":2"#, r#""members":0"#),
            text.replace(r#""unit":"group""#, r#""unit":"strict""#),
        ] {
            assert!(GateSpec::parse(&broken).is_err(), "{broken}");
        }
        let member = |position: &str, stream: &str| OrderMemberRow {
            run: "parent".into(),
            task: "load".into(),
            stream: stream.into(),
            position: position.into(),
        };
        let inherited = inherit(
            &spec,
            &text,
            &[
                member("b2", "batches"),
                member("b3", "batches"),
                member("x", "other"),
            ],
        )
        .unwrap();
        assert_eq!(
            inherited
                .members
                .iter()
                .map(|member| member.position.as_str())
                .collect::<Vec<_>>(),
            ["b2", "b3"]
        );
        // A strict declaration of a grouped parent is refused at the child.
        let strict = OrderSpec {
            unit: UnitKind::Strict,
            ..spec.clone()
        };
        assert_eq!(
            unit_problem(&strict, "load", &inherited).map(|d| d.code),
            Some(ORDER_UNIT_GROUPED)
        );
    }

    #[test]
    fn a_once_only_group_is_refused_and_a_group_explains_its_contract() {
        let once = TaskSpec {
            task: "load".into(),
            definition: String::new(),
            inputs: String::new(),
            outputs: Vec::new(),
            loss_policy: LossPolicy::Hold,
            queue: crate::plan::DEFAULT_QUEUE.into(),
            trigger_rule: TriggerRule::AllSuccess,
            retry: None,
            deadline_at_ms: None,
            attempt_timeout_ms: None,
            after: Vec::new(),
            writes: Vec::new(),
            once: true,
            checkpoint: None,
        };
        let declared = json!({"unit": "group"});
        assert_eq!(
            order_problem(&once, &declared).map(|d| d.code),
            Some(ORDER_WITH_ONCE_GROUP)
        );
        assert_eq!(order_problem(&once, &json!({"unit": "strict"})), None);
        assert_eq!(
            order_problem(&once, &json!({"unit": "batch"})).map(|d| d.code),
            Some(ORDER_INVALID)
        );
        let gate = OrderGate {
            stream: "s".into(),
            position: "b2".into(),
            previous: None,
            relation: Relation::Recorded,
            requires: Requirement::Fact(Fact::Succeeded),
            otherwise: Response::Wait,
            unit: UnitKind::Group,
            last: "b4".into(),
            members: 3,
        };
        let read = StreamStanding {
            stream: Some(OrderStreamRow {
                stream: "s".into(),
                start: Some("b1".into()),
                revision: 1,
                created_at_ms: 0,
                changed_at_ms: 0,
            }),
            unit: None,
            occupancy: Vec::new(),
        };
        let standing = standing(&gate, &read);
        assert!(standing.boundary);
        assert_eq!(
            standing.evidence["group"],
            json!({"last": "b4", "members": 3})
        );
    }
}
