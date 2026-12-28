//! The evidence kernel (R32-M4-04, OR-02): a pure, three-valued evaluator
//! over stored evidence, shared by triggers (`automation::condition`) and,
//! later, the gates of claim guard 9.
//!
//! - **Facts** ([`Fact`]) are what an accepted success established, fixed
//!   at acceptance: `succeeded`, `materialized`, `checked`, the reserved
//!   `covered`, `changed` and `consumed`, and the operator marks `seeded`
//!   and `passed`. A [`Requirement`] is a fact, or `any` / `all` of facts;
//!   a mark satisfies every requirement.
//! - **Subjects** ([`Subjects`]) are what one cut read: per asset its
//!   newest whole-asset materialization and, when asked, the standing of
//!   that commit's own checks ([`AssetEvidence`]); for a run predicate the
//!   candidate run. The kernel reads nothing: the caller loads the cut in
//!   one transaction.
//! - **Expressions** ([`Expr`]): leaves `{run: FLOW, is: succeeded |
//!   failed | finished}` and `{asset: KEY, is: missing | updated |
//!   materialized | checked}`, combined by `all`, `any` and `not` (at most
//!   [`MAX_NODES`] nodes, [`MAX_DEPTH`] deep). A partition key is refused
//!   (`CONDITION_PARTITIONED`) until mapped slices exist (R32-M4-01).
//! - **Truth** ([`Truth`]) is Kleene: an absent or unjudgeable subject is
//!   unknown, `all` is false if any part is false, `any` true if any part
//!   is true, and otherwise unknown wins.
//! - **Deltas.** `updated` needs a cursor, which the kernel does not own:
//!   the caller judges it through [`Deltas`]. Without one ([`NoDeltas`]) an
//!   `updated` leaf is unknown. `run` and `updated` are trigger leaves; a
//!   gate reads stored facts only.
//! - **Gates** ([`Gate`]) are what claim guard 9 evaluates: leaves
//!   `{task: T, is: REQUIREMENT, otherwise: RESPONSE}` over a predecessor's
//!   accepted facts and `{asset: K, is: REQUIREMENT, otherwise: RESPONSE}`
//!   over an asset's current materialization, under the same Kleene
//!   operators. A pending subject is unknown; the response of a
//!   definitively false gate is its decisive leaf's ([`Gate::decisive`]).
//! - **Previous units.** An ordered task's order is a leaf whose subject
//!   is the previous unit of its stream ([`Subject::Previous`]): true on
//!   the stream's start boundary or on satisfying unit facts, unknown
//!   while the predecessor is pending, never requested or the stream has
//!   no start, false when every occupant finished without them.
//! - **Explanation.** [`evaluate`] returns a [`Node`] tree whose every node
//!   carries its `value`, and every leaf its `reason` and the evidence it
//!   read (`version`, `candidate`, `check`).
//!
//! `materialized` is true while the asset has a whole-asset materialization;
//! `checked` while that materialization's own commit has a `pass` verdict
//! for every `error`-severity check declared on it (none declared is
//! vacuously checked). A verdict of an earlier commit never answers for a
//! newer one, and a `not_run` or `error` verdict is not a pass.

use flow_model::native_task::valid_key;
use flow_store_api::{CheckResultRow, CheckSeverity, CheckVerdict};
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, BTreeSet};

/// A malformed expression.
pub const CONDITION_INVALID: &str = "CONDITION_INVALID";
/// An expression naming a partition: mapped slices wait for R32-M4-01.
pub const CONDITION_PARTITIONED: &str = "CONDITION_PARTITIONED";
/// Most nodes and depth of an expression.
pub const MAX_NODES: usize = 32;
pub const MAX_DEPTH: usize = 8;

/// Keys that name a partition or a mapping.
const PARTITION_KEYS: &[&str] = &["partition", "partitions", "mapping", "slice", "slices"];

/// A refused expression: its code and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    pub code: &'static str,
    pub message: String,
}

pub(crate) fn invalid(message: impl Into<String>) -> Refused {
    Refused {
        code: CONDITION_INVALID,
        message: message.into(),
    }
}

/// Something an accepted success established. The vocabulary is closed;
/// the reserved facts have no writer yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Fact {
    Succeeded,
    Materialized,
    Checked,
    /// Reserved: the body declared completed-empty coverage.
    Covered,
    /// Reserved: the accepted logical data version changed.
    Changed,
    /// Reserved: destination-confirmed consumption.
    Consumed,
    /// Operator mark: the stream's start boundary.
    Seeded,
    /// Operator mark: this unit passed.
    Passed,
}

impl Fact {
    pub const ALL: [Fact; 8] = [
        Self::Succeeded,
        Self::Materialized,
        Self::Checked,
        Self::Covered,
        Self::Changed,
        Self::Consumed,
        Self::Seeded,
        Self::Passed,
    ];

    pub fn parse(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|fact| fact.as_str() == text)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Materialized => "materialized",
            Self::Checked => "checked",
            Self::Covered => "covered",
            Self::Changed => "changed",
            Self::Consumed => "consumed",
            Self::Seeded => "seeded",
            Self::Passed => "passed",
        }
    }

    /// An operator mark, which satisfies any requirement.
    pub fn is_mark(self) -> bool {
        matches!(self, Self::Seeded | Self::Passed)
    }
}

/// What a subject's facts must show.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Requirement {
    Fact(Fact),
    Any(Vec<Fact>),
    All(Vec<Fact>),
}

impl Requirement {
    /// Parse `FACT`, `{any: [FACT, ...]}` or `{all: [FACT, ...]}`. A mark
    /// is never required: it is evidence an operator supplies.
    pub fn parse(value: &Json) -> std::result::Result<Self, String> {
        let fact = |value: &Json| {
            value
                .as_str()
                .and_then(Fact::parse)
                .filter(|fact| !fact.is_mark())
                .ok_or_else(|| {
                    format!(
                        "{value} is not a fact; a requirement names succeeded, materialized, \
                         checked, covered, changed or consumed"
                    )
                })
        };
        if value.is_string() {
            return fact(value).map(Self::Fact);
        }
        let Some(object) = value.as_object().filter(|object| object.len() == 1) else {
            return Err(format!(
                "{value} is not a requirement: a fact, {{any: [...]}} or {{all: [...]}}"
            ));
        };
        let (op, items) = object.iter().next().expect("one entry");
        let facts = items
            .as_array()
            .filter(|items| !items.is_empty())
            .ok_or_else(|| format!("{op} takes a non-empty list of facts"))?
            .iter()
            .map(fact)
            .collect::<std::result::Result<BTreeSet<_>, _>>()?
            .into_iter()
            .collect();
        match op.as_str() {
            "any" => Ok(Self::Any(facts)),
            "all" => Ok(Self::All(facts)),
            _ => Err(format!(
                "{op} is not a requirement: a fact, {{any: [...]}} or {{all: [...]}}"
            )),
        }
    }

    pub fn canonical(&self) -> Json {
        let names = |facts: &[Fact]| facts.iter().map(|fact| fact.as_str()).collect::<Vec<_>>();
        match self {
            Self::Fact(fact) => json!(fact.as_str()),
            Self::Any(facts) => json!({"any": names(facts)}),
            Self::All(facts) => json!({"all": names(facts)}),
        }
    }

    /// Whether `facts` satisfy the requirement: a mark satisfies any.
    pub fn satisfied(&self, facts: &BTreeSet<Fact>) -> bool {
        if facts.iter().any(|fact| fact.is_mark()) {
            return true;
        }
        match self {
            Self::Fact(fact) => facts.contains(fact),
            Self::Any(want) => want.iter().any(|fact| facts.contains(fact)),
            Self::All(want) => want.iter().all(|fact| facts.contains(fact)),
        }
    }

    /// The first required fact `facts` lack, for a reason; `None` when
    /// satisfied.
    pub fn lacking(&self, facts: &BTreeSet<Fact>) -> Option<Fact> {
        if self.satisfied(facts) {
            return None;
        }
        match self {
            Self::Fact(fact) => Some(*fact),
            Self::Any(want) | Self::All(want) => {
                want.iter().copied().find(|fact| !facts.contains(fact))
            }
        }
    }
}

/// What a run predicate asks of a finished run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunIs {
    Succeeded,
    Failed,
    /// Any outcome, cancelled included.
    Finished,
}

impl RunIs {
    fn parse(text: &str) -> Option<Self> {
        match text {
            "succeeded" => Some(Self::Succeeded),
            "failed" => Some(Self::Failed),
            "finished" => Some(Self::Finished),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Finished => "finished",
        }
    }

    /// The outcomes a candidate run may have.
    pub fn outcomes(self) -> &'static [flow_store_api::RunOutcome] {
        use flow_store_api::RunOutcome;
        match self {
            Self::Succeeded => &[RunOutcome::Succeeded],
            Self::Failed => &[RunOutcome::Failed],
            Self::Finished => &[
                RunOutcome::Succeeded,
                RunOutcome::Failed,
                RunOutcome::Cancelled,
            ],
        }
    }
}

/// What an asset predicate asks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AssetIs {
    Missing,
    /// Newer than the one last acted on: needs a cursor ([`Deltas`]).
    Updated,
    /// The fact `materialized`.
    Materialized,
    /// The fact `checked`.
    Checked,
}

impl AssetIs {
    fn parse(text: &str) -> Option<Self> {
        match text {
            "missing" => Some(Self::Missing),
            "updated" => Some(Self::Updated),
            "materialized" => Some(Self::Materialized),
            "checked" => Some(Self::Checked),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Updated => "updated",
            Self::Materialized => "materialized",
            Self::Checked => "checked",
        }
    }

    /// The requirement a fact predicate stands for.
    pub fn requirement(self) -> Option<Requirement> {
        match self {
            Self::Materialized => Some(Requirement::Fact(Fact::Materialized)),
            Self::Checked => Some(Requirement::Fact(Fact::Checked)),
            Self::Missing | Self::Updated => None,
        }
    }
}

/// An expression over stored evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expr {
    Run { flow: String, is: RunIs },
    Asset { key: String, is: AssetIs },
    All(Vec<Expr>),
    Any(Vec<Expr>),
    Not(Box<Expr>),
}

impl Expr {
    /// Parse the grammar within its bounds, refusing partition keys. Rules
    /// of one use (where a run predicate may stand in a trigger) are the
    /// caller's.
    pub fn parse(value: &Json) -> std::result::Result<Self, Refused> {
        let mut nodes = 0;
        Self::node(value, 0, &mut nodes)
    }

    fn node(value: &Json, depth: usize, nodes: &mut usize) -> std::result::Result<Self, Refused> {
        *nodes += 1;
        if *nodes > MAX_NODES {
            return Err(invalid(format!(
                "a condition has at most {MAX_NODES} nodes"
            )));
        }
        if depth >= MAX_DEPTH {
            return Err(invalid(format!(
                "a condition nests at most {MAX_DEPTH} levels"
            )));
        }
        let Some(object) = value.as_object() else {
            return Err(invalid(format!("{value} is not a condition mapping")));
        };
        if let Some(key) = PARTITION_KEYS.iter().find(|key| object.contains_key(**key)) {
            return Err(Refused {
                code: CONDITION_PARTITIONED,
                message: format!(
                    "{key}: conditions over partitions (mapped slices) are not available yet; \
                     a condition names unpartitioned assets and runs"
                ),
            });
        }
        let keys: Vec<&str> = object.keys().map(String::as_str).collect();
        let text = |key: &str| object.get(key).and_then(Json::as_str);
        let mut list = |key: &str| -> std::result::Result<Vec<Self>, Refused> {
            let items = object[key]
                .as_array()
                .filter(|items| !items.is_empty())
                .ok_or_else(|| invalid(format!("{key} takes a non-empty list")))?;
            items
                .iter()
                .map(|item| Self::node(item, depth + 1, nodes))
                .collect()
        };
        match keys.as_slice() {
            ["all"] => Ok(Self::All(list("all")?)),
            ["any"] => Ok(Self::Any(list("any")?)),
            ["not"] => Ok(Self::Not(Box::new(Self::node(
                &object["not"],
                depth + 1,
                nodes,
            )?))),
            ["is", "run"] => {
                let flow = text("run")
                    .filter(|flow| valid_key(flow))
                    .ok_or_else(|| invalid("run names a flow"))?;
                let is = text("is").and_then(RunIs::parse).ok_or_else(|| {
                    invalid("a run predicate is one of succeeded, failed and finished")
                })?;
                Ok(Self::Run {
                    flow: flow.to_owned(),
                    is,
                })
            }
            ["asset", "is"] => {
                let key = text("asset")
                    .filter(|key| valid_key(key))
                    .ok_or_else(|| invalid("asset names an asset key"))?;
                let is = text("is").and_then(AssetIs::parse).ok_or_else(|| {
                    invalid(
                        "an asset predicate is missing, updated, materialized or checked \
                         (in-progress is not available yet)",
                    )
                })?;
                Ok(Self::Asset {
                    key: key.to_owned(),
                    is,
                })
            }
            _ => Err(invalid(format!(
                "a condition is one of {{run, is}}, {{asset, is}}, {{all}}, {{any}} and {{not}}; \
                 found keys {keys:?}"
            ))),
        }
    }

    /// The expression as the JSON it parses from.
    pub fn canonical(&self) -> Json {
        match self {
            Self::Run { flow, is } => json!({"run": flow, "is": is.as_str()}),
            Self::Asset { key, is } => json!({"asset": key, "is": is.as_str()}),
            Self::All(items) => {
                json!({"all": items.iter().map(Self::canonical).collect::<Vec<_>>()})
            }
            Self::Any(items) => {
                json!({"any": items.iter().map(Self::canonical).collect::<Vec<_>>()})
            }
            Self::Not(inner) => json!({"not": inner.canonical()}),
        }
    }

    /// How many run predicates the expression has.
    pub fn runs(&self) -> usize {
        match self {
            Self::Run { .. } => 1,
            Self::Asset { .. } => 0,
            Self::All(items) | Self::Any(items) => items.iter().map(Self::runs).sum(),
            Self::Not(inner) => inner.runs(),
        }
    }

    /// The run predicate at the root or directly under a root `all`.
    pub fn run(&self) -> Option<(&str, RunIs)> {
        fn of(expr: &Expr) -> Option<(&str, RunIs)> {
            match expr {
                Expr::Run { flow, is } => Some((flow.as_str(), *is)),
                _ => None,
            }
        }
        match self {
            Self::All(items) => items.iter().find_map(of),
            other => of(other),
        }
    }

    /// The asset keys the expression reads, sorted.
    pub fn assets(&self) -> Vec<String> {
        self.assets_where(|_| true)
    }

    /// The asset keys whose checks the expression reads (`is: checked`),
    /// sorted.
    pub fn checked_assets(&self) -> Vec<String> {
        self.assets_where(|is| is == AssetIs::Checked)
    }

    fn assets_where(&self, keep: impl Fn(AssetIs) -> bool + Copy) -> Vec<String> {
        fn walk(expr: &Expr, keep: impl Fn(AssetIs) -> bool + Copy, out: &mut BTreeSet<String>) {
            match expr {
                Expr::Asset { key, is } if keep(*is) => {
                    out.insert(key.clone());
                }
                Expr::Asset { .. } | Expr::Run { .. } => {}
                Expr::All(items) | Expr::Any(items) => {
                    items.iter().for_each(|item| walk(item, keep, out));
                }
                Expr::Not(inner) => walk(inner, keep, out),
            }
        }
        let mut out = BTreeSet::new();
        walk(self, keep, &mut out);
        out.into_iter().collect()
    }
}

/// A three-valued truth.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Truth {
    True,
    False,
    Unknown,
}

impl Truth {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::True => "true",
            Self::False => "false",
            Self::Unknown => "unknown",
        }
    }

    pub fn of(value: bool) -> Self {
        if value { Self::True } else { Self::False }
    }

    /// Kleene conjunction: false wins, then unknown.
    pub fn all(values: impl IntoIterator<Item = Self>) -> Self {
        Self::fold(values, Self::False, Self::True)
    }

    /// Kleene disjunction: true wins, then unknown.
    pub fn any(values: impl IntoIterator<Item = Self>) -> Self {
        Self::fold(values, Self::True, Self::False)
    }

    fn fold(values: impl IntoIterator<Item = Self>, decisive: Self, other: Self) -> Self {
        let mut unknown = false;
        for value in values {
            if value == decisive {
                return decisive;
            }
            unknown |= value == Self::Unknown;
        }
        if unknown { Self::Unknown } else { other }
    }
}

impl std::ops::Not for Truth {
    type Output = Self;

    fn not(self) -> Self {
        match self {
            Self::True => Self::False,
            Self::False => Self::True,
            Self::Unknown => Self::Unknown,
        }
    }
}

/// A materialization's identity: `(accepted_at_ms, commit)`, ordered.
pub type Version = (i64, String);

/// The standing of the `error`-severity checks of one materialization's
/// own commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Checks {
    /// Every one passed (or none is declared).
    Passed,
    /// The first, by name, whose verdict is not `pass`.
    Unpassed {
        check: String,
        verdict: CheckVerdict,
    },
}

impl Checks {
    /// Judge the check results one acceptance recorded (`rows`, as
    /// `Tx::load_asset_records` returns them, ascending by check name) for
    /// the materialization of `asset` at `partition`.
    pub fn of(asset: &str, partition: Option<&str>, rows: &[CheckResultRow]) -> Self {
        rows.iter()
            .filter(|row| {
                row.asset == asset
                    && row.partition.as_deref() == partition
                    && row.severity == CheckSeverity::Error
                    && row.verdict != CheckVerdict::Pass
            })
            .min_by(|a, b| a.check.cmp(&b.check))
            .map_or(Self::Passed, |row| Self::Unpassed {
                check: row.check.clone(),
                verdict: row.verdict,
            })
    }
}

/// What the cut says of one asset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssetEvidence {
    /// No materialization.
    Missing,
    /// Its newest whole-asset materialization, the run that wrote it and,
    /// when the cut read them, the standing of its commit's checks.
    Materialized {
        version: Version,
        run: String,
        checks: Option<Checks>,
    },
    /// Materialized by partition: unknown until mapped slices exist.
    Partitioned,
    /// Its newest whole-asset record is accepted evidence that the asset is
    /// empty (an optional output left out): it satisfies no
    /// materialization predicate and is not missing (decision 9.3).
    Empty { version: Version, run: String },
}

impl AssetEvidence {
    /// The facts the evidence establishes, or `None` when it cannot be
    /// judged (partitioned).
    pub fn facts(&self) -> Option<BTreeSet<Fact>> {
        match self {
            Self::Missing | Self::Empty { .. } => Some(BTreeSet::new()),
            Self::Partitioned => None,
            Self::Materialized { checks, .. } => {
                let mut facts = BTreeSet::from([Fact::Materialized]);
                if checks == &Some(Checks::Passed) {
                    facts.insert(Fact::Checked);
                }
                Some(facts)
            }
        }
    }

    pub fn version(&self) -> Option<&Version> {
        match self {
            Self::Materialized { version, .. } | Self::Empty { version, .. } => Some(version),
            _ => None,
        }
    }
}

/// What an evaluation reads, besides any cursor.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Subjects {
    /// Per asset key read; an absent key reads as [`AssetEvidence::Missing`].
    pub assets: BTreeMap<String, AssetEvidence>,
    /// The run predicate's subject: `None` when the watched flow is not
    /// registered (unknown), else the candidate run, if any.
    pub candidate: Option<Option<String>>,
}

/// How `updated` judged one asset's materialization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delta {
    Updated,
    NotUpdated,
    /// Written by the evaluating automation's own run: absorbed.
    OwnRun,
}

impl Delta {
    fn reason(self) -> &'static str {
        match self {
            Self::Updated => "updated",
            Self::NotUpdated => "not_updated",
            Self::OwnRun => "own_run",
        }
    }
}

/// The cursor an `updated` leaf compares with, owned by the caller.
pub trait Deltas {
    /// Judge the materialization `version` of `asset` written by `run`;
    /// `None` when there is no cursor to judge it by.
    fn updated(&self, asset: &str, version: &Version, run: &str) -> Option<Delta>;
}

/// No cursor: every `updated` leaf is unknown (`no_cursor`).
pub struct NoDeltas;

impl Deltas for NoDeltas {
    fn updated(&self, _: &str, _: &Version, _: &str) -> Option<Delta> {
        None
    }
}

/// One node of an evaluated tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Node {
    pub value: Truth,
    pub json: Json,
}

fn node(value: Truth, mut json: Json) -> Node {
    json["value"] = json!(value.as_str());
    Node { value, json }
}

fn with(mut json: Json, key: &str, value: &str) -> Json {
    json[key] = json!(value);
    json
}

/// Evaluate `expr` over `subjects`: the pure, three-valued core. Each node
/// of the explanation carries `value` and, for a predicate, `reason`.
pub fn evaluate(expr: &Expr, subjects: &Subjects, deltas: &dyn Deltas) -> Node {
    match expr {
        Expr::Run { flow, is } => {
            let base = json!({"run": flow, "is": is.as_str()});
            match &subjects.candidate {
                None => node(Truth::Unknown, with(base, "reason", "flow_not_registered")),
                Some(None) => node(Truth::False, with(base, "reason", "no_finished_run")),
                Some(Some(run)) => {
                    let mut json = with(base, "reason", is.as_str());
                    json["candidate"] = json!(run);
                    node(Truth::True, json)
                }
            }
        }
        Expr::Asset { key, is } => asset(key, *is, subjects, deltas),
        Expr::All(items) | Expr::Any(items) => {
            let all = matches!(expr, Expr::All(_));
            let children: Vec<Node> = items
                .iter()
                .map(|item| evaluate(item, subjects, deltas))
                .collect();
            let values = children.iter().map(|child| child.value);
            let value = if all {
                Truth::all(values)
            } else {
                Truth::any(values)
            };
            let op = if all { "all" } else { "any" };
            node(
                value,
                json!({op: children.into_iter().map(|child| child.json).collect::<Vec<_>>()}),
            )
        }
        Expr::Not(inner) => {
            let child = evaluate(inner, subjects, deltas);
            node(!child.value, json!({"not": child.json}))
        }
    }
}

fn asset(key: &str, is: AssetIs, subjects: &Subjects, deltas: &dyn Deltas) -> Node {
    let base = json!({"asset": key, "is": is.as_str()});
    let evidence = subjects.assets.get(key).unwrap_or(&AssetEvidence::Missing);
    let mut check = None;
    let (value, reason) = match (is, evidence) {
        (_, AssetEvidence::Partitioned) => (Truth::Unknown, "partitioned"),
        (_, AssetEvidence::Empty { .. }) => (Truth::False, "empty"),
        (AssetIs::Missing, AssetEvidence::Missing) => (Truth::True, "no_materialization"),
        (AssetIs::Missing, AssetEvidence::Materialized { .. }) => (Truth::False, "materialized"),
        (AssetIs::Updated, AssetEvidence::Missing) => (Truth::False, "no_materialization"),
        (AssetIs::Updated, AssetEvidence::Materialized { version, run, .. }) => {
            match deltas.updated(key, version, run) {
                None => (Truth::Unknown, "no_cursor"),
                Some(delta) => (Truth::of(delta == Delta::Updated), delta.reason()),
            }
        }
        (AssetIs::Materialized | AssetIs::Checked, AssetEvidence::Missing) => {
            (Truth::False, "no_materialization")
        }
        (AssetIs::Materialized, AssetEvidence::Materialized { .. }) => {
            (Truth::True, "materialized")
        }
        (AssetIs::Checked, AssetEvidence::Materialized { checks, .. }) => match checks {
            None => (Truth::Unknown, "checks_not_read"),
            Some(Checks::Passed) => (Truth::True, "checks_passed"),
            Some(Checks::Unpassed {
                check: name,
                verdict,
            }) => {
                check = Some(name.as_str());
                let reason = match verdict {
                    CheckVerdict::Fail => "check_failed",
                    CheckVerdict::Error => "check_error",
                    _ => "check_not_run",
                };
                (Truth::False, reason)
            }
        },
    };
    let mut json = with(base, "reason", reason);
    if let Some((at, commit)) = evidence.version() {
        json["version"] = json!([at, commit]);
    }
    if let Some(name) = check {
        json["check"] = json!(name);
    }
    node(value, json)
}

// Gates: the expression a task's guard 9 evaluates.

/// A malformed gate.
pub const GATE_INVALID: &str = "GATE_INVALID";

/// What a gate leaf reads at the claim's cut.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Subject {
    /// A task of the same run, which is a predecessor of the gated task:
    /// its state and the facts of its accepted (or bound) success.
    Task(String),
    /// An asset: its newest whole-asset materialization and that commit's
    /// own check results.
    Asset(String),
    /// The previous unit of an ordered stream: the facts stored on that
    /// unit, its occupants and the stream's start boundary. Only an ordered
    /// task's own order makes this leaf ([`crate::order::OrderGate`]); no
    /// declared gate names it.
    Previous(String),
}

impl Subject {
    /// `task:NAME` or `asset:KEY`, as a wait names it.
    pub fn label(&self) -> String {
        match self {
            Self::Task(task) => format!("task:{task}"),
            Self::Asset(key) => format!("asset:{key}"),
            Self::Previous(stream) => format!("previous:{stream}"),
        }
    }
}

/// What a definitively false gate does: wait for a repair (the default),
/// settle the task `skipped`, or settle it `upstream_failed`. User code
/// never runs for a skip or a failure.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Response {
    #[default]
    Wait,
    Skip,
    Fail,
}

impl Response {
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "wait" => Some(Self::Wait),
            "skip" => Some(Self::Skip),
            "fail" => Some(Self::Fail),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Wait => "wait",
            Self::Skip => "skip",
            Self::Fail => "fail",
        }
    }
}

/// One leaf of a gate: a subject, what its facts must show and the
/// response when they definitively do not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Leaf {
    pub subject: Subject,
    pub is: Requirement,
    pub otherwise: Response,
}

impl Leaf {
    fn canonical(&self) -> Json {
        let (key, name) = match &self.subject {
            Subject::Task(task) => ("task", task),
            Subject::Asset(asset) => ("asset", asset),
            Subject::Previous(stream) => ("previous", stream),
        };
        json!({key: name, "is": self.is.canonical(), "otherwise": self.otherwise.as_str()})
    }
}

/// A gate: leaves `{task: T, is: REQUIREMENT, otherwise: RESPONSE}` and
/// `{asset: K, is: REQUIREMENT, otherwise: RESPONSE}` combined by `all`,
/// `any` and `not` (at most [`MAX_NODES`] nodes, [`MAX_DEPTH`] deep).
/// `otherwise` defaults to `wait`. A gate reads stored facts only: no
/// `run` predicate, no `missing` or `updated`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Gate {
    Leaf(Leaf),
    All(Vec<Gate>),
    Any(Vec<Gate>),
    Not(Box<Gate>),
}

fn gate_invalid(message: impl Into<String>) -> Refused {
    Refused {
        code: GATE_INVALID,
        message: message.into(),
    }
}

impl Gate {
    pub fn parse(value: &Json) -> std::result::Result<Self, Refused> {
        let mut nodes = 0;
        Self::node(value, 0, &mut nodes)
    }

    fn node(value: &Json, depth: usize, nodes: &mut usize) -> std::result::Result<Self, Refused> {
        *nodes += 1;
        if *nodes > MAX_NODES {
            return Err(gate_invalid(format!(
                "a gate has at most {MAX_NODES} nodes"
            )));
        }
        if depth >= MAX_DEPTH {
            return Err(gate_invalid(format!(
                "a gate nests at most {MAX_DEPTH} levels"
            )));
        }
        let Some(object) = value.as_object() else {
            return Err(gate_invalid(format!("{value} is not a gate mapping")));
        };
        if let Some(key) = PARTITION_KEYS.iter().find(|key| object.contains_key(**key)) {
            return Err(gate_invalid(format!(
                "{key}: a gate over partitions (mapped slices) is not available yet; \
                 an asset subject reads the whole asset"
            )));
        }
        let mut list = |key: &str| -> std::result::Result<Vec<Self>, Refused> {
            let items = object[key]
                .as_array()
                .filter(|items| !items.is_empty())
                .ok_or_else(|| gate_invalid(format!("{key} takes a non-empty list")))?;
            items
                .iter()
                .map(|item| Self::node(item, depth + 1, nodes))
                .collect()
        };
        let keys: Vec<&str> = object.keys().map(String::as_str).collect();
        match keys.as_slice() {
            ["all"] => return Ok(Self::All(list("all")?)),
            ["any"] => return Ok(Self::Any(list("any")?)),
            ["not"] => {
                return Ok(Self::Not(Box::new(Self::node(
                    &object["not"],
                    depth + 1,
                    nodes,
                )?)));
            }
            _ => {}
        }
        let known = |key: &str| matches!(key, "task" | "asset" | "is" | "otherwise");
        let subject = match (object.get("task"), object.get("asset")) {
            (Some(task), None) => Subject::Task(
                task.as_str()
                    .filter(|task| valid_key(task))
                    .ok_or_else(|| gate_invalid("task names a task of the run"))?
                    .to_owned(),
            ),
            (None, Some(asset)) => Subject::Asset(
                asset
                    .as_str()
                    .filter(|key| valid_key(key))
                    .ok_or_else(|| gate_invalid("asset names an asset key"))?
                    .to_owned(),
            ),
            _ => {
                return Err(gate_invalid(format!(
                    "a gate is one of {{task, is, otherwise}}, {{asset, is, otherwise}}, \
                     {{all}}, {{any}} and {{not}}; found keys {keys:?}"
                )));
            }
        };
        if let Some(key) = keys.iter().find(|key| !known(key)) {
            return Err(gate_invalid(format!(
                "{key} is not a gate key: a leaf takes task or asset, is and otherwise"
            )));
        }
        let is = Requirement::parse(
            object
                .get("is")
                .ok_or_else(|| gate_invalid("a gate leaf names what its subject is"))?,
        )
        .map_err(gate_invalid)?;
        if matches!(subject, Subject::Asset(_)) && is.facts().contains(&Fact::Succeeded) {
            return Err(gate_invalid(
                "an asset does not succeed: an asset subject is materialized or checked",
            ));
        }
        let otherwise = match object.get("otherwise") {
            None => Response::Wait,
            Some(value) => value
                .as_str()
                .and_then(Response::parse)
                .ok_or_else(|| gate_invalid("otherwise is wait, skip or fail"))?,
        };
        Ok(Self::Leaf(Leaf {
            subject,
            is,
            otherwise,
        }))
    }

    /// The gate as the JSON it parses from, every default spelled out.
    pub fn canonical(&self) -> Json {
        match self {
            Self::Leaf(leaf) => leaf.canonical(),
            Self::All(items) => {
                json!({"all": items.iter().map(Self::canonical).collect::<Vec<_>>()})
            }
            Self::Any(items) => {
                json!({"any": items.iter().map(Self::canonical).collect::<Vec<_>>()})
            }
            Self::Not(inner) => json!({"not": inner.canonical()}),
        }
    }

    /// Every subject the gate reads, sorted and distinct.
    pub fn subjects(&self) -> Vec<Subject> {
        fn walk(gate: &Gate, out: &mut BTreeSet<Subject>) {
            match gate {
                Gate::Leaf(leaf) => {
                    out.insert(leaf.subject.clone());
                }
                Gate::All(items) | Gate::Any(items) => {
                    items.iter().for_each(|item| walk(item, out))
                }
                Gate::Not(inner) => walk(inner, out),
            }
        }
        let mut out = BTreeSet::new();
        walk(self, &mut out);
        out.into_iter().collect()
    }

    /// The leaf that decided `node` (this gate's evaluation): for a false
    /// `all` its first false part, for a true `any` its first true part,
    /// for an unknown node its first unknown part, under `not` the part
    /// that decided the inner value; otherwise the first part. Its
    /// `otherwise` is the response of a definitively false gate.
    pub fn decisive<'a>(&'a self, node: &'a Json) -> (&'a Leaf, &'a Json) {
        let value = node["value"].as_str().unwrap_or_default();
        match self {
            Self::Leaf(leaf) => (leaf, node),
            Self::All(items) | Self::Any(items) => {
                let key = if matches!(self, Self::All(_)) {
                    "all"
                } else {
                    "any"
                };
                let children = node[key].as_array().map(Vec::as_slice).unwrap_or_default();
                let at = children
                    .iter()
                    .position(|child| child["value"] == value)
                    .unwrap_or(0);
                items[at].decisive(children.get(at).unwrap_or(&Json::Null))
            }
            Self::Not(inner) => inner.decisive(&node["not"]),
        }
    }
}

impl Requirement {
    /// The facts the requirement names.
    pub fn facts(&self) -> Vec<Fact> {
        match self {
            Self::Fact(fact) => vec![*fact],
            Self::Any(facts) | Self::All(facts) => facts.clone(),
        }
    }
}

/// What one claim's cut says of one gate subject.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Standing {
    /// Its outcome is still to come: the leaf is unknown.
    pub pending: bool,
    /// Pending because a recovery hold retains it.
    pub held: bool,
    /// Why it is pending, when that is not simply an outcome still to come
    /// (`no_start_boundary`, `missing`); the leaf's `reason`.
    pub reason: Option<&'static str>,
    /// Satisfied by the stream's start boundary, whatever its facts: the
    /// leaf is true with reason `start_boundary`.
    pub boundary: bool,
    /// The facts its accepted evidence established (empty when none).
    pub facts: BTreeSet<Fact>,
    /// The identity of what was read (state, commit, version, check),
    /// merged into the leaf of the explanation.
    pub evidence: serde_json::Map<String, Json>,
}

/// The standing of every subject a gate reads. A subject without one reads
/// as unknown (`not_read`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GateSubjects {
    pub standings: BTreeMap<Subject, Standing>,
}

/// Evaluate a gate: Kleene over its leaves. A pending subject is unknown;
/// facts that satisfy the requirement are true, and otherwise false. Each
/// leaf carries `value`, `reason` (`satisfied`, `start_boundary`,
/// `unsatisfied` with the `lacking` fact, `pending`, `no_start_boundary`,
/// `missing`, `not_read`), its `facts` and the evidence read.
pub fn evaluate_gate(gate: &Gate, subjects: &GateSubjects) -> Node {
    match gate {
        Gate::Leaf(leaf) => {
            let mut json = leaf.canonical();
            let Some(standing) = subjects.standings.get(&leaf.subject) else {
                return node(Truth::Unknown, with(json, "reason", "not_read"));
            };
            for (key, value) in &standing.evidence {
                json[key] = value.clone();
            }
            // Sorted by name, as a unit row spells its facts.
            let mut facts: Vec<&str> = standing.facts.iter().map(|fact| fact.as_str()).collect();
            facts.sort_unstable();
            json["facts"] = json!(facts);
            if standing.boundary {
                return node(Truth::True, with(json, "reason", "start_boundary"));
            }
            if standing.pending {
                if standing.held {
                    json["held"] = json!(true);
                }
                let reason = standing.reason.unwrap_or("pending");
                return node(Truth::Unknown, with(json, "reason", reason));
            }
            match leaf.is.lacking(&standing.facts) {
                None => node(Truth::True, with(json, "reason", "satisfied")),
                Some(fact) => {
                    json["lacking"] = json!(fact.as_str());
                    node(Truth::False, with(json, "reason", "unsatisfied"))
                }
            }
        }
        Gate::All(items) | Gate::Any(items) => {
            let all = matches!(gate, Gate::All(_));
            let children: Vec<Node> = items
                .iter()
                .map(|item| evaluate_gate(item, subjects))
                .collect();
            let values = children.iter().map(|child| child.value);
            let value = if all {
                Truth::all(values)
            } else {
                Truth::any(values)
            };
            let op = if all { "all" } else { "any" };
            node(
                value,
                json!({op: children.into_iter().map(|child| child.json).collect::<Vec<_>>()}),
            )
        }
        Gate::Not(inner) => {
            let child = evaluate_gate(inner, subjects);
            node(!child.value, json!({"not": child.json}))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(value: Json) -> Expr {
        Expr::parse(&value).unwrap()
    }

    fn empty(at: i64, commit: &str) -> AssetEvidence {
        AssetEvidence::Empty {
            version: (at, commit.into()),
            run: "r".into(),
        }
    }

    fn materialized(at: i64, commit: &str, checks: Option<Checks>) -> AssetEvidence {
        AssetEvidence::Materialized {
            version: (at, commit.to_owned()),
            run: "r".into(),
            checks,
        }
    }

    fn subjects(assets: &[(&str, AssetEvidence)]) -> Subjects {
        Subjects {
            assets: assets
                .iter()
                .map(|(key, evidence)| ((*key).to_owned(), evidence.clone()))
                .collect(),
            candidate: Some(None),
        }
    }

    fn check_row(check: &str, severity: CheckSeverity, verdict: CheckVerdict) -> CheckResultRow {
        CheckResultRow {
            commit: "c2".into(),
            check: check.into(),
            asset: "x".into(),
            partition: None,
            run: "r".into(),
            task: "t".into(),
            severity,
            verdict,
            accepted_at_ms: 1,
        }
    }

    #[test]
    fn every_fact_against_every_requirement_shape() {
        use Fact::*;
        let set = |facts: &[Fact]| facts.iter().copied().collect::<BTreeSet<_>>();
        for fact in Fact::ALL {
            assert_eq!(Fact::parse(fact.as_str()), Some(fact));
            let alone = set(&[fact]);
            for want in Fact::ALL.into_iter().filter(|want| !want.is_mark()) {
                let one = Requirement::Fact(want);
                assert_eq!(
                    one.satisfied(&alone),
                    fact == want || fact.is_mark(),
                    "{fact:?} for {want:?}"
                );
            }
        }
        let dense = Requirement::Any(vec![Materialized, Covered]);
        assert!(dense.satisfied(&set(&[Succeeded, Covered])));
        assert!(!dense.satisfied(&set(&[Succeeded])));
        assert_eq!(dense.lacking(&set(&[Succeeded])), Some(Materialized));
        let both = Requirement::All(vec![Materialized, Checked]);
        assert!(!both.satisfied(&set(&[Succeeded, Materialized])));
        assert_eq!(both.lacking(&set(&[Materialized])), Some(Checked));
        assert!(both.satisfied(&set(&[Passed])), "a mark satisfies any");
        assert!(both.satisfied(&set(&[Materialized, Checked])));
        assert!(Requirement::Fact(Succeeded).satisfied(&set(&[Seeded])));
        assert_eq!(both.lacking(&set(&[Materialized, Checked])), None);
        assert!(!Requirement::Fact(Succeeded).satisfied(&set(&[])));
    }

    #[test]
    fn requirements_parse_canonically_and_refuse_marks() {
        let round = |value: Json| Requirement::parse(&value).map(|r| r.canonical());
        assert_eq!(round(json!("materialized")), Ok(json!("materialized")));
        assert_eq!(
            round(json!({"any": ["covered", "materialized", "covered"]})),
            Ok(json!({"any": ["materialized", "covered"]}))
        );
        assert_eq!(
            round(json!({"all": ["checked"]})),
            Ok(json!({"all": ["checked"]}))
        );
        for bad in [
            json!("passed"),
            json!("seeded"),
            json!("done"),
            json!({"any": []}),
            json!({"none": ["checked"]}),
            json!({"any": ["checked"], "all": ["checked"]}),
            json!(3),
        ] {
            assert!(Requirement::parse(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_grammar_round_trips_and_refuses_partitions_and_bounds() {
        let gated = json!({"all": [
            {"run": "extract", "is": "finished"},
            {"not": {"asset": "sales:orders", "is": "missing"}},
            {"any": [{"asset": "sales:b", "is": "checked"}, {"asset": "sales:a", "is": "materialized"}]},
        ]});
        let expr = parse(gated.clone());
        assert_eq!(expr.canonical(), gated);
        assert_eq!(expr.run(), Some(("extract", RunIs::Finished)));
        assert_eq!(expr.assets(), ["sales:a", "sales:b", "sales:orders"]);
        assert_eq!(expr.checked_assets(), ["sales:b"]);
        // The kernel's grammar does not place run predicates: a trigger does.
        assert_eq!(
            parse(json!({"not": {"run": "x", "is": "failed"}})).runs(),
            1
        );
        let refused = |value: Json| Expr::parse(&value).unwrap_err().code;
        assert_eq!(
            refused(json!({"asset": "a", "is": "in-progress"})),
            CONDITION_INVALID
        );
        assert_eq!(
            refused(json!({"asset": "a", "is": "checked", "partition": "p"})),
            CONDITION_PARTITIONED
        );
        let mut deep = json!({"asset": "a", "is": "missing"});
        for _ in 0..MAX_DEPTH {
            deep = json!({"not": deep});
        }
        assert_eq!(refused(deep), CONDITION_INVALID);
    }

    #[test]
    fn kleene_tables() {
        use Truth::*;
        let values = [True, False, Unknown];
        for a in values {
            assert_eq!(!!a, a);
            for b in values {
                let and = match (a, b) {
                    (False, _) | (_, False) => False,
                    (True, True) => True,
                    _ => Unknown,
                };
                let or = match (a, b) {
                    (True, _) | (_, True) => True,
                    (False, False) => False,
                    _ => Unknown,
                };
                assert_eq!(Truth::all([a, b]), and, "{a:?} and {b:?}");
                assert_eq!(Truth::any([a, b]), or, "{a:?} or {b:?}");
            }
        }
        assert_eq!(Truth::all([]), True);
        assert_eq!(Truth::any([]), False);
    }

    #[test]
    fn checks_read_the_materializations_own_commit_by_error_severity() {
        use CheckSeverity::{Error, Warn};
        use CheckVerdict::{Fail, NotRun, Pass};
        assert_eq!(Checks::of("x", None, &[]), Checks::Passed, "none declared");
        let rows = [
            check_row("b_rows", Error, NotRun),
            check_row("a_soft", Warn, Fail),
            check_row("c_keys", Error, Pass),
            check_row("a_hard", Error, Fail),
        ];
        assert_eq!(
            Checks::of("x", None, &rows),
            Checks::Unpassed {
                check: "a_hard".into(),
                verdict: Fail
            }
        );
        assert_eq!(Checks::of("x", None, &rows[1..3]), Checks::Passed);
        assert_eq!(Checks::of("y", None, &rows), Checks::Passed, "other asset");
        assert_eq!(
            Checks::of("x", Some("p"), &rows),
            Checks::Passed,
            "other slice"
        );
    }

    #[test]
    fn fact_predicates_give_their_value_reason_and_evidence() {
        use Truth::*;
        let unpassed = |verdict| {
            Some(Checks::Unpassed {
                check: "rows".into(),
                verdict,
            })
        };
        let cases = [
            (
                "materialized",
                AssetEvidence::Missing,
                False,
                "no_materialization",
            ),
            (
                "materialized",
                materialized(5, "c1", None),
                True,
                "materialized",
            ),
            (
                "materialized",
                AssetEvidence::Partitioned,
                Unknown,
                "partitioned",
            ),
            (
                "checked",
                AssetEvidence::Missing,
                False,
                "no_materialization",
            ),
            (
                "checked",
                materialized(5, "c1", Some(Checks::Passed)),
                True,
                "checks_passed",
            ),
            (
                "checked",
                materialized(5, "c1", unpassed(CheckVerdict::Fail)),
                False,
                "check_failed",
            ),
            (
                "checked",
                materialized(5, "c1", unpassed(CheckVerdict::Error)),
                False,
                "check_error",
            ),
            (
                "checked",
                materialized(5, "c1", unpassed(CheckVerdict::NotRun)),
                False,
                "check_not_run",
            ),
            (
                "checked",
                materialized(5, "c1", None),
                Unknown,
                "checks_not_read",
            ),
            (
                "checked",
                AssetEvidence::Partitioned,
                Unknown,
                "partitioned",
            ),
            (
                "missing",
                materialized(5, "c1", None),
                False,
                "materialized",
            ),
            (
                "missing",
                AssetEvidence::Missing,
                True,
                "no_materialization",
            ),
            ("updated", materialized(5, "c1", None), Unknown, "no_cursor"),
            ("materialized", empty(5, "c1"), False, "empty"),
            ("checked", empty(5, "c1"), False, "empty"),
            ("missing", empty(5, "c1"), False, "empty"),
            ("updated", empty(5, "c1"), False, "empty"),
            (
                "updated",
                AssetEvidence::Missing,
                False,
                "no_materialization",
            ),
        ];
        for (is, evidence, value, reason) in cases {
            let expr = parse(json!({"asset": "x", "is": is}));
            let at = evaluate(&expr, &subjects(&[("x", evidence.clone())]), &NoDeltas);
            assert_eq!(
                (at.value, at.json["reason"].as_str().unwrap()),
                (value, reason),
                "{is} {evidence:?}"
            );
            if let Some((ms, commit)) = evidence.version() {
                assert_eq!(at.json["version"], json!([ms, commit]));
            }
            assert_eq!(
                at.json["check"].as_str(),
                (reason.starts_with("check_")).then_some("rows")
            );
            if let (Some(facts), Some(want)) = (
                evidence.facts(),
                AssetIs::parse(is).and_then(AssetIs::requirement),
            ) && reason != "checks_not_read"
            {
                assert_eq!(Truth::of(want.satisfied(&facts)), value, "{is}");
            }
        }
    }

    #[test]
    fn a_check_of_v1_never_answers_for_v2() {
        // S08 at the evaluator: v1 passed, v2's check did not run.
        let v1 = materialized(1, "c1", Some(Checks::Passed));
        let v2 = materialized(
            2,
            "c2",
            Some(Checks::of(
                "x",
                None,
                &[check_row(
                    "rows",
                    CheckSeverity::Error,
                    CheckVerdict::NotRun,
                )],
            )),
        );
        let expr = parse(json!({"all": [
            {"asset": "x", "is": "materialized"},
            {"asset": "x", "is": "checked"},
        ]}));
        assert_eq!(
            evaluate(&expr, &subjects(&[("x", v1)]), &NoDeltas).value,
            Truth::True
        );
        let at = evaluate(&expr, &subjects(&[("x", v2)]), &NoDeltas);
        assert_eq!(at.value, Truth::False);
        assert_eq!(at.json["all"][0]["value"], "true");
        assert_eq!(at.json["all"][1]["reason"], "check_not_run");
        assert_eq!(at.json["all"][1]["version"], json!([2, "c2"]));
    }

    #[test]
    fn gates_parse_canonically_and_refuse_what_a_gate_cannot_read() {
        let declared = json!({"any": [
            {"task": "extract", "is": {"any": ["covered", "materialized"]}},
            {"not": {"asset": "sales:fx", "is": "checked", "otherwise": "fail"}},
        ]});
        let gate = Gate::parse(&declared).unwrap();
        assert_eq!(
            gate.canonical(),
            json!({"any": [
                {"task": "extract", "is": {"any": ["materialized", "covered"]}, "otherwise": "wait"},
                {"not": {"asset": "sales:fx", "is": "checked", "otherwise": "fail"}},
            ]})
        );
        assert_eq!(Gate::parse(&gate.canonical()).unwrap(), gate);
        assert_eq!(
            gate.subjects(),
            [
                Subject::Task("extract".into()),
                Subject::Asset("sales:fx".into())
            ]
        );
        for bad in [
            json!({"run": "flow", "is": "succeeded"}),
            json!({"asset": "a", "is": "missing"}),
            json!({"asset": "a", "is": "succeeded"}),
            json!({"asset": "a", "is": {"all": ["materialized", "succeeded"]}}),
            json!({"task": "t", "asset": "a", "is": "succeeded"}),
            json!({"task": "t", "is": "passed"}),
            json!({"task": "t"}),
            json!({"task": "t", "is": "succeeded", "otherwise": "retry"}),
            json!({"task": "t", "is": "succeeded", "when": "now"}),
            json!({"asset": "a", "is": "checked", "partition": "p"}),
            json!({"all": []}),
            json!("t"),
        ] {
            assert_eq!(Gate::parse(&bad).unwrap_err().code, GATE_INVALID, "{bad}");
        }
        let mut deep = json!({"task": "t", "is": "succeeded"});
        for _ in 0..MAX_DEPTH {
            deep = json!({"not": deep});
        }
        assert_eq!(Gate::parse(&deep).unwrap_err().code, GATE_INVALID);
    }

    #[test]
    fn gate_leaves_give_value_reason_facts_and_evidence() {
        let leaf = |is: &str| Gate::parse(&json!({"task": "t", "is": is})).unwrap();
        let standing = |pending, held, facts: &[Fact]| Standing {
            pending,
            held,
            reason: None,
            boundary: false,
            facts: facts.iter().copied().collect(),
            evidence: [("commit".to_owned(), json!("c1"))].into_iter().collect(),
        };
        let at = |gate: &Gate, standing: Option<Standing>| {
            let mut subjects = GateSubjects::default();
            if let Some(standing) = standing {
                subjects
                    .standings
                    .insert(Subject::Task("t".into()), standing);
            }
            evaluate_gate(gate, &subjects)
        };
        let node = at(
            &leaf("materialized"),
            Some(standing(false, false, &[Fact::Succeeded])),
        );
        assert_eq!(node.value, Truth::False);
        assert_eq!(node.json["reason"], "unsatisfied");
        assert_eq!(node.json["lacking"], "materialized");
        assert_eq!(node.json["facts"], json!(["succeeded"]));
        assert_eq!(node.json["commit"], "c1");
        let node = at(
            &leaf("succeeded"),
            Some(standing(false, false, &[Fact::Succeeded])),
        );
        assert_eq!(
            (node.value, node.json["reason"].as_str()),
            (Truth::True, Some("satisfied"))
        );
        let node = at(&leaf("succeeded"), Some(standing(true, true, &[])));
        assert_eq!(
            (node.value, node.json["reason"].as_str()),
            (Truth::Unknown, Some("pending"))
        );
        assert_eq!(node.json["held"], true);
        let node = at(&leaf("succeeded"), None);
        assert_eq!(
            (node.value, node.json["reason"].as_str()),
            (Truth::Unknown, Some("not_read"))
        );
        // Kleene over leaves, and the decisive leaf of each value.
        let gate = Gate::parse(&json!({"all": [
            {"task": "t", "is": "succeeded", "otherwise": "skip"},
            {"task": "t", "is": "checked", "otherwise": "fail"},
        ]}))
        .unwrap();
        let node = at(
            &gate,
            Some(standing(
                false,
                false,
                &[Fact::Succeeded, Fact::Materialized],
            )),
        );
        assert_eq!(node.value, Truth::False);
        assert_eq!(gate.decisive(&node.json).0.otherwise, Response::Fail);
        let node = at(&gate, Some(standing(true, false, &[])));
        assert_eq!(node.value, Truth::Unknown);
        assert_eq!(gate.decisive(&node.json).1["reason"], "pending");
        let either = Gate::parse(&json!({"any": [
            {"task": "t", "is": "checked", "otherwise": "fail"},
            {"task": "t", "is": "succeeded", "otherwise": "skip"},
        ]}))
        .unwrap();
        let node = at(&either, Some(standing(false, false, &[])));
        assert_eq!(node.value, Truth::False);
        assert_eq!(either.decisive(&node.json).0.otherwise, Response::Fail);
        let node = at(&either, Some(standing(false, false, &[Fact::Succeeded])));
        assert_eq!(node.value, Truth::True);
        assert_eq!(either.decisive(&node.json).0.otherwise, Response::Skip);
    }
}
