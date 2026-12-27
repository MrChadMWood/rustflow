//! Condition evaluation (AU-06 part a): a trigger of the project file
//! (`triggers:`, PC-11) is an automation row of kind `condition` whose
//! `when` is a small expression over stored evidence, evaluated without
//! user code.
//!
//! - Predicates: `{run: FLOW, is: succeeded | failed | finished}` and, for
//!   unpartitioned assets, `{asset: KEY, is: missing | updated}`.
//!   Operators: `{all: [...]}`, `{any: [...]}`, `{not: E}`.
//! - Three values: true, false and unknown, combined as Kleene logic. An
//!   absent subject (a watched flow that is not registered) or one this
//!   part cannot judge (a partitioned asset) is unknown, and unknown never
//!   requests work.
//! - One cut: one evaluation reads in one transaction and records the cut
//!   (database time and the newest evidence per subject).
//! - The run predicate (at most one, at the root or directly under a root
//!   `all`) makes the trigger run-scoped: each finished run of the watched
//!   flow, created at or after the trigger's start, with a matching
//!   outcome, is one candidate, found through the anti-join of
//!   `Tx::load_finished_runs`. Its request key is
//!   [`flow_store_api::automation::run_key`] of the upstream run id, so the
//!   target runs once per upstream run. The other conjuncts gate a
//!   candidate: while they are false or unknown it waits, oldest first.
//! - Without a run predicate a true expression requests one run per
//!   distinct evidence cut (the key is the digest of the evidence), and an
//!   outstanding request of the trigger suppresses a new one (recorded
//!   `suppressed`).
//! - Deltas: `updated` means a materialization accepted after the one the
//!   trigger last acted on, kept per subject in the cursor; before the
//!   first, one accepted at or after the trigger's start. An update written
//!   by the trigger's own run (`TRIGGER:KEY`) is absorbed, never a reason
//!   to run again.
//! - Explanation: an evaluation row stores the tree with each node's value
//!   and reason. A row is recorded only when the result or the explanation
//!   changes, so polling an unchanged state adds no rows.
//!
//! Part b, predicates over mapped partition slices, waits for R32-M4-01:
//! a partition key in an expression is refused (`CONDITION_PARTITIONED`)
//! and an asset materialized by partition is unknown (`partitioned`).
//!
//! The cursor is canonical JSON `{"from_ms", "seen": {asset: [accepted_at_ms,
//! commit]}, "explained"}`; the decimal milliseconds project apply writes
//! read as `from_ms` with nothing seen.

use super::admit::{self, Member, OnFailure, Order, Policy, Stop};
use crate::project::{canonical, duration_ms, stored_values};
use crate::*;
use flow_core::tick;
use flow_store_api::automation::{run_key, sha256_hex};
use serde_json::{Map, Value as Json, json};
use std::collections::BTreeMap;

/// A `when` that is not a condition expression.
pub const CONDITION_INVALID: &str = "CONDITION_INVALID";
/// A `when` naming a partition: mapped slices are part b (R32-M4-01).
pub const CONDITION_PARTITIONED: &str = "CONDITION_PARTITIONED";
/// `rflow triggers` names no trigger.
pub const TRIGGER_NOT_FOUND: &str = "TRIGGER_NOT_FOUND";
/// `rflow triggers pause` or `resume` of a retired trigger.
pub const TRIGGER_ENDED: &str = "TRIGGER_ENDED";

/// The default and smallest `every`.
pub const DEFAULT_EVERY_MS: i64 = 30_000;
pub const MIN_EVERY_MS: i64 = 1_000;
/// How soon a run-scoped trigger looks again while its watched flow has
/// unfinished runs, at most.
pub const WATCH_MS: i64 = 1_000;
/// The default `max-backlog`.
pub const DEFAULT_MAX_BACKLOG: u32 = 16;
/// How long a trigger whose target flow is retired or missing waits.
pub const TARGET_RETRY_MS: i64 = 60_000;
/// How long a trigger that cannot be evaluated waits.
pub const FAILURE_RETRY_MS: i64 = 3_600_000;
/// Most nodes and depth of an expression.
pub const MAX_NODES: usize = 32;
pub const MAX_DEPTH: usize = 8;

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
    pub fn outcomes(self) -> &'static [RunOutcome] {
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
    Updated,
}

impl AssetIs {
    fn parse(text: &str) -> Option<Self> {
        match text {
            "missing" => Some(Self::Missing),
            "updated" => Some(Self::Updated),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Updated => "updated",
        }
    }
}

/// A condition expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expr {
    Run { flow: String, is: RunIs },
    Asset { key: String, is: AssetIs },
    All(Vec<Expr>),
    Any(Vec<Expr>),
    Not(Box<Expr>),
}

/// A refused expression: its code and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refused {
    pub code: &'static str,
    pub message: String,
}

fn invalid(message: impl Into<String>) -> Refused {
    Refused {
        code: CONDITION_INVALID,
        message: message.into(),
    }
}

/// Keys that name a partition or a mapping: part b.
const PARTITION_KEYS: &[&str] = &["partition", "partitions", "mapping", "slice", "slices"];

impl Expr {
    /// Parse and check a `when` value: the grammar, the bounds, at most one
    /// run predicate at the root or directly under a root `all`, and no
    /// partition.
    pub fn parse(value: &Json) -> std::result::Result<Self, Refused> {
        let mut nodes = 0;
        let expr = Self::node(value, 0, &mut nodes)?;
        let runs = expr.runs();
        if runs > 1 {
            return Err(invalid("a condition has at most one run predicate"));
        }
        if runs == 1 && expr.run().is_none() {
            return Err(invalid(
                "a run predicate stands at the root of when, or directly in its all",
            ));
        }
        Ok(expr)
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
                    invalid("an asset predicate is missing or updated (in-progress is not available yet)")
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

    fn runs(&self) -> usize {
        match self {
            Self::Run { .. } => 1,
            Self::Asset { .. } => 0,
            Self::All(items) | Self::Any(items) => items.iter().map(Self::runs).sum(),
            Self::Not(inner) => inner.runs(),
        }
    }

    /// The run predicate of a run-scoped condition.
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
        fn walk(expr: &Expr, out: &mut std::collections::BTreeSet<String>) {
            match expr {
                Expr::Asset { key, .. } => {
                    out.insert(key.clone());
                }
                Expr::Run { .. } => {}
                Expr::All(items) | Expr::Any(items) => {
                    items.iter().for_each(|item| walk(item, out));
                }
                Expr::Not(inner) => walk(inner, out),
            }
        }
        let mut out = std::collections::BTreeSet::new();
        walk(self, &mut out);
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

/// What the cut says of one asset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssetFact {
    /// No materialization.
    Missing,
    /// Its newest whole-asset materialization, and the run that wrote it.
    Materialized { version: Version, run: String },
    /// Materialized by partition: part b.
    Partitioned,
}

/// What the evaluation reads, besides the cursor.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Cut {
    pub assets: BTreeMap<String, AssetFact>,
    /// The run predicate's subject: `None` when the watched flow is not
    /// registered (unknown), else the candidate run, if any.
    pub candidate: Option<Option<String>>,
}

/// The trigger's cursor.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Cursor {
    /// Runs and updates from this time count.
    pub from_ms: i64,
    /// Per asset, the version the trigger last acted on.
    pub seen: BTreeMap<String, Version>,
    /// The digest of the last recorded explanation.
    pub explained: Option<String>,
}

impl Cursor {
    pub fn parse(text: &str) -> Option<Self> {
        if let Ok(from_ms) = text.parse::<i64>() {
            return Some(Self {
                from_ms,
                ..Self::default()
            });
        }
        let value: Json = serde_json::from_str(text).ok()?;
        let mut seen = BTreeMap::new();
        for (asset, version) in value.get("seen")?.as_object()? {
            let version = version.as_array().filter(|pair| pair.len() == 2)?;
            seen.insert(
                asset.clone(),
                (version[0].as_i64()?, version[1].as_str()?.to_owned()),
            );
        }
        Some(Self {
            from_ms: value.get("from_ms")?.as_i64()?,
            seen,
            explained: value
                .get("explained")
                .and_then(Json::as_str)
                .map(str::to_owned),
        })
    }

    pub fn document(&self) -> String {
        let seen: Map<String, Json> = self
            .seen
            .iter()
            .map(|(asset, (at, commit))| (asset.clone(), json!([at, commit])))
            .collect();
        canonical(&json!({
            "from_ms": self.from_ms,
            "seen": seen,
            "explained": self.explained,
        }))
    }
}

/// One node of an evaluated tree.
#[derive(Debug, Clone, PartialEq)]
pub struct Node {
    pub value: Truth,
    pub json: Json,
}

/// Evaluate `expr` over `cut` and `cursor` for trigger `name`: the pure,
/// three-valued core. Each node of the explanation carries `value` and,
/// for a predicate, `reason`.
pub fn evaluate_expr(expr: &Expr, cut: &Cut, cursor: &Cursor, name: &str) -> Node {
    let node = |value: Truth, mut json: Json| {
        json["value"] = json!(value.as_str());
        Node { value, json }
    };
    match expr {
        Expr::Run { flow, is } => {
            let base = json!({"run": flow, "is": is.as_str()});
            match &cut.candidate {
                None => node(Truth::Unknown, with(base, "reason", "flow_not_registered")),
                Some(None) => node(Truth::False, with(base, "reason", "no_finished_run")),
                Some(Some(run)) => {
                    let mut json = with(base, "reason", is.as_str());
                    json["candidate"] = json!(run);
                    node(Truth::True, json)
                }
            }
        }
        Expr::Asset { key, is } => {
            let base = json!({"asset": key, "is": is.as_str()});
            let fact = cut.assets.get(key).unwrap_or(&AssetFact::Missing);
            let (value, reason, version) = match (is, fact) {
                (_, AssetFact::Partitioned) => (Truth::Unknown, "partitioned", None),
                (AssetIs::Missing, AssetFact::Missing) => (Truth::True, "no_materialization", None),
                (AssetIs::Missing, AssetFact::Materialized { version, .. }) => {
                    (Truth::False, "materialized", Some(version))
                }
                (AssetIs::Updated, AssetFact::Missing) => {
                    (Truth::False, "no_materialization", None)
                }
                (AssetIs::Updated, AssetFact::Materialized { version, run }) => {
                    let reason = if own_run(name, run) {
                        "own_run"
                    } else if updated(cursor, key, version) {
                        "updated"
                    } else {
                        "not_updated"
                    };
                    let value = if reason == "updated" {
                        Truth::True
                    } else {
                        Truth::False
                    };
                    (value, reason, Some(version))
                }
            };
            let mut json = with(base, "reason", reason);
            if let Some((at, commit)) = version {
                json["version"] = json!([at, commit]);
            }
            node(value, json)
        }
        Expr::All(items) | Expr::Any(items) => {
            let all = matches!(expr, Expr::All(_));
            let children: Vec<Node> = items
                .iter()
                .map(|item| evaluate_expr(item, cut, cursor, name))
                .collect();
            let (decisive, other) = if all {
                (Truth::False, Truth::True)
            } else {
                (Truth::True, Truth::False)
            };
            let value = if children.iter().any(|child| child.value == decisive) {
                decisive
            } else if children.iter().any(|child| child.value == Truth::Unknown) {
                Truth::Unknown
            } else {
                other
            };
            let op = if all { "all" } else { "any" };
            node(
                value,
                json!({op: children.into_iter().map(|child| child.json).collect::<Vec<_>>()}),
            )
        }
        Expr::Not(inner) => {
            let child = evaluate_expr(inner, cut, cursor, name);
            node(child.value.not(), json!({"not": child.json}))
        }
    }
}

fn with(mut json: Json, key: &str, value: &str) -> Json {
    json[key] = json!(value);
    json
}

/// A run this trigger requested: `TRIGGER:KEY`.
fn own_run(name: &str, run: &str) -> bool {
    run.strip_prefix(name)
        .is_some_and(|rest| rest.starts_with(':'))
}

/// Whether `version` of `asset` is newer than the one the trigger last
/// acted on (or, before the first, accepted at or after its start).
fn updated(cursor: &Cursor, asset: &str, version: &Version) -> bool {
    match cursor.seen.get(asset) {
        Some(seen) => version > seen,
        None => version.0 >= cursor.from_ms,
    }
}

/// Mark the `updated` subjects of `expr` that are true in `cut` as acted
/// on, and absorb updates the trigger's own runs wrote.
fn consume(cursor: &mut Cursor, expr: &Expr, cut: &Cut, name: &str, acted: bool) {
    for key in expr.assets() {
        if let Some(AssetFact::Materialized { version, run }) = cut.assets.get(&key)
            && (acted || own_run(name, run))
            && cursor.seen.get(&key).is_none_or(|seen| version > seen)
            && (acted || version.0 >= cursor.from_ms || cursor.seen.contains_key(&key))
        {
            cursor.seen.insert(key, version.clone());
        }
    }
}

/// A stored trigger definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Definition {
    pub when: Expr,
    pub every_ms: i64,
    pub max_backlog: u32,
}

/// Read a trigger definition document.
pub fn definition(document: &str) -> std::result::Result<Definition, String> {
    let values = stored_values(document).ok_or("the definition is not a value document")?;
    let get = |path: &str| {
        values
            .iter()
            .find(|value| value.path == path)
            .map(|value| &value.value)
            .filter(|value| !value.is_null())
    };
    let when = Expr::parse(get("when").ok_or("a trigger has a when")?)
        .map_err(|refused| refused.message)?;
    let every_ms = match get("every").and_then(Json::as_str) {
        None => DEFAULT_EVERY_MS,
        Some(text) => duration_ms(text)
            .flatten()
            .filter(|ms| *ms >= MIN_EVERY_MS)
            .ok_or("every must be a duration of at least 1s")?,
    };
    let max_backlog = match get("max-backlog") {
        None => DEFAULT_MAX_BACKLOG,
        Some(value) => value
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .filter(|n| *n >= 1)
            .ok_or("max-backlog must be a positive integer")?,
    };
    Ok(Definition {
        when,
        every_ms,
        max_backlog,
    })
}

/// Check a trigger's `when` at plan time: the expression, and no run
/// predicate on its own target flow (a run of the target would request
/// the next).
pub fn check(when: &Json, target: &str) -> std::result::Result<Expr, Refused> {
    let expr = Expr::parse(when)?;
    if expr.run().is_some_and(|(flow, _)| flow == target) {
        return Err(invalid(format!(
            "the trigger targets flow {target} and waits for a run of it; \
             each run would request the next"
        )));
    }
    Ok(expr)
}

/// The run context of a request (section 2.2 of the design).
fn context(name: &str, key: &str, upstream: Option<&FinishedRun>) -> String {
    let mut document = json!({
        "automation": name,
        "kind": "condition",
        "key": key,
    });
    match upstream {
        Some(run) => {
            document["upstream"] = json!({
                "run": run.run.run,
                "flow": run.run.flow,
                "outcome": run.outcome.as_str(),
                "finished_at": tick::rfc3339(run.finished_at_ms.div_euclid(1000)),
            });
        }
        None => document["evidence"] = json!(key),
    }
    // Bounded fields only: names, keys of at most 128 bytes and a time.
    crate::context_document(&document).expect("a condition context is a small object")
}

/// The evidence of the asset subjects, for the cut and the key.
fn evidence(cut: &Cut) -> Json {
    let assets: Map<String, Json> = cut
        .assets
        .iter()
        .map(|(asset, fact)| {
            let value = match fact {
                AssetFact::Missing => Json::Null,
                AssetFact::Materialized {
                    version: (at, commit),
                    ..
                } => json!([at, commit]),
                AssetFact::Partitioned => json!("partitioned"),
            };
            (asset.clone(), value)
        })
        .collect();
    Json::Object(assets)
}

fn read_cut<T: Tx>(tx: &mut T, expr: &Expr) -> Result<Cut> {
    let mut cut = Cut::default();
    for asset in expr.assets() {
        let fact = match tx.load_latest_materialization(&asset)? {
            None => AssetFact::Missing,
            Some(row) if row.partition.is_some() => AssetFact::Partitioned,
            Some(row) => AssetFact::Materialized {
                version: (row.accepted_at_ms, row.commit),
                run: row.run,
            },
        };
        cut.assets.insert(asset, fact);
    }
    Ok(cut)
}

/// Evaluate the locked, due, active trigger `row` at `now_ms`, admitting
/// at most `items` requests.
pub(crate) fn evaluate<T: Tx>(
    tx: &mut T,
    row: &AutomationRow,
    now_ms: i64,
    items: u32,
) -> Result<super::schedule::Step> {
    let name = row.name.as_str();
    let flow = row
        .flow
        .clone()
        .ok_or_else(|| StoreError::Corrupt(format!("trigger {name} without a flow")))?;
    let parsed = definition(&row.document);
    let backlog = parsed
        .as_ref()
        .map_or(DEFAULT_MAX_BACKLOG, |d| d.max_backlog);
    let stored_cursor = match row.cursor.as_deref() {
        None => Some(Cursor {
            from_ms: row.changed_at_ms,
            ..Cursor::default()
        }),
        Some(text) => Cursor::parse(text),
    };
    let (mutations, standing) = admit::track(tx, name, now_ms, backlog, None)?;
    let mut next = row.clone();
    next.last_evaluated_at_ms = Some(now_ms);
    let finish = |mut mutations: Vec<Mutation>,
                  mut next: AutomationRow,
                  mut cursor: Option<Cursor>,
                  result: EvaluationResult,
                  explanation: Json,
                  cut: Json,
                  requests: Vec<AutomationRequestRow>| {
        let explanation = canonical(&explanation);
        let digest = sha256_hex(format!("{}\0{explanation}", result.as_str()).as_bytes());
        let recorded = stored_cursor
            .as_ref()
            .and_then(|cursor| cursor.explained.as_deref())
            != Some(digest.as_str())
            || !requests.is_empty();
        if let Some(cursor) = cursor.as_mut() {
            cursor.explained = Some(digest);
            let document = cursor.document();
            if row.cursor.as_deref() != Some(document.as_str()) {
                next.cursor = Some(document);
                next.revision = row.revision + 1;
            }
        }
        let requested = requests
            .iter()
            .filter(|request| request.state == RequestState::Pending)
            .count() as u32;
        if recorded {
            next.evaluation = row.evaluation + 1;
            mutations.push(Mutation::InsertEvaluation(AutomationEvaluationRow {
                automation: name.to_owned(),
                evaluation: next.evaluation,
                at_ms: now_ms,
                result,
                revision_before: row.revision,
                revision_after: next.revision,
                requests: requests.len() as i64,
                cut: Some(cut.to_string()),
                explanation,
                run: None,
            }));
        }
        next.last_result = Some(result);
        mutations.extend(requests.into_iter().map(Mutation::InsertRequest));
        mutations.push(Mutation::UpdateAutomation {
            expect_revision: row.revision,
            expect_evaluation: row.evaluation,
            row: next,
        });
        super::schedule::Step {
            mutations,
            result: Some(result),
            requested,
        }
    };
    let base_cut = json!({"at_ms": now_ms});
    let (definition, cursor) = match (parsed, stored_cursor.clone()) {
        (Ok(definition), Some(cursor)) => (definition, cursor),
        (parsed, cursor) => {
            let why = parsed
                .err()
                .unwrap_or_else(|| "the cursor is malformed".into());
            next.due_at_ms = Some(now_ms + FAILURE_RETRY_MS);
            return Ok(finish(
                mutations,
                next,
                cursor,
                EvaluationResult::Failed,
                json!({"failed": why}),
                base_cut,
                Vec::new(),
            ));
        }
    };
    let target = match tx.load_flow(&flow)? {
        None => Some(EvaluationResult::TargetMissing),
        Some(flow) if flow.state == FlowState::Retired => Some(EvaluationResult::TargetRetired),
        Some(_) => None,
    };
    if let Some(result) = target {
        next.due_at_ms = Some(now_ms + TARGET_RETRY_MS);
        return Ok(finish(
            mutations,
            next,
            Some(cursor),
            result,
            json!({"target": flow}),
            base_cut,
            Vec::new(),
        ));
    }
    let expr = &definition.when;
    let mut cut = read_cut(tx, expr)?;
    let mut cursor = cursor;
    let mut due_ms = now_ms + definition.every_ms;
    let mut explanation = json!({});
    let mut members: Vec<(Member, Cursor)> = Vec::new();
    let mut result = EvaluationResult::NoAction;
    match expr.run() {
        Some((watched, is)) => {
            let registered = tx.load_flow(watched)?.is_some();
            let room = backlog.saturating_sub(standing.outstanding);
            let candidates = if !registered {
                cut.candidate = None;
                Vec::new()
            } else if room == 0 {
                explanation["suppressed"] = json!("max_backlog");
                cut.candidate = Some(None);
                Vec::new()
            } else {
                tx.load_finished_runs(
                    watched,
                    name,
                    cursor.from_ms,
                    is.outcomes(),
                    None,
                    room.min(items.max(1)),
                )?
            };
            let full = candidates.len() as u32 == room.min(items.max(1)) && room > 0;
            if candidates.is_empty() {
                if registered && room > 0 {
                    cut.candidate = Some(None);
                }
                let node = evaluate_expr(expr, &cut, &cursor, name);
                explanation["tree"] = node.json;
            }
            let mut waiting = None;
            for candidate in &candidates {
                cut.candidate = Some(Some(candidate.run.run.clone()));
                let node = evaluate_expr(expr, &cut, &cursor, name);
                if node.value != Truth::True {
                    // The oldest candidate waits for its gates.
                    explanation["tree"] = node.json;
                    waiting = Some(candidate.run.run.clone());
                    break;
                }
                let key = run_key(&candidate.run.run);
                let mut after = cursor.clone();
                consume(&mut after, expr, &cut, name, true);
                members.push((
                    Member {
                        key: key.clone(),
                        flow: flow.clone(),
                        context: context(name, &key, Some(candidate)),
                        ordinal: None,
                        skip: None,
                    },
                    after.clone(),
                ));
                cursor = after;
                explanation["tree"] = node.json;
            }
            if let Some(run) = waiting {
                explanation["waiting"] = json!(run);
            }
            if full && members.len() == candidates.len() {
                // More may be waiting: look again at once.
                due_ms = now_ms;
            } else if tx.load_flow_usage(watched)?.unfinished_runs > 0 {
                due_ms = due_ms.min(now_ms + WATCH_MS);
            }
        }
        None => {
            let node = evaluate_expr(expr, &cut, &cursor, name);
            let value = node.value;
            explanation["tree"] = node.json;
            if value == Truth::True {
                if standing.outstanding > 0 {
                    explanation["suppressed"] = json!("in_flight");
                } else {
                    let key = sha256_hex(canonical(&evidence(&cut)).as_bytes());
                    if tx.load_request(name, &key)?.is_some() {
                        explanation["recorded"] = json!(key);
                    } else {
                        let mut after = cursor.clone();
                        consume(&mut after, expr, &cut, name, true);
                        members.push((
                            Member {
                                key: key.clone(),
                                flow: flow.clone(),
                                context: context(name, &key, None),
                                ordinal: None,
                                skip: None,
                            },
                            after,
                        ));
                    }
                }
            }
        }
    }
    // Admission: bounded by `max-backlog`.
    let policy = Policy {
        order: Order::Any,
        on_failure: OnFailure::Wait,
        batch: items.max(1),
        max_outstanding: if expr.run().is_some() { backlog } else { 1 },
    };
    let cursors: Vec<Cursor> = members.iter().map(|(_, after)| after.clone()).collect();
    let admitted = admit::admit::<std::convert::Infallible>(
        name,
        row.evaluation + 1,
        now_ms,
        &policy,
        standing,
        members.into_iter().map(|(member, _)| Ok(member)),
    )
    .unwrap_or_else(|never| match never {});
    let taken = admitted.requests.len();
    if taken > 0 {
        cursor = cursors[taken - 1].clone();
        result = EvaluationResult::Requested;
    } else if matches!(admitted.stopped, Some(Stop::Backlog)) {
        explanation["suppressed"] = json!("max_backlog");
    }
    if explanation.get("suppressed").is_some() && taken == 0 {
        result = EvaluationResult::BacklogFull;
    }
    // Updates the trigger's own runs wrote are absorbed.
    consume(&mut cursor, expr, &cut, name, false);
    explanation["requested"] = json!(
        admitted
            .requests
            .iter()
            .map(|request| request.key.clone())
            .collect::<Vec<_>>()
    );
    next.due_at_ms = Some(due_ms);
    let cut_json = json!({"at_ms": now_ms, "assets": evidence(&cut)});
    Ok(finish(
        mutations,
        next,
        Some(cursor),
        result,
        explanation,
        cut_json,
        admitted.requests,
    ))
}

/// How `rflow triggers resume` treats what happened while the trigger was
/// paused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resume {
    /// Runs and updates from while it was paused count, the latest once:
    /// only the newest finished run of the watched flow (and the runs
    /// created after it) is a candidate, and asset updates count as one.
    Latest,
    /// Every run and update from while it was paused counts.
    All,
    /// Nothing from while it was paused counts.
    None,
}

impl Resume {
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "latest" => Some(Self::Latest),
            "all" => Some(Self::All),
            "none" => Some(Self::None),
            _ => None,
        }
    }
}

impl<S: Store> Engine<S> {
    /// Pause trigger `name`: it is not evaluated until resumed. A paused
    /// trigger is returned unchanged.
    pub fn pause_trigger(&mut self, name: &str) -> Result<AutomationRow> {
        self.change_trigger(name, |_, row, now_ms| {
            if row.state == AutomationState::Paused {
                return Ok(false);
            }
            row.state = AutomationState::Paused;
            row.due_at_ms = None;
            row.paused_at_ms = Some(now_ms);
            Ok(true)
        })
    }

    /// Resume trigger `name`, due at once; `resume` says what counts of
    /// what happened while it was paused. An active trigger is returned
    /// unchanged.
    pub fn resume_trigger(&mut self, name: &str, resume: Resume) -> Result<AutomationRow> {
        self.change_trigger(name, |tx, row, now_ms| {
            if row.state == AutomationState::Active {
                return Ok(false);
            }
            let definition = definition(&row.document).ok();
            let cursor = row.cursor.as_deref().and_then(Cursor::parse);
            if let (Some(definition), Some(mut cursor)) = (definition, cursor) {
                let paused_at = row.paused_at_ms.unwrap_or(now_ms);
                match resume {
                    Resume::All => {}
                    Resume::None => {
                        cursor.from_ms = cursor.from_ms.max(now_ms);
                        let cut = read_cut(tx, &definition.when)?;
                        for (asset, fact) in cut.assets {
                            if let AssetFact::Materialized { version, .. } = fact {
                                cursor.seen.insert(asset, version);
                            }
                        }
                    }
                    Resume::Latest => {
                        if let Some((watched, is)) = definition.when.run() {
                            let latest = latest_since(tx, watched, name, &cursor, paused_at, is)?;
                            if let Some(created) = latest {
                                cursor.from_ms = cursor.from_ms.max(created);
                            }
                        }
                    }
                }
                let document = cursor.document();
                if row.cursor.as_deref() != Some(document.as_str()) {
                    row.cursor = Some(document);
                    row.revision += 1;
                }
            }
            row.state = AutomationState::Active;
            row.due_at_ms = Some(now_ms);
            row.paused_at_ms = None;
            Ok(true)
        })
    }

    fn change_trigger(
        &mut self,
        name: &str,
        change: impl FnOnce(&mut S::Tx<'_>, &mut AutomationRow, i64) -> Result<bool>,
    ) -> Result<AutomationRow> {
        require(valid_key(name))?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let stored = tx
            .load_automation(name)?
            .filter(|row| row.kind == AutomationKind::Condition)
            .ok_or_else(|| {
                project::refusal(TRIGGER_NOT_FOUND, format!("no trigger named {name}"))
            })?;
        if stored.state.ended() {
            return Err(project::refusal(
                TRIGGER_ENDED,
                format!("trigger {name} is {}", stored.state.as_str()),
            ));
        }
        let mut row = stored.clone();
        if !change(&mut tx, &mut row, now_ms)? {
            return Ok(stored);
        }
        row.changed_at_ms = now_ms;
        tx.apply(vec![Mutation::UpdateAutomation {
            expect_revision: stored.revision,
            expect_evaluation: stored.evaluation,
            row: row.clone(),
        }])?;
        committed(tx)?;
        Ok(row)
    }
}

/// The creation time of the newest run of `watched` that finished as `is`
/// asks while the trigger was paused (created at or after its start and
/// not yet requested), if any. Pages through the candidates.
fn latest_since<T: Tx>(
    tx: &mut T,
    watched: &str,
    name: &str,
    cursor: &Cursor,
    paused_at: i64,
    is: RunIs,
) -> Result<Option<i64>> {
    let mut after: Option<String> = None;
    let mut latest: Option<i64> = None;
    loop {
        let page = tx.load_finished_runs(
            watched,
            name,
            cursor.from_ms,
            is.outcomes(),
            after.as_deref(),
            MAX_DISCOVERY_PAGE,
        )?;
        for run in &page {
            if run.finished_at_ms >= paused_at {
                latest = latest.max(Some(run.run.created_at_ms));
            }
        }
        if page.len() < MAX_DISCOVERY_PAGE as usize {
            return Ok(latest);
        }
        after = page.last().map(|run| run.run.run.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(value: Json) -> Expr {
        Expr::parse(&value).unwrap()
    }

    fn refused(value: Json) -> &'static str {
        Expr::parse(&value).unwrap_err().code
    }

    fn version(at: i64, commit: &str) -> Version {
        (at, commit.to_owned())
    }

    fn materialized(at: i64, commit: &str, run: &str) -> AssetFact {
        AssetFact::Materialized {
            version: version(at, commit),
            run: run.to_owned(),
        }
    }

    fn cut(candidate: Option<Option<&str>>, assets: &[(&str, AssetFact)]) -> Cut {
        Cut {
            assets: assets
                .iter()
                .map(|(key, fact)| ((*key).to_owned(), fact.clone()))
                .collect(),
            candidate: candidate.map(|run| run.map(str::to_owned)),
        }
    }

    fn cursor(from_ms: i64, seen: &[(&str, Version)]) -> Cursor {
        Cursor {
            from_ms,
            seen: seen
                .iter()
                .map(|(key, version)| ((*key).to_owned(), version.clone()))
                .collect(),
            explained: None,
        }
    }

    #[test]
    fn the_grammar_and_its_refusals() {
        assert_eq!(
            parse(json!({"run": "extract", "is": "succeeded"})),
            Expr::Run {
                flow: "extract".into(),
                is: RunIs::Succeeded
            }
        );
        let gated = parse(json!({"all": [
            {"run": "extract", "is": "finished"},
            {"not": {"asset": "sales:orders", "is": "missing"}},
            {"any": [{"asset": "sales:b", "is": "updated"}, {"asset": "sales:a", "is": "updated"}]},
        ]}));
        assert_eq!(gated.run(), Some(("extract", RunIs::Finished)));
        assert_eq!(gated.assets(), ["sales:a", "sales:b", "sales:orders"]);
        let cases = [
            (json!({"run": "x", "is": "started"}), CONDITION_INVALID),
            (
                json!({"asset": "a", "is": "in-progress"}),
                CONDITION_INVALID,
            ),
            (
                json!({"asset": "a", "is": "updated", "extra": 1}),
                CONDITION_INVALID,
            ),
            (json!({"all": []}), CONDITION_INVALID),
            (json!("run x"), CONDITION_INVALID),
            (
                json!({"all": [{"run": "x", "is": "failed"}, {"run": "y", "is": "failed"}]}),
                CONDITION_INVALID,
            ),
            (
                json!({"not": {"run": "x", "is": "failed"}}),
                CONDITION_INVALID,
            ),
            (
                json!({"any": [{"run": "x", "is": "failed"}]}),
                CONDITION_INVALID,
            ),
            (
                json!({"asset": "a", "is": "updated", "partition": "2026-12-01"}),
                CONDITION_PARTITIONED,
            ),
            (
                json!({"all": [{"asset": "a", "is": "missing", "partitions": "latest"}]}),
                CONDITION_PARTITIONED,
            ),
        ];
        for (value, code) in cases {
            assert_eq!(refused(value.clone()), code, "{value}");
        }
        let mut deep = json!({"asset": "a", "is": "missing"});
        for _ in 0..MAX_DEPTH {
            deep = json!({"not": deep});
        }
        assert_eq!(refused(deep), CONDITION_INVALID);
        let wide: Vec<Json> = (0..MAX_NODES)
            .map(|n| json!({"asset": format!("a{n}"), "is": "missing"}))
            .collect();
        assert_eq!(refused(json!({"any": wide})), CONDITION_INVALID);
        assert_eq!(
            check(&json!({"run": "load", "is": "succeeded"}), "load")
                .unwrap_err()
                .code,
            CONDITION_INVALID
        );
    }

    #[test]
    fn three_valued_operators_follow_kleene_logic() {
        let t = json!({"asset": "t", "is": "missing"});
        let f = json!({"asset": "f", "is": "missing"});
        let u = json!({"asset": "u", "is": "missing"});
        let c = cut(
            Some(None),
            &[
                ("t", AssetFact::Missing),
                ("f", materialized(1, "c1", "r")),
                ("u", AssetFact::Partitioned),
            ],
        );
        let at = cursor(0, &[]);
        let value = |expr: Json| evaluate_expr(&parse(expr), &c, &at, "trig").value;
        use Truth::*;
        let table = [
            (json!({"all": [t, t]}), True),
            (json!({"all": [t, f]}), False),
            (json!({"all": [t, u]}), Unknown),
            (json!({"all": [f, u]}), False),
            (json!({"any": [f, f]}), False),
            (json!({"any": [f, u]}), Unknown),
            (json!({"any": [t, u]}), True),
            (json!({"not": u}), Unknown),
            (json!({"not": f}), True),
            (json!({"not": t}), False),
            (json!({"not": {"all": [t, u]}}), Unknown),
        ];
        for (expr, want) in table {
            assert_eq!(value(expr.clone()), want, "{expr}");
        }
    }

    #[test]
    fn predicates_give_their_value_and_reason() {
        let reason = |expr: Json, c: &Cut, at: &Cursor| {
            let node = evaluate_expr(&parse(expr), c, at, "trig");
            (node.value, node.json["reason"].as_str().unwrap().to_owned())
        };
        let run = json!({"run": "extract", "is": "succeeded"});
        let start = cursor(100, &[]);
        use Truth::*;
        assert_eq!(
            reason(run.clone(), &cut(None, &[]), &start),
            (Unknown, "flow_not_registered".into())
        );
        assert_eq!(
            reason(run.clone(), &cut(Some(None), &[]), &start),
            (False, "no_finished_run".into())
        );
        assert_eq!(
            reason(run, &cut(Some(Some("a1")), &[]), &start),
            (True, "succeeded".into())
        );
        let updated = json!({"asset": "x", "is": "updated"});
        let missing = json!({"asset": "x", "is": "missing"});
        let cases = [
            (
                &updated,
                AssetFact::Missing,
                &start,
                (False, "no_materialization"),
            ),
            (
                &updated,
                materialized(99, "c0", "r"),
                &start,
                (False, "not_updated"),
            ),
            (
                &updated,
                materialized(100, "c1", "r"),
                &start,
                (True, "updated"),
            ),
            (
                &updated,
                materialized(150, "c2", "trig:k"),
                &start,
                (False, "own_run"),
            ),
            (
                &updated,
                AssetFact::Partitioned,
                &start,
                (Unknown, "partitioned"),
            ),
            (
                &missing,
                AssetFact::Missing,
                &start,
                (True, "no_materialization"),
            ),
            (
                &missing,
                materialized(1, "c", "r"),
                &start,
                (False, "materialized"),
            ),
            (
                &missing,
                AssetFact::Partitioned,
                &start,
                (Unknown, "partitioned"),
            ),
        ];
        for (expr, fact, at, (value, why)) in cases {
            let c = cut(Some(None), &[("x", fact.clone())]);
            assert_eq!(
                reason(expr.clone(), &c, at),
                (value, why.to_owned()),
                "{expr} {fact:?}"
            );
        }
        // Deltas are per subject: after acting on (100, c1), only a newer
        // version is an update; a run named like another trigger is not own.
        let acted = cursor(100, &[("x", version(100, "c1"))]);
        let same = cut(Some(None), &[("x", materialized(100, "c1", "r"))]);
        assert_eq!(reason(updated.clone(), &same, &acted).0, False);
        let newer = cut(Some(None), &[("x", materialized(100, "c2", "trigger:k"))]);
        assert_eq!(reason(updated, &newer, &acted).0, True);
    }

    #[test]
    fn consuming_moves_only_the_updated_subjects_and_absorbs_own_runs() {
        let expr = parse(json!({"any": [
            {"asset": "x", "is": "updated"},
            {"asset": "y", "is": "updated"},
        ]}));
        let c = cut(
            Some(None),
            &[
                ("x", materialized(200, "c2", "r")),
                ("y", materialized(50, "c0", "r")),
            ],
        );
        let mut at = cursor(100, &[]);
        consume(&mut at, &expr, &c, "trig", true);
        assert_eq!(at.seen.len(), 2, "acting records the cut of every subject");
        let mut at = cursor(100, &[]);
        let own = cut(Some(None), &[("x", materialized(300, "c3", "trig:k"))]);
        consume(&mut at, &expr, &own, "trig", false);
        assert_eq!(at.seen["x"], version(300, "c3"));
        let other = cut(Some(None), &[("x", materialized(300, "c3", "r"))]);
        let mut at = cursor(100, &[]);
        consume(&mut at, &expr, &other, "trig", false);
        assert!(at.seen.is_empty(), "another run's update stays an update");
    }

    #[test]
    fn cursors_round_trip_and_read_the_applied_start() {
        assert_eq!(Cursor::parse("1700"), Some(cursor(1700, &[])));
        let mut at = cursor(5, &[("sales:orders", version(7, "c"))]);
        at.explained = Some("d".into());
        assert_eq!(Cursor::parse(&at.document()), Some(at));
        assert_eq!(Cursor::parse("{}"), None);
    }

    #[test]
    fn the_longest_run_id_has_a_key_that_fits() {
        let long = "r".repeat(128);
        let key = run_key(&long);
        assert_eq!(key.len(), 64);
        assert!(valid_key(&format!("{}:{key}", "t".repeat(63))));
        assert_eq!(run_key("a1"), "a1");
    }
}
