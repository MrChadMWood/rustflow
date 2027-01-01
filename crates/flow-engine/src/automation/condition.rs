//! Condition evaluation: a trigger of the project file
//! (`triggers:`) is an automation row of kind `condition` whose
//! `when` is a small expression over stored evidence, evaluated without
//! user code.
//!
//! - The grammar, the three-valued evaluation and the explanation are the
//!   evidence kernel's ([`crate::evidence`]); this module keeps the
//!   trigger's rules: where a run predicate stands, the cursor, the
//!   candidates and admission.
//! - Predicates: `{run: FLOW, is: succeeded | failed | finished}`,
//!   `{asset: KEY, is: missing | updated | materialized | checked | stale |
//!   in-progress}`, `{deps: KEY, any | all: PREDICATE}` and `{consumer:
//!   NAME, is: pending}` (the consumer has versions it has not
//!   consumed, so a load starts for a backlog even when the newest poll was
//!   empty; its evidence is the generation, the pending count and the
//!   oldest pending version). `checked` reads
//!   the check results of the newest materialization's own commit.
//!   Operators: `{all: [...]}`, `{any: [...]}`, `{not: E}`.
//! - Three values: true, false and unknown, combined as Kleene logic. An
//!   absent subject (a watched flow that is not registered) or one that
//!   cannot be judged is unknown, and unknown never requests work.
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
//! Part b, predicates over partition slices: a
//! trigger without a run predicate whose subjects are bound to a partition
//! domain is evaluated per candidate slice ([`super::slice_condition`]
//! reads them). Each true candidate requests one run whose
//! `context.partitions` selects it, keyed by the digest of the
//! slice and the evidence read for it, so polling the same evidence never
//! requests twice and a slice whose run failed is not requested again
//! until its evidence changes. A true candidate with an open request of
//! the trigger is `suppressed: in_flight`. `updated` of a slice is a
//! current record accepted at or after the trigger's start that its own
//! runs did not write. The stored explanation counts the candidates per
//! value and leaf reason and keeps the first 16 of each value with their
//! tree; the cut names the domain revision. A run-scoped trigger reads
//! whole assets: `partitions:` and `deps` are refused there, and a leaf on
//! an asset materialized by partition is unknown (`partitioned`).
//!
//! The cursor is canonical JSON `{"from_ms", "seen": {asset: [accepted_at_ms,
//! commit]}, "explained"}`; the decimal milliseconds project apply writes
//! read as `from_ms` with nothing seen.

use super::admit::{self, Member, OnFailure, Order, Policy, Stop};
use super::slice_condition::{DEFAULT_MAX_CANDIDATES, Prefetch, SliceCut};
use crate::evidence::{self, Delta, Deltas, Subjects, invalid};
pub use crate::evidence::{
    AssetEvidence, AssetIs, CONDITION_INVALID, Checks, ConsumerEvidence, Expr, MAX_DEPTH,
    MAX_NODES, Node, Refused, RunIs, Scope, Truth, Version,
};
use crate::project::{canonical, duration_ms, stored_values};
use crate::*;
use flow_core::tick;
use flow_store_api::automation::{run_key, sha256_hex};
use flow_store_api::partitions::Coverage;
use serde_json::{Map, Value as Json, json};
use std::collections::BTreeMap;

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

/// What one evaluation reads besides the cursor: the evidence kernel's
/// subjects.
pub type Cut = Subjects;

/// The trigger's `when`: the kernel's grammar, with at most one run
/// predicate, at the root or directly under a root `all`.
pub fn parse_when(value: &Json) -> std::result::Result<Expr, Refused> {
    let expr = Expr::parse(value)?;
    let runs = expr.runs();
    if runs > 1 {
        return Err(invalid("a condition has at most one run predicate"));
    }
    if runs == 1 && expr.run().is_none() {
        return Err(invalid(
            "a run predicate stands at the root of when, or directly in its all",
        ));
    }
    if runs == 1 && (expr.scope().is_some() || !expr.deps().is_empty()) {
        return Err(invalid(
            "a run-scoped trigger reads whole assets: partitions and deps are for a condition \
             without a run predicate",
        ));
    }
    Ok(expr)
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

/// The cursor of trigger `name`, as the kernel's [`Deltas`].
struct Since<'a> {
    cursor: &'a Cursor,
    name: &'a str,
}

impl Deltas for Since<'_> {
    fn updated(&self, asset: &str, version: &Version, run: &str) -> Option<Delta> {
        Some(if own_run(self.name, run) {
            Delta::OwnRun
        } else if updated(self.cursor, asset, version) {
            Delta::Updated
        } else {
            Delta::NotUpdated
        })
    }

    fn slice_updated(&self, _: &str, version: &Version, run: &str) -> Option<Delta> {
        Some(if own_run(self.name, run) {
            Delta::OwnRun
        } else if version.0 >= self.cursor.from_ms {
            Delta::Updated
        } else {
            Delta::NotUpdated
        })
    }
}

/// Evaluate `expr` over `cut` and `cursor` for trigger `name` with the
/// evidence kernel ([`crate::evidence::evaluate`]). Each node of the
/// explanation carries `value` and, for a predicate, `reason`.
pub fn evaluate_expr(expr: &Expr, cut: &Cut, cursor: &Cursor, name: &str) -> Node {
    evidence::evaluate(expr, cut, &Since { cursor, name })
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
        if let Some(AssetEvidence::Materialized { version, run, .. }) = cut.assets.get(&key)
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
    /// Most candidate slices one evaluation reads.
    pub max_candidates: u32,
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
    let when = parse_when(get("when").ok_or("a trigger has a when")?)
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
    let max_candidates = match get("max-candidates") {
        None => DEFAULT_MAX_CANDIDATES,
        Some(value) => value
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .filter(|n| (1..=DEFAULT_MAX_CANDIDATES).contains(n))
            .ok_or("max-candidates must be an integer from 1 to 256")?,
    };
    Ok(Definition {
        when,
        every_ms,
        max_backlog,
        max_candidates,
    })
}

/// Check a trigger's `when` at plan time: the expression, and no run
/// predicate on its own target flow (a run of the target would request
/// the next).
pub fn check(when: &Json, target: &str) -> std::result::Result<Expr, Refused> {
    let expr = parse_when(when)?;
    if expr.run().is_some_and(|(flow, _)| flow == target) {
        return Err(invalid(format!(
            "the trigger targets flow {target} and waits for a run of it; \
             each run would request the next"
        )));
    }
    Ok(expr)
}

/// Check a trigger's slices at plan time against the project's flows
/// (`flows`: each declared flow's plan): its subjects bound to partition
/// domains are bound to one, a domain other than time needs a
/// `partitions:` scope, the trigger's flow `target` selects that domain,
/// and each `deps` subject is materialized by a task of `target`. A
/// run-scoped trigger reads no partitioned asset. Subjects no declared
/// flow binds are judged at evaluation.
pub fn check_slices(
    expr: &Expr,
    target: &str,
    flows: &[(&str, &crate::plan::PlanSpec)],
) -> std::result::Result<(), Refused> {
    let mut bound: BTreeMap<String, (String, &crate::partition::DomainSpec)> = BTreeMap::new();
    for subject in expr.assets().into_iter().chain(expr.deps()) {
        for (_, plan) in flows {
            if let Some(binding) = plan.partitions.assets.get(&subject)
                && let Some(spec) = plan.partitions.domains.get(&binding.domain)
            {
                bound.insert(subject.clone(), (binding.domain.clone(), spec));
                break;
            }
        }
    }
    let Some((domain, spec)) = bound.values().next().cloned() else {
        return Ok(());
    };
    if expr.run().is_some() {
        let subject = bound.keys().next().expect("one bound subject");
        return Err(invalid(format!(
            "a run-scoped trigger reads whole assets; {subject} is partitioned by {domain}"
        )));
    }
    if let Some((other, _)) = bound.values().find(|(other, _)| *other != domain) {
        return Err(invalid(format!(
            "the condition's subjects are bound to the domains {domain} and {other}; a \
             trigger evaluates the slices of one domain"
        )));
    }
    if expr.scope().is_none() && !matches!(spec, crate::partition::DomainSpec::Time(_)) {
        return Err(invalid(format!(
            "{domain} is {}: name the slices to evaluate, partitions: all, {{keys: [...]}} or \
             {{range: [FIRST, LAST]}}",
            spec.describe()
        )));
    }
    let Some((_, plan)) = flows.iter().find(|(name, _)| *name == target) else {
        return Ok(());
    };
    if !super::partitions::selecting_assets(plan).contains_key(&domain) {
        return Err(invalid(format!(
            "the trigger requests partitions of {domain}, which flow {target} does not select"
        )));
    }
    for subject in expr.deps() {
        let produced = plan
            .assets
            .values()
            .any(|assets| assets.outputs.contains_key(&subject));
        if !produced {
            return Err(invalid(format!(
                "deps {subject}: no task of flow {target} materializes it"
            )));
        }
    }
    Ok(())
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

/// One subject's evidence, for the cut and the key: what changes it is
/// what makes another request (in-progress work is not evidence).
fn fact_json(fact: &AssetEvidence) -> Json {
    match fact {
        AssetEvidence::Missing => Json::Null,
        AssetEvidence::Materialized {
            version: (at, commit),
            ..
        } => json!([at, commit]),
        AssetEvidence::Partitioned => json!("partitioned"),
        AssetEvidence::Empty {
            version: (at, commit),
            ..
        } => json!({"empty": [at, commit]}),
        AssetEvidence::Slice(slice) => json!({
            "standing": slice.standing.as_str(),
            "version": slice.version.as_ref().map(|(at, commit)| json!([at, commit])),
            "changed": slice.changed,
        }),
    }
}

/// The evidence of the asset subjects, for the cut and the key.
fn evidence(cut: &Cut) -> Json {
    let assets: Map<String, Json> = cut
        .assets
        .iter()
        .map(|(asset, fact)| (asset.clone(), fact_json(fact)))
        .collect();
    let mut out = Json::Object(assets);
    for (subject, upstream) in &cut.deps {
        let value = match upstream {
            Ok(inputs) => Json::Array(
                inputs
                    .iter()
                    .map(|(label, fact)| json!([label, fact_json(fact)]))
                    .collect(),
            ),
            Err(reason) => json!({ "unknown": reason }),
        };
        out[format!("deps:{subject}")] = value;
    }
    // A consumer's pending versions: a version landed, consumed or
    // voided changes them.
    for (name, consumer) in &cut.consumers {
        out[format!("consumer:{name}")] = match consumer {
            ConsumerEvidence::Unregistered => Json::Null,
            ConsumerEvidence::Read {
                generation,
                pending,
                oldest,
            } => json!([generation, pending, oldest]),
        };
    }
    out
}

/// Read each asset subject's newest materialization and, for a `checked`
/// subject, the checks its own commit recorded.
fn read_cut<T: Tx>(tx: &mut T, expr: &Expr) -> Result<Cut> {
    let mut cut = Cut::default();
    let checked = expr.checked_assets();
    for asset in expr.assets() {
        let fact = match tx.load_latest_materialization(&asset)? {
            None => AssetEvidence::Missing,
            Some(row) if row.partition.is_some() => AssetEvidence::Partitioned,
            // An accepted empty record satisfies no materialization
            // predicate (decision 9.3).
            Some(row) if row.coverage == Coverage::Empty => AssetEvidence::Empty {
                version: (row.accepted_at_ms, row.commit),
                run: row.run,
            },
            Some(row) => {
                let checks = if checked.contains(&asset) {
                    let (_, rows) = tx.load_asset_records(&row.commit)?;
                    Some(Checks::of(&asset, None, &rows))
                } else {
                    None
                };
                AssetEvidence::Materialized {
                    version: (row.accepted_at_ms, row.commit),
                    run: row.run,
                    checks,
                }
            }
        };
        cut.assets.insert(asset, fact);
    }
    for name in expr.consumers() {
        let evidence = match tx.load_consumer(&name)? {
            None => ConsumerEvidence::Unregistered,
            Some(row) => ConsumerEvidence::Read {
                generation: row.generation,
                pending: tx.load_consumer_counts(&name)?.pending,
                oldest: tx
                    .load_pending(&name, 1)?
                    .pop()
                    .map(|m| (m.accepted_at_ms, m.commit, m.partition)),
            },
        };
        cut.consumers.insert(name, evidence);
    }
    Ok(cut)
}

/// The run context of a request over slices: [`context`] with the
/// selection of `keys` in `domain`; `None` when it does not fit a context.
fn slice_context(name: &str, key: &str, domain: &str, keys: &[String]) -> Option<String> {
    let mut document = json!({
        "automation": name,
        "kind": "condition",
        "key": key,
        "evidence": key,
    });
    document[crate::partition::CONTEXT_FIELD] = flow_core::slices::Selections::new()
        .with(
            domain,
            flow_core::slices::Selection::keys(keys.iter().cloned()),
        )
        .to_json();
    crate::context_document(&document).ok()
}

/// The keys a request's context selects in `domain`.
fn selected(request: &AutomationRequestRow, domain: &str) -> Vec<String> {
    let context: Option<Json> = serde_json::from_str(&request.context).ok();
    context
        .as_ref()
        .and_then(|context| context.get(crate::partition::CONTEXT_FIELD))
        .and_then(|partitions| partitions.get(domain))
        .and_then(|selection| selection.get("keys"))
        .and_then(Json::as_array)
        .map(|keys| {
            keys.iter()
                .filter_map(Json::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

/// The most candidates of each value an explanation keeps.
pub const MAX_EXPLAINED: usize = 16;

/// What the slice evaluation found, for admission.
struct SliceStep {
    members: Vec<Member>,
    explanation: Json,
    /// A true candidate was suppressed by an open request.
    suppressed: bool,
}

/// Evaluate `expr` per candidate slice of `read`: its
/// members in candidate order, and the explanation.
#[allow(clippy::too_many_arguments)]
fn evaluate_slices<T: Tx>(
    tx: &mut T,
    name: &str,
    flow: &str,
    expr: &Expr,
    cut: &Cut,
    cursor: &Cursor,
    read: &SliceCut,
    open: &[AutomationRequestRow],
) -> Result<std::result::Result<SliceStep, String>> {
    let in_flight: std::collections::BTreeSet<String> = open
        .iter()
        .flat_map(|request| selected(request, &read.domain))
        .collect();
    let mut counts: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut reasons: BTreeMap<&'static str, BTreeMap<String, u64>> = BTreeMap::new();
    let mut shown: BTreeMap<&'static str, Vec<Json>> = BTreeMap::new();
    let mut suppressed = Vec::new();
    let mut recorded = Vec::new();
    let mut members = Vec::new();
    for key in &read.candidates {
        let mut subjects = cut.clone();
        for (asset, slices) in &read.slices {
            let fact = slices
                .get(key)
                .cloned()
                .map_or(AssetEvidence::Partitioned, AssetEvidence::Slice);
            subjects.assets.insert(asset.clone(), fact);
        }
        for (subject, by_key) in &read.deps {
            subjects.deps.insert(
                subject.clone(),
                by_key.get(key).cloned().unwrap_or(Err("not_read")),
            );
        }
        let node = evaluate_expr(expr, &subjects, cursor, name);
        let value = node.value.as_str();
        *counts.entry(value).or_default() += 1;
        let mut leaves = Vec::new();
        leaf_reasons(&node.json, value, &mut leaves);
        // Each reason counts a slice once.
        leaves.sort();
        leaves.dedup();
        for reason in leaves {
            *reasons.entry(value).or_default().entry(reason).or_default() += 1;
        }
        let list = shown.entry(value).or_default();
        if list.len() < MAX_EXPLAINED {
            list.push(json!({"partition": key, "tree": node.json}));
        }
        if node.value != Truth::True {
            continue;
        }
        if in_flight.contains(key) {
            suppressed.push(key.clone());
            continue;
        }
        let digest = sha256_hex(
            canonical(&json!({"partition": key, "evidence": evidence(&subjects)})).as_bytes(),
        );
        if tx.load_request(name, &digest)?.is_some() {
            recorded.push(key.clone());
            continue;
        }
        let Some(context) = slice_context(name, &digest, &read.domain, std::slice::from_ref(key))
        else {
            return Ok(Err(format!("partition {key} does not fit a run context")));
        };
        members.push(Member {
            key: digest,
            flow: flow.to_owned(),
            context,
            ordinal: None,
            skip: None,
        });
    }
    let first = |keys: &[String]| keys.iter().take(MAX_EXPLAINED).cloned().collect::<Vec<_>>();
    let explanation = json!({
        "domain": read.domain,
        "revision": read.revision,
        "scope": read.scope.canonical(),
        "candidates": read.candidates.len(),
        "truncated": read.truncated,
        "counts": counts,
        "reasons": reasons,
        "true": shown.remove("true").unwrap_or_default(),
        "false": shown.remove("false").unwrap_or_default(),
        "unknown": shown.remove("unknown").unwrap_or_default(),
        "suppressed": first(&suppressed),
        "recorded": first(&recorded),
    });
    Ok(Ok(SliceStep {
        members,
        explanation,
        suppressed: !suppressed.is_empty(),
    }))
}

/// The reasons of the leaves of `tree` whose value is `value`: why the
/// candidate is what it is.
fn leaf_reasons(tree: &Json, value: &str, out: &mut Vec<String>) {
    let children = ["all", "any"]
        .iter()
        .find_map(|op| tree.get(*op).and_then(Json::as_array));
    if let Some(children) = children {
        for child in children {
            if child["value"] == value {
                leaf_reasons(child, value, out);
            }
        }
        return;
    }
    if let Some(inner) = tree.get("not") {
        let flipped = match value {
            "true" => "false",
            "false" => "true",
            other => other,
        };
        let mut found = Vec::new();
        leaf_reasons(inner, flipped, &mut found);
        out.extend(found.into_iter().map(|reason| format!("not {reason}")));
        return;
    }
    if let Some(reason) = tree.get("reason").and_then(Json::as_str) {
        out.push(reason.to_owned());
    }
}

/// Evaluate the locked, due, active trigger `row` at `now_ms`, admitting
/// at most `items` requests. `prefetch` is what a read transaction found
/// for a condition over slices ([`super::slice_condition::read`]).
pub(crate) fn evaluate<T: Tx>(
    tx: &mut T,
    row: &AutomationRow,
    now_ms: i64,
    items: u32,
    prefetch: Option<Prefetch>,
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
    // The requests `track` closes are no longer open.
    let closed: std::collections::BTreeSet<&str> = mutations
        .iter()
        .filter_map(|mutation| match mutation {
            Mutation::UpdateRequest { key, set, .. } if set.outcome.is_some() => Some(key.as_str()),
            _ => None,
        })
        .collect();
    let open: Vec<AutomationRequestRow> =
        if matches!(prefetch, Some(Prefetch::Slices(_))) && standing.outstanding > 0 {
            tx.load_open_requests(name, backlog.clamp(1, MAX_DISCOVERY_PAGE))?
                .into_iter()
                .filter(|request| !closed.contains(request.key.as_str()))
                .collect()
        } else {
            Vec::new()
        };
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
    let mut cut_json = None;
    let mut sliced = false;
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
        None if matches!(prefetch, Some(Prefetch::Failed(_))) => {
            let Some(Prefetch::Failed(why)) = prefetch else {
                unreachable!("matched above")
            };
            next.due_at_ms = Some(due_ms);
            return Ok(finish(
                mutations,
                next,
                Some(cursor),
                EvaluationResult::Failed,
                json!({"failed": why}),
                base_cut,
                Vec::new(),
            ));
        }
        None if matches!(prefetch, Some(Prefetch::Slices(_))) => {
            let Some(Prefetch::Slices(read)) = &prefetch else {
                unreachable!("matched above")
            };
            sliced = true;
            let step = evaluate_slices(tx, name, &flow, expr, &cut, &cursor, read, &open)?;
            let step = match step {
                Ok(step) => step,
                Err(why) => {
                    next.due_at_ms = Some(due_ms);
                    return Ok(finish(
                        mutations,
                        next,
                        Some(cursor),
                        EvaluationResult::Failed,
                        json!({"failed": why}),
                        base_cut,
                        Vec::new(),
                    ));
                }
            };
            explanation["slices"] = step.explanation;
            if step.suppressed {
                explanation["suppressed"] = json!("in_flight");
            }
            let mut after = cursor.clone();
            consume(&mut after, expr, &cut, name, true);
            members.extend(
                step.members
                    .into_iter()
                    .map(|member| (member, after.clone())),
            );
            cut_json = Some(json!({
                "at_ms": read.at_ms,
                "domain": read.domain,
                "revision": read.revision,
                "assets": evidence(&cut),
            }));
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
        max_outstanding: if expr.run().is_some() || sliced {
            backlog
        } else {
            1
        },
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
    if sliced && matches!(admitted.stopped, Some(Stop::Batch)) {
        // More true slices wait: look again at once.
        due_ms = now_ms;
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
    let cut_json = cut_json.unwrap_or_else(|| json!({"at_ms": now_ms, "assets": evidence(&cut)}));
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
                            if let AssetEvidence::Materialized { version, .. } = fact {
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

    /// Make every active trigger that is due later due now, so the next
    /// automation pass evaluates it: what a worker does before its idle
    /// exit once tasks it ran have finished, since their runs may have
    /// made a trigger true (a run of its watched flow finished, an asset
    /// it reads was updated, a consumer's backlog or its own outstanding
    /// run changed). Its `every` stays the fallback. A paused, retired or
    /// never-due trigger is left alone; the evaluation itself decides, and
    /// an unchanged result stores nothing. The triggers of each page are
    /// locked in name order in one transaction that locks nothing else; a
    /// page without one writes nothing. Returns how many it made due.
    pub fn wake_triggers(&mut self) -> Result<u32> {
        let mut woken = 0;
        let mut after: Option<String> = None;
        loop {
            // Discovery reads and locks nothing; only a page with a trigger
            // to wake opens a write.
            let (names, full) = {
                let mut tx = self.store.begin(Intent::Read)?;
                let (_, now_ms) = tx.load_deployment()?;
                let page = tx.load_automations(after.as_deref(), MAX_DISCOVERY_PAGE)?;
                after = page.last().map(|row| row.name.clone());
                let full = page.len() == MAX_DISCOVERY_PAGE as usize;
                let names: Vec<String> = page
                    .into_iter()
                    .filter(|row| later(row, now_ms))
                    .map(|row| row.name)
                    .collect();
                (names, full)
            };
            if !names.is_empty() {
                let mut tx = self.store.begin(Intent::Write)?;
                let (deployment, now_ms) = tx.load_deployment()?;
                Self::active(&self.deployment, &deployment)?;
                let mut mutations = Vec::new();
                for name in names {
                    // Lock the row, then read it again.
                    let Some(row) = tx.load_automation(&name)? else {
                        continue;
                    };
                    if later(&row, now_ms) {
                        mutations.push(Mutation::UpdateAutomation {
                            expect_revision: row.revision,
                            expect_evaluation: row.evaluation,
                            row: AutomationRow {
                                due_at_ms: Some(now_ms),
                                ..row
                            },
                        });
                    }
                }
                if !mutations.is_empty() {
                    woken += u32::try_from(mutations.len()).unwrap_or(u32::MAX);
                    tx.apply(mutations)?;
                    committed(tx)?;
                }
            }
            if !full {
                return Ok(woken);
            }
        }
    }
}

/// An active trigger whose next evaluation is stored for later than
/// `now_ms`. An automatic backfill policy, stored as a condition, is not a
/// trigger: it keeps its own pace.
fn later(row: &AutomationRow, now_ms: i64) -> bool {
    row.kind == AutomationKind::Condition
        && row.state == AutomationState::Active
        && row.due_at_ms.is_some_and(|due| due > now_ms)
        && !super::fill::is_policy(row)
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
        parse_when(&value).unwrap()
    }

    fn refused(value: Json) -> &'static str {
        parse_when(&value).unwrap_err().code
    }

    fn version(at: i64, commit: &str) -> Version {
        (at, commit.to_owned())
    }

    fn materialized(at: i64, commit: &str, run: &str) -> AssetEvidence {
        AssetEvidence::Materialized {
            version: version(at, commit),
            run: run.to_owned(),
            checks: None,
        }
    }

    fn cut(candidate: Option<Option<&str>>, assets: &[(&str, AssetEvidence)]) -> Cut {
        Cut {
            assets: assets
                .iter()
                .map(|(key, fact)| ((*key).to_owned(), fact.clone()))
                .collect(),
            candidate: candidate.map(|run| run.map(str::to_owned)),
            deps: BTreeMap::new(),
            consumers: BTreeMap::new(),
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
            (json!({"asset": "a", "is": "started"}), CONDITION_INVALID),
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
                CONDITION_INVALID,
            ),
            (
                json!({"asset": "a", "is": "missing", "partitions": {"last": 0}}),
                CONDITION_INVALID,
            ),
            (
                json!({"all": [
                    {"asset": "a", "is": "missing", "partitions": "latest"},
                    {"asset": "b", "is": "missing", "partitions": "all"},
                ]}),
                CONDITION_INVALID,
            ),
            (
                json!({"all": [
                    {"run": "x", "is": "failed"},
                    {"asset": "a", "is": "missing", "partitions": "latest"},
                ]}),
                CONDITION_INVALID,
            ),
            (
                json!({"all": [{"run": "x", "is": "failed"}, {"deps": "a", "any": "updated"}]}),
                CONDITION_INVALID,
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
                ("t", AssetEvidence::Missing),
                ("f", materialized(1, "c1", "r")),
                ("u", AssetEvidence::Partitioned),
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
                AssetEvidence::Missing,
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
                AssetEvidence::Partitioned,
                &start,
                (Unknown, "partitioned"),
            ),
            (
                &missing,
                AssetEvidence::Missing,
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
                AssetEvidence::Partitioned,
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
