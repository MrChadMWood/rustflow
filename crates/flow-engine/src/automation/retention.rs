//! `retention.automation`: what the applied `retention_policy/automation`
//! lets go of an automation's records, and the bounded step that removes
//! it (design 2.9).
//!
//! The policy has no default rule: a deployment that sets none removes
//! nothing and the job is never due. Its explicit rules:
//!
//! - `evaluations.keep-last: N` keeps the newest `N` evaluations of each
//!   automation; a live (`active` or `paused`) automation always keeps its
//!   latest one, as the schema's guard does.
//! - `requests.keep-for: D` lets a request of a sensor, condition or
//!   recovery evaluator go once its run is gone and it is older than `D`:
//!   its row is the deduplication record of a key the evaluator may emit
//!   again, so without the rule it stays forever.
//!
//! With any rule set, a schedule's or backfill's request goes once its run
//! is gone (the cursor already guarantees the key is never produced again),
//! except that a live backfill keeps every request (its admitted
//! membership and coverage), a request of an automation a live backfill
//! reads as a reprocess source (its `schedule` or a `prior` backfill) stays
//! until that backfill ends (removing it would make an already run key look
//! `missing`), a schedule's request stays while the schedule's automatic
//! backfill policy (`SCHEDULE.fill`, AU-10) has not yet considered its tick
//! (a tick without a request is a gap it would run again), and an ended (`retired`, `completed`,
//! `cancelled`) automation with no request and no evaluation left goes,
//! its listed members first.
//!
//! Guards come before rules, on every kind: a `pending` request, a request
//! whose run still exists (also while the run is `expiring`), a request
//! whose context names an upstream run that still exists (a run condition's
//! key: removing it while the upstream run exists would request the work
//! again; likewise a recovery evaluator's held run), and, while a history
//! destination is applied, every evaluation the `automation_evaluations`
//! history dataset has not yet exported: one above the automation's
//! `exported_evaluation` watermark, which an acknowledged export batch
//! moves (`flow_store_api::history::acknowledge_evaluations`). Without a
//! destination the watermark is not read. The schema's delete guards refuse
//! the request and latest-evaluation removals on every backend; the step
//! never relies on them alone.
//!
//! A step works on one automation and one phase at a time, examining at
//! most [`MaintenanceSettings::batch`] rows: its evaluations, its requests
//! (paged by key), then, for an ended automation, its members and the row.
//! The cursor is a small JSON object `{"a": NAME, "p": "e"|"r"|"m", "k":
//! KEY}`; after the last automation the pass ends and the job is next due
//! one interval later.
//!
//! Extension point (AU-05, AU-06, AU-07, AU-11): [`kind_keeps`] is the one
//! place a kind adds its own request guard.

use crate::maintenance::MaintenanceSettings;
use crate::project::{duration_ms, stored_values};
use crate::*;
use serde_json::{Value as Json, json};

/// The `retention_policy` resource whose values decide automation
/// retention.
pub const AUTOMATION_RETENTION: &str = "automation";

/// The explicit rules of the applied automation retention policy.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AutomationPolicy {
    /// `evaluations.keep-last`.
    pub keep_last: Option<i64>,
    /// `requests.keep-for`: `Some(None)` is `forever`.
    pub requests_keep_for_ms: Option<Option<i64>>,
    /// The project generation that last changed the policy; `0` without one.
    pub generation: i64,
    /// A history destination is applied: an evaluation the history export
    /// has not exported yet is kept.
    pub history_export: bool,
}

impl AutomationPolicy {
    /// Some explicit rule can let a record go.
    pub fn active(&self) -> bool {
        self.keep_last.is_some() || self.requests_keep_for_ms.is_some()
    }

    pub fn json(&self) -> Json {
        json!({
            "evaluations_keep_last": self.keep_last,
            "requests_keep_for_ms": match self.requests_keep_for_ms {
                None => Json::Null,
                Some(None) => json!("forever"),
                Some(Some(ms)) => json!(ms),
            },
            "generation": self.generation,
            "history_export": self.history_export,
            "active": self.active(),
        })
    }
}

/// Read the applied policy in `tx`.
pub(crate) fn policy<T: Tx + ?Sized>(tx: &mut T) -> StoreResult<AutomationPolicy> {
    let mut policy = AutomationPolicy::default();
    if let Some(row) = tx.load_resource(ResourceKind::RetentionPolicy, AUTOMATION_RETENTION)? {
        policy.generation = row.changed_generation;
        let values = stored_values(&row.document)
            .ok_or_else(|| StoreError::Corrupt("retention policy automation".into()))?;
        for value in values.iter().filter(|value| value.origin == "explicit") {
            match value.path.as_str() {
                "evaluations.keep-last" => {
                    policy.keep_last = value.value.as_i64().filter(|n| *n >= 0);
                }
                "requests.keep-for" => {
                    policy.requests_keep_for_ms = value.value.as_str().and_then(duration_ms);
                }
                _ => {}
            }
        }
    }
    policy.history_export = crate::history::applied(tx)?.is_some();
    Ok(policy)
}

/// Whether a `retention.automation` step has anything to do.
pub(crate) fn due<T: Tx + ?Sized>(tx: &mut T) -> StoreResult<bool> {
    Ok(policy(tx)?.active())
}

/// Why a request stays. Stable codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Keep {
    Pending,
    RunExists,
    UpstreamExists,
    LiveBackfill,
    BackfillSource,
    FillPending,
    KindRule,
    KeepFor,
    NoRule,
}

impl Keep {
    pub fn code(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::RunExists => "run_exists",
            Self::UpstreamExists => "upstream_exists",
            Self::LiveBackfill => "live_backfill",
            Self::BackfillSource => "backfill_source",
            Self::FillPending => "fill_pending",
            Self::KindRule => "kind_rule",
            Self::KeepFor => "keep_for",
            Self::NoRule => "no_rule",
        }
    }
}

/// Whether run `run` still has rows: no tombstone, or one still
/// `expiring`, and a run row.
fn run_exists<T: Tx + ?Sized>(tx: &mut T, run: &str) -> StoreResult<bool> {
    match tx.load_tombstone(run)? {
        Some(t) => Ok(t.state == TombstoneState::Expiring),
        None => Ok(tx.load_run_summary(run)?.is_some()),
    }
}

/// The other run a request's context names, if any: a run condition's
/// upstream run, or the held run a recovery evaluator judged (its request
/// is the record that the hold was evaluated; removing it while the run
/// exists would evaluate the hold again).
fn upstream(context: &str) -> Option<String> {
    let parsed: Json = serde_json::from_str(context).ok()?;
    parsed["upstream"]["run"]
        .as_str()
        .or_else(|| parsed["hold"]["run"].as_str())
        .map(str::to_owned)
}

/// Whether a live (not ended) backfill reads `automation`'s requests as a
/// reprocess source: its `schedule` or one of its `prior` backfills. Reads
/// every automation once, a page at a time; a step asks once per requests
/// page.
pub(crate) fn feeds_live_backfill<T: Tx + ?Sized>(
    tx: &mut T,
    automation: &str,
) -> StoreResult<bool> {
    const PAGE: u32 = 256;
    let mut after: Option<String> = None;
    loop {
        let page = tx.load_automations(after.as_deref(), PAGE)?;
        for row in &page {
            if row.kind != AutomationKind::Backfill || row.state.ended() {
                continue;
            }
            // An unreadable definition reads nothing: it cannot be a source.
            let Ok(definition) = super::backfill::definition(&row.document) else {
                continue;
            };
            if definition.schedule.as_deref() == Some(automation)
                || definition.prior.iter().any(|prior| prior == automation)
            {
                return Ok(true);
            }
        }
        if page.len() < PAGE as usize {
            return Ok(false);
        }
        after = page.last().map(|row| row.name.clone());
    }
}

/// What other automations read of one automation's requests, decided once
/// per page of them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Readers {
    /// A live backfill reads them as a reprocess source.
    pub feeds_backfill: bool,
    /// A live automatic backfill policy of this schedule has considered
    /// ticks through this one (Unix seconds; `Some(None)`: none yet).
    pub fill_through: Option<Option<i64>>,
}

impl Readers {
    pub(crate) fn of<T: Tx + ?Sized>(tx: &mut T, row: &AutomationRow) -> StoreResult<Self> {
        let fill_through = match row.kind {
            AutomationKind::Schedule => tx
                .load_automation(&super::fill::name(&row.name))?
                .filter(|policy| super::fill::is_policy(policy) && !policy.state.ended())
                // An unreadable cursor has considered nothing.
                .map(|policy| {
                    super::fill::Cursor::parse(policy.cursor.as_deref())
                        .and_then(|cursor| cursor.through)
                }),
            _ => None,
        };
        Ok(Self {
            feeds_backfill: feeds_live_backfill(tx, &row.name)?,
            fill_through,
        })
    }

    /// Whether an automatic backfill policy has yet to consider `key`.
    fn fill_pending(&self, key: &str) -> bool {
        match self.fill_through {
            None => false,
            Some(None) => true,
            // A key that is no tick is no gap.
            Some(Some(through)) => flow_core::tick::parse_key(key).is_some_and(|at| at > through),
        }
    }
}

/// A kind's own request guard. Extension point: a kind that needs more
/// than the guards every kind has adds its arm here; returning `None`
/// keeps nothing extra.
pub fn kind_keeps(row: &AutomationRow, request: &AutomationRequestRow) -> Option<Keep> {
    match row.kind {
        // A live backfill's request rows are its admitted membership and
        // coverage (design 2.7); they go only once the backfill ended.
        AutomationKind::Backfill if !row.state.ended() => Some(Keep::LiveBackfill),
        // An operator skip of a tick still ahead is what stops it running.
        AutomationKind::Schedule if super::schedule::skip_ahead(row, request) => {
            Some(Keep::KindRule)
        }
        AutomationKind::Backfill
        | AutomationKind::Schedule
        | AutomationKind::Sensor
        | AutomationKind::Condition
        | AutomationKind::Recovery => None,
    }
}

/// Whether the kind's key may be produced again, so its request is the
/// deduplication record and needs `requests.keep-for`.
fn keys_recur(kind: AutomationKind) -> bool {
    match kind {
        AutomationKind::Schedule | AutomationKind::Backfill => false,
        AutomationKind::Sensor | AutomationKind::Condition | AutomationKind::Recovery => true,
    }
}

/// The retention decision for one request: `None` when it may go.
pub(crate) fn request_keeps<T: Tx + ?Sized>(
    tx: &mut T,
    policy: &AutomationPolicy,
    row: &AutomationRow,
    request: &AutomationRequestRow,
    readers: Readers,
    now_ms: i64,
) -> StoreResult<Option<Keep>> {
    if request.state == RequestState::Pending {
        return Ok(Some(Keep::Pending));
    }
    if let Some(run) = &request.run
        && run_exists(tx, run)?
    {
        return Ok(Some(Keep::RunExists));
    }
    if let Some(run) = upstream(&request.context)
        && run_exists(tx, &run)?
    {
        return Ok(Some(Keep::UpstreamExists));
    }
    if let Some(keep) = kind_keeps(row, request) {
        return Ok(Some(keep));
    }
    if readers.feeds_backfill {
        return Ok(Some(Keep::BackfillSource));
    }
    if readers.fill_pending(&request.key) {
        return Ok(Some(Keep::FillPending));
    }
    if !policy.active() {
        return Ok(Some(Keep::NoRule));
    }
    if keys_recur(row.kind) {
        let age = now_ms - request.finished_at_ms.unwrap_or(request.created_at_ms);
        match policy.requests_keep_for_ms {
            None | Some(None) => return Ok(Some(Keep::KeepFor)),
            Some(Some(ms)) if age < ms => return Ok(Some(Keep::KeepFor)),
            Some(Some(_)) => {}
        }
    }
    Ok(None)
}

/// How far `row`'s evaluations are exported, read only while a history
/// destination is applied: `None` without one.
fn exported<T: Tx + ?Sized>(
    tx: &mut T,
    policy: &AutomationPolicy,
    row: &AutomationRow,
) -> StoreResult<Option<i64>> {
    if !policy.history_export {
        return Ok(None);
    }
    Ok(Some(
        tx.load_evaluation_export(&row.name)?
            .map_or(0, |export| export.exported_evaluation),
    ))
}

/// The highest evaluation number `keep-last` lets go, or `None`. While a
/// history destination is applied (`exported` is `Some`), never above the
/// automation's export watermark.
fn evaluations_through(
    policy: &AutomationPolicy,
    row: &AutomationRow,
    exported: Option<i64>,
) -> Option<i64> {
    let keep = policy.keep_last?;
    // A live automation keeps its latest evaluation whatever the rule.
    let keep = if row.state.ended() { keep } else { keep.max(1) };
    let through = (row.evaluation - keep).min(exported.unwrap_or(i64::MAX));
    (through > 0).then_some(through)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Evaluations,
    Requests,
    Members,
}

impl Phase {
    fn code(self) -> &'static str {
        match self {
            Self::Evaluations => "e",
            Self::Requests => "r",
            Self::Members => "m",
        }
    }
}

struct Cursor {
    automation: String,
    phase: Phase,
    key: Option<String>,
}

fn parse_cursor(text: Option<&str>) -> Option<Cursor> {
    let parsed: Json = serde_json::from_str(text?).ok()?;
    Some(Cursor {
        automation: parsed["a"].as_str()?.to_owned(),
        phase: match parsed["p"].as_str()? {
            "e" => Phase::Evaluations,
            "r" => Phase::Requests,
            "m" => Phase::Members,
            _ => return None,
        },
        key: parsed["k"].as_str().map(str::to_owned),
    })
}

fn cursor(automation: &str, phase: Phase, key: Option<&str>) -> String {
    let mut out = json!({"a": automation, "p": phase.code()});
    if let Some(key) = key {
        out["k"] = json!(key);
    }
    out.to_string()
}

/// What one `retention.automation` step does.
pub(crate) struct Step {
    pub mutations: Vec<Mutation>,
    /// What this step removed: `request:AUTOMATION:KEY`,
    /// `evaluation:AUTOMATION:N`, `automation:AUTOMATION`.
    pub items: Vec<String>,
    pub cursor: Option<String>,
    pub more: bool,
}

/// One bounded `retention.automation` step, in a write transaction that
/// holds the exclusive deployment lock.
pub(crate) fn step<T: Tx + ?Sized>(
    tx: &mut T,
    settings: &MaintenanceSettings,
    at: Option<&str>,
    now_ms: i64,
) -> StoreResult<Step> {
    let policy = policy(tx)?;
    let done = Step {
        mutations: Vec::new(),
        items: Vec::new(),
        cursor: None,
        more: false,
    };
    if !policy.active() {
        return Ok(done);
    }
    // Where to continue: the cursor's automation, if it is still there,
    // else the next one by name.
    let (row, phase, key) = match parse_cursor(at) {
        Some(c) => match tx.load_automation(&c.automation)? {
            Some(row) => (row, c.phase, c.key),
            None => match next_automation(tx, Some(&c.automation))? {
                Some(row) => (row, Phase::Evaluations, None),
                None => return Ok(done),
            },
        },
        None => match next_automation(tx, None)? {
            Some(row) => (row, Phase::Evaluations, None),
            None => return Ok(done),
        },
    };
    let batch = settings.batch;
    let name = row.name.clone();
    let mut mutations = Vec::new();
    let mut items = Vec::new();
    let next = match phase {
        Phase::Evaluations => {
            let mut next = cursor(&name, Phase::Requests, None);
            let exported = exported(tx, &policy, &row)?;
            if let Some(through) = evaluations_through(&policy, &row, exported) {
                let page = tx.load_evaluations(&name, None, batch)?;
                let full = page.len() >= batch as usize;
                let mut stopped = false;
                for evaluation in page {
                    if evaluation.evaluation > through {
                        stopped = true;
                        break;
                    }
                    mutations.push(Mutation::DeleteEvaluation {
                        automation: name.clone(),
                        evaluation: evaluation.evaluation,
                    });
                    items.push(format!("evaluation:{name}:{}", evaluation.evaluation));
                }
                // A full page all removed: more may be left of this phase.
                if full && !stopped {
                    next = cursor(&name, Phase::Evaluations, None);
                }
            }
            Some(next)
        }
        Phase::Requests => {
            let page = tx.load_requests(&name, key.as_deref(), batch)?;
            let readers = if page.is_empty() {
                Readers::default()
            } else {
                Readers::of(tx, &row)?
            };
            for request in &page {
                if request_keeps(tx, &policy, &row, request, readers, now_ms)?.is_none() {
                    mutations.push(Mutation::DeleteRequest {
                        automation: name.clone(),
                        key: request.key.clone(),
                    });
                    items.push(format!("request:{name}:{}", request.key));
                }
            }
            Some(if page.len() >= batch as usize {
                let last = page.last().map(|r| r.key.as_str());
                cursor(&name, Phase::Requests, last)
            } else {
                cursor(&name, Phase::Members, None)
            })
        }
        Phase::Members => {
            let mut next = None;
            // An ended automation with nothing left: members, then the row.
            if row.state.ended()
                && tx.load_requests(&name, None, 1)?.is_empty()
                && tx.load_evaluations(&name, None, 1)?.is_empty()
            {
                if tx.load_members(&name, None, 1)?.is_empty() {
                    mutations.push(Mutation::DeleteAutomation { name: name.clone() });
                    items.push(format!("automation:{name}"));
                } else {
                    mutations.push(Mutation::DeleteMembers {
                        automation: name.clone(),
                        limit: batch,
                    });
                    next = Some(cursor(&name, Phase::Members, None));
                }
            }
            match next {
                Some(next) => Some(next),
                None => next_automation(tx, Some(&name))?
                    .map(|row| cursor(&row.name, Phase::Evaluations, None)),
            }
        }
    };
    let more = next.is_some();
    Ok(Step {
        mutations,
        items,
        cursor: next,
        more,
    })
}

fn next_automation<T: Tx + ?Sized>(
    tx: &mut T,
    after: Option<&str>,
) -> StoreResult<Option<AutomationRow>> {
    Ok(tx.load_automations(after, 1)?.pop())
}

/// Why each record of one automation stays or goes, for
/// [`Engine::explain_automation_retention`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AutomationRetention {
    pub automation: String,
    pub policy: AutomationPolicy,
    /// Evaluations at or below this number are due; `None`: none.
    pub evaluations_through: Option<i64>,
    /// While a history destination is applied, the automation's export
    /// watermark (`automation.exported_evaluation`); `None` without one.
    pub exported_evaluation: Option<i64>,
    /// `(key, None)` when due, else `(key, Some(reason))`, for one page.
    pub requests: Vec<(String, Option<Keep>)>,
    pub next: Option<String>,
}

impl AutomationRetention {
    pub fn json(&self) -> Json {
        json!({
            "version": 1,
            "automation": self.automation,
            "policy": self.policy.json(),
            "evaluations_through": self.evaluations_through,
            "exported_evaluation": self.exported_evaluation,
            "requests": self.requests.iter().map(|(key, keep)| json!({
                "key": key,
                "state": if keep.is_some() { "kept" } else { "due" },
                "reason": keep.map(Keep::code),
            })).collect::<Vec<_>>(),
            "next": self.next,
        })
    }
}

impl<S: Store> Engine<S> {
    /// The applied automation retention policy.
    pub fn automation_policy(&mut self) -> Result<AutomationPolicy> {
        Ok(policy(&mut self.store.begin(Intent::Read)?)?)
    }

    /// Why the records of `automation` stay or go: one page of its
    /// requests after `after`. A read; decides nothing durable. `None` for
    /// an unknown automation.
    pub fn explain_automation_retention(
        &mut self,
        automation: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Option<AutomationRetention>> {
        require(
            valid_key(automation)
                && after.is_none_or(valid_key)
                && (1..=MAX_DISCOVERY_PAGE).contains(&limit),
        )?;
        let mut tx = self.store.begin(Intent::Read)?;
        let (_, now_ms) = tx.load_deployment()?;
        let policy = policy(&mut tx)?;
        let Some(row) = tx.load_automation(automation)? else {
            return Ok(None);
        };
        let page = tx.load_requests(automation, after, limit)?;
        let mut requests = Vec::with_capacity(page.len());
        let readers = if page.is_empty() {
            Readers::default()
        } else {
            Readers::of(&mut tx, &row)?
        };
        for request in &page {
            let keep = request_keeps(&mut tx, &policy, &row, request, readers, now_ms)?;
            requests.push((request.key.clone(), keep));
        }
        let next = (page.len() >= limit as usize)
            .then(|| page.last().map(|r| r.key.clone()))
            .flatten();
        let exported_evaluation = exported(&mut tx, &policy, &row)?;
        Ok(Some(AutomationRetention {
            automation: automation.to_owned(),
            evaluations_through: evaluations_through(&policy, &row, exported_evaluation),
            exported_evaluation,
            policy,
            requests,
            next,
        }))
    }
}

/// The cursor-based refusal (design 2.9, "tombstones"): run id
/// `AUTOMATION:KEY` of a schedule whose key is a tick at or before the
/// schedule's cursor and that has no request row any more. Such a key was
/// evaluated and its request removed by retention once its run was gone,
/// so the id is spent whether or not a tombstone is still kept. A key with
/// a request row is decided by that row (dispatch submits it), and every
/// other id is not an automation's. Read in its own snapshot: the cursor
/// only moves forward and a request is removed only after its run (whose
/// tombstone the submission checks under its lock), so the answer cannot
/// go stale in a way that admits a spent id.
pub(crate) fn spent<T: Tx + ?Sized>(tx: &mut T, run: &str) -> StoreResult<bool> {
    let Some((automation, key)) = run.split_once(':') else {
        return Ok(false);
    };
    let Some(at_s) = flow_core::tick::parse_key(key) else {
        return Ok(false);
    };
    let Some(row) = tx.load_automation(automation)? else {
        return Ok(false);
    };
    if row.kind != AutomationKind::Schedule {
        return Ok(false);
    }
    let Some(cursor_ms) = row.cursor.as_deref().and_then(|c| c.parse::<i64>().ok()) else {
        return Ok(false);
    };
    if at_s.saturating_mul(1000) > cursor_ms {
        return Ok(false);
    }
    Ok(tx.load_request(automation, key)?.is_none())
}
