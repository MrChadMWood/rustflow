//! Automatic backfill (AU-10): an opt-in policy that starts ordinary
//! backfills over the gaps of one schedule.
//!
//! A flow's `backfill:` block in the project file (`flows.settings.FLOW`)
//! derives one policy per schedule of that flow, named `SCHEDULE.fill`: an
//! automation of kind `condition` whose definition carries `policy:
//! backfill`, managed by the project like a trigger. Its cursor is
//! "considered through", a tick of the schedule, and only moves forward,
//! so each tick is offered to at most one automatic backfill.
//!
//! A *gap* is a tick of the schedule inside the lookback that the
//! schedule's cursor has passed and that never ran: one with no request
//! row (coalesced under `catchup: latest`, missed under `none`, past the
//! start deadline under `all`, or before the schedule existed), or one
//! recorded `skipped` as `run_limit`, `operator` or `missed_deadline`. A
//! tick that ran, failed or was cancelled is never a gap: automatic
//! backfill never runs a failed tick again (an operator can, with
//! `rflow backfills create --reprocess failed`).
//!
//! Each evaluation is one transaction under the policy's row lock:
//!
//! 1. While the backfill it last started is open (not completed or
//!    cancelled), nothing happens (`backlog_full`).
//! 2. The schedule must be active, and its flow too.
//! 3. Ticks after the cursor, from the lookback's start (and the
//!    schedule's `start`) through the schedule's own cursor, are examined,
//!    at most `max-members` of them, stopping before the first whose
//!    request is still outstanding (the schedule may yet record it).
//! 4. With a gap among them, one backfill `SCHEDULE.fill-KEY` (`KEY` the
//!    first gap's tick) is inserted in the same transaction: the range
//!    from the first to the last gap of the schedule's ticks with
//!    `reprocess: missing`, the block's bounds, the flow's current revision
//!    pinned, started by `policy SCHEDULE.fill`, excluding the tasks marked
//!    `backfill: false` ([`crate::link::exclude`]). The range ends before
//!    a tick skipped for another reason, so nothing but gaps can run.
//! 5. The cursor moves past every tick examined.
//!
//! From there the backfill is an ordinary AU-07 campaign: lazy admission,
//! `max-active`, holds and once-only admission as for any run. The cursor
//! is canonical JSON `{"through": S, "open": NAME, "started": N}`; a bare
//! number (what apply writes) is a policy that has considered nothing.
//!
//! **Partition necessity (AU-12, R32-M4-01 section 6.3).** When the flow's
//! current plan materializes assets of a partition domain, steps 3 to 5
//! read partitions instead of ticks ([`partition_gaps`]): within
//! `[lookback, latest partition the schedule's cursor has closed]` for a
//! time domain, and every member after the cursor for a static or dynamic
//! one, a partition is a gap when one of those outputs has no record of
//! it (status `missing`, PT-07), no run is producing it and no request of
//! the schedule that selected it failed (a failed partition is never
//! filled by policy). The scan stops before the first partition in
//! progress or selected by an open request of the schedule. The gaps start
//! one partition backfill (`SCHEDULE.fill-H`, `H` from its spec's digest)
//! of those keys with `reprocess: missing`. The cursor then also records
//! the domain and the partition considered through (`domain`, `slice`,
//! `at`, its position in domain order), and moves only forward. `stale` is
//! never offered to a policy: reacting to an upstream change is a
//! trigger's (`deps any-updated`).
//!
//! A multi domain's partitions are the product of its dimensions'
//! candidates: a time dimension's windows of the range above, a static
//! dimension's keys and a dynamic one's members at the latest revision.
//! The cursor keeps a frontier, each dimension's last position considered
//! (`frontier`), so a sweep examines only combinations outside the box it
//! bounds, in dimension order (first dimension, then time): a new dynamic
//! member is caught up along time, and a closed window across every
//! member. A sweep larger than `max-members` resumes after the last
//! combination considered (`after`) towards the frontier it fixed
//! (`sweep`); the frontier moves once a sweep completes. A request selects
//! a multi domain through its dimensions; its keys are its run's pinned
//! selection, or the composition of its dimension selections.

use super::admit;
use super::backfill::{self, BackfillSpec, Membership, Reprocess, StartedBy};
use super::schedule::{self, Step};
use crate::link;
use crate::partition::status::{self, Span, Status, StatusQuery};
use crate::project::{Value as Setting, canonical, duration_ms, start_ms, stored_values};
use crate::*;
use flow_core::slices::SliceState;
use flow_core::tick;
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, BTreeSet};

/// The `policy` value of an automatic backfill policy.
pub const POLICY: &str = "backfill";
/// A policy's name is its schedule's and this suffix.
pub const SUFFIX: &str = ".fill";
/// The default `max-members`.
pub const DEFAULT_MAX_MEMBERS: u32 = 256;
/// The largest `max-members`: ticks one evaluation examines at most.
pub const MAX_MEMBERS: u32 = 4096;
/// The longest schedule name with a policy: `SCHEDULE.fill-KEY` (or
/// `-` and twelve hex digits) stays a backfill name.
pub const MAX_SCHEDULE_NAME: usize = backfill::MAX_NAME_BYTES - SUFFIX.len() - 17;
/// How long a policy waits while its backfill is open, or for the
/// schedule to record an outstanding tick.
pub const RETRY_MS: i64 = 10_000;
/// How long a policy whose schedule or flow is missing or retired waits.
pub const TARGET_RETRY_MS: i64 = 60_000;
/// How long a policy that cannot be evaluated waits.
pub const FAILURE_RETRY_MS: i64 = 3_600_000;

/// A policy's definition is refused at plan time.
pub const BACKFILL_POLICY_INVALID: &str = "BACKFILL_POLICY_INVALID";

/// How far back a gap is still filled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lookback {
    /// Ticks at or after this instant (Unix seconds).
    Since(i64),
    /// Ticks no older than this (milliseconds) at the evaluation.
    Within(i64),
}

impl Lookback {
    /// A date `YYYY-MM-DD` (its UTC midnight), an instant
    /// `YYYY-MM-DDTHH:MM:SSZ`, or a duration such as `30d`.
    pub fn parse(text: &str) -> Option<Self> {
        if text.contains('-') {
            backfill::parse_instant(text).map(|ms| Self::Since(ms / 1000))
        } else {
            duration_ms(text).flatten().map(Self::Within)
        }
    }

    /// The first second a tick may have at `now_ms`.
    pub fn from_s(self, now_ms: i64) -> i64 {
        match self {
            Self::Since(at_s) => at_s,
            // A tick at second t is within when t * 1000 >= now - window.
            Self::Within(window_ms) => (now_ms - window_ms + 999).div_euclid(1000),
        }
    }
}

/// A stored policy definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Definition {
    pub flow: String,
    pub schedule: String,
    pub lookback: Lookback,
    pub max_active: u32,
    pub max_members: u32,
    pub order: admit::Order,
    pub on_failure: admit::OnFailure,
    /// Tasks no automatic backfill runs (`backfill: false`), sorted.
    pub exclude: Vec<String>,
}

/// The policy name of schedule `schedule`.
pub fn name(schedule: &str) -> String {
    format!("{schedule}{SUFFIX}")
}

/// Whether `values` define an automatic backfill policy.
pub fn is_policy_values(values: &[Setting]) -> bool {
    values.iter().any(|value| value.path == "policy")
}

/// Whether `row` is an automatic backfill policy (a `condition` row whose
/// definition has a `policy`), rather than a trigger.
pub fn is_policy(row: &AutomationRow) -> bool {
    row.kind == AutomationKind::Condition
        && stored_values(&row.document).is_some_and(|values| is_policy_values(&values))
}

/// Read a policy's effective values.
pub fn definition_of(values: &[Setting]) -> std::result::Result<Definition, String> {
    let get = |path: &str| {
        values
            .iter()
            .find(|value| value.path == path)
            .map(|value| &value.value)
            .filter(|value| !value.is_null())
    };
    let text = |path: &str| {
        get(path)
            .and_then(Json::as_str)
            .ok_or_else(|| format!("{path} is missing"))
    };
    let bound = |path: &str, default: u32, max: u32| -> std::result::Result<u32, String> {
        match get(path) {
            None => Ok(default),
            Some(value) => value
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .filter(|n| (1..=max).contains(n))
                .ok_or_else(|| format!("{path} must be 1 to {max}")),
        }
    };
    if text("policy")? != POLICY {
        return Err(format!("policy must be {POLICY}"));
    }
    let schedule = text("schedule")?.to_owned();
    if !valid_key(&schedule) || schedule.len() > MAX_SCHEDULE_NAME {
        return Err(format!(
            "schedule {schedule} with automatic backfill needs a name of at most \
             {MAX_SCHEDULE_NAME} bytes"
        ));
    }
    let lookback = text("lookback")?;
    let lookback = Lookback::parse(lookback).ok_or_else(|| {
        format!(
            "lookback {lookback:?} is not a date (YYYY-MM-DD), a UTC instant \
             (YYYY-MM-DDTHH:MM:SSZ) or a duration such as 30d"
        )
    })?;
    let word = |path: &str, default: &'static str| match get(path) {
        None => Ok(default.to_owned()),
        Some(value) => value
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| format!("{path} is not text")),
    };
    let order = admit::Order::parse(&word("order", "any")?).ok_or("order is any or sequential")?;
    let on_failure = admit::OnFailure::parse(&word("on-failure", "wait")?)
        .ok_or("on-failure is wait, skip or fail")?;
    let mut exclude = match get("exclude") {
        None => Vec::new(),
        Some(names) => names
            .as_array()
            .and_then(|names| {
                names
                    .iter()
                    .map(|name| name.as_str().filter(|n| valid_key(n)).map(str::to_owned))
                    .collect::<Option<Vec<_>>>()
            })
            .ok_or("exclude is not a list of task names")?,
    };
    exclude.sort();
    exclude.dedup();
    Ok(Definition {
        flow: text("flow")?.to_owned(),
        schedule,
        lookback,
        max_active: bound(
            "max-active",
            backfill::DEFAULT_MAX_ACTIVE,
            backfill::MAX_ACTIVE,
        )?,
        max_members: bound("max-members", DEFAULT_MAX_MEMBERS, MAX_MEMBERS)?,
        order,
        on_failure,
        exclude,
    })
}

/// Read a stored policy definition document.
pub fn definition(document: &str) -> std::result::Result<Definition, String> {
    let values = stored_values(document).ok_or("the definition is not a value document")?;
    definition_of(&values)
}

/// The plan-time check of a policy: its values, a schedule of the same
/// flow among the desired automations, and an exclusion that names tasks
/// of the flow's plan and leaves one to run.
pub fn check(
    values: &[Setting],
    flow: &str,
    plan: &PlanSpec,
    schedules: &[(&str, &str)],
) -> std::result::Result<Definition, String> {
    let definition = definition_of(values)?;
    if definition.flow != flow {
        return Err(format!("it targets flow {}, not {flow}", definition.flow));
    }
    if !schedules
        .iter()
        .any(|(name, target)| *name == definition.schedule && *target == flow)
    {
        return Err(format!(
            "the project declares no schedule {} of flow {flow}",
            definition.schedule
        ));
    }
    link::excluded(plan, &definition.exclude).map_err(|found| {
        let why = found
            .iter()
            .map(|d| match &d.task {
                Some(task) => format!("{task}: {}", d.message),
                None => d.message.clone(),
            })
            .collect::<Vec<_>>()
            .join("; ");
        format!("exclude: {why}")
    })?;
    Ok(definition)
}

/// A policy's cursor.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Cursor {
    /// The latest tick considered (Unix seconds); `None`: none yet.
    pub through: Option<i64>,
    /// The backfill it last started, while that may still be open.
    pub open: Option<String>,
    /// Backfills started.
    pub started: u64,
    /// AU-12: the partition domain considered, the partition considered
    /// through and its position in domain order (a time window's start, a
    /// static key's index, a dynamic member's ordinal).
    pub domain: Option<String>,
    pub slice: Option<String>,
    pub at: Option<i64>,
    /// A multi domain ([`multi_candidates`]): the last position of each
    /// dimension the last completed sweep considered, the frontier of the
    /// sweep in progress, and the positions it considered through.
    pub frontier: Option<Vec<i64>>,
    pub sweep: Option<Vec<i64>>,
    pub after: Option<Vec<i64>>,
}

impl Cursor {
    /// A stored cursor; a bare number (apply's) or none is a fresh one.
    pub fn parse(text: Option<&str>) -> Option<Self> {
        let Some(text) = text else {
            return Some(Self::default());
        };
        if text.parse::<i64>().is_ok() {
            return Some(Self::default());
        }
        let value: Json = serde_json::from_str(text).ok()?;
        let name = |key: &str| match value.get(key) {
            None | Some(Json::Null) => Some(None),
            Some(name) => name.as_str().map(|n| Some(n.to_owned())),
        };
        let positions = |key: &str| match value.get(key) {
            None | Some(Json::Null) => Some(None),
            Some(list) => list
                .as_array()?
                .iter()
                .map(Json::as_i64)
                .collect::<Option<Vec<i64>>>()
                .map(Some),
        };
        Some(Self {
            through: match value.get("through") {
                None | Some(Json::Null) => None,
                Some(at) => Some(at.as_i64()?),
            },
            open: name("open")?,
            started: value.get("started").and_then(Json::as_u64).unwrap_or(0),
            domain: name("domain")?,
            slice: name("slice")?,
            at: match value.get("at") {
                None | Some(Json::Null) => None,
                Some(at) => Some(at.as_i64()?),
            },
            frontier: positions("frontier")?,
            sweep: positions("sweep")?,
            after: positions("after")?,
        })
    }

    pub fn text(&self) -> String {
        let mut value =
            json!({"through": self.through, "open": self.open, "started": self.started});
        if let Some(domain) = &self.domain {
            value["domain"] = json!(domain);
            value["slice"] = json!(self.slice);
            value["at"] = json!(self.at);
        }
        for (key, found) in [
            ("frontier", &self.frontier),
            ("sweep", &self.sweep),
            ("after", &self.after),
        ] {
            if let Some(found) = found {
                value[key] = json!(found);
            }
        }
        canonical(&value)
    }
}

/// Whether a schedule's request leaves its tick a gap (`Some(true)`),
/// not a gap (`Some(false)`), or still outstanding (`None`).
fn gap<T: Tx>(
    tx: &mut T,
    request: Option<AutomationRequestRow>,
    now_ms: i64,
) -> Result<Option<Kind>> {
    let Some(request) = request else {
        return Ok(Some(Kind::Gap));
    };
    Ok(match request.state {
        RequestState::Skipped => Some(match request.reason {
            Some(
                RequestReason::RunLimit | RequestReason::Operator | RequestReason::MissedDeadline,
            ) => Kind::Gap,
            _ => Kind::Foreign,
        }),
        RequestState::Pending => None,
        RequestState::Dispatched => {
            let finished = match (request.outcome, &request.run) {
                (Some(_), _) => true,
                (None, Some(run)) => admit::run_outcome(tx, run, now_ms)?.is_some(),
                (None, None) => false,
            };
            finished.then_some(Kind::Ran)
        }
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// Never ran: the policy fills it.
    Gap,
    /// Ran (succeeded, failed or cancelled): never filled.
    Ran,
    /// Skipped for another reason: never filled, and a range never spans it.
    Foreign,
}

/// The backfill name for a range starting at `first_s`: `POLICY-KEY`.
fn backfill_name(policy: &str, first_s: i64) -> String {
    format!("{policy}-{}", tick::key(first_s))
}

/// The name of a backfill whose `POLICY-KEY` is taken by another range
/// (the policy was retired and declared again): from the spec's digest.
fn digest_name(policy: &str, spec: &BackfillSpec) -> String {
    let digest = flow_model::identity::blob_digest(format!("{spec:?}").as_bytes());
    let hex = digest.strip_prefix("sha256:").unwrap_or(&digest);
    format!("{policy}-{}", &hex[..12])
}

/// Evaluate the locked, due, active policy `row` at `now_ms`.
pub(crate) fn evaluate<T: Tx>(
    tx: &mut T,
    row: &AutomationRow,
    now_ms: i64,
    _items: u32,
) -> Result<Step> {
    let name = row.name.as_str();
    let mut next = row.clone();
    next.last_evaluated_at_ms = Some(now_ms);
    let finish = |mut mutations: Vec<Mutation>,
                  mut next: AutomationRow,
                  result: Option<EvaluationResult>,
                  explanation: Option<Json>| {
        if let Some(explanation) = explanation {
            next.evaluation = row.evaluation + 1;
            mutations.push(Mutation::InsertEvaluation(AutomationEvaluationRow {
                automation: name.to_owned(),
                evaluation: next.evaluation,
                at_ms: now_ms,
                result: result.expect("an evaluation has a result"),
                revision_before: row.revision,
                revision_after: next.revision,
                requests: 0,
                cut: Some(canonical(&json!({"at_ms": now_ms, "cursor": row.cursor}))),
                explanation: canonical(&explanation),
                run: None,
            }));
        }
        if result.is_some() {
            next.last_result = result;
        }
        mutations.push(Mutation::UpdateAutomation {
            expect_revision: row.revision,
            expect_evaluation: row.evaluation,
            row: next,
        });
        Step {
            mutations,
            result,
            requested: 0,
        }
    };
    let changed = |result: EvaluationResult| row.last_result != Some(result);
    // A result that only repeats the last one records no evaluation.
    let wait = |mut next: AutomationRow, result: EvaluationResult, after_ms: i64, why: Json| {
        next.due_at_ms = Some(now_ms + after_ms);
        let explanation = changed(result).then_some(why);
        finish(Vec::new(), next, Some(result), explanation)
    };
    let parsed = definition(&row.document).and_then(|definition| {
        let cursor = Cursor::parse(row.cursor.as_deref()).ok_or("the cursor is malformed")?;
        Ok((definition, cursor))
    });
    let (definition, mut cursor) = match parsed {
        Ok(parsed) => parsed,
        Err(why) => {
            return Ok(wait(
                next,
                EvaluationResult::Failed,
                FAILURE_RETRY_MS,
                json!({"failed": why}),
            ));
        }
    };
    // 1. One open backfill per policy.
    if let Some(open) = cursor.open.clone() {
        let ended = tx
            .load_automation(&open)?
            .is_none_or(|backfill| backfill.state.ended());
        if !ended {
            return Ok(wait(
                next,
                EvaluationResult::BacklogFull,
                RETRY_MS,
                json!({"open": open}),
            ));
        }
        cursor.open = None;
    }
    // 2. The schedule and its flow.
    let target = |result| (result, json!({"schedule": definition.schedule}));
    let found = tx.load_automation(&definition.schedule)?.filter(|s| {
        s.kind == AutomationKind::Schedule && s.flow.as_deref() == Some(&definition.flow)
    });
    let stopped = match &found {
        None => Some(target(EvaluationResult::TargetMissing)),
        Some(s) if s.state.ended() => Some(target(EvaluationResult::TargetRetired)),
        Some(_) => match tx.load_flow(&definition.flow)? {
            None => Some(target(EvaluationResult::TargetMissing)),
            Some(flow) if flow.state == FlowState::Retired => {
                Some(target(EvaluationResult::TargetRetired))
            }
            Some(_) => None,
        },
    };
    if let Some((result, why)) = stopped {
        return Ok(wait(next, result, TARGET_RETRY_MS, why));
    }
    let found = found.expect("checked above");
    if found.state == AutomationState::Paused {
        // A paused schedule pauses its policy; nothing new is recorded.
        next.due_at_ms = Some(now_ms + TARGET_RETRY_MS);
        return Ok(finish(Vec::new(), next, None, None));
    }
    let failed = |next: AutomationRow, why: String| {
        wait(
            next,
            EvaluationResult::Failed,
            FAILURE_RETRY_MS,
            json!({"failed": why}),
        )
    };
    let calendar = match schedule::definition(&found.document) {
        Ok(calendar) => calendar.schedule,
        Err(why) => {
            return Ok(failed(
                next,
                format!("schedule {}: {why}", definition.schedule),
            ));
        }
    };
    // Ticks the schedule has evaluated: at or before its cursor.
    let Some(evaluated_ms) = found.cursor.as_deref().and_then(|c| c.parse::<i64>().ok()) else {
        return Ok(failed(next, "the schedule's cursor is not a time".into()));
    };
    let through_s = evaluated_ms.min(now_ms).div_euclid(1000);
    // 3. The window: the lookback, the schedule's start, the cursor.
    let mut from_s = definition.lookback.from_s(now_ms);
    let start = stored_values(&found.document).and_then(|values| {
        values
            .into_iter()
            .find(|value| value.path == "start")
            .and_then(|value| value.value.as_str().and_then(start_ms))
    });
    if let Some(start) = start {
        from_s = from_s.max(start.div_euclid(1000));
    }
    // AU-12: a flow of partitioned outputs fills partitions.
    match necessity(tx, &definition.flow)? {
        Ok(None) => {}
        Ok(Some(necessity)) => {
            let filled = partition_gaps(
                tx,
                &definition,
                &necessity,
                &cursor,
                from_s,
                through_s,
                now_ms,
            )?;
            let scanned = match filled {
                Ok(scanned) => scanned,
                Err(why) => return Ok(failed(next, why)),
            };
            return fill_partitions(
                tx,
                row,
                &definition,
                &calendar,
                necessity,
                scanned,
                cursor,
                next,
                FillAt {
                    now_ms,
                    from_s,
                    through_s,
                },
            );
        }
        Err(why) => return Ok(failed(next, why)),
    }
    let after_s = cursor.through.map_or(from_s - 1, |at| at.max(from_s - 1));
    let mut scanned = 0u32;
    let mut considered: Option<i64> = None;
    let mut gaps: Vec<i64> = Vec::new();
    let mut outstanding: Option<i64> = None;
    let mut position = after_s;
    let mut more = false;
    loop {
        let tick = match calendar.next_after(position) {
            Ok(Some(tick)) if tick.at_s <= through_s => tick,
            Ok(_) => break,
            Err(error) => return Ok(failed(next, format!("a tick cannot be computed: {error}"))),
        };
        if scanned == definition.max_members {
            more = true;
            break;
        }
        let request = tx.load_request(&definition.schedule, &tick::key(tick.at_s))?;
        let Some(kind) = gap(tx, request, now_ms)? else {
            outstanding = Some(tick.at_s);
            break;
        };
        scanned += 1;
        considered = Some(tick.at_s);
        position = tick.at_s;
        match kind {
            Kind::Gap => gaps.push(tick.at_s),
            Kind::Ran => {}
            // A range never spans a tick skipped for another reason.
            Kind::Foreign if !gaps.is_empty() => break,
            Kind::Foreign => {}
        }
    }
    let mut explanation = json!({
        "schedule": definition.schedule,
        "from": tick::rfc3339(from_s),
        "after": cursor.through.map(tick::rfc3339),
        "through": considered.map(tick::rfc3339),
        "examined": scanned,
    });
    if let Some(at) = outstanding {
        explanation["outstanding"] = json!(tick::key(at));
    }
    let mut mutations = Vec::new();
    let mut result = EvaluationResult::Advanced;
    // 4. Start one backfill over the gaps.
    if let (Some(first), Some(last)) = (gaps.first().copied(), gaps.last().copied()) {
        let mut spec = BackfillSpec {
            reprocess: Some(Reprocess::Missing),
            order: Some(definition.order),
            on_failure: Some(definition.on_failure),
            max_active: Some(definition.max_active),
            started_by: StartedBy::Policy(name.to_owned()),
            exclude: definition.exclude.clone(),
            ..BackfillSpec::operator(
                &definition.flow,
                Membership::Schedule {
                    schedule: definition.schedule.clone(),
                    from_ms: first * 1000,
                    to_ms: (last + 1) * 1000,
                },
            )
        };
        spec.name = Some(backfill_name(name, first));
        // The exclusion still leaves the current plan something to run.
        if !definition.exclude.is_empty() {
            let plan = match tx.load_flow(&definition.flow)? {
                Some(flow) => tx
                    .load_plan(&flow.revision)?
                    .and_then(|d| PlanSpec::parse(&d)),
                None => None,
            };
            let refused = match plan {
                None => Some("the flow's plan cannot be read".to_owned()),
                Some(plan) => link::excluded(&plan, &definition.exclude)
                    .err()
                    .map(|found| {
                        found
                            .iter()
                            .map(|d| d.message.clone())
                            .collect::<Vec<_>>()
                            .join("; ")
                    }),
            };
            if let Some(why) = refused {
                return Ok(failed(next, format!("exclude: {why}")));
            }
        }
        let mut created = backfill::create_in(tx, &spec, now_ms);
        if matches!(&created, Err(Error::Invalid(found))
            if found.first().is_some_and(|d| d.code == backfill::BACKFILL_CONFLICT))
        {
            spec.name = Some(digest_name(name, &spec));
            created = backfill::create_in(tx, &spec, now_ms);
        }
        match created {
            Ok(Some(created)) => mutations.push(Mutation::InsertAutomation(created)),
            // Started by an earlier evaluation of the same range.
            Ok(None) => {}
            Err(Error::Invalid(found)) => {
                let why = found.iter().map(|d| d.message.clone()).collect::<Vec<_>>();
                return Ok(failed(next, why.join("; ")));
            }
            Err(error) => return Err(error),
        }
        let backfill_name = spec.name.clone().expect("named above");
        cursor.open = Some(backfill_name.clone());
        cursor.started += 1;
        result = EvaluationResult::Requested;
        explanation["started"] = json!(backfill_name);
        explanation["gaps"] = json!(gaps.len());
        explanation["range"] = json!({
            "from": tick::rfc3339(first),
            "to": tick::rfc3339(last + 1),
        });
    }
    // 5. The cursor moves past everything examined.
    if let Some(at) = considered {
        cursor.through = Some(cursor.through.map_or(at, |before| before.max(at)));
    }
    let text = cursor.text();
    let moved = row.cursor.as_deref() != Some(text.as_str());
    next.cursor = Some(text);
    next.revision = row.revision + i64::from(moved);
    next.due_at_ms = Some(if cursor.open.is_some() || outstanding.is_some() {
        now_ms + RETRY_MS
    } else if more {
        now_ms
    } else {
        // Nothing new until the schedule evaluates its next tick.
        let upcoming = calendar
            .next_after(through_s)
            .ok()
            .flatten()
            .map_or(now_ms + FAILURE_RETRY_MS, |tick| tick.at_s * 1000);
        upcoming.max(now_ms + RETRY_MS)
    });
    let record = result == EvaluationResult::Requested || (moved && changed(result));
    Ok(finish(
        mutations,
        next,
        Some(result),
        record.then_some(explanation),
    ))
}

/// What AU-12 fills: one domain the flow's outputs use, and the outputs.
struct Necessity {
    domain: String,
    revision: i64,
    assets: Vec<String>,
    /// The domain's revision and, for a multi domain, each dimension
    /// domain's.
    revisions: BTreeMap<String, i64>,
    /// A multi domain's dimension domains, in order.
    dimensions: Option<Vec<String>>,
}

/// The domain whose partitions a policy of `flow` fills: `Ok(None)` when
/// the flow's current plan materializes no partitioned asset (ticks are
/// filled), `Err` when its outputs use several domains.
fn necessity<T: Tx>(
    tx: &mut T,
    flow: &str,
) -> Result<std::result::Result<Option<Necessity>, String>> {
    let Some(row) = tx.load_flow(flow)? else {
        return Ok(Ok(None));
    };
    let Some(plan) = tx
        .load_plan(&row.revision)?
        .and_then(|document| PlanSpec::parse(&document))
    else {
        return Ok(Err("the flow's plan cannot be read".to_owned()));
    };
    let used: Vec<(&String, Vec<String>)> = plan
        .partitions
        .domains
        .keys()
        .map(|domain| (domain, super::slices::outputs(&plan, domain)))
        .filter(|(_, assets)| !assets.is_empty())
        .collect();
    let (domain, assets) = match used.as_slice() {
        [] => return Ok(Ok(None)),
        [(domain, assets)] => ((*domain).clone(), assets.clone()),
        several => {
            let names: Vec<&str> = several.iter().map(|(d, _)| d.as_str()).collect();
            return Ok(Err(format!(
                "the flow's outputs use partition domains {}; automatic backfill fills \
                 one domain",
                names.join(", ")
            )));
        }
    };
    let dimensions = match plan.partitions.domains.get(&domain) {
        Some(crate::partition::DomainSpec::Multi { dimensions }) => Some(
            dimensions
                .iter()
                .map(|d| d.domain.clone())
                .collect::<Vec<_>>(),
        ),
        _ => None,
    };
    let mut revisions = BTreeMap::new();
    for name in std::iter::once(&domain).chain(dimensions.iter().flatten()) {
        match tx.load_partition_domain(name)? {
            Some(found) => revisions.insert(name.clone(), found.revision),
            None => return Ok(Err(format!("partition domain {name} is not registered"))),
        };
    }
    Ok(Ok(Some(Necessity {
        revision: revisions[&domain],
        domain,
        assets,
        revisions,
        dimensions,
    })))
}

/// What one partition scan found.
#[derive(Debug, Default)]
struct PartitionScan {
    /// The partition considered through and its position.
    considered: Option<(String, i64)>,
    gaps: Vec<String>,
    /// The partition the scan stopped before: in progress, or selected by
    /// an open request of the schedule.
    outstanding: Option<String>,
    /// More partitions follow within the window.
    more: bool,
    examined: u32,
    /// Missing partitions not filled because a scheduled run of them failed.
    failed: u32,
    /// A multi domain: the frontier this sweep runs to, and the positions
    /// of the partition considered through.
    sweep: Option<Vec<i64>>,
    considered_at: Option<Vec<i64>>,
}

/// The keys of `domain` the requests of `schedule` select (from their
/// context), split into open requests' and failed requests', among the
/// requests from tick `from_s` on (at most [`MAX_MEMBERS`] read). A
/// multi domain a request selects through its dimensions: a request with
/// a run reads what the run pinned, one without composes its context at
/// `necessity`'s revisions.
fn scheduled_selections<T: Tx>(
    tx: &mut T,
    schedule: &str,
    domains: &flow_core::slices::Domains,
    necessity: &Necessity,
    from_s: i64,
    now_ms: i64,
) -> Result<(BTreeSet<String>, BTreeSet<String>)> {
    let open_rows = tx.load_open_requests(schedule, MAX_DISCOVERY_PAGE)?;
    let mut failed_rows = Vec::new();
    let mut after = Some(tick::key(from_s - 1));
    let mut read = 0u32;
    while read < MAX_MEMBERS {
        let page = tx.load_requests(schedule, after.as_deref(), MAX_DISCOVERY_PAGE)?;
        let full = page.len() == MAX_DISCOVERY_PAGE as usize;
        after = page.last().map(|request| request.key.clone());
        read += page.len() as u32;
        for request in page {
            if request.state != RequestState::Dispatched {
                continue;
            }
            let outcome = match (request.outcome, &request.run) {
                (Some(outcome), _) => Some(outcome),
                (None, Some(run)) => admit::run_outcome(tx, run, now_ms)?.map(|(o, _)| o),
                (None, None) => None,
            };
            if matches!(outcome, Some(RunOutcome::Failed | RunOutcome::Cancelled)) {
                failed_rows.push(request);
            }
        }
        if !full {
            break;
        }
    }
    let mut open = BTreeSet::new();
    for request in &open_rows {
        // A multi sweep meets a scheduled run's keys before later members
        // (first dimension, then time): once its run has finished, the
        // request is not waited on until the schedule records its outcome.
        if let (Some(_), Some(run)) = (&necessity.dimensions, &request.run)
            && admit::run_outcome(tx, run, now_ms)?.is_some()
        {
            continue;
        }
        open.extend(request_keys(tx, request, domains, necessity, now_ms)?);
    }
    let mut failed = BTreeSet::new();
    for request in &failed_rows {
        failed.extend(request_keys(tx, request, domains, necessity, now_ms)?);
    }
    Ok((open, failed))
}

/// The keys of `necessity`'s domain one schedule request selects.
///
/// A request names a multi domain's keys only through its dimensions
/// (`partitions: {months: previous, sources: all}`): its run's pinned
/// selection is read when the run pinned one, and otherwise the request's
/// dimension selections are composed at the policy's pinned revisions.
fn request_keys<T: Tx>(
    tx: &mut T,
    request: &AutomationRequestRow,
    domains: &flow_core::slices::Domains,
    necessity: &Necessity,
    now_ms: i64,
) -> Result<Vec<String>> {
    let domain = necessity.domain.as_str();
    let parsed = serde_json::from_str::<Json>(&request.context)
        .ok()
        .and_then(|context| context.get(crate::partition::CONTEXT_FIELD).cloned())
        .and_then(|value| flow_core::slices::Selections::parse(&value).ok());
    if let Some(selection) = parsed.as_ref().and_then(|parsed| parsed.get(domain)) {
        return Ok(super::slices::member_keys(domains, domain, selection));
    }
    let (Some(dimensions), Some(parsed)) = (&necessity.dimensions, parsed) else {
        return Ok(Vec::new());
    };
    if let Some(run) = &request.run {
        let pinned = tx
            .load_run_partitions(run)?
            .into_iter()
            .find(|row| row.domain == domain)
            .and_then(|row| serde_json::from_str::<Json>(&row.selection).ok())
            .and_then(|value| flow_core::slices::Selections::parse(&json!({ domain: value })).ok());
        if let Some(selection) = pinned.and_then(|pinned| pinned.get(domain).cloned()) {
            return Ok(super::slices::member_keys(domains, domain, &selection));
        }
    }
    let dimensions: Vec<&str> = dimensions.iter().map(String::as_str).collect();
    let membership = crate::partition::StoreMembership::new(&mut *tx, &necessity.revisions);
    let pinned = flow_core::slices::Pinned {
        cut_s: now_ms.div_euclid(1000),
        membership: &membership,
        selections: &parsed,
    };
    let composed = crate::partition::compose_one(
        domains,
        domain,
        &dimensions,
        &parsed,
        &pinned,
        super::slices::MAX_PARTITION_KEYS,
    );
    if let Some(error) = membership.finish() {
        return Err(error.into());
    }
    Ok(match composed {
        Ok(Some(selection)) => super::slices::member_keys(domains, domain, &selection),
        _ => Vec::new(),
    })
}

/// The candidates of a multi domain one evaluation examines, with their
/// positions in each dimension, and the frontier its sweep runs to.
///
/// Each dimension's partitions are a time dimension's windows from the
/// lookback through the last the schedule's cursor has closed, a static
/// dimension's keys and a dynamic one's members at the pinned revision,
/// each with its position (window start, index, ordinal). A completed
/// sweep leaves the cursor's `frontier`: the last position of each
/// dimension it considered. The next sweep runs to the current last
/// positions and examines, in dimension order (first dimension, then the
/// next, so each first-dimension key catches up along time), only the
/// partitions with a coordinate beyond that frontier: a new window for
/// every key, every window of a new key. A sweep cut short by
/// `max-members` or a partition in progress keeps its frontier (`sweep`)
/// and goes on after the positions considered through (`after`).
#[allow(clippy::type_complexity)]
fn multi_candidates<T: Tx>(
    tx: &mut T,
    domains: &flow_core::slices::Domains,
    necessity: &Necessity,
    cursor: &Cursor,
    from_s: i64,
    through_s: i64,
    take: usize,
) -> Result<std::result::Result<Option<(Vec<(String, Vec<i64>)>, Vec<i64>)>, String>> {
    use flow_core::slices::Domain;
    let dimensions = necessity.dimensions.as_deref().unwrap_or_default();
    let bad = |error: flow_core::slices::Error| format!("partitions cannot be read: {error:?}");
    let mut lists: Vec<Vec<(String, i64)>> = Vec::with_capacity(dimensions.len());
    for dimension in dimensions {
        let mut list = Vec::new();
        match domains.get(dimension) {
            Ok(Domain::Time(time)) => {
                let mut current = match time.first_at_or_after(from_s) {
                    Ok(first) => first,
                    Err(error) => return Ok(Err(bad(error))),
                };
                while current.1.end_s <= through_s {
                    list.push((current.0.clone(), current.1.start_s));
                    current = match time.next(&current.0) {
                        Ok(next) => next,
                        Err(_) => break,
                    };
                }
            }
            Ok(Domain::Static(fixed)) => {
                list.extend(
                    fixed
                        .keys()
                        .iter()
                        .enumerate()
                        .map(|(i, key)| (key.clone(), i as i64)),
                );
            }
            Ok(Domain::Dynamic) => {
                let revision = necessity.revisions.get(dimension).copied().unwrap_or(0);
                let mut after = None;
                loop {
                    let rows =
                        tx.load_partition_members(dimension, revision, after, MAX_DISCOVERY_PAGE)?;
                    let full = rows.len() == MAX_DISCOVERY_PAGE as usize;
                    after = rows.last().map(|row| row.ordinal).or(after);
                    list.extend(rows.into_iter().map(|row| (row.key, row.ordinal)));
                    if !full {
                        break;
                    }
                }
            }
            Ok(Domain::Multi(_)) => return Ok(Err(format!("{dimension} is itself multi"))),
            Err(error) => return Ok(Err(bad(error))),
        }
        if list.is_empty() {
            // No partition yet: nothing to sweep, the cursor stays.
            return Ok(Ok(None));
        }
        lists.push(list);
    }
    let fits = |found: &Option<Vec<i64>>| found.clone().filter(|v| v.len() == lists.len());
    let same = cursor.domain.as_deref() == Some(necessity.domain.as_str());
    let (frontier, sweep, after) = if same {
        (
            fits(&cursor.frontier),
            fits(&cursor.sweep),
            fits(&cursor.after),
        )
    } else {
        (None, None, None)
    };
    let (target, after) = match sweep {
        Some(target) => (target, after),
        None => (
            lists
                .iter()
                .map(|list| list.last().expect("nonempty").1)
                .collect(),
            None,
        ),
    };
    for (list, last) in lists.iter_mut().zip(&target) {
        let keep = list.partition_point(|(_, at)| at <= last);
        list.truncate(keep);
    }
    if lists.iter().any(Vec::is_empty) {
        return Ok(Ok(None));
    }
    let mut picked = Vec::new();
    let mut prefix = Vec::with_capacity(lists.len());
    walk(
        &lists,
        frontier.as_deref(),
        after.as_deref(),
        0,
        &mut prefix,
        frontier.is_some(),
        after.is_some(),
        take,
        &mut picked,
    );
    let candidates = picked
        .into_iter()
        .map(|at: Vec<usize>| {
            let parts: Vec<&str> = at
                .iter()
                .zip(&lists)
                .map(|(i, list)| list[*i].0.as_str())
                .collect();
            let positions = at.iter().zip(&lists).map(|(i, list)| list[*i].1).collect();
            (flow_core::slices::key::join(&parts), positions)
        })
        .collect();
    Ok(Ok(Some((candidates, target))))
}

/// The partitions of `lists` (each dimension's, ascending by position)
/// in dimension order, strictly after the positions `after`, outside the
/// box of positions at or before `frontier`, at most `take`. `old`: the
/// prefix so far lies inside that box; `tight`: it equals `after`'s.
#[allow(clippy::too_many_arguments)]
fn walk(
    lists: &[Vec<(String, i64)>],
    frontier: Option<&[i64]>,
    after: Option<&[i64]>,
    d: usize,
    prefix: &mut Vec<usize>,
    old: bool,
    tight: bool,
    take: usize,
    out: &mut Vec<Vec<usize>>,
) {
    let list = &lists[d];
    let last = d + 1 == lists.len();
    let mut start = match after {
        Some(after) if tight => list.partition_point(|(_, at)| *at < after[d]),
        _ => 0,
    };
    if let (true, true, Some(frontier)) = (last, old, frontier) {
        start = start.max(list.partition_point(|(_, at)| *at <= frontier[d]));
    }
    for (i, (_, at)) in list.iter().enumerate().skip(start) {
        if out.len() >= take {
            return;
        }
        let tight_here = tight && after.is_some_and(|after| *at == after[d]);
        prefix.push(i);
        if last {
            if !tight_here {
                out.push(prefix.clone());
            }
        } else {
            let old_here = old && frontier.is_some_and(|frontier| *at <= frontier[d]);
            walk(
                lists,
                frontier,
                after,
                d + 1,
                prefix,
                old_here,
                tight_here,
                take,
                out,
            );
        }
        prefix.pop();
    }
}

/// The partitions of `necessity` after the policy's cursor, within the
/// window, at most `max-members`: which are gaps, and where the scan
/// stopped. `Err`: the evaluation fails with this reason.
fn partition_gaps<T: Tx>(
    tx: &mut T,
    definition: &Definition,
    necessity: &Necessity,
    cursor: &Cursor,
    from_s: i64,
    through_s: i64,
    now_ms: i64,
) -> Result<std::result::Result<PartitionScan, String>> {
    use flow_core::slices::Domain;
    let domain = necessity.domain.as_str();
    let domains = match super::slices::domains_at(tx, &necessity.revisions) {
        Ok(domains) => domains,
        Err(Error::Store(StoreError::Corrupt(why))) => return Ok(Err(why)),
        Err(error) => return Err(error),
    };
    let same = cursor.domain.as_deref() == Some(domain);
    let after_at = if same { cursor.at } else { None };
    let after_key = if same { cursor.slice.clone() } else { None };
    let take = definition.max_members as usize + 1;
    // Candidates in domain order, with their positions.
    let mut candidates: Vec<(String, i64)> = Vec::new();
    let mut positions: Vec<Vec<i64>> = Vec::new();
    let mut sweep: Option<Vec<i64>> = None;
    let bad = |error: flow_core::slices::Error| format!("partitions cannot be read: {error:?}");
    match domains.get(domain) {
        Ok(Domain::Time(time)) => {
            let first = match time.first_at_or_after(from_s) {
                Ok(first) => first,
                Err(error) => return Ok(Err(bad(error))),
            };
            let mut current = match (&after_key, after_at) {
                (Some(key), Some(at)) if at >= first.1.start_s => match time.next(key) {
                    Ok(next) => next,
                    Err(error) => return Ok(Err(bad(error))),
                },
                _ => first,
            };
            // Closed by the schedule's cursor: the window has ended.
            while current.1.end_s <= through_s && candidates.len() < take {
                candidates.push((current.0.clone(), current.1.start_s));
                current = match time.next(&current.0) {
                    Ok(next) => next,
                    Err(_) => break,
                };
            }
        }
        Ok(Domain::Static(fixed)) => {
            let from = after_at.map_or(0, |at| at + 1).max(0) as usize;
            for (i, key) in fixed.keys().iter().enumerate().skip(from).take(take) {
                candidates.push((key.clone(), i as i64));
            }
        }
        Ok(Domain::Dynamic) => {
            let mut after = after_at;
            while candidates.len() < take {
                let want = (take - candidates.len()).min(MAX_DISCOVERY_PAGE as usize) as u32;
                let rows = tx.load_partition_members(domain, necessity.revision, after, want)?;
                let full = rows.len() == want as usize;
                after = rows.last().map(|row| row.ordinal).or(after);
                candidates.extend(rows.into_iter().map(|row| (row.key, row.ordinal)));
                if !full {
                    break;
                }
            }
        }
        Ok(Domain::Multi(_)) => {
            match multi_candidates(tx, &domains, necessity, cursor, from_s, through_s, take)? {
                Ok(Some((found, target))) => {
                    for (key, at) in found {
                        candidates.push((key, 0));
                        positions.push(at);
                    }
                    sweep = Some(target);
                }
                Ok(None) => {}
                Err(why) => return Ok(Err(why)),
            }
        }
        Err(error) => return Ok(Err(bad(error))),
    }
    let mut out = PartitionScan {
        sweep,
        ..PartitionScan::default()
    };
    if candidates.len() > definition.max_members as usize {
        candidates.truncate(definition.max_members as usize);
        out.more = true;
    }
    if candidates.is_empty() {
        return Ok(Ok(out));
    }
    let (open, failed) = scheduled_selections(
        tx,
        &definition.schedule,
        &domains,
        necessity,
        from_s,
        now_ms,
    )?;
    let mut index = 0usize;
    for batch in candidates.chunks(MAX_DISCOVERY_PAGE as usize) {
        let keys: Vec<String> = batch.iter().map(|(key, _)| key.clone()).collect();
        let mut seen: BTreeMap<String, Vec<(Status, Status, SliceState)>> = BTreeMap::new();
        for asset in &necessity.assets {
            let read = status::read(
                tx,
                &StatusQuery {
                    asset,
                    span: Span::Keys(keys.clone()),
                    only: None,
                    after: None,
                    limit: keys.len() as u32,
                },
                MAX_DISCOVERY_PAGE as usize,
                now_ms,
            );
            match read {
                Ok(found) => {
                    for slice in found.slices {
                        seen.entry(slice.key).or_default().push((
                            slice.status,
                            slice.standing,
                            slice.state,
                        ));
                    }
                }
                Err(Error::Invalid(found)) => {
                    let why: Vec<String> = found.into_iter().map(|d| d.message).collect();
                    return Ok(Err(why.join("; ")));
                }
                Err(error) => return Err(error),
            }
        }
        for (key, at) in batch {
            let found = seen.get(key).map(Vec::as_slice).unwrap_or(&[]);
            if open.contains(key) || found.iter().any(|(s, ..)| *s == Status::InProgress) {
                out.outstanding = Some(key.clone());
                out.more = false;
                return Ok(Ok(out));
            }
            out.examined += 1;
            out.considered = Some((key.clone(), *at));
            if let Some(at) = positions.get(index) {
                out.considered_at = Some(at.clone());
            }
            index += 1;
            let missing = found.iter().any(|(_, standing, state)| {
                *standing == Status::Missing && *state == SliceState::Required
            });
            if missing && failed.contains(key) {
                out.failed += 1;
            } else if missing {
                out.gaps.push(key.clone());
            }
        }
    }
    Ok(Ok(out))
}

/// The instants of one policy evaluation.
struct FillAt {
    now_ms: i64,
    from_s: i64,
    through_s: i64,
}

/// Steps 4 and 5 over partitions: start one backfill of the gaps and move
/// the cursor past what was considered.
#[allow(clippy::too_many_arguments)]
fn fill_partitions<T: Tx>(
    tx: &mut T,
    row: &AutomationRow,
    definition: &Definition,
    calendar: &tick::Schedule,
    necessity: Necessity,
    scan: PartitionScan,
    mut cursor: Cursor,
    mut next: AutomationRow,
    at: FillAt,
) -> Result<Step> {
    let name = row.name.as_str();
    let now_ms = at.now_ms;
    let mut explanation = json!({
        "schedule": definition.schedule,
        "domain": necessity.domain,
        "revision": necessity.revision,
        "from": tick::rfc3339(at.from_s),
        "after": if cursor.domain.as_deref() == Some(necessity.domain.as_str()) {
            json!(cursor.slice)
        } else {
            Json::Null
        },
        "through": scan.considered.as_ref().map(|(key, _)| key.clone()),
        "examined": scan.examined,
    });
    if let Some(key) = &scan.outstanding {
        explanation["outstanding"] = json!(key);
    }
    if scan.failed > 0 {
        explanation["failed_not_filled"] = json!(scan.failed);
    }
    let mut mutations = Vec::new();
    let mut result = EvaluationResult::Advanced;
    if let (Some(first), Some(last)) = (scan.gaps.first(), scan.gaps.last()) {
        let mut spec = BackfillSpec {
            reprocess: Some(Reprocess::Missing),
            order: Some(definition.order),
            on_failure: Some(definition.on_failure),
            max_active: Some(definition.max_active),
            started_by: StartedBy::Policy(name.to_owned()),
            exclude: definition.exclude.clone(),
            ..BackfillSpec::operator(
                &definition.flow,
                Membership::Partitions {
                    domain: Some(necessity.domain.clone()),
                    selection: flow_core::slices::Selection::keys(scan.gaps.iter().cloned()),
                    chunk: None,
                    assets: Vec::new(),
                },
            )
        };
        spec.name = Some(digest_name(name, &spec));
        if !definition.exclude.is_empty() {
            let plan = match tx.load_flow(&definition.flow)? {
                Some(flow) => tx
                    .load_plan(&flow.revision)?
                    .and_then(|d| PlanSpec::parse(&d)),
                None => None,
            };
            let refused = match plan {
                None => Some("the flow's plan cannot be read".to_owned()),
                Some(plan) => link::excluded(&plan, &definition.exclude)
                    .err()
                    .map(|found| {
                        found
                            .iter()
                            .map(|d| d.message.clone())
                            .collect::<Vec<_>>()
                            .join("; ")
                    }),
            };
            if let Some(why) = refused {
                next.due_at_ms = Some(now_ms + FAILURE_RETRY_MS);
                return Ok(failed_step(row, next, now_ms, format!("exclude: {why}")));
            }
        }
        match backfill::create_in(tx, &spec, now_ms) {
            Ok(Some(created)) => mutations.push(Mutation::InsertAutomation(created)),
            Ok(None) => {}
            Err(Error::Invalid(found)) => {
                let why = found.iter().map(|d| d.message.clone()).collect::<Vec<_>>();
                next.due_at_ms = Some(now_ms + FAILURE_RETRY_MS);
                return Ok(failed_step(row, next, now_ms, why.join("; ")));
            }
            Err(error) => return Err(error),
        }
        let started = spec.name.clone().expect("named above");
        cursor.open = Some(started.clone());
        cursor.started += 1;
        result = EvaluationResult::Requested;
        explanation["started"] = json!(started);
        explanation["gaps"] = json!(scan.gaps.len());
        explanation["range"] = json!({"first": first, "last": last});
    }
    if cursor.domain.as_deref() != Some(necessity.domain.as_str()) {
        cursor.domain = Some(necessity.domain.clone());
        cursor.slice = None;
        cursor.at = None;
        cursor.frontier = None;
        cursor.sweep = None;
        cursor.after = None;
    }
    if let Some((key, position)) = &scan.considered {
        cursor.slice = Some(key.clone());
        if necessity.dimensions.is_none() {
            cursor.at = Some(*position);
        }
    }
    if let Some(target) = &scan.sweep {
        if let Some(at) = &scan.considered_at {
            cursor.after = Some(at.clone());
        }
        if scan.more || scan.outstanding.is_some() {
            cursor.sweep = Some(target.clone());
        } else {
            // The sweep is complete: its frontier is considered.
            cursor.frontier = Some(target.clone());
            cursor.sweep = None;
            cursor.after = None;
        }
    }
    let text = cursor.text();
    let moved = row.cursor.as_deref() != Some(text.as_str());
    next.cursor = Some(text);
    next.revision = row.revision + i64::from(moved);
    next.due_at_ms = Some(if cursor.open.is_some() || scan.outstanding.is_some() {
        now_ms + RETRY_MS
    } else if scan.more {
        now_ms
    } else {
        let upcoming = calendar
            .next_after(at.through_s)
            .ok()
            .flatten()
            .map_or(now_ms + FAILURE_RETRY_MS, |tick| tick.at_s * 1000);
        upcoming.max(now_ms + RETRY_MS)
    });
    if result == EvaluationResult::Requested || (moved && row.last_result != Some(result)) {
        next.evaluation = row.evaluation + 1;
        mutations.push(evaluation_row(row, &next, now_ms, result, &explanation));
    }
    next.last_result = Some(result);
    mutations.push(Mutation::UpdateAutomation {
        expect_revision: row.revision,
        expect_evaluation: row.evaluation,
        row: next,
    });
    Ok(Step {
        mutations,
        result: Some(result),
        requested: 0,
    })
}

fn evaluation_row(
    row: &AutomationRow,
    next: &AutomationRow,
    now_ms: i64,
    result: EvaluationResult,
    explanation: &Json,
) -> Mutation {
    Mutation::InsertEvaluation(AutomationEvaluationRow {
        automation: row.name.clone(),
        evaluation: next.evaluation,
        at_ms: now_ms,
        result,
        revision_before: row.revision,
        revision_after: next.revision,
        requests: 0,
        cut: Some(canonical(&json!({"at_ms": now_ms, "cursor": row.cursor}))),
        explanation: canonical(explanation),
        run: None,
    })
}

/// A failed evaluation over partitions (recorded when the result changes).
fn failed_step(row: &AutomationRow, mut next: AutomationRow, now_ms: i64, why: String) -> Step {
    let result = EvaluationResult::Failed;
    let mut mutations = Vec::new();
    if row.last_result != Some(result) {
        next.evaluation = row.evaluation + 1;
        mutations.push(evaluation_row(
            row,
            &next,
            now_ms,
            result,
            &json!({"failed": why}),
        ));
    }
    next.last_result = Some(result);
    mutations.push(Mutation::UpdateAutomation {
        expect_revision: row.revision,
        expect_evaluation: row.evaluation,
        row: next,
    });
    Step {
        mutations,
        result: Some(result),
        requested: 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lookbacks_are_a_date_an_instant_or_a_duration() {
        assert_eq!(Lookback::parse("1970-01-02"), Some(Lookback::Since(86_400)));
        assert_eq!(
            Lookback::parse("1970-01-01T00:01:00Z"),
            Some(Lookback::Since(60))
        );
        assert_eq!(
            Lookback::parse("30d"),
            Some(Lookback::Within(30 * 86_400_000))
        );
        assert_eq!(Lookback::parse("forever"), None);
        assert_eq!(Lookback::parse("0d"), None);
        assert_eq!(Lookback::parse("1970-13-01"), None);
        // A tick exactly at the window's edge is inside it.
        assert_eq!(Lookback::Within(60_000).from_s(120_000), 60);
        assert_eq!(Lookback::Within(60_000).from_s(120_500), 61);
    }

    #[test]
    fn cursors_round_trip_and_a_bare_number_is_fresh() {
        let cursor = Cursor {
            through: Some(7),
            open: Some("s.fill-x".into()),
            started: 2,
            ..Cursor::default()
        };
        assert_eq!(Cursor::parse(Some(&cursor.text())), Some(cursor));
        let cursor = Cursor {
            domain: Some("days".into()),
            slice: Some("2024-11-03".into()),
            at: Some(1_730_592_000),
            ..Cursor::default()
        };
        assert_eq!(Cursor::parse(Some(&cursor.text())), Some(cursor));
        assert_eq!(
            Cursor::parse(Some("1700000000000")),
            Some(Cursor::default())
        );
        assert_eq!(Cursor::parse(None), Some(Cursor::default()));
        assert_eq!(Cursor::parse(Some("{")), None);
    }

    #[test]
    fn a_multi_sweep_examines_what_lies_beyond_its_frontier_in_dimension_order() {
        let list = |items: &[(&str, i64)]| -> Vec<(String, i64)> {
            items.iter().map(|(k, at)| ((*k).to_owned(), *at)).collect()
        };
        let keys = |lists: &[Vec<(String, i64)>], picked: Vec<Vec<usize>>| -> Vec<String> {
            picked
                .into_iter()
                .map(|at| {
                    at.iter()
                        .zip(lists)
                        .map(|(i, l)| l[*i].0.clone())
                        .collect::<Vec<_>>()
                        .join("|")
                })
                .collect()
        };
        let lists = vec![
            list(&[("a", 1), ("b", 2), ("c", 5)]),
            list(&[("m1", 10), ("m2", 20), ("m3", 30)]),
        ];
        let run = |frontier: Option<&[i64]>, after: Option<&[i64]>, take: usize| {
            let mut out = Vec::new();
            walk(
                &lists,
                frontier,
                after,
                0,
                &mut Vec::new(),
                frontier.is_some(),
                after.is_some(),
                take,
                &mut out,
            );
            keys(&lists, out)
        };
        assert_eq!(run(None, None, 4), ["a|m1", "a|m2", "a|m3", "b|m1"]);
        assert_eq!(run(None, Some(&[2, 10]), 3), ["b|m2", "b|m3", "c|m1"]);
        // Frontier (b, m2): a new month for a and b, every month of c.
        assert_eq!(
            run(Some(&[2, 20]), None, 10),
            ["a|m3", "b|m3", "c|m1", "c|m2", "c|m3"]
        );
        assert_eq!(
            run(Some(&[2, 20]), Some(&[2, 30]), 10),
            ["c|m1", "c|m2", "c|m3"]
        );
        assert!(run(Some(&[5, 30]), None, 10).is_empty());
        let cursor = Cursor {
            domain: Some("source.month".into()),
            slice: Some("b|m2".into()),
            frontier: Some(vec![2, 20]),
            sweep: Some(vec![5, 30]),
            after: Some(vec![2, 30]),
            ..Cursor::default()
        };
        assert_eq!(Cursor::parse(Some(&cursor.text())), Some(cursor));
    }

    #[test]
    fn a_schedule_name_leaves_room_for_the_backfill_name() {
        let schedule = "s".repeat(MAX_SCHEDULE_NAME);
        let spec = BackfillSpec::operator("f", Membership::Keys(Vec::new()));
        for named in [
            backfill_name(&name(&schedule), 4_000_000_000),
            digest_name(&name(&schedule), &spec),
        ] {
            assert!(
                named.len() <= backfill::MAX_NAME_BYTES && valid_key(&named),
                "{named}"
            );
        }
    }
}
