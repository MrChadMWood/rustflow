//! Schedule evaluation (AU-02): one store transaction per due schedule
//! that computes its ticks in `(cursor, now]` from the stored definition
//! and pinned calendar, applies `catchup` and `start-deadline`, admits
//! requests through [`super::admit`] and moves the cursor forward.
//!
//! The definition is the document project apply writes (PC-11): the
//! values `cron` or `every`, `timezone`, `calendar`, `catchup.mode`,
//! `catchup.order`, `catchup.on-failure`, `catchup.batch`,
//! `start-deadline`, `max-backlog` and `partitions` (the tick-to-partition
//! rule, [`super::partitions`]). The cursor is decimal Unix
//! milliseconds, "evaluated through"; a schedule without one starts at its
//! row's `changed_at_ms`.

use super::admit::{self, Member, OnFailure, Order, Policy, Stop};
use super::partitions::{self as tick_partitions, Mapper};
use crate::project::{canonical, duration_ms, refusal, stored_values};
use crate::*;
use flow_core::tick::{self, CivilRule, Cron, Offsets, Schedule, Spec, Tick, TickError};
use serde_json::{Value as Json, json};

/// How long a schedule whose backlog is full waits before it looks again.
pub const BACKLOG_RETRY_MS: i64 = 10_000;
/// How long a schedule whose target flow is retired or missing waits.
pub const TARGET_RETRY_MS: i64 = 60_000;
/// How long a schedule that cannot be evaluated waits (a malformed
/// definition, or a tick past its pinned calendar).
pub const FAILURE_RETRY_MS: i64 = 3_600_000;
/// The default `max-backlog`.
pub const DEFAULT_MAX_BACKLOG: u32 = 16;
/// Requested ticks whose selection one evaluation's explanation lists.
const EXPLAINED_SELECTIONS: usize = 32;

/// What happens when an evaluation finds more than one tick due.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Catchup {
    /// The latest due tick runs; the earlier ones are one coalesced range.
    Latest,
    /// Every due tick runs, oldest first, paged.
    All,
    /// Only a tick that is the only one due runs.
    None,
}

impl Catchup {
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "latest" => Some(Self::Latest),
            "all" => Some(Self::All),
            "none" => Some(Self::None),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Latest => "latest",
            Self::All => "all",
            Self::None => "none",
        }
    }
}

/// A stored schedule definition, as the evaluator reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Definition {
    pub schedule: Schedule,
    pub catchup: Catchup,
    pub order: Order,
    pub on_failure: OnFailure,
    /// `None`: `max_backlog`.
    pub batch: Option<u32>,
    pub start_deadline_ms: Option<i64>,
    pub max_backlog: u32,
    /// The tick-to-partition rule (PT-08); `None`: ticks select nothing.
    pub partitions: Option<tick_partitions::Spec>,
}

/// Read a schedule definition document.
pub fn definition(document: &str) -> std::result::Result<Definition, String> {
    let values = stored_values(document).ok_or("the definition is not a value document")?;
    let get = |path: &str| {
        values
            .iter()
            .find(|value| value.path == path)
            .map(|value| &value.value)
            .filter(|value| !value.is_null())
    };
    let text = |path: &str| get(path).and_then(Json::as_str);
    let positive = |path: &str, default: u32| -> std::result::Result<u32, String> {
        match get(path) {
            None => Ok(default),
            Some(value) => value
                .as_u64()
                .and_then(|n| u32::try_from(n).ok())
                .filter(|n| *n >= 1)
                .ok_or_else(|| format!("{path} must be a positive integer")),
        }
    };
    let spec = match (text("cron"), text("every")) {
        (Some(cron), None) => Spec::Cron(Cron::parse(cron)?),
        (None, Some(every)) => {
            let ms = duration_ms(every)
                .flatten()
                .filter(|ms| *ms >= 60_000 && ms % 1000 == 0)
                .ok_or("every must be a duration of at least 60s")?;
            Spec::Every {
                interval_s: ms / 1000,
            }
        }
        _ => return Err("a schedule has exactly one of cron and every".to_owned()),
    };
    let zone = text("timezone").unwrap_or("UTC");
    let offsets = match get("calendar") {
        _ if zone == "UTC" => Offsets::Fixed,
        Some(calendar) => {
            if calendar["zone"].as_str() != Some(zone) {
                return Err("the calendar is not the timezone's".to_owned());
            }
            let intervals = calendar["intervals"]
                .as_array()
                .ok_or("the calendar has no intervals")?
                .iter()
                .map(|item| {
                    let item = item.as_array().filter(|item| item.len() == 3)?;
                    Some((
                        item[0].as_i64()?,
                        item[1].as_i64()?,
                        i32::try_from(item[2].as_i64()?).ok()?,
                    ))
                })
                .collect::<Option<Vec<_>>>()
                .ok_or("a calendar interval is malformed")?;
            Offsets::table(intervals)?
        }
        None => return Err(format!("timezone {zone} has no pinned calendar")),
    };
    let word = |path: &str, default: &str| text(path).unwrap_or(default).to_owned();
    let catchup = Catchup::parse(&word("catchup.mode", "latest")).ok_or("bad catchup.mode")?;
    let order = Order::parse(&word("catchup.order", "any")).ok_or("bad catchup.order")?;
    let on_failure =
        OnFailure::parse(&word("catchup.on-failure", "wait")).ok_or("bad catchup.on-failure")?;
    let start_deadline_ms = match text("start-deadline") {
        None => None,
        Some(text) => Some(
            duration_ms(text)
                .flatten()
                .ok_or("start-deadline must be a duration")?,
        ),
    };
    Ok(Definition {
        schedule: Schedule { spec, offsets },
        catchup,
        order,
        on_failure,
        batch: match get("catchup.batch") {
            None => None,
            Some(_) => Some(positive("catchup.batch", 1)?),
        },
        start_deadline_ms,
        max_backlog: positive("max-backlog", DEFAULT_MAX_BACKLOG)?,
        partitions: get("partitions")
            .map(tick_partitions::Spec::parse)
            .transpose()?,
    })
}

/// Whether a request of this schedule stays `pending` when its flow is at
/// its run limit (`catchup: all`), rather than being skipped.
pub fn keeps_pending_at_limit(row: &AutomationRow) -> bool {
    definition(&row.document).is_ok_and(|definition| definition.catchup == Catchup::All)
}

/// The run context of a tick (section 2.2 of the design): why the run
/// started, as the canonical document [`crate::context_document`] makes
/// (AU-03). A schedule has no `params`.
pub fn context(automation: &str, tick: &Tick, previous: Option<&Tick>) -> String {
    context_with(automation, tick, previous, None)
}

/// [`context`] with the tick's partition selection (`context.partitions`,
/// canonical [`flow_core::slices::Selections::to_json`]).
pub fn context_with(
    automation: &str,
    tick: &Tick,
    previous: Option<&Tick>,
    partitions: Option<&Json>,
) -> String {
    let at = tick::rfc3339(tick.at_s);
    let mut civil = json!({"rule": tick.rule.as_str()});
    if let Some(local) = tick.local_s {
        civil["local"] = json!(tick::civil_label(local));
    }
    if let Some(offset) = tick.offset_s {
        civil["offset_s"] = json!(offset);
    }
    let document = json!({
        "automation": automation,
        "kind": "schedule",
        "key": tick::key(tick.at_s),
        "scheduled_at": at,
        "interval": {
            "start": previous.map(|previous| tick::rfc3339(previous.at_s)),
            "end": at,
        },
        "civil": civil,
    });
    let mut document = document;
    if let Some(partitions) = partitions {
        document[crate::partition::CONTEXT_FIELD] = partitions.clone();
    }
    // Every field is bounded (a resource name, a UTC key, timestamps and at
    // most a few domains with one key or one range each), so the object is
    // far below the 4096-byte limit.
    crate::context_document(&document).expect("a tick context is a small object")
}

fn range(from: &Tick, to: &Tick) -> Json {
    json!({"from": tick::rfc3339(from.at_s), "to": tick::rfc3339(to.at_s)})
}

/// One schedule's step, ready to apply.
pub(crate) struct Step {
    pub mutations: Vec<Mutation>,
    /// The result recorded on the row; `None` when nothing was due.
    pub result: Option<EvaluationResult>,
    /// Requests that will run.
    pub requested: u32,
}

/// Evaluate the locked, due, active schedule `row` at `now_ms`, admitting
/// at most `items` requests.
pub(crate) fn evaluate<T: Tx>(
    tx: &mut T,
    row: &AutomationRow,
    now_ms: i64,
    items: u32,
) -> Result<Step> {
    let name = row.name.as_str();
    let flow = row
        .flow
        .clone()
        .ok_or_else(|| StoreError::Corrupt(format!("schedule {name} without a flow")))?;
    let parsed = definition(&row.document);
    let backlog = parsed
        .as_ref()
        .map_or(DEFAULT_MAX_BACKLOG, |d| d.max_backlog);
    let cursor = match row.cursor.as_deref().map(str::parse::<i64>) {
        None => Ok(row.changed_at_ms),
        Some(Ok(cursor)) => Ok(cursor),
        Some(Err(_)) => Err("the cursor is not a time".to_owned()),
    };
    let previous_key = match (&parsed, &cursor) {
        (Ok(definition), Ok(cursor)) if definition.order == Order::Sequential => definition
            .schedule
            .latest_through(cursor.div_euclid(1000))
            .ok()
            .flatten()
            .map(|tick| tick::key(tick.at_s)),
        _ => None,
    };
    let (mut mutations, standing) =
        admit::track(tx, name, now_ms, backlog, previous_key.as_deref())?;
    let mut next = row.clone();
    next.last_evaluated_at_ms = Some(now_ms);
    let finish = |mut mutations: Vec<Mutation>,
                  mut next: AutomationRow,
                  result: Option<EvaluationResult>,
                  evaluation: Option<(Json, i64)>,
                  requested: u32| {
        if let Some((explanation, requests)) = evaluation {
            next.evaluation = row.evaluation + 1;
            mutations.push(Mutation::InsertEvaluation(AutomationEvaluationRow {
                automation: name.to_owned(),
                evaluation: next.evaluation,
                at_ms: now_ms,
                result: result.expect("an evaluation has a result"),
                revision_before: row.revision,
                revision_after: next.revision,
                requests,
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
            requested,
        }
    };
    // A result that only repeats the row's last one records no evaluation.
    let changed = |result: EvaluationResult| row.last_result != Some(result);
    let failed = |mutations: Vec<Mutation>, mut next: AutomationRow, why: String| {
        next.due_at_ms = Some(now_ms + FAILURE_RETRY_MS);
        let result = EvaluationResult::Failed;
        let evaluation = changed(result).then(|| (json!({"failed": why}), 0));
        finish(mutations, next, Some(result), evaluation, 0)
    };
    let (definition, cursor) = match (parsed, cursor) {
        (Ok(definition), Ok(cursor)) => (definition, cursor),
        (Err(why), _) | (_, Err(why)) => return Ok(failed(mutations, next, why)),
    };
    // The target: a retired or missing flow admits no run, so its ticks
    // are passed over, and a reactivated flow resumes from then on.
    let stored_flow = tx.load_flow(&flow)?;
    let target = match &stored_flow {
        None => Some(EvaluationResult::TargetMissing),
        Some(flow) if flow.state == FlowState::Retired => Some(EvaluationResult::TargetRetired),
        Some(_) => None,
    };
    if let Some(result) = target {
        let moved = cursor < now_ms;
        next.cursor = Some(now_ms.max(cursor).to_string());
        next.revision = row.revision + i64::from(moved);
        next.due_at_ms = Some(now_ms + TARGET_RETRY_MS);
        let evaluation = changed(result).then(|| {
            let mut explanation = json!({"target": flow});
            if moved {
                explanation["passed_over"] = json!({"after_ms": cursor, "through_ms": now_ms});
            }
            (explanation, 0)
        });
        return Ok(finish(mutations, next, Some(result), evaluation, 0));
    }
    // The tick-to-partition rule, against the flow's current plan and each
    // domain's current revision (PT-08).
    let mapper = match &definition.partitions {
        None => None,
        Some(spec) => {
            let revision = &stored_flow.as_ref().expect("an active target").revision;
            match Mapper::read(tx, Some(spec), revision)? {
                Ok(mapper) => mapper,
                Err(why) => return Ok(failed(mutations, next, why)),
            }
        }
    };
    let select = |tick: &Tick| -> std::result::Result<Option<Json>, String> {
        match &mapper {
            None => Ok(None),
            Some(mapper) => mapper
                .select(tick.at_s)
                .map(|selections| Some(selections.to_json()))
                .map_err(|error| format!("tick {}: {error}", tick::rfc3339(tick.at_s))),
        }
    };
    let after_s = cursor.div_euclid(1000);
    let through_s = now_ms.div_euclid(1000);
    let ticks = (|| -> std::result::Result<_, TickError> {
        let first = definition.schedule.next_after(after_s)?;
        let Some(first) = first.filter(|tick| tick.at_s <= through_s) else {
            return Ok(None);
        };
        let last = definition
            .schedule
            .latest_through(through_s)?
            .unwrap_or(first);
        Ok(Some((first, last)))
    })();
    let (first, last) = match ticks {
        Err(error) => {
            return Ok(failed(
                mutations,
                next,
                tick_error(&row.name, &definition.schedule, error),
            ));
        }
        Ok(None) => {
            // Nothing due: only the due time moves.
            next.due_at_ms = match definition.schedule.next_after(after_s.max(through_s)) {
                Ok(tick) => tick.map(|tick| tick.at_s * 1000),
                Err(_) => Some(now_ms + FAILURE_RETRY_MS),
            };
            return Ok(finish(mutations, next, None, None, 0));
        }
        Ok(Some(ticks)) => ticks,
    };
    let late = |tick: &Tick| {
        definition
            .start_deadline_ms
            .is_some_and(|deadline| now_ms - tick.at_s * 1000 > deadline)
    };
    let member = |tick: &Tick,
                  previous: Option<&Tick>,
                  partitions: Option<&Json>,
                  skip: Option<RequestReason>| Member {
        key: tick::key(tick.at_s),
        flow: flow.clone(),
        context: context_with(name, tick, previous, partitions),
        ordinal: None,
        skip,
    };
    let schedule = &definition.schedule;
    let mut explanation = json!({
        "catchup": definition.catchup.as_str(),
        "through": tick::rfc3339(through_s),
    });
    let mut members: Vec<std::result::Result<Member, String>> = Vec::new();
    let paged = definition.catchup == Catchup::All;
    let mut start = first;
    let mut tick_error = None;
    match definition.catchup {
        Catchup::Latest | Catchup::None => {
            let only = first.at_s == last.at_s;
            if !only && definition.catchup == Catchup::Latest {
                let before = schedule.before(last.at_s).ok().flatten().unwrap_or(first);
                explanation["coalesced"] = range(&first, &before);
            }
            if only || definition.catchup == Catchup::Latest {
                let previous = schedule.before(last.at_s).ok().flatten();
                let skip = late(&last).then_some(RequestReason::MissedDeadline);
                members.push(
                    select(&last).map(|partitions| {
                        member(&last, previous.as_ref(), partitions.as_ref(), skip)
                    }),
                );
            } else {
                explanation["missed"] = range(&first, &last);
            }
        }
        Catchup::All => {
            // Ticks past the start deadline are one range, never rows.
            if let Some(deadline) = definition.start_deadline_ms {
                let cutoff_s = (now_ms - deadline + 999).div_euclid(1000) - 1;
                if cutoff_s > after_s {
                    match schedule.next_after(cutoff_s) {
                        Ok(Some(within)) if within.at_s > first.at_s => {
                            let before = schedule.before(within.at_s).ok().flatten();
                            explanation["missed_deadline"] =
                                range(&first, &before.unwrap_or(first));
                            start = within;
                        }
                        Ok(_) => {}
                        Err(error) => tick_error = Some(error),
                    }
                }
            }
        }
    }
    if let Some(error) = tick_error {
        return Ok(failed(mutations, next, error.to_string()));
    }
    let policy = Policy {
        order: definition.order,
        on_failure: definition.on_failure,
        batch: if paged {
            definition
                .batch
                .unwrap_or(definition.max_backlog)
                .min(items.max(1))
        } else {
            1
        },
        max_outstanding: definition.max_backlog,
    };
    let evaluation = row.evaluation + 1;
    let admitted = if paged {
        // Lazily, oldest first: a long outage is never enumerated. Due
        // ticks that map to the same selection are one group: the latest
        // runs, the earlier ones are `skipped: same_partition` (the next
        // due tick is computed ahead to tell).
        let mut previous = schedule.before(start.at_s).ok().flatten();
        let mut cursor_tick = Some(start);
        let mut ahead: Option<(Tick, Option<Json>)> = None;
        let lazy = std::iter::from_fn(|| {
            let tick = cursor_tick.take().filter(|tick| tick.at_s <= through_s)?;
            let partitions = match ahead.take() {
                Some((at, partitions)) if at.at_s == tick.at_s => partitions,
                _ => match select(&tick) {
                    Ok(partitions) => partitions,
                    Err(why) => return Some(Err(why)),
                },
            };
            let next = match schedule.next_after(tick.at_s) {
                Ok(next) => next,
                Err(error) => return Some(Err(error.to_string())),
            };
            let mut skip = None;
            if let Some(selected) = &partitions
                && let Some(due) = next.filter(|next| next.at_s <= through_s)
            {
                let following = match select(&due) {
                    Ok(following) => following,
                    Err(why) => return Some(Err(why)),
                };
                if following.as_ref() == Some(selected) {
                    skip = Some(RequestReason::SamePartition);
                }
                ahead = Some((due, following));
            }
            let item = member(&tick, previous.as_ref(), partitions.as_ref(), skip);
            previous = Some(tick);
            cursor_tick = next;
            Some(Ok(item))
        });
        admit::admit(name, evaluation, now_ms, &policy, standing, lazy)
    } else {
        admit::admit(name, evaluation, now_ms, &policy, standing, members)
    };
    let admitted = match admitted {
        Ok(admitted) => admitted,
        Err(why) => return Ok(failed(mutations, next, why)),
    };
    if admitted.requests.is_empty() && admitted.stopped.is_some() {
        // Nothing admitted: the cursor waits for room.
        next.due_at_ms = Some(now_ms + BACKLOG_RETRY_MS);
        return Ok(finish(
            mutations,
            next,
            Some(EvaluationResult::BacklogFull),
            None,
            0,
        ));
    }
    let consumed_ms = admitted
        .last
        .as_ref()
        .and_then(|member| tick::parse_key(&member.key))
        .map(|at_s| at_s * 1000);
    let new_cursor = match admitted.stopped {
        Some(_) if paged => consumed_ms.unwrap_or(cursor).max(cursor),
        _ => now_ms.max(cursor),
    };
    next.cursor = Some(new_cursor.to_string());
    next.revision = row.revision + i64::from(new_cursor != cursor);
    next.due_at_ms = match admitted.stopped {
        Some(Stop::Batch) if paged => Some(now_ms),
        Some(_) if paged => Some(now_ms + BACKLOG_RETRY_MS),
        _ => match schedule.next_after(new_cursor.div_euclid(1000)) {
            Ok(tick) => tick.map(|tick| tick.at_s * 1000),
            Err(_) => Some(now_ms + FAILURE_RETRY_MS),
        },
    };
    // A tick an operator already recorded (a skip written ahead of its
    // time) keeps its row: the evaluator never writes a second one.
    let mut admitted = admitted;
    let mut recorded = Vec::new();
    let mut fresh = Vec::with_capacity(admitted.requests.len());
    for request in std::mem::take(&mut admitted.requests) {
        if tx.load_request(name, &request.key)?.is_some() {
            recorded.push(request.key);
        } else {
            fresh.push(request);
        }
    }
    admitted.requests = fresh;
    if !recorded.is_empty() {
        explanation["recorded"] = json!(recorded);
    }
    let requested = admitted.pending() as u32;
    explanation["requested"] = json!(
        admitted
            .requests
            .iter()
            .filter(|row| row.state == RequestState::Pending)
            .map(|row| row.key.clone())
            .collect::<Vec<_>>()
    );
    // Each requested tick's selection, bounded as the keys are.
    let selected: serde_json::Map<String, Json> = admitted
        .requests
        .iter()
        .filter(|row| row.state == RequestState::Pending)
        .filter_map(|row| {
            let context: Json = serde_json::from_str(&row.context).ok()?;
            let partitions = context.get(crate::partition::CONTEXT_FIELD)?.clone();
            Some((row.key.clone(), partitions))
        })
        .take(EXPLAINED_SELECTIONS)
        .collect();
    if !selected.is_empty() {
        explanation["partitions"] = Json::Object(selected);
    }
    let skipped: Vec<Json> = admitted
        .requests
        .iter()
        .filter(|row| row.state == RequestState::Skipped)
        .map(|row| json!({"key": row.key, "reason": row.reason.map(RequestReason::as_str)}))
        .collect();
    if !skipped.is_empty() {
        explanation["skipped"] = json!(skipped);
    }
    let rules: Vec<Json> = admitted
        .requests
        .iter()
        .filter_map(|row| {
            let context: Json = serde_json::from_str(&row.context).ok()?;
            let rule = context["civil"]["rule"].as_str()?;
            (rule != CivilRule::Exact.as_str()).then(|| json!({"key": row.key, "rule": rule}))
        })
        .collect();
    if !rules.is_empty() {
        explanation["civil"] = json!(rules);
    }
    if let Some(stop) = admitted.stopped {
        explanation["stopped"] = json!(match stop {
            Stop::Batch => "batch",
            Stop::Backlog => "backlog",
            Stop::PredecessorFailed => "predecessor_failed",
        });
    }
    let result = if requested > 0 {
        EvaluationResult::Requested
    } else {
        EvaluationResult::Advanced
    };
    let count = admitted.requests.len() as i64;
    mutations.extend(admitted.requests.into_iter().map(Mutation::InsertRequest));
    Ok(finish(
        mutations,
        next,
        Some(result),
        Some((explanation, count)),
        requested,
    ))
}

/// A tick for display: the instant in UTC, its key, the civil time and
/// offset in the schedule's timezone, and the civil rule; for a tick in a
/// gap also the civil time the schedule named, which does not exist.
pub fn tick_json(tick: &Tick) -> Json {
    let mut out = json!({
        "at": tick::rfc3339(tick.at_s),
        "key": tick::key(tick.at_s),
        "rule": tick.rule.as_str(),
    });
    if let Some(offset) = tick.offset_s {
        let sign = if offset < 0 { '-' } else { '+' };
        let minutes = offset.unsigned_abs() / 60;
        out["local"] = json!(format!(
            "{}{sign}{:02}:{:02}",
            tick::civil_label(tick.at_s + i64::from(offset)),
            minutes / 60,
            minutes % 60
        ));
        out["offset_s"] = json!(offset);
    }
    if tick.rule == CivilRule::Gap
        && let Some(named) = tick.local_s
    {
        out["named"] = json!(tick::civil_label(named));
    }
    out
}

/// The first `count` ticks of `schedule` strictly after UTC millisecond
/// `after_ms`; fewer when the expression never matches again or the
/// pinned calendar ends (`Err` only when not even the first is
/// computable).
pub fn next_ticks(
    schedule: &Schedule,
    after_ms: i64,
    count: u32,
) -> std::result::Result<Vec<Tick>, TickError> {
    let mut out = Vec::new();
    let mut after = after_ms.div_euclid(1000);
    while out.len() < count as usize {
        match schedule.next_after(after) {
            Ok(Some(tick)) => {
                after = tick.at_s;
                out.push(tick);
            }
            Ok(None) => break,
            Err(error) if out.is_empty() => return Err(error),
            Err(_) => break,
        }
    }
    Ok(out)
}

/// Why a tick of schedule `name` cannot be computed, for people: the
/// pinned calendar's range and how to move it. The horizon reaches back to
/// the schedule's `start` (or the current five-year period) and forward
/// fifteen years past the current period, as pinned at the last apply.
pub fn tick_error(name: &str, schedule: &Schedule, error: TickError) -> String {
    match (error, schedule.offsets.horizon()) {
        (TickError::Horizon, Some((start, end))) => format!(
            "{error} of schedule {name} ({} to {}); set the schedule's start earlier in the \
             project file to reach further back (it is also the first tick), and apply the \
             project again to move the end forward",
            tick::rfc3339(start),
            tick::rfc3339(end)
        ),
        (error, _) => error.to_string(),
    }
}

/// The most ticks [`upcoming`], `rflow schedules show --next` and `rflow
/// project show --next` list.
pub const MAX_NEXT_TICKS: u32 = 100;

/// The longest operator reason of a skipped tick, in bytes.
pub const MAX_SKIP_REASON: usize = 1024;

/// `at` is not a tick of the schedule (or cannot be computed).
pub const SCHEDULE_NOT_A_TICK: &str = "SCHEDULE_NOT_A_TICK";
/// The tick's run was already dispatched: skipping it would not stop it.
pub const SCHEDULE_TICK_DISPATCHED: &str = "SCHEDULE_TICK_DISPATCHED";
/// The tick's request is pending dispatch.
pub const SCHEDULE_TICK_REQUESTED: &str = "SCHEDULE_TICK_REQUESTED";
/// The tick was evaluated without a run (coalesced, missed or skipped for
/// another reason), or the cursor is past it: it never runs.
pub const SCHEDULE_TICK_PASSED: &str = "SCHEDULE_TICK_PASSED";

/// What [`Engine::skip_tick`] recorded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkippedTick {
    pub request: AutomationRequestRow,
    /// The tick was already skipped by an operator: nothing was written.
    pub replayed: bool,
}

impl<S: Store> Engine<S> {
    /// Record tick `at_s` (Unix seconds) of schedule `name` as skipped by an
    /// operator before it is evaluated: its request row, state `skipped`,
    /// reason `operator`, with `reason` in its context under `skip`. The
    /// evaluator keeps a row it finds (`recorded`), so the tick never runs.
    /// `None` when there is no schedule of that name.
    ///
    /// Refused: an ended schedule ([`super::operator::AUTOMATION_ENDED`]);
    /// an instant that is not one of its ticks ([`SCHEDULE_NOT_A_TICK`]); a
    /// tick whose run was dispatched ([`SCHEDULE_TICK_DISPATCHED`]: cancel
    /// the run instead), whose request is pending
    /// ([`SCHEDULE_TICK_REQUESTED`]), or that was evaluated without a run
    /// ([`SCHEDULE_TICK_PASSED`]). Skipping an operator-skipped tick again
    /// replays.
    pub fn skip_tick(
        &mut self,
        name: &str,
        at_s: i64,
        reason: &str,
    ) -> Result<Option<SkippedTick>> {
        require(
            valid_key(name)
                && !reason.trim().is_empty()
                && reason.len() <= MAX_SKIP_REASON
                && !reason.chars().any(char::is_control),
        )?;
        let mut tx = self.store.begin(Intent::Write)?;
        let (deployment, now_ms) = tx.load_deployment()?;
        Self::active(&self.deployment, &deployment)?;
        let Some(row) = tx
            .load_automation(name)?
            .filter(|row| row.kind == AutomationKind::Schedule)
        else {
            return Ok(None);
        };
        if row.state.ended() {
            return Err(super::operator::ended(&row));
        }
        let at = tick::rfc3339(at_s);
        let not_a_tick = |why: String| refusal(SCHEDULE_NOT_A_TICK, why);
        let definition = definition(&row.document)
            .map_err(|why| not_a_tick(format!("schedule {name} cannot be evaluated: {why}")))?;
        let schedule = &definition.schedule;
        let tick = match schedule.next_after(at_s - 1) {
            Ok(Some(tick)) if tick.at_s == at_s => tick,
            Ok(next) => {
                return Err(not_a_tick(format!(
                    "{at} is not a tick of schedule {name}; the next tick after it is {}",
                    next.map_or_else(|| "none".to_owned(), |tick| tick::rfc3339(tick.at_s))
                )));
            }
            Err(error) => {
                return Err(not_a_tick(format!(
                    "{at}: {}",
                    tick_error(name, schedule, error)
                )));
            }
        };
        let key = tick::key(at_s);
        if let Some(request) = tx.load_request(name, &key)? {
            return match (request.state, request.reason) {
                (RequestState::Skipped, Some(RequestReason::Operator)) => Ok(Some(SkippedTick {
                    request,
                    replayed: true,
                })),
                (RequestState::Dispatched, _) => Err(refusal(
                    SCHEDULE_TICK_DISPATCHED,
                    format!(
                        "tick {at} of schedule {name} already dispatched run {}; cancel the run \
                         instead",
                        request.run.as_deref().unwrap_or_default()
                    ),
                )),
                (RequestState::Pending, _) => Err(refusal(
                    SCHEDULE_TICK_REQUESTED,
                    format!(
                        "tick {at} of schedule {name} is requested and about to be dispatched; \
                         cancel its run once it exists, or pause the schedule"
                    ),
                )),
                (RequestState::Skipped, reason) => Err(refusal(
                    SCHEDULE_TICK_PASSED,
                    format!(
                        "tick {at} of schedule {name} is already skipped ({})",
                        reason.map_or("unknown", RequestReason::as_str)
                    ),
                )),
            };
        }
        let cursor_ms = evaluated_through_ms(&row);
        if at_s * 1000 <= cursor_ms {
            return Err(refusal(
                SCHEDULE_TICK_PASSED,
                format!(
                    "schedule {name} is evaluated through {}, so tick {at} was already decided \
                     (coalesced, missed or passed over) and never runs",
                    tick::rfc3339(cursor_ms.div_euclid(1000))
                ),
            ));
        }
        let previous = schedule.before(at_s).ok().flatten();
        let mut document: Json = serde_json::from_str(&context(name, &tick, previous.as_ref()))
            .map_err(|_| StoreError::Corrupt("a tick context".to_owned()))?;
        document["skip"] = json!({"by": "operator", "reason": reason, "at_ms": now_ms});
        let context = crate::context_document(&document).map_err(|found| {
            refusal(
                found.code,
                "the skip reason makes the tick's record too large",
            )
        })?;
        let request = AutomationRequestRow {
            automation: name.to_owned(),
            key,
            flow: row.flow.clone().unwrap_or_default(),
            payload_digest: crate::context_digest(&context),
            context,
            evaluation: 0,
            member: None,
            created_at_ms: now_ms,
            state: RequestState::Skipped,
            reason: Some(RequestReason::Operator),
            not_before_ms: at_s * 1000,
            run: None,
            revision: None,
            dispatched_at_ms: None,
            outcome: None,
            finished_at_ms: None,
        };
        tx.apply(vec![Mutation::InsertRequest(request.clone())])?;
        committed(tx)?;
        Ok(Some(SkippedTick {
            request,
            replayed: false,
        }))
    }
}

/// The next `count` (at most [`MAX_NEXT_TICKS`]) ticks of schedule `row`
/// after database time `now_ms`, from its stored definition (`rflow
/// schedules show`).
pub fn upcoming(
    row: &AutomationRow,
    now_ms: i64,
    count: u32,
) -> std::result::Result<Vec<Tick>, String> {
    let definition = definition(&row.document)?;
    next_ticks(&definition.schedule, now_ms, count.min(MAX_NEXT_TICKS))
        .map_err(|error| error.to_string())
}

/// Where a schedule is evaluated through: its cursor, or when it has none
/// the time it last changed.
fn evaluated_through_ms(row: &AutomationRow) -> i64 {
    row.cursor
        .as_deref()
        .and_then(|cursor| cursor.parse::<i64>().ok())
        .unwrap_or(row.changed_at_ms)
}

/// Whether `request` is an operator skip of a tick the schedule has not yet
/// evaluated: retention keeps it, or the tick would run after all.
pub(crate) fn skip_ahead(row: &AutomationRow, request: &AutomationRequestRow) -> bool {
    !row.state.ended()
        && request.state == RequestState::Skipped
        && request.reason == Some(RequestReason::Operator)
        && tick::parse_key(&request.key).is_some_and(|at_s| at_s * 1000 > evaluated_through_ms(row))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tick_outside_the_horizon_names_the_range_and_the_start_that_extends_it() {
        let at = |text: &str| tick::parse_rfc3339(text).unwrap();
        let schedule = Schedule {
            spec: Spec::Cron(Cron::parse("0 8 * * *").unwrap()),
            offsets: Offsets::table(vec![(
                at("2025-01-01T00:00:00Z"),
                at("2040-01-01T00:00:00Z"),
                0,
            )])
            .unwrap(),
        };
        let error = schedule
            .next_after(at("2024-03-01T08:00:00Z") - 1)
            .unwrap_err();
        assert_eq!(
            tick_error("nightly", &schedule, error),
            "outside the pinned calendar horizon of schedule nightly (2025-01-01T00:00:00Z to \
             2040-01-01T00:00:00Z); set the schedule's start earlier in the project file to \
             reach further back (it is also the first tick), and apply the project again to \
             move the end forward"
        );
        let fixed = Schedule {
            offsets: Offsets::Fixed,
            ..schedule
        };
        assert_eq!(
            tick_error("nightly", &fixed, TickError::Horizon),
            "outside the pinned calendar horizon"
        );
    }
}
