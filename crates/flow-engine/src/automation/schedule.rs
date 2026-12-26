//! Schedule evaluation (AU-02): one store transaction per due schedule
//! that computes its ticks in `(cursor, now]` from the stored definition
//! and pinned calendar, applies `catchup` and `start-deadline`, admits
//! requests through [`super::admit`] and moves the cursor forward.
//!
//! The definition is the document project apply writes (PC-11): the
//! values `cron` or `every`, `timezone`, `calendar`, `catchup.mode`,
//! `catchup.order`, `catchup.on-failure`, `catchup.batch`,
//! `start-deadline` and `max-backlog`. The cursor is decimal Unix
//! milliseconds, "evaluated through"; a schedule without one starts at its
//! row's `changed_at_ms`.

use super::admit::{self, Member, OnFailure, Order, Policy, Stop};
use crate::project::{canonical, duration_ms, stored_values};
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
    // Every field is bounded (a resource name, a UTC key and timestamps), so
    // the object is far below the 4096-byte limit.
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
    let target = match tx.load_flow(&flow)? {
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
        Err(error) => return Ok(failed(mutations, next, error.to_string())),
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
    let member = |tick: &Tick, previous: Option<&Tick>, skip: Option<RequestReason>| Member {
        key: tick::key(tick.at_s),
        flow: flow.clone(),
        context: context(name, tick, previous),
        ordinal: None,
        skip,
    };
    let schedule = &definition.schedule;
    let mut explanation = json!({
        "catchup": definition.catchup.as_str(),
        "through": tick::rfc3339(through_s),
    });
    let mut members: Vec<std::result::Result<Member, TickError>> = Vec::new();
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
                members.push(Ok(member(&last, previous.as_ref(), skip)));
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
        // Lazily, oldest first: a long outage is never enumerated.
        let mut previous = schedule.before(start.at_s).ok().flatten();
        let mut cursor_tick = Some(start);
        let lazy = std::iter::from_fn(|| {
            let tick = cursor_tick.take().filter(|tick| tick.at_s <= through_s)?;
            let item = member(&tick, previous.as_ref(), None);
            previous = Some(tick);
            match schedule.next_after(tick.at_s) {
                Ok(next) => cursor_tick = next,
                Err(error) => return Some(Err(error)),
            }
            Some(Ok(item))
        });
        admit::admit(name, evaluation, now_ms, &policy, standing, lazy)
    } else {
        admit::admit(name, evaluation, now_ms, &policy, standing, members)
    };
    let admitted = match admitted {
        Ok(admitted) => admitted,
        Err(error) => return Ok(failed(mutations, next, error.to_string())),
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
