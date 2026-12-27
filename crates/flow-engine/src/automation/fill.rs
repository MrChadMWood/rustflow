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

use super::admit;
use super::backfill::{self, BackfillSpec, Membership, Reprocess, StartedBy};
use super::schedule::{self, Step};
use crate::link;
use crate::project::{Value as Setting, canonical, duration_ms, start_ms, stored_values};
use crate::*;
use flow_core::tick;
use serde_json::{Value as Json, json};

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
        Some(Self {
            through: match value.get("through") {
                None | Some(Json::Null) => None,
                Some(at) => Some(at.as_i64()?),
            },
            open: name("open")?,
            started: value.get("started").and_then(Json::as_u64).unwrap_or(0),
        })
    }

    pub fn text(&self) -> String {
        canonical(&json!({"through": self.through, "open": self.open, "started": self.started}))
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
