//! Automations as project resources (PC-11, AU-04): `schedules:` entries
//! and `triggers:` entries (automations of kind `condition`, AU-06)
//! and sensors (AU-05) planned and applied beside flows.
//!
//! A trigger takes the same actions and operational columns as a schedule
//! below, without a calendar: its `when` is checked at plan time
//! ([`crate::automation::condition::check`]), its cursor starts at the
//! apply's database time, and a trigger removed from the project is always
//! retired (`schedules.on-missing` does not govern it).
//!
//! A schedule's definition is stored as the automation row's `document`: its
//! effective values (path, value, origin, source), as a flow's or a
//! resource's are, with one derived value the plan adds, `calendar`: the
//! timezone's offset table pinned at plan time (see [`pin_calendar`]). The
//! paths are listed in `docs/architecture/project-configuration.md` (PC-11).
//!
//! Actions: `create`, `update`, `adopt`, `reactivate` and `retire`. Removing
//! a schedule from the project retires it by default (`schedules.on-missing:
//! retire`; `warn` keeps it and warns `AUTOMATION_MISSING`). A plan never
//! touches the cursor of an existing automation except to move it forward on
//! `reactivate`; cursors, revisions and due times are never compared.
//!
//! The operational columns apply writes:
//!
//! | Action | `state` | `cursor` | `due_at_ms` |
//! | --- | --- | --- | --- |
//! | create | `active`, or `paused` with `paused: true` | `start` - 1 ms, else now | now (`None` while paused) |
//! | update, adopt | kept, unless `paused` is set | kept | now while active |
//! | reactivate | `active`, or `paused` with `paused: true` | max(cursor, now) | now (`None` while paused) |
//! | retire | `retired` | kept | `None` |
//!
//! A cursor is decimal Unix milliseconds, "evaluated through": ticks in
//! `(cursor, now]` are due. "now" is the apply transaction's database time.
//!
//! A sensor (AU-05) is declared by its `@sensor` code, not a project entry:
//! its automation is named like its evaluator flow, targets that flow, has
//! no calendar and starts with no cursor. Apply never moves a sensor's
//! cursor (only `rflow sensors reset` does), and a sensor no longer in the
//! code is always retired, whatever `schedules.on-missing` says.
//!
//! A recovery evaluator (AU-11) is declared by its `@recovery` code with its
//! `recovery.settings` entry (`allow` is required): its automation is named
//! like its evaluator flow, targets that flow, has no calendar and no cursor
//! at first, and its settings are checked against the desired flows at
//! plan time (`RECOVERY_INVALID`). Like a sensor, it is retired when it
//! leaves the code.

use super::*;
use crate::automation::schedule;
use crate::automation::{condition, fill};
use flow_core::tick::{self, Cron};
use flow_model::Limits;
use flow_model::calendar::PinnedCalendar;

/// A schedule names a flow the project does not declare.
pub const AUTOMATION_TARGET_MISSING: &str = "AUTOMATION_TARGET_MISSING";
/// A schedule's timezone is not known on the planning host, or its TZif
/// data is refused.
pub const AUTOMATION_TIMEZONE: &str = "AUTOMATION_TIMEZONE";
/// A plan that would retire an automation whose applied `protect` is true.
pub const AUTOMATION_PROTECTED: &str = "AUTOMATION_PROTECTED";
/// An automation's name is taken by an automation of another kind, or its
/// target flow would change (`automation.flow` never changes).
pub const AUTOMATION_CONFLICT: &str = "AUTOMATION_CONFLICT";
/// A cron expression the engine's parser (`flow_core::tick::Cron`) refuses.
pub const AUTOMATION_CRON: &str = "AUTOMATION_CRON";
/// A schedule's `start` at or after the end of its pinned calendar.
pub const AUTOMATION_START: &str = "AUTOMATION_START";

/// The kinds a project declares. Backfills are operator commands.
const PROJECT_KINDS: &[AutomationKind] = &[
    AutomationKind::Schedule,
    AutomationKind::Condition,
    AutomationKind::Sensor,
    // AU-11 recovery evaluators: begin
    AutomationKind::Recovery,
    // AU-11 recovery evaluators: end
];

/// Most bytes of one zone's TZif data.
const TZIF_LIMITS: Limits = Limits {
    bytes: 64 * 1024,
    depth: 32,
    nodes: 4096,
    integer_digits: 64,
};

/// Open requests counted for a plan's display, at most.
const COUNT_PAGE: u32 = MAX_DISCOVERY_PAGE;

/// The timezone of a schedule as the planning host resolved it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CalendarSource {
    /// The IANA name, or `UTC`.
    pub zone: String,
    /// The zone's TZif bytes on the planning host; `None` when the host has
    /// none (then a stored pin of the same zone and horizon is kept).
    pub tzif: Option<Vec<u8>>,
    /// The pinned horizon, Unix seconds, `[start_utc, end_utc)`.
    pub start_utc: i64,
    pub end_utc: i64,
}

/// An automation of the desired state.
#[derive(Debug, Clone, PartialEq)]
pub struct DesiredAutomation {
    pub kind: AutomationKind,
    pub name: String,
    pub flow: String,
    /// Effective values; the plan adds a schedule's `calendar`.
    pub values: Vec<Value>,
    /// A schedule's timezone; ignored for a condition (`triggers:`) and a
    /// sensor.
    pub calendar: CalendarSource,
}

fn timezone_refusal(zone: &str, why: impl std::fmt::Display) -> Error {
    refusal(AUTOMATION_TIMEZONE, format!("timezone {zone}: {why}"))
}

/// The `calendar` value of a schedule: `{zone, start_utc, end_utc,
/// intervals: [[start, end, offset], ...]}` in Unix seconds, compiled from
/// the zone's TZif bytes with [`PinnedCalendar`], and its source
/// (`tzif:<digest of the bytes>`, or `builtin` for `UTC`). The digest is
/// provenance, not state: a tzdata release that leaves the offsets of the
/// horizon alone changes no plan.
pub fn pin_calendar(source: &CalendarSource) -> Result<Option<(Json, String)>> {
    if source.start_utc >= source.end_utc {
        return Err(timezone_refusal(&source.zone, "the horizon is empty"));
    }
    let table = |intervals: Vec<Json>| {
        json!({
            "zone": source.zone,
            "start_utc": source.start_utc,
            "end_utc": source.end_utc,
            "intervals": intervals,
        })
    };
    let Some(bytes) = &source.tzif else {
        if source.zone == "UTC" {
            return Ok(Some((
                table(vec![json!([source.start_utc, source.end_utc, 0])]),
                "builtin".to_owned(),
            )));
        }
        return Ok(None);
    };
    let calendar = PinnedCalendar::from_tzif_with_future_rules(
        bytes,
        source.start_utc,
        source.end_utc,
        TZIF_LIMITS,
        &mut |_| Ok(()),
    )
    .map_err(|error| {
        timezone_refusal(
            &source.zone,
            format!("its TZif data is refused ({})", error.0),
        )
    })?;
    let intervals = calendar
        .intervals()
        .iter()
        .map(|interval| {
            json!([
                interval.start_utc,
                interval.end_utc,
                interval.offset_seconds
            ])
        })
        .collect();
    Ok(Some((
        table(intervals),
        format!("tzif:{}", calendar.source_digest()),
    )))
}

/// Every automation row, by name.
pub(super) fn load_all<T: Tx>(tx: &mut T) -> Result<Vec<AutomationRow>> {
    let mut rows: Vec<AutomationRow> = Vec::new();
    loop {
        let after = rows.last().map(|row| row.name.clone());
        let page = tx.load_automations(after.as_deref(), MAX_DISCOVERY_PAGE)?;
        let full = page.len() == MAX_DISCOVERY_PAGE as usize;
        rows.extend(page);
        if !full {
            return Ok(rows);
        }
    }
}

/// What the plan base covers of the automations: every row a project can
/// declare, with the columns a plan reads.
pub(super) fn digest_entries(rows: &[AutomationRow]) -> Vec<Json> {
    rows.iter()
        .filter(|row| PROJECT_KINDS.contains(&row.kind))
        .map(|row| {
            json!([
                row.name,
                row.kind.as_str(),
                row.state.as_str(),
                row.digest,
                row.managed_by
            ])
        })
        .collect()
}

fn open_requests<T: Tx>(tx: &mut T, name: &str) -> Result<usize> {
    Ok(tx.load_open_requests(name, COUNT_PAGE)?.len())
}

fn value<'a>(values: &'a [Value], path: &str) -> Option<&'a Json> {
    values
        .iter()
        .find(|value| value.path == path)
        .map(|value| &value.value)
}

/// The state the project manages: `Some(paused)` only when the project sets
/// `paused`.
fn managed_paused(values: &[Value]) -> Option<bool> {
    value(values, "paused").and_then(Json::as_bool)
}

/// The automations of a retired flow, for its `retire` action.
pub(super) fn of_flow<T: Tx>(tx: &mut T, rows: &[AutomationRow], flow: &str) -> Result<Json> {
    let mut out = Vec::new();
    for row in rows {
        if row.flow.as_deref() == Some(flow) && !row.state.ended() {
            out.push(json!({
                "name": row.name,
                "kind": row.kind.as_str(),
                "state": row.state.as_str(),
                "open_requests": open_requests(tx, &row.name)?,
            }));
        }
    }
    Ok(Json::Array(out))
}

/// The derived `calendar` value of a schedule: pinned from the planning
/// host's zone data, or the stored pin when the host has none for the same
/// zone and horizon.
fn schedule_calendar(
    automation: &DesiredAutomation,
    stored: Option<&(String, Vec<Value>, i64)>,
) -> Result<Value> {
    let (calendar, source) = match pin_calendar(&automation.calendar)? {
        Some(pinned) => pinned,
        // The host has no data for the zone: keep the stored pin when it
        // is the same zone over the same horizon.
        None => stored
            .and_then(|(_, values, _)| values.iter().find(|value| value.path == "calendar"))
            .filter(|stored| {
                stored.value["zone"] == json!(automation.calendar.zone)
                    && stored.value["start_utc"] == json!(automation.calendar.start_utc)
                    && stored.value["end_utc"] == json!(automation.calendar.end_utc)
            })
            .map(|stored| (stored.value.clone(), stored.source.clone()))
            .ok_or_else(|| {
                timezone_refusal(
                    &automation.calendar.zone,
                    "the planning host has no data for it (no TZif file under \
                     zoneinfo.TZPATH and no tzdata package)",
                )
            })?,
    };
    Ok(Value {
        path: "calendar".to_owned(),
        value: calendar,
        origin: "derived".to_owned(),
        source,
    })
}

/// Plan the desired automations against the stored rows.
pub(super) fn plan<T: Tx>(
    tx: &mut T,
    desired: &Desired,
    owner: &str,
    rows: &[AutomationRow],
    planned: &mut Vec<Planned>,
    warnings: &mut Vec<Json>,
) -> Result<()> {
    let flows: std::collections::BTreeSet<&str> = desired
        .flows
        .iter()
        .map(|flow| flow.name.as_str())
        .collect();
    let mut names = std::collections::BTreeSet::new();
    for automation in &desired.automations {
        require(
            PROJECT_KINDS.contains(&automation.kind)
                && valid_key(&automation.name)
                && automation.name.len() <= 63
                && names.insert(automation.name.clone()),
        )?;
        let kind = automation.kind.as_str();
        if !flows.contains(automation.flow.as_str()) {
            return Err(refusal(
                AUTOMATION_TARGET_MISSING,
                format!(
                    "{kind} {} targets flow {}, which the project does not declare",
                    automation.name, automation.flow
                ),
            ));
        }
        let row = rows.iter().find(|row| row.name == automation.name);
        let stored = row
            .map(|row| {
                let values = stored_values(&row.document).ok_or_else(|| {
                    StoreError::Corrupt(format!("document of automation {}", row.name))
                })?;
                Ok::<_, Error>((row.digest.clone(), values, row.changed_generation))
            })
            .transpose()?;
        let mut values = automation.values.clone();
        values.retain(|value| value.path != "calendar");
        if automation.kind == AutomationKind::Condition && fill::is_policy_values(&values) {
            // An automatic backfill policy (AU-10), derived from a flow's
            // `backfill:` block for one of its schedules.
            let plan = &desired
                .flows
                .iter()
                .find(|flow| flow.name == automation.flow)
                .expect("the target flow is declared")
                .plan;
            let schedules: Vec<(&str, &str)> = desired
                .automations
                .iter()
                .filter(|other| other.kind == AutomationKind::Schedule)
                .map(|other| (other.name.as_str(), other.flow.as_str()))
                .collect();
            fill::check(&values, &automation.flow, plan, &schedules)
                .and_then(|policy| {
                    (fill::name(&policy.schedule) == automation.name)
                        .then_some(())
                        .ok_or_else(|| format!("it is named {}", fill::name(&policy.schedule)))
                })
                .map_err(|why| {
                    refusal(
                        fill::BACKFILL_POLICY_INVALID,
                        format!("backfill policy {}: {why}", automation.name),
                    )
                })?;
        } else if automation.kind == AutomationKind::Condition {
            // A trigger (AU-06): its `when` is checked here; it has no
            // calendar.
            let checked = value(&values, "when")
                .ok_or_else(|| condition::Refused {
                    code: condition::CONDITION_INVALID,
                    message: "it has no when".to_owned(),
                })
                .and_then(|when| condition::check(when, &automation.flow))
                .and_then(|expr| {
                    let flows: Vec<(&str, &crate::plan::PlanSpec)> = desired
                        .flows
                        .iter()
                        .map(|flow| (flow.name.as_str(), &flow.plan))
                        .collect();
                    condition::check_slices(&expr, &automation.flow, &flows)
                })
                .and_then(|()| match value(&values, "max-candidates") {
                    Some(n) if !n.as_u64().is_some_and(|n| (1..=256).contains(&n)) => {
                        Err(condition::Refused {
                            code: condition::CONDITION_INVALID,
                            message: format!("max-candidates is 1 to 256; found {n}"),
                        })
                    }
                    _ => Ok(()),
                });
            if let Err(refused) = checked {
                return Err(refusal(
                    refused.code,
                    format!("trigger {}: {}", automation.name, refused.message),
                ));
            }
        } else if automation.kind == AutomationKind::Schedule {
            values.push(schedule_calendar(automation, stored.as_ref())?);
        }
        // AU-11 recovery evaluators: begin
        if automation.kind == AutomationKind::Recovery {
            crate::automation::recovery::check(&automation.name, &values, &desired.flows)?;
        }
        // AU-11 recovery evaluators: end
        let values = sorted(values, &format!("{kind} {}", automation.name))?;
        if automation.kind == AutomationKind::Schedule {
            let definition = checked(&automation.name, &values)?;
            // The tick-to-partition rule against the flow's plan (PT-08).
            let plan = &desired
                .flows
                .iter()
                .find(|flow| flow.name == automation.flow)
                .expect("the target flow is declared")
                .plan;
            crate::automation::partitions::resolve(definition.partitions.as_ref(), plan).map_err(
                |(code, why)| refusal(code, format!("schedule {}: {why}", automation.name)),
            )?;
        }
        if value(&values, "flow") != Some(&json!(automation.flow)) {
            return Err(refusal(
                "PROJECT_INVALID",
                format!("{kind} {} has no flow value", automation.name),
            ));
        }
        let mut entry = Planned::new(kind, automation.name.clone(), values, stored);
        if let Some(row) = row {
            if row.kind != automation.kind {
                return Err(refusal(
                    AUTOMATION_CONFLICT,
                    format!(
                        "automation {} is a {}, not a {kind}; give the {kind} another name",
                        row.name,
                        row.kind.as_str()
                    ),
                ));
            }
            if row.flow.as_deref() != Some(automation.flow.as_str()) {
                return Err(refusal(
                    AUTOMATION_CONFLICT,
                    format!(
                        "{kind} {} targets flow {}; its target never changes, so a {kind} \
                         of flow {} needs another name (removing this one retires it)",
                        row.name,
                        row.flow.as_deref().unwrap_or("(none)"),
                        automation.flow
                    ),
                ));
            }
            ownership(&mut entry, &row.managed_by, owner, desired)?;
            if entry.forced.is_none() && row.state.ended() {
                entry.forced = Some("reactivate");
            }
            let paused = managed_paused(&entry.values);
            if !row.state.ended() {
                entry
                    .extra
                    .insert("state".into(), json!(row.state.as_str()));
                let want = paused.map(|paused| {
                    if paused {
                        AutomationState::Paused
                    } else {
                        AutomationState::Active
                    }
                });
                // The project sets `paused` and an operator's pause or resume
                // disagrees with it: drift (PC-12), shown with the state it
                // restores. A changed value is an `update` anyway.
                if let Some(want) = want.filter(|want| *want != row.state)
                    && entry.forced.is_none()
                    && entry.action() == "none"
                {
                    entry.forced = Some("drifted");
                    entry.extra.insert(
                        "drift".into(),
                        json!({"state": {"before": row.state.as_str(), "after": want.as_str()}}),
                    );
                }
            }
        }
        planned.push(entry);
    }
    for row in rows {
        if row.managed_by != owner
            || !PROJECT_KINDS.contains(&row.kind)
            || names.contains(&row.name)
            || row.state.ended()
        {
            continue;
        }
        let kind = row.kind.as_str();
        // `schedules.on-missing` governs schedules; a trigger removed from
        // the project, or a sensor removed from the code, is always retired
        // (`protect: true` refuses that).
        let on_missing = match row.kind {
            // AU-11 recovery evaluators: `| AutomationKind::Recovery`.
            AutomationKind::Condition | AutomationKind::Sensor | AutomationKind::Recovery => {
                OnMissing::Retire
            }
            _ => desired.automation_on_missing,
        };
        match on_missing {
            OnMissing::Ignore => {}
            OnMissing::Warn => warnings.push(json!({
                "code": "AUTOMATION_MISSING",
                "kind": kind,
                "name": row.name,
                "open_requests": open_requests(tx, &row.name)?,
            })),
            OnMissing::Retire => {
                let values = stored_values(&row.document).ok_or_else(|| {
                    StoreError::Corrupt(format!("document of automation {}", row.name))
                })?;
                if value(&values, "protect") == Some(&json!(true)) {
                    return Err(refusal(
                        AUTOMATION_PROTECTED,
                        format!(
                            "{kind} {} is protected (protect: true) and is no longer in the \
                             project, so this plan would retire it; declare it again, or apply \
                             protect: false before removing it",
                            row.name
                        ),
                    ));
                }
                let stored = (row.digest.clone(), values.clone(), row.changed_generation);
                let mut entry = Planned::new(kind, row.name.clone(), values, Some(stored));
                entry.forced = Some("retire");
                entry
                    .extra
                    .insert("open_requests".into(), json!(open_requests(tx, &row.name)?));
                entry
                    .extra
                    .insert("state".into(), json!(row.state.as_str()));
                planned.push(entry);
            }
        }
    }
    Ok(())
}

/// Check a schedule's effective values, its `calendar` included, as the
/// evaluator will read them: the cron expression with the engine's parser
/// ([`AUTOMATION_CRON`]), a `start` within the pinned calendar
/// ([`AUTOMATION_START`]: the horizon reaches at least ten years ahead and
/// back to an earlier `start`, so a later one is refused rather than
/// pinned) and the whole definition.
pub fn checked(name: &str, values: &[Value]) -> Result<schedule::Definition> {
    if let Some(cron) = value(values, "cron").and_then(Json::as_str) {
        Cron::parse(cron).map_err(|why| {
            refusal(
                AUTOMATION_CRON,
                format!("schedule {name}: cron {cron:?}: {why}"),
            )
        })?;
    }
    if let Some(start) = value(values, "start").and_then(Json::as_str) {
        let at_ms = start_ms(start).ok_or_else(|| {
            refusal(
                "PROJECT_INVALID",
                format!("schedule {name}: start {start:?} is not a UTC instant"),
            )
        })?;
        let end_s = value(values, "calendar").and_then(|calendar| calendar["end_utc"].as_i64());
        if let Some(end_s) = end_s
            && at_ms >= end_s * 1000
        {
            return Err(refusal(
                AUTOMATION_START,
                format!(
                    "schedule {name}: start {start} is at or after the end of its pinned \
                     calendar ({}); give a start within about ten years from now",
                    tick::rfc3339(end_s)
                ),
            ));
        }
    }
    schedule::definition(&values_document(values))
        .map_err(|why| refusal("PROJECT_INVALID", format!("schedule {name}: {why}")))
}

/// The next `count` ticks of a desired schedule after `after_ms`, or after
/// its `start` when that is later, from the planning host's zone data
/// pinned as `rflow project plan` pins it (`rflow project show`). The same
/// refusals as a plan: [`AUTOMATION_TIMEZONE`], [`AUTOMATION_CRON`],
/// [`AUTOMATION_START`].
pub fn preview(
    automation: &DesiredAutomation,
    after_ms: i64,
    count: u32,
) -> Result<Vec<flow_core::tick::Tick>> {
    let (calendar, source) = pin_calendar(&automation.calendar)?.ok_or_else(|| {
        timezone_refusal(
            &automation.calendar.zone,
            "this host has no data for it (no TZif file under zoneinfo.TZPATH and no tzdata \
             package)",
        )
    })?;
    let mut values = automation.values.clone();
    values.retain(|value| value.path != "calendar");
    values.push(Value {
        path: "calendar".to_owned(),
        value: calendar,
        origin: "derived".to_owned(),
        source,
    });
    let values = sorted(values, &format!("schedule {}", automation.name))?;
    let definition = checked(&automation.name, &values)?;
    let after_ms = value(&values, "start")
        .and_then(Json::as_str)
        .and_then(start_ms)
        .map_or(after_ms, |start| after_ms.max(start - 1));
    schedule::next_ticks(
        &definition.schedule,
        after_ms,
        count.min(schedule::MAX_NEXT_TICKS),
    )
    .map_err(|error| {
        refusal(
            AUTOMATION_START,
            format!("schedule {}: {error}", automation.name),
        )
    })
}

/// The `start` of a schedule in Unix milliseconds (`YYYY-MM-DDTHH:MM:SSZ`).
pub fn start_ms(text: &str) -> Option<i64> {
    let bytes = text.as_bytes();
    if bytes.len() != 20
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || bytes[10] != b'T'
        || bytes[13] != b':'
        || bytes[16] != b':'
        || bytes[19] != b'Z'
    {
        return None;
    }
    let number = |range: std::ops::Range<usize>| -> Option<i64> {
        let part = text.get(range)?;
        part.bytes()
            .all(|byte| byte.is_ascii_digit())
            .then(|| part.parse().ok())
            .flatten()
    };
    let (year, month, day) = (number(0..4)?, number(5..7)?, number(8..10)?);
    let (hour, minute, second) = (number(11..13)?, number(14..16)?, number(17..19)?);
    let leap = (year % 4 == 0 && year % 100 != 0) || year % 400 == 0;
    let days_in = [
        31,
        if leap { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    if !(1970..=9999).contains(&year)
        || !(1..=12).contains(&month)
        || day < 1
        || day > days_in[(month - 1) as usize]
        || hour > 23
        || minute > 59
        || second > 59
    {
        return None;
    }
    // Days from the civil date (Howard Hinnant's algorithm).
    let (y, m) = if month <= 2 {
        (year - 1, month + 9)
    } else {
        (year, month - 3)
    };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * m + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some(((days * 24 + hour) * 60 + minute) * 60 * 1000 + second * 1000)
}

/// The mutations of one applied automation action.
pub(super) fn apply<T: Tx>(
    tx: &mut T,
    action: &CheckedAction,
    kind: AutomationKind,
    owner: &str,
    generation: i64,
    now_ms: i64,
) -> Result<Vec<Mutation>> {
    let stale = || {
        refusal(
            "PROJECT_PLAN_STALE",
            "the deployment changed since this plan was computed; plan again",
        )
    };
    let digest = values_digest(&action.values);
    let document = values_document(&action.values);
    let row = tx.load_automation(&action.name)?;
    let paused = managed_paused(&action.values);
    let schedule = |state: AutomationState, row: &mut AutomationRow| {
        row.state = state;
        if state == AutomationState::Paused {
            row.due_at_ms = None;
            row.paused_at_ms = Some(row.paused_at_ms.unwrap_or(now_ms));
        } else {
            row.due_at_ms = Some(now_ms);
            row.paused_at_ms = None;
        }
    };
    let state_of = |paused: Option<bool>, current: AutomationState| match paused {
        Some(true) => AutomationState::Paused,
        Some(false) => AutomationState::Active,
        None => current,
    };
    match (action.action.as_str(), row) {
        ("create", None) => {
            let flow = value(&action.values, "flow")
                .and_then(Json::as_str)
                .filter(|flow| valid_key(flow))
                .ok_or_else(|| refusal("PROJECT_PLAN_DIGEST", "an automation has no flow"))?;
            let cursor = match value(&action.values, "start").and_then(Json::as_str) {
                // A sensor starts without a cursor: its body decides. A
                // recovery evaluator's cursor is its scan position (AU-11).
                _ if matches!(kind, AutomationKind::Sensor | AutomationKind::Recovery) => None,
                Some(text) => Some(
                    start_ms(text)
                        .ok_or_else(|| refusal("PROJECT_PLAN_DIGEST", "an invalid start"))?
                        - 1,
                ),
                None => Some(now_ms),
            };
            let mut row = AutomationRow {
                name: action.name.clone(),
                kind,
                flow: Some(flow.to_owned()),
                state: AutomationState::Active,
                digest,
                document,
                managed_by: owner.to_owned(),
                changed_generation: generation,
                pinned_revision: None,
                cursor: cursor.map(|cursor| cursor.to_string()),
                revision: 0,
                evaluation: 0,
                evaluation_run: None,
                due_at_ms: None,
                paused_at_ms: None,
                last_evaluated_at_ms: None,
                last_result: None,
                changed_at_ms: now_ms,
            };
            schedule(state_of(paused, AutomationState::Active), &mut row);
            Ok(vec![Mutation::InsertAutomation(row)])
        }
        (verb @ ("update" | "adopt" | "drifted" | "reactivate" | "retire"), Some(stored)) => {
            if stored.kind != kind {
                return Err(stale());
            }
            let mut row = AutomationRow {
                digest,
                document,
                managed_by: owner.to_owned(),
                changed_generation: generation,
                changed_at_ms: now_ms,
                ..stored.clone()
            };
            match verb {
                "retire" => {
                    if stored.managed_by != owner {
                        return Err(stale());
                    }
                    row.state = AutomationState::Retired;
                    row.due_at_ms = None;
                }
                // AU-11 recovery evaluators: `| AutomationKind::Recovery`.
                "reactivate"
                    if matches!(kind, AutomationKind::Sensor | AutomationKind::Recovery) =>
                {
                    row.paused_at_ms = None;
                    schedule(state_of(paused, AutomationState::Active), &mut row);
                }
                "reactivate" => {
                    let cursor = row
                        .cursor
                        .as_deref()
                        .and_then(|cursor| cursor.parse::<i64>().ok());
                    if cursor.is_none_or(|cursor| cursor < now_ms) {
                        row.cursor = Some(now_ms.to_string());
                        row.revision += 1;
                    }
                    row.paused_at_ms = None;
                    schedule(state_of(paused, AutomationState::Active), &mut row);
                }
                _ if stored.state.ended() => return Err(stale()),
                _ => {
                    let state = state_of(paused, stored.state);
                    if state != stored.state || state == AutomationState::Active {
                        schedule(state, &mut row);
                    }
                }
            }
            Ok(vec![Mutation::UpdateAutomation {
                expect_revision: stored.revision,
                expect_evaluation: stored.evaluation,
                row,
            }])
        }
        _ => Err(stale()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_instants() {
        assert_eq!(start_ms("1970-01-01T00:00:00Z"), Some(0));
        assert_eq!(start_ms("2026-12-01T00:00:00Z"), Some(1_796_083_200_000));
        assert_eq!(start_ms("2024-02-29T12:30:05Z"), Some(1_709_209_805_000));
        assert_eq!(start_ms("2023-02-29T00:00:00Z"), None);
        assert_eq!(start_ms("2026-12-01T00:00:00+01:00"), None);
        assert_eq!(start_ms("2026-12-01 00:00:00Z"), None);
        assert_eq!(start_ms("2026-13-01T00:00:00Z"), None);
    }

    #[test]
    fn utc_needs_no_tzif() {
        let source = CalendarSource {
            zone: "UTC".into(),
            tzif: None,
            start_utc: 0,
            end_utc: 10,
        };
        let (table, origin) = pin_calendar(&source).unwrap().unwrap();
        assert_eq!(table["intervals"], json!([[0, 10, 0]]));
        assert_eq!(origin, "builtin");
        let berlin = CalendarSource {
            zone: "Europe/Berlin".into(),
            ..source
        };
        assert_eq!(pin_calendar(&berlin).unwrap(), None);
    }
}
