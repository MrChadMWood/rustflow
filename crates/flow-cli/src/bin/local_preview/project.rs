//! The native half of `rflow project plan|status`: the desired-state frame
//! the Python project loader writes, and the status report.
//!
//! Frame (version 1, from `rflow._project`):
//!
//! ```text
//! {"version": 1, "project": P, "target": T, "namespace": N,
//!  "flows": [{"name": F, "sdk": "<SDK plan frame text>", "values": [V...]}],
//!  "policy": {<route policy>}, "policy_values": [V...],
//!  "resources": [{"kind": K, "name": R, "values": [V...]}],
//!  "warnings": [...],
//!  "automations": [{"kind": "schedule", "name": S, "flow": F, "values": [V...],
//!                   "calendar": {"zone": Z, "tzif": "<base64>" | null,
//!                                "start_utc": SECONDS, "end_utc": SECONDS}}],
//!  "on_missing": "ignore" | "warn" | "retire",
//!  "automation_on_missing": "warn" | "retire", "take_ownership": false,
//!  "partitions": {"on_missing": "warn" | "retire",
//!                 "domains": [{"name": D, "values": [V...],
//!                              "calendar": {<as a schedule's>} | null}]}}
//! V = {"path": ..., "value": ..., "origin": ..., "source": ...}
//! ```
//!
//! `automations` and `automation_on_missing` may be absent (none, and
//! `retire`), and so may `partitions` (none, `warn`). A time domain's
//! `calendar` is that of its `timezone`. A schedule's `tzif` is the zone's TZif file as the planning
//! host found it; the engine compiles the pinned offset table from it.
//!
//! Each flow's SDK frame is lowered exactly as `rflow deploy submit` lowers
//! it, so a registered flow runs the plan a direct submission would.

use super::{Error, Result};
use flow_engine::eligibility::PolicySpec;
use flow_engine::plan::PlanSpec;
use flow_engine::project::{
    CalendarSource, Desired, DesiredAutomation, DesiredDomain, DesiredFlow, DesiredPartitions,
    DesiredResource, OnMissing, ProjectStatus, Value, unbase64,
};
use flow_store_api::{AutomationKind, ResourceKind};
use serde_json::{Value as Json, json};

fn invalid(message: impl std::fmt::Display) -> Error {
    Error::Engine(format!("PROJECT_INVALID: {message}"))
}

fn text(object: &Json, key: &str) -> Result<String> {
    object
        .get(key)
        .and_then(Json::as_str)
        .map(str::to_owned)
        .ok_or_else(|| invalid(format!("the desired state has no {key}")))
}

fn values(object: &Json, key: &str) -> Result<Vec<Value>> {
    object
        .get(key)
        .and_then(Json::as_array)
        .ok_or_else(|| invalid(format!("the desired state has no {key}")))?
        .iter()
        .map(|item| {
            Ok(Value {
                path: text(item, "path")?,
                value: item
                    .get("value")
                    .cloned()
                    .ok_or_else(|| invalid("a value has no value"))?,
                origin: text(item, "origin")?,
                source: text(item, "source")?,
            })
        })
        .collect()
}

/// The `automations` of a desired-state frame (absent: none).
fn automations(frame: &Json) -> Result<Vec<DesiredAutomation>> {
    let mut automations = Vec::new();
    for automation in frame
        .get("automations")
        .map(|items| {
            items
                .as_array()
                .ok_or_else(|| invalid("the desired state's automations are not a list"))
        })
        .transpose()?
        .into_iter()
        .flatten()
    {
        let kind = text(automation, "kind")?;
        // A trigger (kind `condition`), a sensor and a recovery evaluator
        // (AU-11) have no calendar: they read as UTC, which their plan
        // ignores.
        let utc = json!({"zone": "UTC", "start_utc": 0, "end_utc": 1});
        let calendar = match automation.get("calendar") {
            None | Some(Json::Null)
                if kind == "condition" || kind == "sensor" || kind == "recovery" =>
            {
                &utc
            }
            found => found.ok_or_else(|| invalid("an automation has no calendar"))?,
        };
        automations.push(DesiredAutomation {
            kind: AutomationKind::parse(&kind)
                .ok_or_else(|| invalid(format!("unknown automation kind {kind}")))?,
            name: text(automation, "name")?,
            flow: text(automation, "flow")?,
            values: values(automation, "values")?,
            calendar: calendar_source(calendar)?,
        });
    }
    Ok(automations)
}

/// A frame calendar: the zone, its TZif file (base64) as the planning
/// host found it, and the horizon.
fn calendar_source(calendar: &Json) -> Result<CalendarSource> {
    let seconds = |key: &str| {
        calendar
            .get(key)
            .and_then(Json::as_i64)
            .ok_or_else(|| invalid(format!("a calendar has no {key}")))
    };
    let tzif = match calendar.get("tzif") {
        None | Some(Json::Null) => None,
        Some(Json::String(encoded)) => {
            Some(unbase64(encoded).ok_or_else(|| invalid("a calendar's tzif is not base64"))?)
        }
        Some(_) => return Err(invalid("a calendar's tzif is not text")),
    };
    Ok(CalendarSource {
        zone: text(calendar, "zone")?,
        tzif,
        start_utc: seconds("start_utc")?,
        end_utc: seconds("end_utc")?,
    })
}

/// The `partitions` of a desired-state frame (absent: none, `warn`).
fn partitions(frame: &Json) -> Result<DesiredPartitions> {
    let Some(section) = frame.get("partitions") else {
        return Ok(DesiredPartitions::default());
    };
    let on_missing = match section.get("on_missing") {
        None => OnMissing::Warn,
        Some(value) => value
            .as_str()
            .and_then(OnMissing::parse)
            .filter(|mode| *mode != OnMissing::Ignore)
            .ok_or_else(|| invalid("the desired state's partitions on_missing is unknown"))?,
    };
    let mut domains = Vec::new();
    for domain in section
        .get("domains")
        .and_then(Json::as_array)
        .ok_or_else(|| invalid("the desired state's partitions have no domains"))?
    {
        domains.push(DesiredDomain {
            name: text(domain, "name")?,
            values: values(domain, "values")?,
            calendar: match domain.get("calendar") {
                None | Some(Json::Null) => None,
                Some(calendar) => Some(calendar_source(calendar)?),
            },
        });
    }
    Ok(DesiredPartitions {
        domains,
        on_missing,
    })
}

/// Parse the desired-state frame, lowering each flow with `lower`.
pub fn desired(raw: &[u8], mut lower: impl FnMut(&[u8]) -> Result<PlanSpec>) -> Result<Desired> {
    let frame: Json =
        serde_json::from_slice(raw).map_err(|_| invalid("the desired state is not JSON"))?;
    if frame.get("version") != Some(&json!(1)) {
        return Err(invalid("the desired state is not version 1"));
    }
    let array = |key: &str| -> Result<&Vec<Json>> {
        frame
            .get(key)
            .and_then(Json::as_array)
            .ok_or_else(|| invalid(format!("the desired state has no {key}")))
    };
    let mut flows = Vec::new();
    for flow in array("flows")? {
        let name = text(flow, "name")?;
        let sdk = text(flow, "sdk")?;
        let plan = lower(sdk.as_bytes()).map_err(|error| match error {
            Error::Engine(message) => Error::Engine(format!("flow {name}: {message}")),
            other => other,
        })?;
        flows.push(DesiredFlow {
            values: values(flow, "values")?,
            name,
            plan,
        });
    }
    let mut resources = Vec::new();
    for resource in array("resources")? {
        let kind = text(resource, "kind")?;
        resources.push(DesiredResource {
            kind: ResourceKind::parse(&kind)
                .filter(|kind| *kind != ResourceKind::RoutePolicy)
                .ok_or_else(|| invalid(format!("unknown resource kind {kind}")))?,
            name: text(resource, "name")?,
            values: values(resource, "values")?,
        });
    }
    let automations = automations(&frame)?;
    let policy = frame
        .get("policy")
        .ok_or_else(|| invalid("the desired state has no policy"))?;
    let policy = PolicySpec::parse(policy.to_string().as_bytes())
        .map_err(|error| invalid(format!("routing policy: {error}")))?;
    Ok(Desired {
        project: text(&frame, "project")?,
        target: text(&frame, "target")?,
        namespace: text(&frame, "namespace")?,
        flows,
        policy,
        policy_values: values(&frame, "policy_values")?,
        resources,
        warnings: array("warnings")?.clone(),
        on_missing: frame
            .get("on_missing")
            .and_then(Json::as_str)
            .and_then(OnMissing::parse)
            .ok_or_else(|| invalid("the desired state has no on_missing"))?,
        automations,
        automation_on_missing: match frame.get("automation_on_missing") {
            None => OnMissing::Retire,
            Some(value) => value
                .as_str()
                .and_then(OnMissing::parse)
                .filter(|mode| *mode != OnMissing::Ignore)
                .ok_or_else(|| invalid("the desired state's automation_on_missing is unknown"))?,
        },
        take_ownership: frame
            .get("take_ownership")
            .and_then(Json::as_bool)
            .ok_or_else(|| invalid("the desired state has no take_ownership"))?,
        partitions: partitions(&frame)?,
    })
}

/// The `rflow project status` report.
pub fn status_json(status: &ProjectStatus, deployment: Json) -> Json {
    let head = status.state.head.as_ref();
    json!({
        "version": 1,
        "deployment": deployment,
        "incarnation": status.deployment.incarnation,
        "project": head.map(|head| head.project.clone()),
        "generation": head.map_or(0, |head| head.generation),
        "plan_digest": head.map(|head| head.plan_digest.clone()),
        "desired_digest": head.map(|head| head.desired_digest.clone()),
        "applied_at_ms": head.map(|head| head.applied_at_ms),
        "actor": head.and_then(|head| head.actor.clone()),
        "source_ref": head.and_then(|head| head.source_ref.clone()),
        "policy_generation": status.policy_generation,
        "state_digest": status.state_digest,
        "flows": status.state.flows.iter().map(|flow| json!({
            "name": flow.name,
            "revision": flow.revision,
            "state": flow.state.as_str(),
            "managed_by": flow.managed_by,
            "digest": flow.digest,
            "changed_generation": flow.changed_generation,
        })).collect::<Vec<_>>(),
        "resources": status.state.resources.iter().map(|row| json!({
            "kind": row.kind.as_str(),
            "name": row.name,
            "managed_by": row.managed_by,
            "digest": row.digest,
            "changed_generation": row.changed_generation,
            "values": serde_json::from_str::<Json>(&row.document).unwrap_or(Json::Null),
        })).collect::<Vec<_>>(),
    })
}

/// One automation row for `rflow schedules list|show` and `rflow triggers
/// list|show`: its definition
/// values and operational state.
pub fn automation_json(row: &flow_store_api::AutomationRow) -> Json {
    json!({
        "name": row.name,
        "kind": row.kind.as_str(),
        "flow": row.flow,
        "state": row.state.as_str(),
        "managed_by": row.managed_by,
        "digest": row.digest,
        "changed_generation": row.changed_generation,
        "cursor": row.cursor,
        "revision": row.revision,
        "evaluation": row.evaluation,
        "evaluation_run": row.evaluation_run,
        "due_at_ms": row.due_at_ms,
        "paused_at_ms": row.paused_at_ms,
        "last_evaluated_at_ms": row.last_evaluated_at_ms,
        "last_result": row.last_result.map(|result| result.as_str()),
        "changed_at_ms": row.changed_at_ms,
        "values": serde_json::from_str::<Json>(&row.document).unwrap_or(Json::Null),
    })
}

/// One request of an automation, for `rflow schedules show|skip`.
pub fn request_json(request: &flow_store_api::AutomationRequestRow) -> Json {
    json!({
        "key": request.key,
        "flow": request.flow,
        "evaluation": request.evaluation,
        "state": request.state.as_str(),
        "reason": request.reason.map(|reason| reason.as_str()),
        // A refused partition selection's code (PT-08).
        "code": request.reason.and_then(|reason| reason.refusal_code()),
        "run": request.run,
        "revision": request.revision,
        "created_at_ms": request.created_at_ms,
        "not_before_ms": request.not_before_ms,
        "dispatched_at_ms": request.dispatched_at_ms,
        "outcome": request.outcome.map(|outcome| outcome.as_str()),
        "finished_at_ms": request.finished_at_ms,
        "context": serde_json::from_str::<Json>(&request.context).unwrap_or(Json::Null),
    })
}

/// `rflow schedules show`: the automation, a page of its requests by key,
/// the requests its latest evaluations decided (newest first), its latest
/// evaluations, and its next ticks (marked `skipped` when an operator
/// skipped one ahead of time).
pub fn automation_view_json(view: &flow_engine::project::AutomationView) -> Json {
    let next_ticks = match &view.upcoming {
        Ok(ticks) => Json::Array(
            ticks
                .iter()
                .map(|tick| {
                    let mut entry = flow_engine::automation::schedule::tick_json(tick);
                    let key = flow_core::tick::key(tick.at_s);
                    if let Some(request) = view.ahead.iter().find(|request| request.key == key) {
                        entry["skipped"] = json!(request.reason.map(|reason| reason.as_str()));
                    }
                    entry
                })
                .collect(),
        ),
        Err(_) => Json::Array(Vec::new()),
    };
    json!({
        "version": 1,
        "now_ms": view.now_ms,
        // `rflow triggers show` names its row `trigger`, `rflow sensors
        // show` `sensor`.
        (match view.row.kind {
            flow_store_api::AutomationKind::Condition => "trigger",
            flow_store_api::AutomationKind::Sensor => "sensor",
            // AU-11.
            flow_store_api::AutomationKind::Recovery => "evaluator",
            _ => "schedule",
        }): automation_json(&view.row),
        "open_requests": view.open_requests,
        "next_ticks": next_ticks,
        "next_ticks_error": view.upcoming.as_ref().err(),
        "recent_requests": view.recent.iter().map(request_json).collect::<Vec<_>>(),
        "skipped_ahead": view.ahead.iter().map(request_json).collect::<Vec<_>>(),
        "requests": view.requests.iter().map(request_json).collect::<Vec<_>>(),
        "evaluations": view.evaluations.iter().map(evaluation_json).collect::<Vec<_>>(),
        "waiting": view.waiting.iter().map(waiting_json).collect::<Vec<_>>(),
    })
}

/// One waiting task of an outstanding request's run: guard 7's active-run
/// limit (with `hazard` when an order may be holding the slot ahead), or
/// guard 9's order or gate with the decisive subject and its reason.
pub fn waiting_json(waiting: &flow_engine::project::RequestWait) -> Json {
    let mut entry = json!({
        "key": waiting.key,
        "run": waiting.run,
        "task": waiting.wait.task,
    });
    match &waiting.wait.wait {
        flow_engine::Wait::RunLimit {
            flow,
            active,
            limit,
        } => {
            entry["guard"] = json!("7 budgets");
            entry["reason"] = json!("run_limit");
            entry["flow"] = json!(flow);
            entry["active"] = json!(active);
            entry["limit"] = json!(limit);
        }
        flow_engine::Wait::Gate {
            subject,
            reason,
            held,
        } => {
            entry["guard"] = json!("9 evidence and order");
            entry["reason"] = json!(reason);
            entry["subject"] = json!(subject);
            entry["held"] = json!(held);
        }
        other => {
            let detail = super::engine::wait_json(other);
            entry["reason"] = detail["reason"].clone();
            entry["detail"] = detail;
        }
    }
    entry["hazard"] = json!(waiting.wait.hazard);
    entry
}

/// One recorded evaluation of an automation.
pub fn evaluation_json(evaluation: &flow_store_api::AutomationEvaluationRow) -> Json {
    json!({
        "evaluation": evaluation.evaluation,
        "at_ms": evaluation.at_ms,
        "result": evaluation.result.as_str(),
        "revision_before": evaluation.revision_before,
        "revision_after": evaluation.revision_after,
        "requests": evaluation.requests,
        "explanation": serde_json::from_str::<Json>(&evaluation.explanation).unwrap_or(Json::Null),
        "cut": evaluation.cut.as_deref().and_then(|cut| serde_json::from_str::<Json>(cut).ok()),
        "run": evaluation.run,
    })
}

/// The largest frame `schedule-check` and `schedule-ticks` read.
const MAX_OFFLINE_BYTES: u64 = 16 << 20;

fn offline_frame(stdin: impl std::io::Read) -> Result<Json> {
    use std::io::Read;
    let mut raw = Vec::new();
    stdin
        .take(MAX_OFFLINE_BYTES + 1)
        .read_to_end(&mut raw)
        .map_err(|_| Error::Contract)?;
    if raw.len() as u64 > MAX_OFFLINE_BYTES {
        return Err(invalid("the schedule frame is too large"));
    }
    let frame: Json =
        serde_json::from_slice(&raw).map_err(|_| invalid("the schedule frame is not JSON"))?;
    if frame.get("version") != Some(&json!(1)) {
        return Err(invalid("the schedule frame is not version 1"));
    }
    Ok(frame)
}

/// `flow-local schedule-check`: `{"version": 1, "crons": [TEXT...]}` on
/// stdin; `{"errors": [null | MESSAGE...]}` on stdout, one per expression,
/// from the engine's cron parser (`flow_core::tick::Cron`), the one the
/// evaluator uses. The SDK calls it while it reads a project file.
pub fn schedule_check(stdin: impl std::io::Read) -> Result<u8> {
    let frame = offline_frame(stdin)?;
    let crons = frame
        .get("crons")
        .and_then(Json::as_array)
        .ok_or_else(|| invalid("the schedule frame has no crons"))?;
    let errors = crons
        .iter()
        .map(|cron| {
            let text = cron
                .as_str()
                .ok_or_else(|| invalid("a cron expression is not text"))?;
            Ok(match flow_core::tick::Cron::parse(text) {
                Ok(_) => Json::Null,
                Err(why) => json!(why),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    super::write_response(&json!({"version": 1, "errors": errors}))?;
    Ok(0)
}

/// `flow-local schedule-ticks`: `{"version": 1, "after_ms": MS, "count": N,
/// "automations": [...]}` (the plan frame's `automations`) on stdin; each
/// schedule's next `count` ticks after `after_ms` (or its `start`) on
/// stdout, pinned from this host's zone data as `project plan` pins them,
/// or its refusal: `{"schedules": [{"name", "ticks": [...]} | {"name",
/// "error": {"code", "message"}}]}`. `rflow project show` prints them.
pub fn schedule_ticks(stdin: impl std::io::Read) -> Result<u8> {
    let frame = offline_frame(stdin)?;
    let after_ms = frame
        .get("after_ms")
        .and_then(Json::as_i64)
        .ok_or_else(|| invalid("the schedule frame has no after_ms"))?;
    let count = frame
        .get("count")
        .and_then(Json::as_u64)
        .and_then(|count| u32::try_from(count).ok())
        .filter(|count| *count <= flow_engine::automation::schedule::MAX_NEXT_TICKS)
        .ok_or_else(|| invalid("the schedule frame's count is not 0 to 100"))?;
    let schedules = automations(&frame)?
        .iter()
        .map(
            |automation| match flow_engine::project::preview(automation, after_ms, count) {
                Ok(ticks) => json!({
                    "name": automation.name,
                    "ticks": ticks
                        .iter()
                        .map(flow_engine::automation::schedule::tick_json)
                        .collect::<Vec<_>>(),
                }),
                Err(flow_engine::Error::Invalid(found)) if !found.is_empty() => json!({
                    "name": automation.name,
                    "error": {"code": found[0].code, "message": found[0].message},
                }),
                Err(other) => json!({
                    "name": automation.name,
                    "error": {"code": "PROJECT_INVALID", "message": other.to_string()},
                }),
            },
        )
        .collect::<Vec<_>>();
    super::write_response(&json!({"version": 1, "schedules": schedules}))?;
    Ok(0)
}
