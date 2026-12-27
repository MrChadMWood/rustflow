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
//!  "automation_on_missing": "warn" | "retire", "take_ownership": false}
//! V = {"path": ..., "value": ..., "origin": ..., "source": ...}
//! ```
//!
//! `automations` and `automation_on_missing` may be absent (none, and
//! `retire`). A schedule's `tzif` is the zone's TZif file as the planning
//! host found it; the engine compiles the pinned offset table from it.
//!
//! Each flow's SDK frame is lowered exactly as `rflow deploy submit` lowers
//! it, so a registered flow runs the plan a direct submission would.

use super::{Error, Result};
use flow_engine::eligibility::PolicySpec;
use flow_engine::plan::PlanSpec;
use flow_engine::project::{
    CalendarSource, Desired, DesiredAutomation, DesiredFlow, DesiredResource, OnMissing,
    ProjectStatus, Value, unbase64,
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
        automations.push(DesiredAutomation {
            kind: AutomationKind::parse(&kind)
                .ok_or_else(|| invalid(format!("unknown automation kind {kind}")))?,
            name: text(automation, "name")?,
            flow: text(automation, "flow")?,
            values: values(automation, "values")?,
            calendar: CalendarSource {
                zone: text(calendar, "zone")?,
                tzif,
                start_utc: seconds("start_utc")?,
                end_utc: seconds("end_utc")?,
            },
        });
    }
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

/// `rflow schedules show`: the automation, a page of its requests and its
/// latest evaluations.
pub fn automation_view_json(view: &flow_engine::project::AutomationView) -> Json {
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
        "requests": view.requests.iter().map(|request| json!({
            "key": request.key,
            "flow": request.flow,
            "state": request.state.as_str(),
            "reason": request.reason.map(|reason| reason.as_str()),
            "run": request.run,
            "revision": request.revision,
            "created_at_ms": request.created_at_ms,
            "not_before_ms": request.not_before_ms,
            "dispatched_at_ms": request.dispatched_at_ms,
            "outcome": request.outcome.map(|outcome| outcome.as_str()),
            "finished_at_ms": request.finished_at_ms,
            "context": serde_json::from_str::<Json>(&request.context).unwrap_or(Json::Null),
        })).collect::<Vec<_>>(),
        "evaluations": view.evaluations.iter().map(evaluation_json).collect::<Vec<_>>(),
    })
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
