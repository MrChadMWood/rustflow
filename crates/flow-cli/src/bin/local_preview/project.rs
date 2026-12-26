//! The native half of `flow project plan|status`: the desired-state frame
//! the Python project loader writes, and the status report.
//!
//! Frame (version 1, from `flow_sdk._project`):
//!
//! ```text
//! {"version": 1, "project": P, "target": T, "namespace": N,
//!  "flows": [{"name": F, "sdk": "<SDK plan frame text>", "values": [V...]}],
//!  "policy": {<route policy>}, "policy_values": [V...],
//!  "resources": [{"kind": K, "name": R, "values": [V...]}],
//!  "warnings": [...],
//!  "on_missing": "ignore" | "warn" | "retire", "take_ownership": false}
//! V = {"path": ..., "value": ..., "origin": ..., "source": ...}
//! ```
//!
//! Each flow's SDK frame is lowered exactly as `flow deploy submit` lowers
//! it, so a registered flow runs the plan a direct submission would.

use super::{Error, Result};
use flow_engine::eligibility::PolicySpec;
use flow_engine::plan::PlanSpec;
use flow_engine::project::{
    Desired, DesiredFlow, DesiredResource, OnMissing, ProjectStatus, Value,
};
use flow_store_api::ResourceKind;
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
        take_ownership: frame
            .get("take_ownership")
            .and_then(Json::as_bool)
            .ok_or_else(|| invalid("the desired state has no take_ownership"))?,
    })
}

/// The `flow project status` report.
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
