//! Approval declarations and exact compile subjects. Data is not operator authority.
use crate::{Error, Limits, definition, identity, value::exact_fields};
use serde_json::{Value, json};
use std::collections::BTreeSet;

pub const COMPILE_POLICY: &str = "TRUSTED_COMPILE_OWNER_GENERATION_V1";
fn content(domain: &str, value: &Value) -> bool {
    value
        .as_str()
        .and_then(|s| s.strip_prefix(&format!("{domain}:sha256:")))
        .is_some_and(|s| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}
pub fn validate(record: &Value, limits: Limits) -> Result<(), Error> {
    identity::canonical(record, limits)?;
    definition::validate_shape(record, "approval", limits)?;
    let id = record["record_id"]
        .as_str()
        .ok_or(Error("INVALID_APPROVAL"))?;
    if !identity::is_event_id("approval", id)
        && record["record_id"] != identity::content_id("approval", &record["payload"], limits)?
    {
        return Err(Error("INVALID_APPROVAL"));
    }
    let p = &record["payload"];
    if !content("policy", &p["validity_policy_id"])
        || p["operator_identity"].as_str().is_none_or(str::is_empty)
        || p["recorded_wall_utc"].as_str().is_none_or(str::is_empty)
    {
        return Err(Error("INVALID_APPROVAL"));
    }
    if !p["supersedes"].is_null()
        && !content("approval", &p["supersedes"])
        && !p["supersedes"]
            .as_str()
            .is_some_and(|id| identity::is_event_id("approval", id))
    {
        return Err(Error("INVALID_APPROVAL"));
    }
    Ok(())
}

/// Compile trust covers an exact source set, not source order or an execution plan.
pub fn compile_subject(
    scope: &Value,
    workspace: &str,
    incarnation: &str,
    profile: &str,
    limits: Limits,
) -> Result<Value, Error> {
    identity::canonical(scope, limits)?;
    exact_fields(
        scope.as_object().ok_or(Error("INVALID_APPROVAL_SUBJECT"))?,
        &["source_snapshot_ids", "environment_id"],
    )?;
    if !identity::is_event_id("workspace", workspace)
        || !identity::is_event_id("incarnation", incarnation)
        || !content("profile", &json!(profile))
        || !content("environment", &scope["environment_id"])
    {
        return Err(Error("INVALID_APPROVAL_SUBJECT"));
    }
    let mut sources = BTreeSet::new();
    for source in scope["source_snapshot_ids"]
        .as_array()
        .ok_or(Error("INVALID_APPROVAL_SUBJECT"))?
    {
        if !content("source_snapshot", source)
            || !sources.insert(source.as_str().ok_or(Error("INVALID_APPROVAL_SUBJECT"))?)
        {
            return Err(Error("INVALID_APPROVAL_SUBJECT"));
        }
    }
    if sources.is_empty() {
        return Err(Error("INVALID_APPROVAL_SUBJECT"));
    }
    let subject = json!({"scope_kind":"TRUSTED_COMPILE","workspace_id":workspace,"incarnation":incarnation,
        "profile_id":profile,"environment_id":scope["environment_id"],"source_snapshot_ids":sources});
    identity::canonical(&subject, limits)?;
    Ok(subject)
}

pub fn compile_policy(
    workspace: &str,
    incarnation: &str,
    generation: i64,
    profile: &str,
    owner_budget_ms: usize,
) -> Value {
    json!({"kind":COMPILE_POLICY,"workspace_id":workspace,"incarnation":incarnation,
        "owner_generation":generation.to_string(),"profile_id":profile,"max_owner_elapsed_ms":owner_budget_ms.to_string()})
}

pub fn validate_compile_policy(policy: &Value, limits: Limits) -> Result<(), Error> {
    identity::canonical(policy, limits)?;
    exact_fields(
        policy.as_object().ok_or(Error("INVALID_APPROVAL_POLICY"))?,
        &[
            "kind",
            "workspace_id",
            "incarnation",
            "owner_generation",
            "profile_id",
            "max_owner_elapsed_ms",
        ],
    )?;
    if policy["kind"] != COMPILE_POLICY || !content("profile", &policy["profile_id"]) {
        return Err(Error("INVALID_APPROVAL_POLICY"));
    }
    for (field, domain) in [
        ("workspace_id", "workspace"),
        ("incarnation", "incarnation"),
    ] {
        if !policy[field]
            .as_str()
            .is_some_and(|id| identity::is_event_id(domain, id))
        {
            return Err(Error("INVALID_APPROVAL_POLICY"));
        }
    }
    for field in ["owner_generation", "max_owner_elapsed_ms"] {
        if crate::worker::unsigned(
            policy[field]
                .as_str()
                .ok_or(Error("INVALID_APPROVAL_POLICY"))?,
        )? == 0
        {
            return Err(Error("INVALID_APPROVAL_POLICY"));
        }
    }
    Ok(())
}
