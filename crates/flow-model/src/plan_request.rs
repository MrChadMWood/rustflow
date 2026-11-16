//! D06 CommandIntent restricted to planning over already named context.
//! A requested selection is neither trust approval nor execution authorization.
use crate::{Error, Limits, identity, plan, value::exact_fields};
use serde_json::Value;

pub fn validate(request: &Value, limits: Limits) -> Result<(), Error> {
    identity::canonical(request, limits)?;
    exact_fields(
        request.as_object().ok_or(Error("INVALID_COMMAND_INTENT"))?,
        &[
            "schema_version",
            "command_id",
            "workspace",
            "operation",
            "arguments",
            "profile_id",
            "trust_grants",
            "expected_incarnation",
        ],
    )?;
    if request["schema_version"] != 1 {
        return Err(Error("UNSUPPORTED_FORMAT"));
    }
    if request["operation"] != "plan" {
        return Err(Error("UNSUPPORTED_COMMAND"));
    }
    for (field, domain) in [
        ("command_id", "command"),
        ("workspace", "workspace"),
        ("expected_incarnation", "incarnation"),
    ] {
        if !request[field]
            .as_str()
            .is_some_and(|id| identity::is_event_id(domain, id))
        {
            return Err(Error("INVALID_COMMAND_INTENT"));
        }
    }
    let arguments = &request["arguments"];
    exact_fields(
        arguments
            .as_object()
            .ok_or(Error("INVALID_COMMAND_INTENT"))?,
        &[
            "definition_id",
            "source_map_id",
            "environment_id",
            "selected_units",
        ],
    )?;
    for (value, domain) in [
        (&arguments["definition_id"], "definition"),
        (&arguments["source_map_id"], "source_map"),
        (&arguments["environment_id"], "environment"),
        (&request["profile_id"], "profile"),
    ] {
        if !value
            .as_str()
            .and_then(|s| s.strip_prefix(&format!("{domain}:sha256:")))
            .is_some_and(|s| {
                s.len() == 64
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
        {
            return Err(Error("INVALID_COMMAND_INTENT"));
        }
    }
    let grants = request["trust_grants"]
        .as_array()
        .ok_or(Error("INVALID_COMMAND_INTENT"))?;
    if !grants.is_empty() {
        return Err(Error("UNSUPPORTED_TRUST_GRANT"));
    }
    plan::validate_selection(&arguments["selected_units"], limits)
}

pub fn match_plan(request: &Value, record: &Value, limits: Limits) -> Result<(), Error> {
    validate(request, limits)?;
    plan::validate(record, limits)?;
    let p = &record["payload"];
    for (field, plan_field) in [
        ("command_id", "request_id"),
        ("workspace", "workspace_id"),
        ("expected_incarnation", "incarnation"),
        ("profile_id", "profile_id"),
    ] {
        if request[field] != p[plan_field] {
            return Err(Error("PLAN_REQUEST_MISMATCH"));
        }
    }
    for field in [
        "definition_id",
        "source_map_id",
        "environment_id",
        "selected_units",
    ] {
        if request["arguments"][field] != p[field] {
            return Err(Error("PLAN_REQUEST_MISMATCH"));
        }
    }
    Ok(())
}
