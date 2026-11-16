//! Explicit finite candidate profiles. Parsing these values confers no metadata
//! ownership, execution authority, platform qualification or release approval.

use crate::{Error, Limits, identity, json, value};
use serde_json::Value;

#[derive(Clone, Debug)]
pub struct OperationalProfile {
    pub limits: Limits,
    pub query_rows: usize,
    pub query_bytes: usize,
    pub profile_id: String,
    pub selected_store: String,
    pub target_identity: String,
    pub payload: Value,
}

impl OperationalProfile {
    pub fn limit(&self, name: &str) -> Result<usize, Error> {
        self.payload["limits"][name]
            .as_str()
            .and_then(|text| text.parse().ok())
            .ok_or(Error("INVALID_PROFILE"))
    }
}

pub fn parse(raw: &[u8], allow_candidate: bool) -> Result<OperationalProfile, Error> {
    // Bootstrap caps bound parsing the limit document itself; they are protocol
    // admission ceilings, not user workload defaults or approved runtime limits.
    let bootstrap = Limits {
        bytes: 65536,
        depth: 16,
        nodes: 2048,
        integer_digits: 20,
    };
    let mut profile = json::parse(raw, bootstrap)?;
    let object = profile.as_object_mut().ok_or(Error("INVALID_PROFILE"))?;
    value::exact_fields(
        object,
        &[
            "schema_version",
            "profile_id",
            "status",
            "approval_id",
            "target_identity",
            "selected_store",
            "features",
            "limits",
            "hard_enforcement",
            "qualification_receipt_ids",
        ],
    )?;
    if object["schema_version"] != 1 {
        return Err(Error("UNSUPPORTED_FORMAT"));
    }
    if !allow_candidate
        || object["status"] != "CANDIDATE_UNQUALIFIED"
        || !object["approval_id"].is_null()
    {
        return Err(Error("UNSUPPORTED_PROFILE"));
    }
    if object["target_identity"].as_str().is_none_or(str::is_empty)
        || !["SQLITE_WAL", "SQLITE_ROLLBACK", "REDB_SNAPSHOT"]
            .contains(&object["selected_store"].as_str().unwrap_or(""))
    {
        return Err(Error("INVALID_PROFILE"));
    }
    let features = object["features"]
        .as_object()
        .ok_or(Error("INVALID_PROFILE"))?;
    value::exact_fields(
        features,
        &[
            "reusable_workers",
            "legacy_blueprint_import",
            "uv_adapter",
            "production_destinations",
        ],
    )?;
    if ["reusable_workers", "legacy_blueprint_import", "uv_adapter"]
        .iter()
        .any(|key| features[*key] != false)
        || features["production_destinations"]
            .as_array()
            .is_none_or(|items| !items.is_empty())
    {
        return Err(Error("UNSUPPORTED_PROFILE"));
    }
    let hard = object["hard_enforcement"]
        .as_object()
        .ok_or(Error("INVALID_PROFILE"))?;
    value::exact_fields(hard, &["memory", "process_tree"])?;
    if hard.values().any(|v| v != "NOT_RUN")
        || object["qualification_receipt_ids"]
            .as_array()
            .is_none_or(|items| !items.is_empty())
    {
        return Err(Error("UNSUPPORTED_PROFILE"));
    }
    let limits = object["limits"]
        .as_object()
        .ok_or(Error("INVALID_PROFILE"))?;
    let schema: Value = serde_json::from_str(include_str!(
        "../../../schemas/operational-profile.schema.json"
    ))
    .map_err(|_| Error("UNSUPPORTED_SCHEMA"))?;
    let fields = schema["properties"]["limits"]["properties"]
        .as_object()
        .ok_or(Error("UNSUPPORTED_SCHEMA"))?;
    if limits.len() != fields.len() || fields.keys().any(|key| !limits.contains_key(key)) {
        return Err(Error("INVALID_PROFILE"));
    }
    fn number(value: &Value, positive: bool) -> Result<usize, Error> {
        let text = value.as_str().ok_or(Error("INVALID_PROFILE"))?;
        if text.is_empty()
            || (text.len() > 1 && text.starts_with('0'))
            || !text.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(Error("INVALID_PROFILE"));
        }
        let n = text
            .parse::<usize>()
            .map_err(|_| Error("INVALID_PROFILE"))?;
        if positive && n == 0 {
            return Err(Error("INVALID_PROFILE"));
        }
        Ok(n)
    }
    for (key, value) in limits {
        if key == "external_resource_units" {
            for n in value.as_object().ok_or(Error("INVALID_PROFILE"))?.values() {
                number(n, true)?;
            }
        } else {
            let pattern = fields[key]["pattern"]
                .as_str()
                .ok_or(Error("UNSUPPORTED_SCHEMA"))?;
            number(value, !pattern.contains("0|"))?;
        }
    }
    let resolved = Limits {
        bytes: number(&limits["metadata_document_bytes"], true)?,
        depth: number(&limits["source_depth"], true)?,
        nodes: number(&limits["parser_work"], true)?,
        integer_digits: number(&limits["integer_digits"], true)?,
    }
    .validate()?;
    // Inline data may have a stricter bound than control/metadata documents.
    if number(&limits["inline_value_bytes"], true)? > resolved.bytes
        || number(&limits["value_depth"], true)? != resolved.depth
    {
        return Err(Error("UNSUPPORTED_PROFILE"));
    }
    let query_rows = number(&limits["query_rows"], true)?;
    let query_bytes = number(&limits["query_bytes"], true)?;
    let selected_store = object["selected_store"]
        .as_str()
        .ok_or(Error("INVALID_PROFILE"))?
        .to_owned();
    let target_identity = object["target_identity"]
        .as_str()
        .ok_or(Error("INVALID_PROFILE"))?
        .to_owned();
    let supplied = object
        .remove("profile_id")
        .ok_or(Error("INVALID_PROFILE"))?;
    if supplied.as_str() != Some(&identity::content_id("profile", &profile, bootstrap)?) {
        return Err(Error("PROFILE_IDENTITY_MISMATCH"));
    }
    Ok(OperationalProfile {
        limits: resolved,
        query_rows,
        query_bytes,
        profile_id: supplied
            .as_str()
            .ok_or(Error("INVALID_PROFILE"))?
            .to_owned(),
        selected_store,
        target_identity,
        payload: profile,
    })
}
