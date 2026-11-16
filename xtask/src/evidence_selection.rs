//! Explicitly selected identity joins, not source/build authenticity.
use crate::evidence_schema;
use flow_model::{Error, value::exact_fields};
use serde_json::Value;
use std::collections::BTreeSet;

pub const FIELDS: &[&str] = &[
    "build_identity",
    "source_sha256",
    "profile",
    "selected_store",
    "target",
    "features",
    "tool_identity",
    "evidence_schema_sha256",
];

pub fn validate(selection: &Value) -> Result<(), Error> {
    exact_fields(
        selection.as_object().ok_or(Error("INVALID_SELECTION"))?,
        FIELDS,
    )
    .map_err(|_| Error("INVALID_SELECTION"))?;
    for key in FIELDS.iter().filter(|key| **key != "features") {
        if !selection[key]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty())
        {
            return Err(Error("INVALID_SELECTION"));
        }
    }
    let source = selection["source_sha256"]
        .as_str()
        .ok_or(Error("INVALID_SELECTION"))?;
    if source.len() != 64
        || !source
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(Error("INVALID_SELECTION"));
    }
    if selection["evidence_schema_sha256"] != evidence_schema::schema_sha256()
        || !["SQLITE_WAL", "SQLITE_ROLLBACK", "REDB_SNAPSHOT"]
            .contains(&selection["selected_store"].as_str().unwrap_or(""))
    {
        return Err(Error("INVALID_SELECTION"));
    }
    let features = selection["features"]
        .as_array()
        .ok_or(Error("INVALID_SELECTION"))?;
    let mut names = BTreeSet::new();
    for feature in features {
        let name = feature.as_str().ok_or(Error("INVALID_SELECTION"))?;
        if name.trim().is_empty() || !names.insert(name) {
            return Err(Error("INVALID_SELECTION"));
        }
    }
    Ok(())
}
