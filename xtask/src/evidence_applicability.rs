//! Source-derived candidate applicability. Declarations are not approval evidence.
use crate::{
    evidence,
    evidence_io::{self, EvidenceRoot},
    evidence_schema,
};
use flow_model::{Error, identity, value::exact_fields};
use serde_json::{Value, json};

pub fn declaration(
    index: &Value,
    root: &EvidenceRoot,
    remaining: &mut usize,
) -> Result<Value, Error> {
    let reference = &index["applicability"];
    exact_fields(
        reference
            .as_object()
            .ok_or(Error("INVALID_APPLICABILITY"))?,
        &["path", "sha256", "size_bytes"],
    )
    .map_err(|_| Error("INVALID_APPLICABILITY"))?;
    let size = reference["size_bytes"]
        .as_u64()
        .ok_or(Error("INVALID_APPLICABILITY"))?;
    if size == 0 || size > evidence_io::JSON_CAP as u64 || size > *remaining as u64 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let bytes = root.read(
        reference["path"]
            .as_str()
            .ok_or(Error("INVALID_APPLICABILITY"))?,
        evidence_io::JSON_CAP.min(*remaining),
    )?;
    *remaining = remaining
        .checked_sub(bytes.len())
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if bytes.len() as u64 != size || reference["sha256"] != identity::blob_digest(&bytes)[7..] {
        return Err(Error("INVALID_APPLICABILITY"));
    }
    let data = evidence_io::parse(&bytes)?;
    exact_fields(
        data.as_object().ok_or(Error("INVALID_APPLICABILITY"))?,
        &[
            "schema_version",
            "declaration_kind",
            "registry_sha256",
            "selection",
            "declared_by",
            "declared_at",
            "shipped_extensions",
        ],
    )
    .map_err(|_| Error("INVALID_APPLICABILITY"))?;
    if data["schema_version"] != 1
        || data["declaration_kind"] != "CANDIDATE_SELECTION_ONLY"
        || data["registry_sha256"] != identity::blob_digest(evidence::REGISTRY.as_bytes())[7..]
        || data["selection"] != index["selection"]
        || !data["declared_by"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty())
        || !data["declared_at"]
            .as_str()
            .is_some_and(evidence_schema::datetime)
    {
        return Err(Error("INVALID_APPLICABILITY"));
    }
    let extensions = data["shipped_extensions"]
        .as_object()
        .ok_or(Error("INVALID_APPLICABILITY"))?;
    exact_fields(
        extensions,
        &["reusable_workers", "legacy_blueprint_importer"],
    )
    .map_err(|_| Error("INVALID_APPLICABILITY"))?;
    let features = index["selection"]["features"]
        .as_array()
        .ok_or(Error("INVALID_APPLICABILITY"))?;
    for name in ["reusable_workers", "legacy_blueprint_importer"] {
        if extensions[name].as_bool() != Some(features.iter().any(|feature| feature == name)) {
            return Err(Error("INVALID_APPLICABILITY"));
        }
    }
    Ok(
        json!({"path":reference["path"],"sha256":reference["sha256"],"size_bytes":size,
        "declared_by":data["declared_by"],"declared_at":data["declared_at"],
        "declaration_kind":data["declaration_kind"]}),
    )
}

/// Unknown future source conditionality fails rather than inventing an exclusion.
pub fn active(row: &Value, selection: &Value) -> Result<(bool, &'static str), Error> {
    let id = row["requirement_id"]
        .as_str()
        .ok_or(Error("INVALID_AUTHORITY"))?;
    let features = selection["features"]
        .as_array()
        .ok_or(Error("INVALID_APPLICABILITY"))?;
    match (row["scope"].as_str(), id) {
        (Some("R1"), _) => Ok((true, "UNCONDITIONAL_R1")),
        (Some("CONDITIONAL_SQLITE"), "LF-SEC-015") => Ok((
            selection["selected_store"] == "SQLITE_WAL",
            "SQLITE_WAL_SELECTED",
        )),
        (Some("EXTENSION_IF_SHIPPED"), "LF-RUN-008") => Ok((
            features.iter().any(|feature| feature == "reusable_workers"),
            "REUSABLE_WORKERS_SHIPPED",
        )),
        (Some("EXTENSION_IF_SHIPPED"), "LF-BPT-008") => Ok((
            features
                .iter()
                .any(|feature| feature == "legacy_blueprint_importer"),
            "LEGACY_BLUEPRINT_IMPORTER_SHIPPED",
        )),
        _ => Err(Error("INVALID_AUTHORITY")),
    }
}
