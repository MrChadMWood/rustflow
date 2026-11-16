//! Strict semantic joins for a selected receipt and four shared raw roles.
//! Checksums and matching declarations never prove observation truth or approval.
use crate::{
    evidence_io::{self, EvidenceRoot},
    evidence_schema,
};
use flow_model::{Error, identity, value::exact_fields};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const REGISTRY: &str =
    include_str!("../../docs/baseline/authority/trs/validation/requirements_FINAL.json");
fn invalid<T>() -> Result<T, Error> {
    Err(Error("INVALID_EVIDENCE"))
}
fn nonblank(value: &Value) -> bool {
    value
        .as_str()
        .is_some_and(|s| s.chars().any(|c| !c.is_whitespace()))
}
fn equal(left: &Value, right: &Value) -> Result<(), Error> {
    if left == right { Ok(()) } else { invalid() }
}

pub fn check(
    record: &Value,
    context: &Value,
    root: &EvidenceRoot,
    document: bool,
) -> Result<(), Error> {
    let mut remaining = evidence_io::TOTAL_CAP;
    check_with_budget(record, context, root, document, &mut remaining)
}

pub(crate) fn check_with_budget(
    record: &Value,
    context: &Value,
    root: &EvidenceRoot,
    document: bool,
    remaining: &mut usize,
) -> Result<(), Error> {
    evidence_schema::validate(record)?;
    exact_fields(
        context.as_object().ok_or(Error("INVALID_EVIDENCE"))?,
        &[
            "schema_version",
            "requirement_id",
            "verification_case",
            "build_identity",
            "source_sha256",
            "fixture_identity",
            "profile",
            "selected_store",
            "target",
            "features",
            "tool_identity",
            "observation_kind",
            "evidence_schema_sha256",
            "command",
            "executed_at",
            "reviewer",
        ],
    )
    .map_err(|_| Error("INVALID_EVIDENCE"))?;
    if context["schema_version"] != 2
        || context["evidence_schema_sha256"] != evidence_schema::schema_sha256()
    {
        return invalid();
    }
    for key in [
        "requirement_id",
        "verification_case",
        "build_identity",
        "source_sha256",
        "fixture_identity",
        "profile",
        "selected_store",
        "target",
        "tool_identity",
        "observation_kind",
        "command",
        "executed_at",
        "reviewer",
    ] {
        if !nonblank(&context[key]) {
            return invalid();
        }
    }
    if !["SQLITE_WAL", "SQLITE_ROLLBACK", "REDB_SNAPSHOT"].contains(
        &context["selected_store"]
            .as_str()
            .ok_or(Error("INVALID_EVIDENCE"))?,
    ) {
        return invalid();
    }
    let features = context["features"]
        .as_array()
        .ok_or(Error("INVALID_EVIDENCE"))?;
    let mut feature_names = BTreeSet::new();
    for feature in features {
        if !nonblank(feature)
            || !feature_names.insert(feature.as_str().ok_or(Error("INVALID_EVIDENCE"))?)
        {
            return invalid();
        }
    }
    let registry: Value = serde_json::from_str(REGISTRY).map_err(|_| Error("INVALID_AUTHORITY"))?;
    let rows = registry.as_array().ok_or(Error("INVALID_AUTHORITY"))?;
    let mut ids = BTreeSet::new();
    for row in rows {
        if !ids.insert(
            row["requirement_id"]
                .as_str()
                .ok_or(Error("INVALID_AUTHORITY"))?,
        ) {
            return Err(Error("INVALID_AUTHORITY"));
        }
    }
    let requirement = rows
        .iter()
        .find(|row| row["requirement_id"] == record["requirement_id"])
        .ok_or(Error("INVALID_EVIDENCE"))?;
    if requirement["priority"] != "MANDATORY" {
        return invalid();
    }
    for (field, expected) in [
        ("verification_case", &requirement["verification_case"]),
        ("method", &requirement["verification_method"]),
        ("expected", &requirement["pass_criterion"]),
    ] {
        equal(&record[field], expected)?;
    }
    for key in [
        "requirement_id",
        "verification_case",
        "command",
        "executed_at",
        "reviewer",
    ] {
        equal(&record[key], &context[key])?;
    }
    for key in [
        "build_identity",
        "source_sha256",
        "fixture_identity",
        "profile",
    ] {
        if !record[key].is_null() {
            equal(&record[key], &context[key])?;
        }
    }
    if record["verdict"] == "NOT_APPLICABLE" {
        // Formal conditional selection/exclusion joins are not implemented yet.
        // A bare reason string is never an approved waiver of an active case.
        return invalid();
    }
    if document {
        if record["evidence_level"] != "E0"
            || record["synthetic"] != true
            || context["observation_kind"] != "DOCUMENT_FIXTURE"
        {
            return invalid();
        }
    } else if record["evidence_level"] == "E0" || record["synthetic"] == true {
        return Err(Error("SYNTHETIC_PRODUCT_EVIDENCE"));
    }
    let mut paths = BTreeSet::new();
    let mut roles: BTreeMap<&str, usize> = BTreeMap::new();
    for entry in record["raw_evidence"]
        .as_array()
        .ok_or(Error("INVALID_EVIDENCE"))?
    {
        let path = entry["path"].as_str().ok_or(Error("INVALID_EVIDENCE"))?;
        let role = entry["role"].as_str().ok_or(Error("INVALID_EVIDENCE"))?;
        if !paths.insert(path) {
            return invalid();
        }
        *roles.entry(role).or_default() += 1;
        let maximum = if role == "supplement" {
            evidence_io::RAW_CAP
        } else {
            evidence_io::JSON_CAP
        };
        let declared = entry["size_bytes"]
            .as_u64()
            .ok_or(Error("INVALID_EVIDENCE"))?;
        if declared == 0 || declared > maximum as u64 || declared > *remaining as u64 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let bytes = root.read(path, maximum.min(*remaining))?;
        *remaining = remaining
            .checked_sub(bytes.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if bytes.len() as u64 != declared || entry["sha256"] != identity::blob_digest(&bytes)[7..] {
            return invalid();
        }
        if role == "supplement" {
            continue;
        }
        let data = evidence_io::parse(&bytes)?;
        if !data.is_object() || data["synthetic"] != record["synthetic"] {
            return invalid();
        }
        if !document
            && (data["observation_kind"] == "DOCUMENT_FIXTURE"
                || data["observation_kind"] == "MODEL")
        {
            return Err(Error("SYNTHETIC_PRODUCT_EVIDENCE"));
        }
        match role {
            "build_manifest" => {
                for key in ["build_identity", "source_sha256"] {
                    equal(&data[key], &record[key])?;
                }
                for key in [
                    "selected_store",
                    "target",
                    "features",
                    "tool_identity",
                    "evidence_schema_sha256",
                ] {
                    equal(&data[key], &context[key])?;
                }
            }
            "fixture_manifest" => {
                equal(&data["fixture_identity"], &record["fixture_identity"])?;
                equal(&data["observation_kind"], &context["observation_kind"])?;
            }
            "profile_manifest" => {
                equal(&data["profile"], &record["profile"])?;
                for key in ["selected_store", "target", "features"] {
                    equal(&data[key], &context[key])?;
                }
            }
            "observations" => {
                for key in [
                    "requirement_id",
                    "verification_case",
                    "command",
                    "executed_at",
                    "observations",
                    "reviewer",
                ] {
                    equal(&data[key], &record[key])?;
                }
                equal(&data["observation_kind"], &context["observation_kind"])?;
                let results = data["case_results"]
                    .as_array()
                    .ok_or(Error("INVALID_EVIDENCE"))?;
                if results.len() != 1
                    || results[0]["case_id"] != record["verification_case"]
                    || results[0]["verdict"] != record["verdict"]
                {
                    return invalid();
                }
            }
            _ => return invalid(),
        }
    }
    if record["verdict"] == "PASS" {
        if roles.get("observations").copied().unwrap_or(0) == 0 {
            return invalid();
        }
        for role in ["build_manifest", "fixture_manifest", "profile_manifest"] {
            if roles.get(role) != Some(&1) {
                return invalid();
            }
        }
    }
    Ok(())
}
