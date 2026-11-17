//! Passive environment records. Shape/identity and selection matching do not
//! certify loaded dependencies, authorize execution, or enable result reuse.
use crate::{Error, Limits, definition, identity};
use serde_json::Value;
use std::collections::BTreeSet;

pub fn is_id(id: &str) -> bool {
    id.strip_prefix("environment:sha256:")
        .is_some_and(|suffix| {
            suffix.len() == 64
                && suffix
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}

pub fn validate(record: &Value, limits: Limits) -> Result<(), Error> {
    validate_with_meter(record, limits, &mut |_| Ok(()))
}

pub(crate) fn validate_with_meter(
    record: &Value,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    // Bound constructed Values too, before visiting the fixed schema graph.
    identity::canonical_with_meter(record, limits, charge)?;
    definition::validate_shape_with_meter(record, "environment", limits, charge)?;
    let payload = &record["payload"];
    let expected = identity::content_id_with_meter("environment", payload, limits, charge)?;
    if record["record_id"] != expected {
        return Err(Error("IDENTITY_MISMATCH"));
    }
    let mut paths = BTreeSet::new();
    for file in payload["dependency_files"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        let path = file["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
        charge(
            (path.len() + 1)
                .checked_mul(2 + paths.len())
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if !paths.insert(path) {
            return Err(Error("DUPLICATE_ENVIRONMENT_PATH"));
        }
    }
    Ok(())
}

/// Caller-observed selection, not an observation capability or approval.
pub struct Selection<'a> {
    pub interpreter_identity: &'a str,
    pub interpreter_digest: &'a str,
    pub abi: &'a str,
    pub profile_id: &'a str,
}

pub fn match_selection(
    record: &Value,
    selected: &Selection<'_>,
    limits: Limits,
) -> Result<(), Error> {
    validate(record, limits)?;
    let payload = &record["payload"];
    if payload["closure_status"] == "MISSING" {
        return Err(Error("ENVIRONMENT_UNAVAILABLE"));
    }
    for (field, expected) in [
        ("interpreter_identity", selected.interpreter_identity),
        ("interpreter_digest", selected.interpreter_digest),
        ("abi", selected.abi),
        ("platform_profile_id", selected.profile_id),
    ] {
        if payload[field] != expected {
            return Err(Error("ENVIRONMENT_MISMATCH"));
        }
    }
    Ok(())
}
