//! Native joins for immutable blueprint construction and current validator trust.
use super::*;

pub(super) fn require_contract(c: &Connection, p: &OperationalProfile, definition: &Value) -> Result<(), Error> {
    if definition["payload"].get("blueprint_provenance").is_some()
        && !expansion_families::capability(c, p, crate::storage_format::BLUEPRINT_PROVENANCE)? {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

pub(super) fn validate_captured(definition: &Value, bindings: &Value,
    capture: &flow_model::source::CapturedSource, p: &OperationalProfile) -> Result<(), Error> {
    let Some(proof) = flow_model::blueprint::validate_definition(&definition["payload"], p.limits)? else { return Ok(()); };
    if proof.source_id != bindings["source_id"] || proof.environment_id != bindings["environment_id"]
        || proof.approval_id != bindings["approval_id"] || capture.record()["record_id"] != proof.source_id {
        return Err(Error("BLUEPRINT_SUBJECT_MISMATCH"));
    }
    proof.validate_capture(std::str::from_utf8(capture.bytes()).map_err(|_| Error("INVALID_SOURCE_ENCODING"))?, p.limits)?;
    flow_core::blueprint::validate_configs(&proof, p)?;
    proof.require_pass()
}

pub(super) fn verify_receipt(c: &Connection, p: &OperationalProfile, receipt: &Value, sequence: i64) -> Result<(), Error> {
    if receipt["definition"]["payload"].get("blueprint_provenance").is_none() { return Ok(()); }
    require_contract(c, p, &receipt["definition"])?;
    let owner = OwnerStamp {
        incarnation: receipt["incarnation"].as_str().ok_or(Error("CORRUPT_STORE"))?.to_owned(),
        generation: receipt["owner_generation"].as_str().and_then(|s| s.parse().ok()).ok_or(Error("CORRUPT_STORE"))?,
    };
    let record = context_records::read(c, p, &owner, sequence,
        receipt["bindings"]["source_id"].as_str().ok_or(Error("CORRUPT_STORE"))?, context_records::Kind::SourceSnapshot)?;
    let root = read_operation::operation_root(c)?;
    let capture = source_capture::read_bytes(&root, record.into_owned(c)?, p, source_capture_budget(p)?)?;
    validate_captured(&receipt["definition"], &receipt["bindings"], &capture, p)
}

/// The existing compile-trust policy expires at owner-generation change. There
/// is no mutable per-validator revocation registry. Historical proofs remain
/// inspectable; old compile trust cannot authorize a new validator-gated task.
pub(super) fn require_current(receipt: &Value, owner: &OwnerStamp, p: &OperationalProfile) -> Result<(), Error> {
    if receipt["definition"]["payload"].get("blueprint_provenance").is_none() { return Ok(()); }
    let Some(proof) = flow_model::blueprint::validate_definition(&receipt["definition"]["payload"], p.limits)? else { return Ok(()); };
    proof.require_pass()?;
    if proof.instances.iter().all(|instance| instance.manifest.validators.is_empty()) { return Ok(()); }
    if receipt["incarnation"] != owner.incarnation
        || receipt["owner_generation"].as_str() != Some(owner.generation.to_string().as_str())
        || receipt["bindings"]["approval_id"] != proof.approval_id {
        return Err(Error("STALE_BLUEPRINT_VALIDATION_AUTHORIZATION"));
    }
    Ok(())
}

pub(super) fn on_permission(c: &Connection, p: &OperationalProfile, owner: &OwnerStamp, admission: &Value) -> Result<(), Error> {
    let Some(validation) = admission["context"].get("blueprint_validation") else { return Ok(()); };
    exact_fields(validation.as_object().ok_or(Error("INVALID_BLUEPRINT_PROVENANCE"))?, &["format_version", "required_validator_ids"])?;
    if validation["format_version"] != 1 { return Err(Error("INVALID_BLUEPRINT_PROVENANCE")); }
    let id = admission["command"]["arguments"]["construction_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    let construction = constructions::read(c, p, id)?.ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
    let task = construction["definition"]["payload"]["tasks"].as_array().ok_or(Error("CORRUPT_STORE"))?.iter()
        .find(|task| task["path"] == admission["context"]["task_path"]).ok_or(Error("CORRUPT_STORE"))?;
    if task["required_validator_ids"] != validation["required_validator_ids"] { return Err(Error("BLUEPRINT_SUBJECT_MISMATCH")); }
    require_current(&construction, owner, p)
}
