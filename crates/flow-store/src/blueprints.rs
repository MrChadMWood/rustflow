//! Native joins for immutable blueprint construction and current validator trust.
use super::*;

#[cfg(test)]
#[path = "blueprint_permission_tests.rs"]
mod permission_tests;

pub(super) fn verify_diagnostic(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    sequence: i64,
    report: &Value,
) -> Result<(), Error> {
    if !expansion_families::capability(c, p, crate::storage_format::BLUEPRINT_PROVENANCE)? {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    let owner = OwnerStamp {
        incarnation: start["incarnation"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?
            .to_owned(),
        generation: start["owner_generation"]
            .as_str()
            .and_then(|text| text.parse().ok())
            .ok_or(Error("CORRUPT_STORE"))?,
    };
    let record = context_records::read(
        c,
        p,
        &owner,
        sequence,
        start["source_id"].as_str().ok_or(Error("CORRUPT_STORE"))?,
        context_records::Kind::SourceSnapshot,
    )?;
    let root = read_operation::operation_root(c)?;
    let capture =
        source_capture::read_bytes(&root, record.into_owned(c)?, p, source_capture_budget(p)?)?;
    let code = report["code"]
        .as_str()
        .and_then(flow_core::authoring_diagnostic::rejection_code)
        .ok_or(Error("CORRUPT_STORE"))?;
    let (expected, modules) = flow_core::blueprint::validate_diagnostic(
        code,
        &report["details"]["blueprint_diagnostic"],
        &capture,
        p,
    )?;
    let mut expected = expected.ok_or(Error("CORRUPT_STORE"))?;
    expected["details"]["source_path"] = start["command"]["arguments"]["source"].clone();
    if expected != *report {
        return Err(Error("CORRUPT_STORE"));
    }
    for module in modules {
        let stored = context_records::read(
            c,
            p,
            &owner,
            sequence,
            module.record()["record_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
            context_records::Kind::SourceSnapshot,
        )?;
        if &*stored != module.record() {
            return Err(Error("CORRUPT_STORE"));
        }
        source_capture::read_bytes(&root, stored.into_owned(c)?, p, source_capture_budget(p)?)?;
    }
    Ok(())
}

impl Snapshot<'_> {
    /// Passive exact retained construction evidence, never current execution trust.
    pub fn blueprint_provenance(&self, source_command_id: &str) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            let outcome = self
                .source_outcome(source_command_id)?
                .ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
            let id = outcome["definition_ref"]["construction_id"]
                .as_str()
                .ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
            let construction = constructions::read(&self.connection, self.profile, id)?
                .ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
            let payload = &construction["definition"]["payload"];
            let Some(proof) = payload.get("blueprint_provenance") else {
                return Ok(object!({"status":"NOT_APPLICABLE", "execution_authorized":false}));
            };
            let report = object!({"status":"RETAINED_BLUEPRINT_PROVENANCE", "execution_authorized":false,
                "authorization_scope":"HISTORICAL_CONSTRUCTION_ONLY",
                "definition_id":construction["definition"]["record_id"],
                "component_lock_ids":payload["component_lock_ids"],
                "construction_observation_ids":payload["construction_observation_ids"],
                "blueprint_provenance":proof});
            if canonical(&report, self.profile)?.len() > self.profile.query_bytes {
                return Err(Error("RESOURCE_LIMIT"));
            }
            Ok(report)
        })();
        operation.finish(&self.connection, result)
    }
}

pub(super) fn require_contract(
    c: &Connection,
    p: &OperationalProfile,
    definition: &Value,
) -> Result<(), Error> {
    if definition["payload"].get("blueprint_provenance").is_some()
        && !expansion_families::capability(c, p, crate::storage_format::BLUEPRINT_PROVENANCE)?
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    Ok(())
}

pub(super) fn validate_captured(
    definition: &Value,
    bindings: &Value,
    capture: &flow_model::source::CapturedSource,
    p: &OperationalProfile,
) -> Result<(), Error> {
    let Some(proof) = flow_model::blueprint::validate_definition(&definition["payload"], p.limits)?
    else {
        return Ok(());
    };
    if proof.source_id != bindings["source_id"]
        || proof.environment_id != bindings["environment_id"]
        || proof.approval_id != bindings["approval_id"]
        || capture.record()["record_id"] != proof.source_id
    {
        return Err(Error("BLUEPRINT_SUBJECT_MISMATCH"));
    }
    proof.validate_capture(
        std::str::from_utf8(capture.bytes()).map_err(|_| Error("INVALID_SOURCE_ENCODING"))?,
        p.limits,
    )?;
    flow_core::blueprint::validate_configs(&proof, p)?;
    proof.require_pass()
}

pub(super) fn verify_receipt(
    c: &Connection,
    p: &OperationalProfile,
    receipt: &Value,
    sequence: i64,
    root: Option<&Root>,
) -> Result<(), Error> {
    if receipt["definition"]["payload"]
        .get("blueprint_provenance")
        .is_none()
    {
        flow_model::blueprint::validate_definition(&receipt["definition"]["payload"], p.limits)?;
        return Ok(());
    }
    require_contract(c, p, &receipt["definition"])?;
    let owner = OwnerStamp {
        incarnation: receipt["incarnation"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?
            .to_owned(),
        generation: receipt["owner_generation"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .ok_or(Error("CORRUPT_STORE"))?,
    };
    let record = context_records::read(
        c,
        p,
        &owner,
        sequence,
        receipt["bindings"]["source_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
        context_records::Kind::SourceSnapshot,
    )?;
    let retained_root = if root.is_none() {
        Some(read_operation::operation_root(c)?)
    } else {
        None
    };
    let root = root
        .or(retained_root.as_deref())
        .ok_or(Error("INVALID_READ_OPERATION"))?;
    let capture =
        source_capture::read_bytes(root, record.into_owned(c)?, p, source_capture_budget(p)?)?;
    validate_captured(&receipt["definition"], &receipt["bindings"], &capture, p)
}

/// The existing compile-trust policy expires at owner-generation change. There
/// is no mutable per-validator revocation registry. Historical proofs remain
/// inspectable; old compile trust cannot authorize a new validator-gated task.
pub(super) fn require_current(
    receipt: &Value,
    owner: &OwnerStamp,
    p: &OperationalProfile,
) -> Result<(), Error> {
    let Some(proof) =
        flow_model::blueprint::validate_definition(&receipt["definition"]["payload"], p.limits)?
    else {
        return Ok(());
    };
    proof.require_pass()?;
    if proof
        .instances
        .iter()
        .all(|instance| instance.manifest.validators.is_empty())
    {
        return Ok(());
    }
    if receipt["incarnation"] != owner.incarnation
        || receipt["owner_generation"].as_str() != Some(owner.generation.to_string().as_str())
        || receipt["bindings"]["approval_id"] != proof.approval_id
    {
        return Err(Error("STALE_BLUEPRINT_VALIDATION_AUTHORIZATION"));
    }
    Ok(())
}

pub(super) fn on_permission(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    admission: &Value,
) -> Result<(), Error> {
    let Some(validation) = admission["context"].get("blueprint_validation") else {
        return Ok(());
    };
    exact_fields(
        validation
            .as_object()
            .ok_or(Error("INVALID_BLUEPRINT_PROVENANCE"))?,
        &["format_version", "required_validator_ids"],
    )?;
    if validation["format_version"] != 1 {
        return Err(Error("INVALID_BLUEPRINT_PROVENANCE"));
    }
    let id = admission["command"]["arguments"]["construction_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let construction = constructions::read(c, p, id)?.ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
    let task = construction["definition"]["payload"]["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
        .iter()
        .find(|task| task["path"] == admission["context"]["task_path"])
        .ok_or(Error("CORRUPT_STORE"))?;
    if task["required_validator_ids"] != validation["required_validator_ids"] {
        return Err(Error("BLUEPRINT_SUBJECT_MISMATCH"));
    }
    require_current_at(c, &construction, owner, p)
}

pub(super) fn require_current_at(
    c: &Connection,
    receipt: &Value,
    owner: &OwnerStamp,
    p: &OperationalProfile,
) -> Result<(), Error> {
    match require_current(receipt, owner, p) {
        Err(Error("STALE_BLUEPRINT_VALIDATION_AUTHORIZATION")) => {
            saved_plan_validation::require_current(c, p, receipt, owner)
        }
        result => result,
    }
}
