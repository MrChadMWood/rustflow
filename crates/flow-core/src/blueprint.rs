//! Pure native blueprint binding. Construction testimony is not launch authority.
use flow_model::{Error, blueprint::Provenance, profile::OperationalProfile};
use serde_json::{Value, json};

#[path = "blueprint_diagnostic.rs"]
mod diagnostic;
pub use diagnostic::validate as validate_diagnostic;

pub fn bind(
    mut payload: Value,
    source: &str,
    source_id: &str,
    environment_id: &str,
    approval_id: &str,
    profile: &OperationalProfile,
) -> Result<Value, Error> {
    if payload.get("blueprint_provenance").is_some() {
        return Err(Error("AMBIGUOUS_BLUEPRINT_PROVENANCE"));
    }
    let Some(requests) = payload
        .as_object_mut()
        .ok_or(Error("INVALID_RECORD"))?
        .remove("blueprint_requests")
    else {
        return Ok(payload);
    };
    let value = json!({"format_version":1,"source_id":source_id,"environment_id":environment_id,
        "approval_id":approval_id,"instances":requests});
    let proof = Provenance::parse(&value, profile.limits)?;
    proof.validate_capture(source, profile.limits)?;
    validate_configs(&proof, profile)?;
    proof.require_pass()?;
    let (locks, observations, validators) = proof.references(profile.limits)?;
    let tasks = payload["tasks"]
        .as_array_mut()
        .ok_or(Error("INVALID_RECORD"))?;
    for task in tasks {
        let path = task["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
        if let Some(ids) = validators.get(path) {
            task["required_validator_ids"] = json!(ids);
            task["dependency_contract"]["mode"] = json!("OPAQUE_NONCACHEABLE");
        }
    }
    payload["component_lock_ids"] = locks;
    payload["construction_observation_ids"] = observations;
    payload["blueprint_provenance"] = value;
    flow_model::blueprint::validate_definition(&payload, profile.limits)?;
    Ok(payload)
}

pub fn validate_configs(proof: &Provenance, profile: &OperationalProfile) -> Result<(), Error> {
    let mut limits = profile.limits;
    limits.nodes = limits.nodes.min(profile.limit("blueprint_work")?);
    flow_model::identity::canonical(
        &serde_json::to_value(proof).map_err(|_| Error("INVALID_BLUEPRINT_PROVENANCE"))?,
        limits,
    )?;
    for instance in &proof.instances {
        if instance.path.split('/').count() > profile.limit("blueprint_depth")? {
            return Err(Error("RESOURCE_LIMIT"));
        }
    }
    let work = profile.limit("schema_work")? / proof.instances.len().max(1);
    let parser_work = profile.limit("parser_work")? / proof.instances.len().max(1);
    if work == 0 || parser_work == 0 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    for instance in &proof.instances {
        flow_frontends::blueprint::validate_config(
            &instance.manifest.config_schema,
            &json!(instance.config),
            profile,
            work,
            parser_work,
        )?;
    }
    Ok(())
}
