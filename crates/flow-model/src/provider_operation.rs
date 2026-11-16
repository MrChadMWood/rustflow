//! Portable operation metadata. No executable artifacts, URI policy or registry.
use crate::{Error, Limits, identity, value};
use serde_json::{Value, json};

pub const EXECUTOR_ABI: &str = "provider-python/1";
fn implementation_body(implementation: &Value, contract_id: &Value) -> Result<Value, Error> {
    let mut body = json!({"contract_id":contract_id,"artifact_digest":implementation["artifact_digest"],
        "entrypoint":implementation["entrypoint"],"executor_abi":implementation["executor_abi"]});
    match implementation["schema_version"].as_u64() {
        Some(1) => {} // Preserve the original v1 identity preimage exactly.
        Some(2) => {
            body["schema_version"] = 2.into();
            body["executor_digest"] = implementation["executor_digest"].clone();
        }
        _ => return Err(Error("UNSUPPORTED_PROVIDER_IMPLEMENTATION")),
    }
    Ok(body)
}
pub fn seal_descriptor(
    mut contract: Value,
    mut implementation: Value,
    limits: Limits,
) -> Result<Value, Error> {
    // These public constructor arguments are unresolved external data. Check
    // their shape before serde_json's mutable indexing can insert or panic.
    if !contract.is_object() || !implementation.is_object() {
        return Err(Error("INVALID_PROVIDER_DESCRIPTOR"));
    }
    identity::canonical(&contract, limits)?;
    identity::canonical(&implementation, limits)?;
    contract["contract_id"] = identity::content_id("contract", &contract, limits)?.into();
    implementation["contract_id"] = contract["contract_id"].clone();
    let identity_body = implementation_body(&implementation, &contract["contract_id"])?;
    implementation["implementation_id"] =
        identity::content_id("fingerprint", &identity_body, limits)?.into();
    let descriptor = json!({"contract":contract,"implementation":implementation});
    validate_descriptor(&descriptor, limits)?;
    Ok(descriptor)
}
pub fn validate_descriptor(descriptor: &Value, limits: Limits) -> Result<(), Error> {
    identity::canonical(descriptor, limits)?;
    value::exact_fields(
        descriptor
            .as_object()
            .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?,
        &["contract", "implementation"],
    )?;
    let contract = &descriptor["contract"];
    value::exact_fields(
        contract
            .as_object()
            .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?,
        &[
            "schema_version",
            "provider_id",
            "operation",
            "capability",
            "semantic_revision",
            "input_fields",
            "credential_inputs",
            "report_outputs",
            "contract_id",
        ],
    )?;
    if contract["schema_version"] != 1 {
        return Err(Error("UNSUPPORTED_PROVIDER_CONTRACT"));
    }
    if contract["semantic_revision"] != 1 {
        return Err(Error("UNSUPPORTED_PROVIDER_CONTRACT"));
    }
    if !matches!(
        contract["capability"].as_str(),
        Some("EXTERNAL_OBSERVATION" | "BOUNDED_INVOKE")
    ) {
        return Err(Error("UNSUPPORTED_PROVIDER_CAPABILITY"));
    }
    for name in ["provider_id", "operation"] {
        identifier(&contract[name])?;
    }
    for field in ["input_fields", "credential_inputs"] {
        let mut names = std::collections::BTreeSet::new();
        for name in contract[field]
            .as_array()
            .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?
        {
            if !names.insert(identifier(name)?) {
                return Err(Error("DUPLICATE_PROVIDER_FIELD"));
            }
        }
    }
    let inputs = contract["input_fields"]
        .as_array()
        .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
    for required in ["account_scope", "resource_scope", "subject_id"] {
        if !inputs.iter().any(|name| name == required) {
            return Err(Error("INVALID_PROVIDER_DESCRIPTOR"));
        }
    }
    for input in inputs {
        let name = input.as_str().ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
        if matches!(name, "driver_id" | "operation" | "context")
            || !name
                .bytes()
                .enumerate()
                .all(|(i, b)| b == b'_' || b.is_ascii_alphabetic() || (i > 0 && b.is_ascii_digit()))
        {
            return Err(Error("INVALID_PROVIDER_DESCRIPTOR"));
        }
    }
    let credentials = contract["credential_inputs"]
        .as_array()
        .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
    if credentials.len() > 1
        || credentials.first().is_some_and(|name| name != "credential")
        || credentials.iter().any(|name| inputs.contains(name))
    {
        return Err(Error("UNSUPPORTED_PROVIDER_CREDENTIALS"));
    }
    let mut outputs = contract["report_outputs"]
        .as_array()
        .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?
        .clone();
    for output in &mut outputs {
        value::exact_fields(
            output
                .as_object()
                .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?,
            &["name", "kind", "metric_names"],
        )?;
        output["subject_id"] = json!("contract-validation");
    }
    let grammar = json!({"schema_version":1,"driver_id":contract["provider_id"],"driver_build_digest":format!("sha256:{}","0".repeat(64)),"operation":contract["operation"],
        "account_scope":"validation","resource_scope":"validation","delivery":"SUPERVISED_PRIVATE_FRAME_V1","credential_bindings":{},
        "reporting":{"mode":"DECLARED_DRIVER_METADATA_V1","outputs":outputs}});
    crate::credential_use::CredentialUseContract::parse(&grammar, limits)?;
    let mut semantic = contract.clone();
    semantic
        .as_object_mut()
        .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?
        .remove("contract_id");
    if contract["contract_id"] != identity::content_id("contract", &semantic, limits)? {
        return Err(Error("PROVIDER_CONTRACT_ID_MISMATCH"));
    }
    let implementation = &descriptor["implementation"];
    let mut fields = vec![
        "schema_version",
        "contract_id",
        "implementation_id",
        "artifact_path",
        "artifact_digest",
        "artifact_size_bytes",
        "entrypoint",
        "executor_abi",
    ];
    match implementation["schema_version"].as_u64() {
        Some(1) => {}
        Some(2) => fields.push("executor_digest"),
        _ => return Err(Error("UNSUPPORTED_PROVIDER_IMPLEMENTATION")),
    }
    value::exact_fields(
        implementation
            .as_object()
            .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?,
        &fields,
    )?;
    if implementation["executor_abi"] != EXECUTOR_ABI {
        return Err(Error("UNSUPPORTED_PROVIDER_IMPLEMENTATION"));
    }
    if implementation["contract_id"] != contract["contract_id"] {
        return Err(Error("PROVIDER_CONTRACT_ID_MISMATCH"));
    }
    identifier(&implementation["entrypoint"])?;
    let digest = implementation["artifact_digest"]
        .as_str()
        .and_then(|s| s.strip_prefix("sha256:"))
        .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
    if digest.len() != 64
        || !digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(Error("INVALID_PROVIDER_DESCRIPTOR"));
    }
    if implementation["schema_version"] == 2 {
        let executor = implementation["executor_digest"]
            .as_str()
            .and_then(|value| value.strip_prefix("sha256:"))
            .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
        if executor.len() != 64
            || !executor
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(Error("INVALID_PROVIDER_DESCRIPTOR"));
        }
    }
    crate::worker::unsigned(
        implementation["artifact_size_bytes"]
            .as_str()
            .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?,
    )?;
    if implementation["artifact_path"]
        .as_str()
        .is_none_or(str::is_empty)
    {
        return Err(Error("INVALID_PROVIDER_DESCRIPTOR"));
    }
    let body = implementation_body(implementation, &contract["contract_id"])?;
    if implementation["implementation_id"] != identity::content_id("fingerprint", &body, limits)? {
        return Err(Error("PROVIDER_IMPLEMENTATION_ID_MISMATCH"));
    }
    Ok(())
}
pub fn identifier(value: &Value) -> Result<&str, Error> {
    let name = value.as_str().ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
    if name.is_empty()
        || name.len() > 256
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-".contains(&b))
    {
        return Err(Error("INVALID_PROVIDER_DESCRIPTOR"));
    }
    Ok(name)
}
pub fn validate_implementation(value: &Value, limits: Limits) -> Result<(), Error> {
    identity::canonical(value, limits)?;
    value::exact_fields(
        value
            .as_object()
            .ok_or(Error("INVALID_PROVIDER_IMPLEMENTATION"))?,
        &[
            "kind",
            "provider_id",
            "operation",
            "contract_id",
            "implementation_id",
            "environment_id",
            "resource_ref",
        ],
    )?;
    if value["kind"] != "provider_operation" {
        return Err(Error("INVALID_PROVIDER_IMPLEMENTATION"));
    }
    identifier(&value["provider_id"])?;
    let resource = value["resource_ref"]
        .as_str()
        .ok_or(Error("INVALID_PROVIDER_IMPLEMENTATION"))?;
    if !resource.is_empty() {
        identifier(&value["resource_ref"])?;
    }
    identifier(&value["operation"])?;
    for (field, domain) in [
        ("contract_id", "contract"),
        ("implementation_id", "fingerprint"),
        ("environment_id", "environment"),
    ] {
        let prefix = format!("{domain}:sha256:");
        let hash = value[field]
            .as_str()
            .and_then(|s| s.strip_prefix(&prefix))
            .ok_or(Error("INVALID_PROVIDER_IMPLEMENTATION"))?;
        if hash.len() != 64
            || !hash
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Error("INVALID_PROVIDER_IMPLEMENTATION"));
        }
    }
    Ok(())
}
