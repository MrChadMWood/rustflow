//! Closed shipped implementations. Only this boundary owns artifact bytes and
//! provider-specific physical configuration policy; descriptions are not grants.
use flow_model::{Error, Limits, identity, provider_operation};
use serde_json::{Value, json};
pub const HTTP_SOURCE: &str = include_str!("../../../python/rustflow_worker/http_version.py");
const TEXT_SOURCE: &str = include_str!("../../../python/rustflow_worker/text_summary.py");
pub const HTTP_ID: &str = "rustflow.http-version.v1";
pub const TEXT_ID: &str = "rustflow.local-text.v1";
pub const OPERATIONS: &[(&str, &str)] = &[(HTTP_ID, "read_version"), (TEXT_ID, "summarize")];
pub fn resolve_resources(
    definitions: &Value,
    allowed: &[String],
    limits: Limits,
) -> Result<Value, Error> {
    flow_model::identity::canonical(definitions, limits)?;
    flow_model::value::exact_fields(
        definitions
            .as_object()
            .ok_or(Error("INVALID_RESOURCE_DEFINITIONS"))?,
        &["schema_version", "resources"],
    )?;
    if definitions["schema_version"] != 1 {
        return Err(Error("UNSUPPORTED_RESOURCE_CONTRACT"));
    }
    let mut names = std::collections::BTreeSet::new();
    let mut granted = Vec::new();
    let mut permissions = std::collections::BTreeSet::new();
    for name in allowed {
        if !permissions.insert(name.as_str()) {
            return Err(Error("DUPLICATE_RESOURCE_PERMISSION"));
        }
    }
    for resource in definitions["resources"]
        .as_array()
        .ok_or(Error("INVALID_RESOURCE_DEFINITIONS"))?
    {
        flow_model::value::exact_fields(
            resource
                .as_object()
                .ok_or(Error("INVALID_RESOURCE_DEFINITIONS"))?,
            &[
                "resource_ref",
                "provider_id",
                "operation",
                "account_scope",
                "resource_scope",
                "subject_id",
                "configuration",
                "credential_bindings",
            ],
        )?;
        let name = flow_model::provider_operation::identifier(&resource["resource_ref"])?;
        if !names.insert(name) {
            return Err(Error("AMBIGUOUS_RESOURCE_DEFINITION"));
        }
        let selected = descriptor(
            resource["provider_id"]
                .as_str()
                .ok_or(Error("INVALID_RESOURCE_DEFINITIONS"))?,
            resource["operation"]
                .as_str()
                .ok_or(Error("INVALID_RESOURCE_DEFINITIONS"))?,
        )?;
        let fields = selected["contract"]["input_fields"]
            .as_array()
            .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
        let config_fields: Vec<&str> = fields
            .iter()
            .filter_map(|v| v.as_str())
            .filter(|field| !matches!(*field, "account_scope" | "resource_scope" | "subject_id"))
            .collect();
        flow_model::value::exact_fields(
            resource["configuration"]
                .as_object()
                .ok_or(Error("INVALID_RESOURCE_DEFINITIONS"))?,
            &config_fields,
        )?;
        let credentials = selected["contract"]["credential_inputs"]
            .as_array()
            .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
        let credential_names: Vec<&str> = credentials.iter().filter_map(|v| v.as_str()).collect();
        flow_model::value::exact_fields(
            resource["credential_bindings"]
                .as_object()
                .ok_or(Error("INVALID_RESOURCE_DEFINITIONS"))?,
            &credential_names,
        )?;
        let mut entry = json!({"driver_id":resource["provider_id"],"operation":resource["operation"],"driver_build_digest":flow_model::credential_driver::build_digest(&selected)?,
            "descriptor":selected,"resource_ref":name,"reference_id":null,"capability_scope":null});
        for field in fields {
            let field = field.as_str().ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
            entry[field] = if config_fields.contains(&field) {
                resource["configuration"][field].clone()
            } else {
                resource[field].clone()
            };
        }
        if !credential_names.is_empty() {
            let credential = &resource["credential_bindings"][credential_names[0]];
            flow_model::value::exact_fields(
                credential
                    .as_object()
                    .ok_or(Error("INVALID_RESOURCE_DEFINITIONS"))?,
                &["reference_id", "capability_scope"],
            )?;
            entry["reference_id"] = credential["reference_id"].clone();
            entry["capability_scope"] = credential["capability_scope"].clone();
        }
        validate_resources(&json!([entry.clone()]), limits)?;
        if permissions.contains(name) {
            granted.push(entry);
        }
    }
    if permissions.iter().any(|name| !names.contains(name)) {
        return Err(Error("RESOURCE_NOT_FOUND"));
    }
    Ok(Value::Array(granted))
}
pub fn validate_resources(resources: &Value, limits: Limits) -> Result<(), Error> {
    flow_model::credential_driver::validate_resources(resources, limits)?;
    for resource in resources.as_array().ok_or(Error("INVALID_DRIVER_GRANT"))? {
        let selected = descriptor(
            resource["driver_id"]
                .as_str()
                .ok_or(Error("INVALID_DRIVER_GRANT"))?,
            resource["operation"]
                .as_str()
                .ok_or(Error("INVALID_DRIVER_GRANT"))?,
        )?;
        if resource["descriptor"] != selected {
            return Err(Error("DRIVER_BUILD_MISMATCH"));
        }
        validate_configuration(&flow_model::credential_driver::resource_request(resource)?)?;
    }
    Ok(())
}
pub fn limits() -> Limits {
    Limits {
        bytes: 16384,
        depth: 32,
        nodes: 4096,
        integer_digits: 32,
    }
}
pub fn descriptor(id: &str, operation: &str) -> Result<Value, Error> {
    let (source, path, capability, fields, credentials, outputs) = match (id, operation) {
        (HTTP_ID, "read_version") => (
            HTTP_SOURCE,
            "builtin:rustflow_worker/http_version.py",
            "EXTERNAL_OBSERVATION",
            json!(["endpoint", "account_scope", "resource_scope", "subject_id"]),
            json!(["credential"]),
            json!([{"name":"data","kind":"DATA_VERSION","metric_names":[]},{"name":"check","kind":"CHECK","metric_names":[]},{"name":"metrics","kind":"METRICS","metric_names":["rows"]}]),
        ),
        (TEXT_ID, "summarize") => (
            TEXT_SOURCE,
            "builtin:rustflow_worker/text_summary.py",
            "BOUNDED_INVOKE",
            json!(["text", "account_scope", "resource_scope", "subject_id"]),
            json!([]),
            json!([{"name":"metrics","kind":"METRICS","metric_names":["rows"]}]),
        ),
        _ => return Err(Error("UNSUPPORTED_CREDENTIAL_DRIVER")),
    };
    provider_operation::seal_descriptor(
        json!({"schema_version":1,"semantic_revision":1,"provider_id":id,"operation":operation,"capability":capability,
        "input_fields":fields,"credential_inputs":credentials,"report_outputs":outputs}),
        json!({"schema_version":2,"artifact_path":path,"artifact_digest":identity::blob_digest(source.as_bytes()),
            "artifact_size_bytes":source.len().to_string(),"entrypoint":operation,"executor_abi":provider_operation::EXECUTOR_ABI,
            "executor_digest":identity::blob_digest(crate::python_worker::PROVIDER_TASK_SOURCE.as_bytes())}),
        limits(),
    )
}
pub fn artifact(id: &str, operation: &str) -> Result<&'static str, Error> {
    match (id, operation) {
        (HTTP_ID, "read_version") => Ok(HTTP_SOURCE),
        (TEXT_ID, "summarize") => Ok(TEXT_SOURCE),
        _ => Err(Error("UNSUPPORTED_CREDENTIAL_DRIVER")),
    }
}
pub fn bind(payload: &mut Value, environment: &Value, resources: &Value) -> Result<(), Error> {
    bind_with_limits(payload, environment, resources, limits())
}
pub fn bind_with_limits(
    payload: &mut Value,
    environment: &Value,
    resources: &Value,
    limits: Limits,
) -> Result<(), Error> {
    flow_model::identity::canonical(payload, limits)?;
    let mut candidate = payload.clone();
    bind_checked(&mut candidate, environment, resources)?;
    *payload = candidate;
    Ok(())
}
fn bind_checked(payload: &mut Value, environment: &Value, resources: &Value) -> Result<(), Error> {
    let tasks = payload
        .as_object_mut()
        .and_then(|root| root.get_mut("tasks"))
        .and_then(Value::as_array_mut)
        .ok_or(Error("INVALID_RECORD"))?;
    for task in tasks {
        let object = task.as_object_mut().ok_or(Error("INVALID_RECORD"))?;
        for field in [
            "implementation",
            "bindings",
            "dependency_contract",
            "effect_contract",
        ] {
            if object.get(field).is_none_or(|value| !value.is_object()) {
                return Err(Error("INVALID_RECORD"));
            }
        }
        let implementation = object
            .get_mut("implementation")
            .ok_or(Error("INVALID_RECORD"))?;
        if implementation["kind"] != "provider_operation" {
            continue;
        }
        flow_model::value::exact_fields(
            implementation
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
        let descriptor = descriptor(
            implementation["provider_id"]
                .as_str()
                .ok_or(Error("INVALID_PROVIDER_IMPLEMENTATION"))?,
            implementation["operation"]
                .as_str()
                .ok_or(Error("INVALID_PROVIDER_IMPLEMENTATION"))?,
        )?;
        for field in ["contract_id", "implementation_id"] {
            let expected = if field == "contract_id" {
                &descriptor["contract"][field]
            } else {
                &descriptor["implementation"][field]
            };
            if !implementation[field].is_null() && implementation[field] != *expected {
                return Err(Error("PROVIDER_IMPLEMENTATION_ID_MISMATCH"));
            }
            implementation[field] = expected.clone();
        }
        if implementation["environment_id"] != *environment {
            return Err(Error("ENVIRONMENT_MISMATCH"));
        }
        let resource = implementation["resource_ref"]
            .as_str()
            .ok_or(Error("INVALID_PROVIDER_IMPLEMENTATION"))?
            .to_owned();
        if !resource.is_empty() {
            if task["bindings"] != json!({}) {
                return Err(Error("PROVIDER_RESOURCE_OVERRIDE_FORBIDDEN"));
            }
            let selected = resources
                .as_array()
                .ok_or(Error("INVALID_DRIVER_GRANT"))?
                .iter()
                .find(|entry| {
                    entry["resource_ref"] == resource && entry["descriptor"] == descriptor
                })
                .ok_or(Error("DRIVER_RESOURCE_NOT_AUTHORIZED"))?;
            for field in descriptor["contract"]["input_fields"]
                .as_array()
                .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?
            {
                let field = field.as_str().ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
                task["bindings"][field] =
                    json!({"kind":"literal","value":{"tag":"text","value":selected[field]}});
            }
            for credential in descriptor["contract"]["credential_inputs"]
                .as_array()
                .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?
            {
                let name = credential
                    .as_str()
                    .ok_or(Error("INVALID_PROVIDER_DESCRIPTOR"))?;
                task["bindings"][name] = json!({"kind":"secret","reference_id":selected["reference_id"],"capability_scope":selected["capability_scope"]});
            }
        }
        task["dependency_contract"]["code_ids"] =
            json!([task["implementation"]["implementation_id"]]);
        task["effect_contract"]["kind"] =
            if descriptor["contract"]["capability"] == "EXTERNAL_OBSERVATION" {
                json!("OBSERVATION")
            } else {
                json!("MANAGED")
            };
    }
    Ok(())
}

pub fn validate_configuration(request: &Value) -> Result<(), Error> {
    match (request["driver_id"].as_str(), request["operation"].as_str()) {
        (Some(HTTP_ID), Some("read_version")) => validate_endpoint(
            request["endpoint"]
                .as_str()
                .ok_or(Error("INVALID_DRIVER_ENDPOINT"))?,
        ),
        (Some(TEXT_ID), Some("summarize")) => {
            if request["text"].as_str().is_some_and(|s| s.len() <= 4096) {
                Ok(())
            } else {
                Err(Error("RESOURCE_LIMIT"))
            }
        }
        _ => Err(Error("UNSUPPORTED_CREDENTIAL_DRIVER")),
    }
}
pub fn validate_endpoint(endpoint: &str) -> Result<(), Error> {
    let rest = endpoint
        .strip_prefix("https://")
        .or_else(|| endpoint.strip_prefix("http://"))
        .ok_or(Error("INVALID_DRIVER_ENDPOINT"))?;
    if endpoint.len() > 2048 || !endpoint.is_ascii() {
        return Err(Error("INVALID_DRIVER_ENDPOINT"));
    }
    let (authority, path) = rest
        .split_once('/')
        .ok_or(Error("INVALID_DRIVER_ENDPOINT"))?;
    let (host, port) = match authority.split_once(':') {
        Some((h, p)) => (h, Some(p)),
        None => (authority, None),
    };
    if host.is_empty()
        || host.len() > 253
        || host.split('.').any(|label| {
            label.is_empty()
                || label.len() > 63
                || !label.as_bytes()[0].is_ascii_alphanumeric()
                || !label.as_bytes()[label.len() - 1].is_ascii_alphanumeric()
                || !label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
        || port.is_some_and(|p| {
            p.is_empty()
                || !p.bytes().all(|b| b.is_ascii_digit())
                || !p.parse::<u16>().is_ok_and(|n| n > 0)
        })
        || (endpoint.starts_with("http://") && host != "127.0.0.1")
        || !path
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._~/-".contains(&b))
        || path.split('/').any(|p| matches!(p, "." | ".."))
    {
        return Err(Error("INVALID_DRIVER_ENDPOINT"));
    }
    Ok(())
}
