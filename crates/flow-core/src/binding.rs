//! Nonexecuting phase inspection. Output joins and secret resolution stay fenced.
use flow_model::{
    Error, Limits,
    binding::{self, Binding, Phase},
    identity, value,
};
use serde_json::{Value, json};

fn present(value: &Value) -> Value {
    json!({"status":"READY","value":value})
}
fn deferred(binding: &Value, boundary: &str) -> Value {
    json!({"status":"DEFERRED","binding":binding,"required_boundary":boundary})
}
fn spend(value: &Value, left: &mut usize) -> Result<(), Error> {
    *left = left.checked_sub(1).ok_or(Error("RESOURCE_LIMIT"))?;
    if let Some(values) = value["entries"].as_object() {
        for item in values.values() {
            spend(item, left)?;
        }
    }
    if let Some(values) = value["items"].as_array() {
        for item in values {
            spend(item, left)?;
        }
    }
    Ok(())
}
fn context_value(field: &str, observation: &Value, limits: Limits) -> Result<(), Error> {
    let map = observation
        .as_object()
        .ok_or(Error("INVALID_CONTEXT_OBSERVATION"))?;
    match observation["presence"].as_str() {
        Some("ABSENT") => value::exact_fields(map, &["presence"]),
        Some("PRESENT") => {
            value::exact_fields(map, &["presence", "value"])?;
            let v = &observation["value"];
            value::validate(v, limits)?;
            match field {
                "run_id" | "attempt_id" | "segment_id" => {
                    let domain = field
                        .strip_suffix("_id")
                        .ok_or(Error("INVALID_CONTEXT_OBSERVATION"))?;
                    if v["tag"] != "text"
                        || !v["value"]
                            .as_str()
                            .is_some_and(|s| identity::is_event_id(domain, s))
                    {
                        return Err(Error("INVALID_CONTEXT_OBSERVATION"));
                    }
                }
                "task_path" => {
                    binding::parse(
                        &json!({"kind":"output","task_path":v["value"],"output_name":"result"}),
                        limits,
                    )?;
                    if v["tag"] != "text" {
                        return Err(Error("INVALID_CONTEXT_OBSERVATION"));
                    }
                }
                "mapped_key" | "partition_key" => {
                    if ![Some("text"), Some("int"), Some("bool")].contains(&v["tag"].as_str()) {
                        return Err(Error("INVALID_CONTEXT_OBSERVATION"));
                    }
                }
                "invocation_kind" => {
                    if v["tag"] != "text"
                        || ![Some("MANUAL"), Some("SCHEDULED")].contains(&v["value"].as_str())
                    {
                        return Err(Error("UNSUPPORTED_INVOCATION_KIND"));
                    }
                }
                "logical_interval" => {
                    if v["tag"] != "map" {
                        return Err(Error("INVALID_CONTEXT_OBSERVATION"));
                    }
                    let entries = v["entries"]
                        .as_object()
                        .ok_or(Error("INVALID_CONTEXT_OBSERVATION"))?;
                    value::exact_fields(entries, &["start", "end"])?;
                    if entries.values().any(|item| {
                        item["tag"] != "text" || item["value"].as_str().is_none_or(str::is_empty)
                    }) {
                        return Err(Error("INVALID_CONTEXT_OBSERVATION"));
                    }
                }
                "configuration" => {
                    if v["tag"] != "map" {
                        return Err(Error("INVALID_CONTEXT_OBSERVATION"));
                    }
                }
                _ => return Err(Error("UNSUPPORTED_CONTEXT_FIELD")),
            }
            Ok(())
        }
        _ => Err(Error("INVALID_CONTEXT_OBSERVATION")),
    }
}
pub fn inspect(request: &Value, limits: Limits, work: usize) -> Result<Value, Error> {
    limits.validate()?;
    identity::canonical(request, limits)?;
    value::exact_fields(
        request
            .as_object()
            .ok_or(Error("INVALID_BINDING_REQUEST"))?,
        &[
            "schema_version",
            "phase",
            "bindings",
            "parameters",
            "context",
        ],
    )?;
    if request["schema_version"] != 1 {
        return Err(Error("UNSUPPORTED_FORMAT"));
    }
    let phase = Phase::parse(
        request["phase"]
            .as_str()
            .ok_or(Error("INVALID_BINDING_REQUEST"))?,
    )?;
    let parameters = &request["parameters"];
    let parameters_map = binding::parameters(parameters, limits)?;
    let context = request["context"]
        .as_object()
        .ok_or(Error("INVALID_CONTEXT_OBSERVATION"))?;
    if (phase == Phase::Static && !parameters_map.is_empty())
        || (phase != Phase::Runtime && !context.is_empty())
    {
        return Err(Error("BINDING_PHASE_MISMATCH"));
    }
    let mut left = work;
    spend(parameters, &mut left)?;
    for (field, observation) in context {
        left = left.checked_sub(1).ok_or(Error("RESOURCE_LIMIT"))?;
        if !binding::CONTEXT_FIELDS.contains(&field.as_str()) {
            return Err(Error("UNSUPPORTED_CONTEXT_FIELD"));
        }
        context_value(field, observation, limits)?;
        if observation["presence"] == "PRESENT" {
            spend(&observation["value"], &mut left)?;
        }
    }
    let mut rows = serde_json::Map::new();
    let mut bytes = limits.bytes;
    for (name, declaration) in request["bindings"]
        .as_object()
        .ok_or(Error("INVALID_BINDING_REQUEST"))?
    {
        left = left.checked_sub(1).ok_or(Error("RESOURCE_LIMIT"))?;
        if identity::normalized_identifiers(std::slice::from_ref(name), limits)?[0] != *name {
            return Err(Error("NONCANONICAL_BINDING_IDENTIFIER"));
        }
        let row = match binding::parse(declaration, limits)? {
            Binding::Literal(v) => {
                spend(v, &mut left)?;
                present(v)
            }
            Binding::Parameter(name) => {
                if phase == Phase::Static {
                    deferred(declaration, "BOUND_PARAMETERS")
                } else {
                    match parameters_map.get(name) {
                        Some(v) => present(v),
                        None => {
                            json!({"status":"ABSENT","binding":declaration,"reason":"PARAMETER_UNAVAILABLE"})
                        }
                    }
                }
            }
            Binding::Context(field) => {
                if !binding::CONTEXT_FIELDS.contains(&field) {
                    return Err(Error("UNSUPPORTED_CONTEXT_FIELD"));
                }
                if phase != Phase::Runtime {
                    deferred(declaration, "RUNTIME_CONTEXT")
                } else {
                    match context.get(field) {
                        Some(observed) if observed["presence"] == "PRESENT" => {
                            present(&observed["value"])
                        }
                        _ => {
                            json!({"status":"ABSENT","binding":declaration,"reason":"CONTEXT_UNAVAILABLE"})
                        }
                    }
                }
            }
            Binding::Output { .. } => deferred(declaration, "COMMITTED_OUTPUT_JOIN"),
            Binding::Collection { .. } => deferred(declaration, "SEALED_COLLECTION_JOIN"),
            Binding::Secret { .. } => deferred(declaration, "AUTHORIZED_WORKER"),
        };
        bytes = bytes
            .checked_sub(identity::canonical(&row, limits)?.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
        rows.insert(name.clone(), row);
    }
    let ready = rows.values().all(|row| row["status"] == "READY");
    let result = json!({"schema_version":1,"phase":request["phase"],"bindings":rows,"ready":ready,"execution_authorized":false,
        "observation_authority":"CALLER_SUPPLIED_NONEXECUTING","secrets_materialized":false});
    identity::canonical(&result, limits)?;
    Ok(result)
}
