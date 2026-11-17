//! Restricted construction-backed run requests. Validation is not admission.
use crate::{Error, Limits, definition, identity, profile::OperationalProfile, value, worker};
use serde_json::{Value, json};

mod run_intent;
pub use run_intent::RunIntentRead;

fn blob(value: &Value) -> bool {
    value
        .as_str()
        .and_then(|s| s.strip_prefix("sha256:"))
        .is_some_and(|s| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}
pub fn validate_run_intent(command: &Value, limits: Limits) -> Result<(), Error> {
    validate_run_intent_with_meter(command, limits, &mut |_| Ok(()))
}

pub(crate) fn validate_run_intent_with_meter(
    command: &Value,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    identity::canonical_with_meter(command, limits, charge)?;
    charge(512)?;
    value::exact_fields(
        command.as_object().ok_or(Error("INVALID_COMMAND_INTENT"))?,
        &[
            "schema_version",
            "command_id",
            "workspace",
            "operation",
            "arguments",
            "profile_id",
            "trust_grants",
            "expected_incarnation",
        ],
    )?;
    if command["schema_version"] != 1 {
        return Err(Error("UNSUPPORTED_FORMAT"));
    }
    if command["operation"] != "run" {
        return Err(Error("UNSUPPORTED_COMMAND"));
    }
    for (field, domain) in [
        ("command_id", "command"),
        ("workspace", "workspace"),
        ("expected_incarnation", "incarnation"),
    ] {
        if !command[field]
            .as_str()
            .is_some_and(|id| identity::is_event_id(domain, id))
        {
            return Err(Error("INVALID_COMMAND_INTENT"));
        }
    }
    if !command["profile_id"]
        .as_str()
        .and_then(|s| s.strip_prefix("profile:sha256:"))
        .is_some_and(|s| {
            s.len() == 64
                && s.bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
    {
        return Err(Error("INVALID_COMMAND_INTENT"));
    }
    let args = &command["arguments"];
    let mut fields = vec![
        "construction_id",
        "construction_request_digest",
        "task_path",
    ];
    if args.get("input_results").is_some() {
        fields.push("input_results");
    }
    if let Some(collections) = args.get("input_collections") {
        fields.push("input_collections");
        if args.get("workflow_id").is_none() {
            return Err(Error("COLLECTION_WORKFLOW_REQUIRED"));
        }
        for (name, reference) in collections
            .as_object()
            .ok_or(Error("INVALID_INPUT_COLLECTION"))?
        {
            if identity::normalized_identifiers(std::slice::from_ref(name), limits)?[0] != *name
                || args["input_results"].get(name).is_some()
            {
                return Err(Error("INVALID_INPUT_COLLECTION"));
            }
            crate::collection_input::CollectionReference::parse(reference, limits)?;
        }
    }
    if let Some(scope) = args.get("cleanup_scope_id") {
        fields.push("cleanup_scope_id");
        crate::asset::content_ref(
            scope.as_str().ok_or(Error("INVALID_RESOURCE_SCOPE"))?,
            "contract",
        )?;
        if args.get("workflow_id").is_some() || args.get("partition").is_some() {
            return Err(Error("INVALID_RESOURCE_SCOPE"));
        }
    }
    if args.get("workflow_id").is_some() {
        fields.push("workflow_id");
        if !args["workflow_id"]
            .as_str()
            .is_some_and(|id| identity::is_event_id("command", id))
        {
            return Err(Error("INVALID_COMMAND_INTENT"));
        }
    }
    if let Some(partition) = args.get("partition") {
        fields.push("partition");
        crate::partition::PartitionSelection::parse(partition, limits)?;
        if args.get("workflow_id").is_none() {
            return Err(Error("PARTITION_WORKFLOW_REQUIRED"));
        }
    }
    value::exact_fields(
        args.as_object().ok_or(Error("INVALID_COMMAND_INTENT"))?,
        &fields,
    )?;
    if let Some(results) = args.get("input_results") {
        for (name, reference) in results.as_object().ok_or(Error("INVALID_INPUT_RESULTS"))? {
            charge(
                name.len()
                    .checked_mul(12)
                    .and_then(|n| n.checked_add(256))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if let Some(output) = reference["output_name"].as_str() {
                charge(
                    output
                        .len()
                        .checked_mul(12)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
            }
            identity::normalized_identifiers(std::slice::from_ref(name), limits)?;
            value::exact_fields(
                reference
                    .as_object()
                    .ok_or(Error("INVALID_INPUT_RESULTS"))?,
                &["producer_command_id", "output_name", "result_id"],
            )
            .map_err(|_| Error("INVALID_INPUT_RESULTS"))?;
            if !reference["producer_command_id"]
                .as_str()
                .is_some_and(|id| identity::is_event_id("command", id))
                || !reference["result_id"]
                    .as_str()
                    .and_then(|id| id.strip_prefix("result:sha256:"))
                    .is_some_and(|hex| {
                        hex.len() == 64
                            && hex
                                .bytes()
                                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                    })
            {
                return Err(Error("INVALID_INPUT_RESULTS"));
            }
            identity::normalized_identifiers(
                &[reference["output_name"]
                    .as_str()
                    .ok_or(Error("INVALID_INPUT_RESULTS"))?
                    .to_owned()],
                limits,
            )?;
        }
    }
    if !args["construction_id"]
        .as_str()
        .is_some_and(|id| identity::is_event_id("command", id))
        || !blob(&args["construction_request_digest"])
    {
        return Err(Error("INVALID_COMMAND_INTENT"));
    }
    let path = args["task_path"]
        .as_str()
        .ok_or(Error("INVALID_TASK_PATH"))?;
    charge(path.len().checked_mul(12).ok_or(Error("RESOURCE_LIMIT"))?)?;
    for part in path.split('/') {
        if identity::normalized_identifiers(&[part.to_owned()], limits)?[0] != part {
            return Err(Error("INVALID_TASK_PATH"));
        }
    }
    if !command["trust_grants"]
        .as_array()
        .ok_or(Error("INVALID_COMMAND_INTENT"))?
        .is_empty()
    {
        return Err(Error("UNSUPPORTED_TRUST_GRANT"));
    }
    Ok(())
}

pub fn select_task<'a>(record: &'a Value, path: &str, limits: Limits) -> Result<&'a Value, Error> {
    identity::canonical(record, limits)?;
    definition::validate(record, limits)?;
    if record["record_id"] != identity::content_id("definition", &record["payload"], limits)? {
        return Err(Error("IDENTITY_MISMATCH"));
    }
    record["payload"]["tasks"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
        .iter()
        .find(|task| task["path"] == path)
        .ok_or(Error("TASK_NOT_FOUND"))
}

pub fn callable(task: &Value) -> Result<Value, Error> {
    let implementation = &task["implementation"];
    if implementation["kind"] == "provider_operation" {
        return Ok(implementation.clone());
    }
    let name = implementation["qualname"]
        .as_str()
        .ok_or(Error("UNSUPPORTED_TASK_CALLABLE"))?;
    let root = name.strip_suffix(".__wrapped__").unwrap_or(name);
    let mut bytes = root.bytes();
    if implementation["kind"] != "python"
        || !implementation["module"]
            .as_str()
            .is_some_and(crate::prepared_project::python_module)
        || !bytes
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
        || !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
    {
        return Err(Error("UNSUPPORTED_TASK_CALLABLE"));
    }
    Ok(json!({"module":implementation["module"],"qualname":name}))
}

pub fn uses_sdk(implementation: &Value) -> bool {
    uses_sdk_fields(
        implementation["kind"].as_str(),
        implementation["qualname"].as_str(),
    )
}

/// Inspect complete structural JSON without collecting a callable Value tree.
/// This is the same classification predicate as `uses_sdk`, not callable schema
/// admission, canonical validation, or execution/credential authority.
pub fn uses_sdk_from_bytes(raw: &[u8], limits: Limits) -> Result<bool, Error> {
    let (_, fields) = crate::json::inspect_object_paths(raw, limits, [&["kind"], &["qualname"]])?;
    let text = |index: usize| match &fields[index] {
        crate::json::StructuralField::Text(value) => Some(value.as_str()),
        _ => None,
    };
    Ok(uses_sdk_fields(text(0), text(1)))
}

fn uses_sdk_fields(kind: Option<&str>, qualname: Option<&str>) -> bool {
    kind == Some("provider_operation")
        || qualname.is_some_and(|name| name.ends_with(".__wrapped__"))
}

pub fn literal_bindings(task: &Value, limits: Limits) -> Result<Value, Error> {
    materialized_bindings(task, &serde_json::Map::new(), limits)
}

pub fn materialized_bindings(
    task: &Value,
    materialized: &serde_json::Map<String, Value>,
    limits: Limits,
) -> Result<Value, Error> {
    materialized_with_parameters(
        task,
        materialized,
        &json!({"tag":"map","entries":{}}),
        limits,
    )
}
pub fn materialized_with_parameters(
    task: &Value,
    materialized: &serde_json::Map<String, Value>,
    parameters: &Value,
    limits: Limits,
) -> Result<Value, Error> {
    materialize_context(task, materialized, parameters, None, false, limits)
}
pub fn reviewed_bindings(
    task: &Value,
    materialized: &serde_json::Map<String, Value>,
    parameters: &Value,
    limits: Limits,
) -> Result<Value, Error> {
    materialize_context(task, materialized, parameters, None, true, limits)
}
pub fn runtime_bindings(
    task: &Value,
    materialized: &serde_json::Map<String, Value>,
    parameters: &Value,
    context: &Value,
    limits: Limits,
) -> Result<Value, Error> {
    materialize_context(task, materialized, parameters, Some(context), false, limits)
}
fn materialize_context(
    task: &Value,
    materialized: &serde_json::Map<String, Value>,
    parameters: &Value,
    context: Option<&Value>,
    defer: bool,
    limits: Limits,
) -> Result<Value, Error> {
    let mut entries = serde_json::Map::new();
    visit_selected_bindings(
        task,
        parameters,
        context,
        defer,
        limits,
        &mut |name, selected| {
            let selected = match selected {
                SelectedBinding::Borrowed(value) => value,
                SelectedBinding::Materialized => materialized
                    .get(name)
                    .ok_or(Error("UNRESOLVED_TASK_DEPENDENCIES"))?,
            };
            value::validate(selected, limits)?;
            entries.insert(name.to_owned(), selected.clone());
            Ok(())
        },
    )?;
    if materialized.keys().any(|name| {
        !matches!(
            task["bindings"][name]["kind"].as_str(),
            Some("output" | "collection")
        )
    }) {
        return Err(Error("INVALID_INPUT_RESULTS"));
    }
    let result = json!({"tag":"map","entries":entries});
    value::validate(&result, limits)?;
    Ok(result)
}

/// Selected ordinary inputs, not resolved DATA authority. Native callers can
/// admit a complete borrowed input shape before owning any payload copies.
pub enum SelectedBinding<'a> {
    Borrowed(&'a Value),
    Materialized,
}

pub fn visit_selected_bindings<'a>(
    task: &'a Value,
    parameters: &'a Value,
    context: Option<&'a Value>,
    defer: bool,
    limits: Limits,
    visit: &mut impl FnMut(&str, SelectedBinding<'a>) -> Result<(), Error>,
) -> Result<(), Error> {
    let bindings = task["bindings"]
        .as_object()
        .ok_or(Error("INVALID_TASK_BINDINGS"))?;
    let parameters = if bindings
        .values()
        .any(|binding| binding["kind"] == "parameter")
    {
        Some(crate::binding::parameters(parameters, limits)?)
    } else {
        None
    };
    identity::canonical(&task["bindings"], limits)?;
    for (name, binding) in bindings {
        if name == "context"
            || !name.is_ascii()
            || !name
                .bytes()
                .enumerate()
                .all(|(i, b)| b == b'_' || b.is_ascii_alphabetic() || (i > 0 && b.is_ascii_digit()))
        {
            return Err(Error("UNSUPPORTED_TASK_BINDING"));
        }
        let selected = match crate::binding::parse(binding, limits)? {
            crate::binding::Binding::Literal(value) => SelectedBinding::Borrowed(value),
            crate::binding::Binding::Output { .. } | crate::binding::Binding::Collection { .. } => {
                SelectedBinding::Materialized
            }
            crate::binding::Binding::Parameter(key) => SelectedBinding::Borrowed(
                parameters
                    .ok_or(Error("INVALID_PARAMETERS"))?
                    .get(key)
                    .ok_or(Error("UNRESOLVED_PARAMETER"))?,
            ),
            crate::binding::Binding::Context(field) => {
                if !crate::binding::CONTEXT_FIELDS.contains(&field) {
                    return Err(Error("UNSUPPORTED_CONTEXT_FIELD"));
                }
                if defer {
                    continue;
                }
                let observation = context
                    .and_then(|value| value.get(field))
                    .ok_or(Error("RUNTIME_CONTEXT_REQUIRED"))?;
                if observation["presence"] != "PRESENT" {
                    return Err(Error("UNAVAILABLE_CONTEXT_FIELD"));
                }
                SelectedBinding::Borrowed(&observation["value"])
            }
            crate::binding::Binding::Secret { .. } => {
                if defer || context.is_some() {
                    continue;
                }
                return Err(Error("SECRET_AUTHORIZATION_REQUIRED"));
            }
        };
        if let SelectedBinding::Borrowed(value) = &selected {
            value::validate(value, limits)?;
        }
        if identity::normalized_identifiers(std::slice::from_ref(name), limits)?[0] != *name {
            return Err(Error("INVALID_TASK_BINDINGS"));
        }
        visit(name, selected)?;
    }
    Ok(())
}

/// Static capacity checks only; this does not reserve memory or prove OS limits.
const RESOURCE_LIMITS: [(&str, &str); 5] = [
    ("workers", "worker_count"),
    ("cpu_units", "cpu_units"),
    ("memory_bytes", "memory_reservation_bytes"),
    ("staging_bytes", "staging_bytes"),
    ("log_bytes", "log_memory_bytes"),
];

/// Checked declared reservation totals. This is neither an allocation guarantee
/// nor release authority; the writer derives active membership from native facts.
#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub struct ResourceUsage {
    amounts: [u64; 5],
    external: std::collections::BTreeMap<String, u64>,
}
impl ResourceUsage {
    pub fn from_task(resources: &Value, profile: &OperationalProfile) -> Result<Self, Error> {
        check_resources(resources, profile)?;
        let mut result = Self::default();
        for (index, (field, _)) in RESOURCE_LIMITS.iter().enumerate() {
            result.amounts[index] = worker::unsigned(
                resources[*field]
                    .as_str()
                    .ok_or(Error("INVALID_RESOURCE_REQUEST"))?,
            )?;
        }
        for (name, amount) in resources["external"]
            .as_object()
            .ok_or(Error("INVALID_RESOURCE_REQUEST"))?
        {
            result.external.insert(
                name.clone(),
                worker::unsigned(amount.as_str().ok_or(Error("INVALID_RESOURCE_REQUEST"))?)?,
            );
        }
        Ok(result)
    }

    pub fn checked_add(&self, other: &Self) -> Result<Self, Error> {
        let mut result = self.clone();
        for (total, additional) in result.amounts.iter_mut().zip(other.amounts) {
            *total = total
                .checked_add(additional)
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        for (name, amount) in &other.external {
            let total = result.external.entry(name.clone()).or_default();
            *total = total.checked_add(*amount).ok_or(Error("RESOURCE_LIMIT"))?;
        }
        Ok(result)
    }

    pub fn within(&self, profile: &OperationalProfile) -> Result<bool, Error> {
        for (amount, (field, limit)) in self.amounts.iter().zip(RESOURCE_LIMITS) {
            if *amount > profile.limit(limit)? as u64
                || (field == "log_bytes" && *amount > profile.limit("log_spool_bytes")? as u64)
            {
                return Ok(false);
            }
        }
        for (name, amount) in &self.external {
            let capacity = profile.payload["limits"]["external_resource_units"]
                .get(name)
                .and_then(Value::as_str)
                .map(worker::unsigned)
                .transpose()?
                .unwrap_or(0);
            if *amount > capacity {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

pub fn check_resources(resources: &Value, profile: &OperationalProfile) -> Result<(), Error> {
    identity::canonical(resources, profile.limits)?;
    value::exact_fields(
        resources
            .as_object()
            .ok_or(Error("INVALID_RESOURCE_REQUEST"))?,
        &[
            "workers",
            "cpu_units",
            "memory_bytes",
            "staging_bytes",
            "log_bytes",
            "external",
        ],
    )?;
    for (field, limit) in RESOURCE_LIMITS {
        let requested = worker::unsigned(
            resources[field]
                .as_str()
                .ok_or(Error("INVALID_RESOURCE_REQUEST"))?,
        )?;
        if field == "workers" && requested != 1 {
            return Err(Error("UNSUPPORTED_TASK_WORKERS"));
        }
        if requested > profile.limit(limit)? as u64 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if field == "log_bytes" && requested > profile.limit("log_spool_bytes")? as u64 {
            return Err(Error("RESOURCE_LIMIT"));
        }
    }
    for (name, amount) in resources["external"]
        .as_object()
        .ok_or(Error("INVALID_RESOURCE_REQUEST"))?
    {
        let amount = worker::unsigned(amount.as_str().ok_or(Error("INVALID_RESOURCE_REQUEST"))?)?;
        let capacity = profile.payload["limits"]["external_resource_units"]
            .get(name)
            .and_then(Value::as_str)
            .map(worker::unsigned)
            .transpose()?
            .unwrap_or(0);
        if amount > capacity {
            return Err(Error("RESOURCE_LIMIT"));
        }
    }
    Ok(())
}
