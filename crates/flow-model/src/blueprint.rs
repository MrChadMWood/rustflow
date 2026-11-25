//! Closed blueprint provenance carried by the native immutable Definition.
//! These records describe trusted construction; parsing them grants no execution.
use crate::{Error, Limits, identity, json, prepared_project, value::exact_fields};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json as object};
use std::collections::{BTreeMap, BTreeSet};

pub const REGISTRY_RESOURCE: &str = "rustflow-blueprints.json";
const INVALID: Error = Error("INVALID_BLUEPRINT_PROVENANCE");
pub const AUTHORING_ERRORS: &[&str] = &[
    "INVALID_BLUEPRINT",
    "INVALID_BLUEPRINT_CALLABLE",
    "INVALID_BLUEPRINT_LOCK",
    "INVALID_BLUEPRINT_REGISTRY",
    "BLUEPRINT_PATH_COLLISION",
    "BLUEPRINT_COLLISION",
    "BLUEPRINT_NOT_FOUND",
    "BLUEPRINT_REQUIRES_DAG",
    "BLUEPRINT_RECURSION",
    "BLUEPRINT_INPUT_MISMATCH",
    "BLUEPRINT_TRUST_REQUIRED",
    "BLUEPRINT_TASK_REQUIRED",
    "BLUEPRINT_OUTPUT_MISMATCH",
    "BLUEPRINT_LOCK_MISMATCH",
    "INVALID_BLUEPRINT_BINDING",
    "BLUEPRINT_CONFIG_MISSING",
    "BLUEPRINT_REGISTRY_NOT_CAPTURED",
    "INVALID_BLUEPRINT_VALIDATION_RESULT",
    "BLUEPRINT_VALIDATOR_MUTATION",
];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Callable {
    pub module: String,
    pub callable: String,
    pub source_digest: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub namespace: String,
    pub name: String,
    pub version: String,
    pub interface_version: u32,
    pub documentation: String,
    pub config_schema: Value,
    pub inputs: Vec<String>,
    pub outputs: Vec<String>,
    pub input_contracts: Vec<Value>,
    pub output_contracts: Vec<Value>,
    pub construction_inputs: Vec<String>,
    pub builder: Builder,
    pub validators: Vec<Callable>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Builder {
    Python {
        implementation: Callable,
    },
    Declarative {
        tasks: Vec<Value>,
        outputs: BTreeMap<String, Value>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Status {
    NotRun,
    Pass,
    Fail,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Validation {
    pub validator: Callable,
    pub status: Status,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputReference {
    pub task_path: String,
    pub output_name: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Input {
    Literal {
        value: Value,
    },
    Output {
        task_path: String,
        output_name: String,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Instance {
    pub coordinate: String,
    pub path: String,
    pub manifest: Manifest,
    pub config: BTreeMap<String, Value>,
    pub inputs: BTreeMap<String, Input>,
    pub exports: BTreeMap<String, OutputReference>,
    pub construction_inputs: BTreeMap<String, Value>,
    pub task_paths: Vec<String>,
    pub validation_results: Vec<Validation>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Provenance {
    pub format_version: u32,
    pub source_id: String,
    pub environment_id: String,
    pub approval_id: String,
    pub instances: Vec<Instance>,
}

fn encoded<T: Serialize>(value: &T) -> Result<Value, Error> {
    serde_json::to_value(value).map_err(|_| INVALID)
}

fn identifier(text: &str, limits: Limits) -> Result<(), Error> {
    if text.is_empty()
        || text.len() > 1024
        || text == "."
        || text == ".."
        || !text
            .bytes()
            .all(|c| (32..127).contains(&c) && c != b'/' && c != b'\\')
    {
        return Err(INVALID);
    }
    identity::normalized_identifiers(&[text.to_owned()], limits).map(|_| ())
}

fn names(values: &[String], limits: Limits) -> Result<(), Error> {
    let mut seen = BTreeSet::new();
    for name in values {
        identifier(name, limits)?;
        if !seen.insert(name) {
            return Err(INVALID);
        }
    }
    Ok(())
}

impl Callable {
    fn validate(&self) -> Result<(), Error> {
        let digest = self.source_digest.strip_prefix("sha256:").ok_or(INVALID)?;
        if !prepared_project::python_module(&self.module)
            || !prepared_project::python_module(&self.callable)
            || self.callable.contains('.')
            || digest.len() != 64
            || !digest
                .bytes()
                .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        {
            return Err(INVALID);
        }
        Ok(())
    }
}

impl Manifest {
    pub fn coordinate(&self) -> String {
        format!("{}.{}@{}", self.namespace, self.name, self.version)
    }

    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        identity::canonical(&encoded(self)?, limits)?;
        for text in [&self.namespace, &self.name, &self.version] {
            identifier(text, limits)?;
        }
        for (text, dotted) in [
            (&self.namespace, true),
            (&self.name, false),
            (&self.version, true),
        ] {
            if text.split('.').any(|part| {
                part.is_empty()
                    || !part
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
            }) || (!dotted && text.contains('.'))
            {
                return Err(INVALID);
            }
        }
        if self.interface_version != 1
            || !(self.config_schema.is_object() || self.config_schema.is_boolean())
        {
            return Err(INVALID);
        }
        names(&self.inputs, limits)?;
        names(&self.outputs, limits)?;
        names(&self.construction_inputs, limits)?;
        for (contracts, ports) in [
            (&self.input_contracts, &self.inputs),
            (&self.output_contracts, &self.outputs),
        ] {
            crate::task_output::validate_contract(&encoded(contracts)?)?;
            if contracts
                .iter()
                .filter_map(|port| port["name"].as_str())
                .collect::<BTreeSet<_>>()
                != ports.iter().map(String::as_str).collect()
            {
                return Err(INVALID);
            }
        }
        for validator in &self.validators {
            validator.validate()?;
        }
        match &self.builder {
            Builder::Python { implementation } => implementation.validate()?,
            Builder::Declarative { tasks, outputs } => {
                let mut paths = BTreeSet::new();
                for task in tasks {
                    let fields = task.as_object().ok_or(INVALID)?;
                    if task.get("component").is_some() {
                        exact_fields(
                            fields,
                            &["id", "component", "config", "inputs", "construction_inputs"],
                        )?;
                        if !task["component"].is_string()
                            || !task["config"].is_object()
                            || !task["inputs"].is_object()
                            || !task["construction_inputs"].is_object()
                        {
                            return Err(INVALID);
                        }
                    } else {
                        exact_fields(fields, &["id", "implementation", "bindings"])?;
                        let implementation: Callable =
                            serde_json::from_value(task["implementation"].clone())
                                .map_err(|_| INVALID)?;
                        implementation.validate()?;
                        if !task["bindings"].is_object() {
                            return Err(INVALID);
                        }
                    }
                    let path = task["id"].as_str().ok_or(INVALID)?;
                    identifier(path, limits)?;
                    if !paths.insert(path) {
                        return Err(Error("BLUEPRINT_PATH_COLLISION"));
                    }
                }
                if outputs.keys().collect::<BTreeSet<_>>() != self.outputs.iter().collect() {
                    return Err(INVALID);
                }
            }
        }
        Ok(())
    }
}

/// One captured registry, with order-independent collision rejection. No imports.
pub fn registry(source: &str, limits: Limits) -> Result<(Vec<Manifest>, Value), Error> {
    let project = prepared_project::parse(source, limits)?
        .ok_or(Error("BLUEPRINT_PREPARED_PROJECT_REQUIRED"))?;
    let resource = project["resources"]
        .as_array()
        .ok_or(INVALID)?
        .iter()
        .find(|entry| entry["path"] == REGISTRY_RESOURCE)
        .ok_or(Error("BLUEPRINT_REGISTRY_NOT_CAPTURED"))?;
    let hex = resource["hex"].as_str().ok_or(INVALID)?;
    if hex.len() / 2 > limits.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let bytes: Vec<u8> = hex
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            let text = std::str::from_utf8(pair).map_err(|_| INVALID)?;
            u8::from_str_radix(text, 16).map_err(|_| INVALID)
        })
        .collect::<Result<_, _>>()?;
    let value = json::parse(&bytes, limits)?;
    let manifests: Vec<Manifest> = serde_json::from_value(value).map_err(|_| INVALID)?;
    let mut coordinates = BTreeSet::new();
    for manifest in &manifests {
        manifest.validate(limits)?;
        if !coordinates.insert(manifest.coordinate()) {
            return Err(Error("BLUEPRINT_COLLISION"));
        }
    }
    Ok((manifests, project))
}

type ProvenanceReferences = (Value, Value, BTreeMap<String, Vec<String>>);

impl Provenance {
    pub fn parse(value: &Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(value, limits)?;
        let proof: Self = serde_json::from_value(value.clone()).map_err(|_| INVALID)?;
        if proof.format_version != 1
            || proof.instances.is_empty()
            || !identity::is_event_id("approval", &proof.approval_id)
        {
            return Err(INVALID);
        }
        let mut paths = BTreeSet::new();
        for instance in &proof.instances {
            instance.manifest.validate(limits)?;
            for segment in instance.path.split('/') {
                identifier(segment, limits)?;
            }
            if !paths.insert(&instance.path)
                || instance.coordinate != instance.manifest.coordinate()
                || instance.inputs.keys().collect::<BTreeSet<_>>()
                    != instance.manifest.inputs.iter().collect()
                || instance.construction_inputs.keys().collect::<BTreeSet<_>>()
                    != instance.manifest.construction_inputs.iter().collect()
                || instance.validation_results.len() != instance.manifest.validators.len()
                || instance.exports.keys().collect::<BTreeSet<_>>()
                    != instance.manifest.outputs.iter().collect()
            {
                return Err(INVALID);
            }
            for (result, validator) in instance
                .validation_results
                .iter()
                .zip(&instance.manifest.validators)
            {
                if &result.validator != validator {
                    return Err(INVALID);
                }
            }
            let mut tasks = BTreeSet::new();
            for input in instance.inputs.values() {
                match input {
                    Input::Literal { value } => crate::value::validate(value, limits)?,
                    Input::Output {
                        task_path,
                        output_name,
                    } => {
                        for segment in task_path.split('/') {
                            identifier(segment, limits)?;
                        }
                        identifier(output_name, limits)?;
                    }
                }
            }
            for output in instance.exports.values() {
                for segment in output.task_path.split('/') {
                    identifier(segment, limits)?;
                }
                identifier(&output.output_name, limits)?;
            }
            for task in &instance.task_paths {
                if !task.starts_with(&(instance.path.clone() + "/")) || !tasks.insert(task) {
                    return Err(INVALID);
                }
            }
        }
        Ok(proof)
    }

    pub fn validate_capture(&self, source: &str, limits: Limits) -> Result<(), Error> {
        let (manifests, project) = registry(source, limits)?;
        let modules = project["modules"].as_array().ok_or(INVALID)?;
        for instance in &self.instances {
            if !manifests.contains(&instance.manifest) {
                return Err(Error("BLUEPRINT_LOCK_MISMATCH"));
            }
            let mut callables: Vec<&Callable> = instance.manifest.validators.iter().collect();
            if let Builder::Python { implementation } = &instance.manifest.builder {
                callables.push(implementation);
            }
            if let Builder::Declarative { tasks, .. } = &instance.manifest.builder {
                for task in tasks {
                    if let Some(implementation) = task.get("implementation") {
                        let callable: Callable =
                            serde_json::from_value(implementation.clone()).map_err(|_| INVALID)?;
                        if !modules.iter().any(|module| {
                            module["name"] == callable.module
                                && module["digest"] == callable.source_digest
                        }) {
                            return Err(Error("BLUEPRINT_LOCK_MISMATCH"));
                        }
                    }
                }
            }
            for callable in callables {
                if !modules.iter().any(|module| {
                    module["name"] == callable.module && module["digest"] == callable.source_digest
                }) {
                    return Err(Error("BLUEPRINT_LOCK_MISMATCH"));
                }
            }
        }
        Ok(())
    }

    pub fn references(&self, limits: Limits) -> Result<ProvenanceReferences, Error> {
        let mut locks = BTreeSet::new();
        let mut observations = BTreeSet::new();
        let mut validators: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut remaining = limits.nodes;
        let mut remaining_bytes = limits.bytes;
        for instance in &self.instances {
            let count = instance
                .task_paths
                .len()
                .checked_mul(instance.validation_results.len().max(1))
                .and_then(|n| n.checked_add(instance.validation_results.len()))
                .and_then(|n| n.checked_add(2))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            remaining = remaining
                .checked_sub(count)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            let bytes = instance.task_paths.iter().try_fold(
                count.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?,
                |sum, path| sum.checked_add(path.len()).ok_or(Error("RESOURCE_LIMIT")),
            )?;
            remaining_bytes = remaining_bytes
                .checked_sub(bytes)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            let lock = identity::content_id(
                "fingerprint",
                &object!({"kind":"BLUEPRINT_LOCK_V1", "manifest":instance.manifest,
                "source_id":self.source_id, "environment_id":self.environment_id}),
                limits,
            )?;
            let observation = identity::content_id(
                "observation",
                &object!({"kind":"BLUEPRINT_CONSTRUCTION_V1", "lock_id":lock,
                "instance":instance, "approval_id":self.approval_id, "cacheability":"NONCACHEABLE"}),
                limits,
            )?;
            locks.insert(lock);
            observations.insert(observation.clone());
            let checks = instance.validation_results.iter().map(|result| identity::content_id("check",
                &object!({"kind":"BLUEPRINT_CUSTOM_VALIDATION_V1", "observation_id":observation,"result":result}), limits))
                .collect::<Result<Vec<_>, _>>()?;
            for task in &instance.task_paths {
                let ids = validators.entry(task.clone()).or_default();
                ids.extend(checks.iter().cloned());
            }
        }
        for ids in validators.values_mut() {
            ids.sort();
            ids.dedup();
        }
        Ok((encoded(&locks)?, encoded(&observations)?, validators))
    }

    pub fn require_pass(&self) -> Result<(), Error> {
        if self.instances.iter().any(|instance| {
            instance
                .validation_results
                .iter()
                .any(|result| result.status != Status::Pass)
        }) {
            return Err(Error("BLUEPRINT_REQUIRED_VALIDATION_BLOCKED"));
        }
        Ok(())
    }
}

pub fn validate_definition(payload: &Value, limits: Limits) -> Result<Option<Provenance>, Error> {
    let Some(value) = payload.get("blueprint_provenance") else {
        if payload["component_lock_ids"] != object!([])
            || payload["construction_observation_ids"] != object!([])
            || payload["tasks"]
                .as_array()
                .ok_or(INVALID)?
                .iter()
                .any(|task| task["required_validator_ids"] != object!([]))
        {
            return Err(Error("UNSUPPORTED_BUILDER_MODEL"));
        }
        return Ok(None);
    };
    let proof = Provenance::parse(value, limits)?;
    let (locks, observations, validators) = proof.references(limits)?;
    if payload["component_lock_ids"] != locks
        || payload["construction_observation_ids"] != observations
    {
        return Err(INVALID);
    }
    let tasks = payload["tasks"].as_array().ok_or(INVALID)?;
    let output_exists = |path: &str, name: &str| {
        tasks.iter().any(|task| {
            task["path"] == path
                && task["outputs"]
                    .as_array()
                    .is_some_and(|outputs| outputs.iter().any(|output| output["name"] == name))
        })
    };
    for instance in &proof.instances {
        for ancestor in &proof.instances {
            if instance.path.starts_with(&(ancestor.path.clone() + "/"))
                && instance.coordinate == ancestor.coordinate
            {
                return Err(Error("BLUEPRINT_RECURSION"));
            }
        }
        validate_declarative(instance, &proof.instances, tasks, limits)?;
        for input in instance.inputs.values() {
            if let Input::Output {
                task_path,
                output_name,
            } = input
                && !output_exists(task_path, output_name)
            {
                return Err(INVALID);
            }
        }
        for output in instance.exports.values() {
            if !instance.task_paths.contains(&output.task_path) {
                return Err(Error("BLUEPRINT_OUTPUT_MISMATCH"));
            }
            if !output_exists(&output.task_path, &output.output_name) {
                return Err(INVALID);
            }
        }
        for contract in &instance.manifest.input_contracts {
            let name = contract["name"].as_str().ok_or(INVALID)?;
            match instance.inputs.get(name).ok_or(INVALID)? {
                Input::Literal { .. } => {
                    if contract["codec"] != "json" {
                        return Err(Error("BLUEPRINT_INPUT_CONTRACT_MISMATCH"));
                    }
                }
                Input::Output {
                    task_path,
                    output_name,
                } => {
                    verify_port_contract(tasks, task_path, output_name, contract)?;
                }
            }
        }
        for contract in &instance.manifest.output_contracts {
            let reference = instance
                .exports
                .get(contract["name"].as_str().ok_or(INVALID)?)
                .ok_or(INVALID)?;
            verify_port_contract(
                tasks,
                &reference.task_path,
                &reference.output_name,
                contract,
            )?;
        }
        let prefix = instance.path.clone() + "/";
        let expected: BTreeSet<_> = tasks
            .iter()
            .filter_map(|task| task["path"].as_str())
            .filter(|path| path.starts_with(&prefix))
            .collect();
        if expected.is_empty()
            || expected != instance.task_paths.iter().map(String::as_str).collect()
        {
            return Err(Error("BLUEPRINT_TASK_MEMBERSHIP_MISMATCH"));
        }
    }
    for (path, ids) in &validators {
        let task = tasks
            .iter()
            .find(|task| task["path"] == *path)
            .ok_or(INVALID)?;
        if task["required_validator_ids"] != encoded(ids)?
            || task["dependency_contract"]["mode"] != "OPAQUE_NONCACHEABLE"
        {
            return Err(INVALID);
        }
    }
    for task in tasks {
        if !validators.contains_key(task["path"].as_str().ok_or(INVALID)?)
            && task["required_validator_ids"] != object!([])
        {
            return Err(INVALID);
        }
    }
    Ok(Some(proof))
}

// JSON configuration is converted to the same closed tagged values as ordinary
// SDK literal arguments. The enclosing canonical admission bounds this walk.
fn verify_port_contract(
    tasks: &[Value],
    path: &str,
    port: &str,
    contract: &Value,
) -> Result<(), Error> {
    let task = tasks
        .iter()
        .find(|task| task["path"] == path)
        .ok_or(INVALID)?;
    let actual = task["outputs"]
        .as_array()
        .ok_or(INVALID)?
        .iter()
        .find(|output| output["name"] == port)
        .ok_or(INVALID)?;
    for field in ["optional", "codec", "codec_version", "schema_id", "managed"] {
        if actual.get(field) != contract.get(field) {
            return Err(Error("BLUEPRINT_PORT_CONTRACT_MISMATCH"));
        }
    }
    Ok(())
}

fn literal(value: &Value) -> Result<Value, Error> {
    Ok(match value {
        Value::Null => object!({"tag":"null"}),
        Value::Bool(value) => object!({"tag":"bool", "value":value}),
        Value::String(value) => object!({"tag":"text", "value":value}),
        Value::Number(value) if value.is_f64() => object!({"tag":"f64",
            "bits":format!("{:016x}", value.as_f64().ok_or(INVALID)?.to_bits())}),
        Value::Number(value) => object!({"tag":"int", "decimal":value.to_string()}),
        Value::Array(values) => {
            object!({"tag":"list", "items":values.iter().map(literal).collect::<Result<Vec<_>, _>>()?})
        }
        Value::Object(values) => object!({"tag":"map", "entries":values.iter().map(|(key, value)|
            Ok((key.clone(), literal(value)?))).collect::<Result<BTreeMap<_, _>, Error>>()?}),
    })
}

fn resolve_binding(
    binding: &Value,
    instance: &Instance,
    references: &BTreeMap<String, BTreeMap<String, OutputReference>>,
) -> Result<Input, Error> {
    let fields = binding.as_object().ok_or(INVALID)?;
    if fields.len() != 1 {
        return Err(INVALID);
    }
    if let Some(value) = fields.get("literal") {
        return Ok(Input::Literal {
            value: literal(value)?,
        });
    }
    if let Some(name) = fields.get("config") {
        return Ok(Input::Literal {
            value: literal(
                instance
                    .config
                    .get(name.as_str().ok_or(INVALID)?)
                    .ok_or(INVALID)?,
            )?,
        });
    }
    if let Some(name) = fields.get("input") {
        return instance
            .inputs
            .get(name.as_str().ok_or(INVALID)?)
            .cloned()
            .ok_or(INVALID);
    }
    let pair = fields
        .get("output")
        .and_then(Value::as_array)
        .ok_or(INVALID)?;
    if pair.len() != 2 {
        return Err(INVALID);
    }
    let output = references
        .get(pair[0].as_str().ok_or(INVALID)?)
        .ok_or(INVALID)?
        .get(pair[1].as_str().ok_or(INVALID)?)
        .ok_or(INVALID)?;
    Ok(Input::Output {
        task_path: output.task_path.clone(),
        output_name: output.output_name.clone(),
    })
}

fn validate_declarative(
    instance: &Instance,
    instances: &[Instance],
    tasks: &[Value],
    limits: Limits,
) -> Result<(), Error> {
    let Builder::Declarative {
        tasks: declarations,
        outputs,
    } = &instance.manifest.builder
    else {
        return Ok(());
    };
    let mut references = BTreeMap::new();
    let mut members = BTreeSet::new();
    for declaration in declarations {
        let name = declaration["id"].as_str().ok_or(INVALID)?;
        let path = format!("{}/{name}", instance.path);
        let (bindings, nested) = if declaration.get("component").is_some() {
            (&declaration["inputs"], true)
        } else {
            (&declaration["bindings"], false)
        };
        let resolved: BTreeMap<_, _> = bindings
            .as_object()
            .ok_or(INVALID)?
            .iter()
            .map(|(name, binding)| {
                Ok((
                    name.clone(),
                    resolve_binding(binding, instance, &references)?,
                ))
            })
            .collect::<Result<_, Error>>()?;
        if nested {
            let child = instances
                .iter()
                .find(|child| child.path == path)
                .ok_or(INVALID)?;
            if declaration["component"] != child.coordinate
                || declaration["config"] != encoded(&child.config)?
                || declaration["construction_inputs"] != encoded(&child.construction_inputs)?
                || resolved != child.inputs
            {
                return Err(Error("BLUEPRINT_LOCK_MISMATCH"));
            }
            members.extend(child.task_paths.iter().cloned());
            references.insert(name.to_owned(), child.exports.clone());
        } else {
            let task = tasks
                .iter()
                .find(|task| task["path"] == path)
                .ok_or(INVALID)?;
            let implementation: Callable =
                serde_json::from_value(declaration["implementation"].clone())
                    .map_err(|_| INVALID)?;
            if task["implementation"]["kind"] != "python"
                || task["implementation"]["module"] != implementation.module
                || task["implementation"]["qualname"]
                    != format!("{}.__wrapped__", implementation.callable)
                || task["bindings"] != encoded(&resolved)?
            {
                return Err(Error("BLUEPRINT_LOCK_MISMATCH"));
            }
            let mut ports = BTreeMap::new();
            for output in task["outputs"].as_array().ok_or(INVALID)? {
                let port = output["name"].as_str().ok_or(INVALID)?;
                ports.insert(
                    port.to_owned(),
                    OutputReference {
                        task_path: path.clone(),
                        output_name: port.to_owned(),
                    },
                );
            }
            members.insert(path);
            references.insert(name.to_owned(), ports);
        }
    }
    if members != instance.task_paths.iter().cloned().collect() {
        return Err(INVALID);
    }
    for (name, binding) in outputs {
        let Input::Output {
            task_path,
            output_name,
        } = resolve_binding(binding, instance, &references)?
        else {
            return Err(INVALID);
        };
        if instance.exports.get(name)
            != Some(&OutputReference {
                task_path,
                output_name,
            })
        {
            return Err(INVALID);
        }
    }
    identity::canonical(&encoded(&references)?, limits)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> Limits {
        Limits {
            bytes: 1048576,
            depth: 64,
            nodes: 100000,
            integer_digits: 4096,
        }
    }

    fn definition() -> Value {
        let callable = object!({"module":"tasks", "callable":"leaf", "source_digest":format!("sha256:{}", "1".repeat(64))});
        let proof = object!({"format_version":1, "source_id":"source", "environment_id":"environment",
            "approval_id":format!("approval:r128:{}", "1".repeat(32)), "instances":[{
                "coordinate":"local.unit@v1", "path":"one", "config":{"seed":1}, "inputs":{}, "construction_inputs":{},
                "exports":{"result":{"task_path":"one/leaf", "output_name":"result"}}, "task_paths":["one/leaf"],
                "validation_results":[{"validator":callable,"status":"PASS"}],
                "manifest":{"namespace":"local", "name":"unit", "version":"v1", "interface_version":1,
                    "documentation":"test", "config_schema":true, "inputs":[], "outputs":["result"], "construction_inputs":[],
                    "input_contracts":[], "output_contracts":[{"name":"result","optional":false,"codec":"json","codec_version":"1","schema_id":null,"managed":true}],
                    "validators":[callable], "builder":{"kind":"declarative", "tasks":[{
                        "id":"leaf", "implementation":callable, "bindings":{"x":{"config":"seed"}}}],
                        "outputs":{"result":{"output":["leaf","result"]}}}}}]});
        let mut payload = object!({"blueprint_provenance":proof, "tasks":[{
            "path":"one/leaf", "outputs":[{"name":"result","optional":false,"codec":"json","codec_version":"1","schema_id":null,"managed":true}], "bindings":{"x":{"kind":"literal","value":{"tag":"int","decimal":"1"}}},
            "implementation":{"kind":"python","module":"tasks","qualname":"leaf.__wrapped__"},
            "dependency_contract":{"mode":"OPAQUE_NONCACHEABLE"}}]});
        refresh(&mut payload);
        payload
    }

    fn refresh(payload: &mut Value) {
        let proof = Provenance::parse(&payload["blueprint_provenance"], limits()).unwrap();
        let (locks, observations, validators) = proof.references(limits()).unwrap();
        payload["component_lock_ids"] = locks;
        payload["construction_observation_ids"] = observations;
        payload["tasks"][0]["required_validator_ids"] = encoded(&validators["one/leaf"]).unwrap();
    }

    #[test]
    fn declared_graph_and_exports_are_verified_beyond_self_consistent_references() {
        let payload = definition();
        validate_definition(&payload, limits())
            .unwrap()
            .unwrap()
            .require_pass()
            .unwrap();
        for (field, value) in [
            ("module", object!("different")),
            ("qualname", object!("other.__wrapped__")),
        ] {
            let mut changed = payload.clone();
            changed["tasks"][0]["implementation"][field] = value;
            assert_eq!(
                validate_definition(&changed, limits()).unwrap_err(),
                Error("BLUEPRINT_LOCK_MISMATCH")
            );
        }
        let mut changed = payload.clone();
        changed["blueprint_provenance"]["instances"][0]["config"]["seed"] = object!(2);
        refresh(&mut changed);
        assert_eq!(
            validate_definition(&changed, limits()).unwrap_err(),
            Error("BLUEPRINT_LOCK_MISMATCH")
        );
        let mut changed = payload;
        changed["blueprint_provenance"]["instances"][0]["exports"]["result"]["output_name"] =
            object!("missing");
        refresh(&mut changed);
        assert!(validate_definition(&changed, limits()).is_err());
    }

    #[test]
    fn absent_unexecuted_failed_and_stale_validator_evidence_never_becomes_pass() {
        let payload = definition();
        let mut absent = payload.clone();
        absent["blueprint_provenance"]["instances"][0]["validation_results"] = object!([]);
        assert!(validate_definition(&absent, limits()).is_err());
        for status in ["NOT_RUN", "FAIL"] {
            let mut changed = payload.clone();
            changed["blueprint_provenance"]["instances"][0]["validation_results"][0]["status"] =
                object!(status);
            refresh(&mut changed);
            assert_eq!(
                validate_definition(&changed, limits())
                    .unwrap()
                    .unwrap()
                    .require_pass(),
                Err(Error("BLUEPRINT_REQUIRED_VALIDATION_BLOCKED"))
            );
        }
        let mut stale = payload;
        stale["blueprint_provenance"]["instances"][0]["validation_results"][0]["validator"]["source_digest"] =
            object!(format!("sha256:{}", "2".repeat(64)));
        assert!(validate_definition(&stale, limits()).is_err());
    }
}
