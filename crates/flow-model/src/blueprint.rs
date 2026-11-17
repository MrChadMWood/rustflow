//! Closed blueprint provenance carried by the native immutable Definition.
//! These records describe trusted construction; parsing them grants no execution.
use crate::{Error, Limits, identity, json, prepared_project, value::exact_fields};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json as object};
use std::collections::{BTreeMap, BTreeSet};

pub const REGISTRY_RESOURCE: &str = "rustflow-blueprints.json";
const INVALID: Error = Error("INVALID_BLUEPRINT_PROVENANCE");
pub const AUTHORING_ERRORS: &[&str] = &[
    "INVALID_BLUEPRINT", "INVALID_BLUEPRINT_CALLABLE", "INVALID_BLUEPRINT_LOCK",
    "INVALID_BLUEPRINT_REGISTRY", "BLUEPRINT_PATH_COLLISION", "BLUEPRINT_COLLISION",
    "BLUEPRINT_NOT_FOUND", "BLUEPRINT_REQUIRES_DAG", "BLUEPRINT_RECURSION",
    "BLUEPRINT_INPUT_MISMATCH", "BLUEPRINT_TRUST_REQUIRED", "BLUEPRINT_TASK_REQUIRED",
    "BLUEPRINT_OUTPUT_MISMATCH", "BLUEPRINT_LOCK_MISMATCH", "INVALID_BLUEPRINT_BINDING",
    "BLUEPRINT_CONFIG_MISSING", "BLUEPRINT_REGISTRY_NOT_CAPTURED",
    "INVALID_BLUEPRINT_VALIDATION_RESULT", "BLUEPRINT_VALIDATOR_MUTATION",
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
    pub construction_inputs: Vec<String>,
    pub builder: Builder,
    pub validators: Vec<Callable>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Builder {
    Python { implementation: Callable },
    Declarative { tasks: Vec<Value>, outputs: BTreeMap<String, Value> },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Status { NotRun, Pass, Fail }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Validation {
    pub validator: Callable,
    pub status: Status,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Instance {
    pub coordinate: String,
    pub path: String,
    pub manifest: Manifest,
    pub config: BTreeMap<String, Value>,
    pub inputs: BTreeMap<String, Value>,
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
    if text.is_empty() || !text.is_ascii() { return Err(INVALID); }
    identity::normalized_identifiers(&[text.to_owned()], limits).map(|_| ())
}

fn names(values: &[String], limits: Limits) -> Result<(), Error> {
    let mut seen = BTreeSet::new();
    for name in values {
        identifier(name, limits)?;
        if !seen.insert(name) { return Err(INVALID); }
    }
    Ok(())
}

impl Callable {
    fn validate(&self) -> Result<(), Error> {
        let digest = self.source_digest.strip_prefix("sha256:").ok_or(INVALID)?;
        if !prepared_project::python_module(&self.module)
            || !prepared_project::python_module(&self.callable)
            || self.callable.contains('.') || digest.len() != 64
            || !digest.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)) {
            return Err(INVALID);
        }
        Ok(())
    }
}

impl Manifest {
    pub fn coordinate(&self) -> String { format!("{}.{}@{}", self.namespace, self.name, self.version) }

    pub fn validate(&self, limits: Limits) -> Result<(), Error> {
        identity::canonical(&encoded(self)?, limits)?;
        for text in [&self.namespace, &self.name, &self.version] { identifier(text, limits)?; }
        if self.interface_version != 1 || !(self.config_schema.is_object() || self.config_schema.is_boolean()) {
            return Err(INVALID);
        }
        names(&self.inputs, limits)?;
        names(&self.outputs, limits)?;
        names(&self.construction_inputs, limits)?;
        for validator in &self.validators { validator.validate()?; }
        match &self.builder {
            Builder::Python { implementation } => implementation.validate()?,
            Builder::Declarative { tasks, outputs } => {
                let mut paths = BTreeSet::new();
                for task in tasks {
                    let fields = task.as_object().ok_or(INVALID)?;
                    if task.get("component").is_some() {
                        exact_fields(fields, &["id", "component", "config", "inputs", "construction_inputs"])?;
                        if !task["component"].is_string() || !task["config"].is_object()
                            || !task["inputs"].is_object() || !task["construction_inputs"].is_object() { return Err(INVALID); }
                    } else {
                        exact_fields(fields, &["id", "implementation", "bindings"])?;
                        let implementation: Callable = serde_json::from_value(task["implementation"].clone()).map_err(|_| INVALID)?;
                        implementation.validate()?;
                        if !task["bindings"].is_object() { return Err(INVALID); }
                    }
                    let path = task["id"].as_str().ok_or(INVALID)?;
                    identifier(path, limits)?;
                    if !paths.insert(path) { return Err(Error("BLUEPRINT_PATH_COLLISION")); }
                }
                if outputs.keys().collect::<BTreeSet<_>>() != self.outputs.iter().collect() { return Err(INVALID); }
            }
        }
        Ok(())
    }
}

/// One captured registry, with order-independent collision rejection. No imports.
pub fn registry(source: &str, limits: Limits) -> Result<(Vec<Manifest>, Value), Error> {
    let project = prepared_project::parse(source, limits)?.ok_or(Error("BLUEPRINT_PREPARED_PROJECT_REQUIRED"))?;
    let resource = project["resources"].as_array().ok_or(INVALID)?.iter()
        .find(|entry| entry["path"] == REGISTRY_RESOURCE).ok_or(Error("BLUEPRINT_REGISTRY_NOT_CAPTURED"))?;
    let hex = resource["hex"].as_str().ok_or(INVALID)?;
    if hex.len() / 2 > limits.bytes { return Err(Error("RESOURCE_LIMIT")); }
    let bytes: Vec<u8> = hex.as_bytes().chunks_exact(2).map(|pair| {
        let text = std::str::from_utf8(pair).map_err(|_| INVALID)?;
        u8::from_str_radix(text, 16).map_err(|_| INVALID)
    }).collect::<Result<_, _>>()?;
    let value = json::parse(&bytes, limits)?;
    let manifests: Vec<Manifest> = serde_json::from_value(value).map_err(|_| INVALID)?;
    let mut coordinates = BTreeSet::new();
    for manifest in &manifests {
        manifest.validate(limits)?;
        if !coordinates.insert(manifest.coordinate()) { return Err(Error("BLUEPRINT_COLLISION")); }
    }
    Ok((manifests, project))
}

impl Provenance {
    pub fn parse(value: &Value, limits: Limits) -> Result<Self, Error> {
        identity::canonical(value, limits)?;
        let proof: Self = serde_json::from_value(value.clone()).map_err(|_| INVALID)?;
        if proof.format_version != 1 || proof.instances.is_empty()
            || !identity::is_event_id("approval", &proof.approval_id) { return Err(INVALID); }
        let mut paths = BTreeSet::new();
        for instance in &proof.instances {
            instance.manifest.validate(limits)?;
            for segment in instance.path.split('/') { identifier(segment, limits)?; }
            if !paths.insert(&instance.path) || instance.coordinate != instance.manifest.coordinate()
                || instance.inputs.keys().collect::<BTreeSet<_>>() != instance.manifest.inputs.iter().collect()
                || instance.construction_inputs.keys().collect::<BTreeSet<_>>() != instance.manifest.construction_inputs.iter().collect()
                || instance.validation_results.len() != instance.manifest.validators.len() { return Err(INVALID); }
            for (result, validator) in instance.validation_results.iter().zip(&instance.manifest.validators) {
                if &result.validator != validator { return Err(INVALID); }
            }
            let mut tasks = BTreeSet::new();
            for task in &instance.task_paths {
                if !task.starts_with(&(instance.path.clone() + "/")) || !tasks.insert(task) { return Err(INVALID); }
            }
        }
        Ok(proof)
    }

    pub fn validate_capture(&self, source: &str, limits: Limits) -> Result<(), Error> {
        let (manifests, project) = registry(source, limits)?;
        let modules = project["modules"].as_array().ok_or(INVALID)?;
        for instance in &self.instances {
            if !manifests.contains(&instance.manifest) { return Err(Error("BLUEPRINT_LOCK_MISMATCH")); }
            let mut callables: Vec<&Callable> = instance.manifest.validators.iter().collect();
            if let Builder::Python { implementation } = &instance.manifest.builder { callables.push(implementation); }
            for callable in callables {
                if !modules.iter().any(|module| module["name"] == callable.module && module["digest"] == callable.source_digest) {
                    return Err(Error("BLUEPRINT_LOCK_MISMATCH"));
                }
            }
        }
        Ok(())
    }

    pub fn references(&self, limits: Limits) -> Result<(Value, Value, BTreeMap<String, Vec<String>>), Error> {
        let mut locks = BTreeSet::new();
        let mut observations = BTreeSet::new();
        let mut validators: BTreeMap<String, Vec<String>> = BTreeMap::new();
        let mut remaining = limits.nodes;
        let mut remaining_bytes = limits.bytes;
        for instance in &self.instances {
            let count = instance.task_paths.len().checked_mul(instance.validation_results.len().max(1))
                .and_then(|n| n.checked_add(instance.validation_results.len()))
                .and_then(|n| n.checked_add(2)).ok_or(Error("RESOURCE_LIMIT"))?;
            remaining = remaining.checked_sub(count).ok_or(Error("RESOURCE_LIMIT"))?;
            let bytes = instance.task_paths.iter().try_fold(count.checked_mul(128).ok_or(Error("RESOURCE_LIMIT"))?,
                |sum, path| sum.checked_add(path.len()).ok_or(Error("RESOURCE_LIMIT")))?;
            remaining_bytes = remaining_bytes.checked_sub(bytes).ok_or(Error("RESOURCE_LIMIT"))?;
            let lock = identity::content_id("fingerprint", &object!({"kind":"BLUEPRINT_LOCK_V1", "manifest":instance.manifest,
                "source_id":self.source_id, "environment_id":self.environment_id}), limits)?;
            let observation = identity::content_id("observation", &object!({"kind":"BLUEPRINT_CONSTRUCTION_V1", "lock_id":lock,
                "instance":instance, "approval_id":self.approval_id, "cacheability":"NONCACHEABLE"}), limits)?;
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
        for ids in validators.values_mut() { ids.sort(); ids.dedup(); }
        Ok((encoded(&locks)?, encoded(&observations)?, validators))
    }

    pub fn require_pass(&self) -> Result<(), Error> {
        if self.instances.iter().any(|instance| instance.validation_results.iter().any(|result| result.status != Status::Pass)) {
            return Err(Error("BLUEPRINT_REQUIRED_VALIDATION_BLOCKED"));
        }
        Ok(())
    }
}

pub fn validate_definition(payload: &Value, limits: Limits) -> Result<Option<Provenance>, Error> {
    let Some(value) = payload.get("blueprint_provenance") else {
        if payload["component_lock_ids"] != object!([]) || payload["construction_observation_ids"] != object!([])
            || payload["tasks"].as_array().ok_or(INVALID)?.iter().any(|task| task["required_validator_ids"] != object!([])) {
            return Err(Error("UNSUPPORTED_BUILDER_MODEL"));
        }
        return Ok(None);
    };
    let proof = Provenance::parse(value, limits)?;
    let (locks, observations, validators) = proof.references(limits)?;
    if payload["component_lock_ids"] != locks || payload["construction_observation_ids"] != observations { return Err(INVALID); }
    let tasks = payload["tasks"].as_array().ok_or(INVALID)?;
    for instance in &proof.instances {
        let prefix = instance.path.clone() + "/";
        let expected: BTreeSet<_> = tasks.iter().filter_map(|task| task["path"].as_str())
            .filter(|path| path.starts_with(&prefix)).collect();
        if expected.is_empty() || expected != instance.task_paths.iter().map(String::as_str).collect() {
            return Err(Error("BLUEPRINT_TASK_MEMBERSHIP_MISMATCH"));
        }
    }
    for (path, ids) in &validators {
        let task = tasks.iter().find(|task| task["path"] == *path).ok_or(INVALID)?;
        if task["required_validator_ids"] != encoded(ids)? || task["dependency_contract"]["mode"] != "OPAQUE_NONCACHEABLE" { return Err(INVALID); }
    }
    for task in tasks {
        if !validators.contains_key(task["path"].as_str().ok_or(INVALID)?) && task["required_validator_ids"] != object!([]) { return Err(INVALID); }
    }
    Ok(Some(proof))
}
