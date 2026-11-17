//! Shape validation against the shipped, immutable design-derived schema.
//! This is not a user-supplied JSON Schema evaluator or execution authorization.

use crate::{Error, Limits, identity, json::FieldRead, value};
use serde_json::Value;
use std::{collections::BTreeSet, sync::OnceLock};

#[path = "definition_graph.rs"]
mod graph;
pub(crate) use graph::{AdmittedGraph, admit_archive_graph, admit_graph_with_meter};
pub use graph::{GraphRejection, validate_graph, validate_graph_detailed};

#[cfg(test)]
#[path = "definition_schema_tests.rs"]
mod schema_tests;

#[cfg(test)]
#[path = "definition_read_tests.rs"]
mod read_tests;

#[cfg(test)]
static SCHEMA_PARSE_ATTEMPTS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

fn record_schema() -> Result<&'static Value, Error> {
    // Only the immutable embedded catalog is shared. Every input still gets a
    // fresh validation budget; no user value or validation result is cached.
    static SCHEMA: OnceLock<Result<Value, Error>> = OnceLock::new();
    SCHEMA
        .get_or_init(|| {
            #[cfg(test)]
            SCHEMA_PARSE_ATTEMPTS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            serde_json::from_str(include_str!("../../../schemas/records.schema.json"))
                .map_err(|_| Error("UNSUPPORTED_SCHEMA"))
        })
        .as_ref()
        .map_err(|error| *error)
}

fn id(text: &str) -> bool {
    let mut parts = text.split(':');
    let (Some(domain), Some(kind), Some(hex)) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    if parts.next().is_some() {
        return false;
    }
    let domains = [
        "workspace",
        "incarnation",
        "run",
        "attempt",
        "segment",
        "command",
        "acceptance",
        "effect_intent",
        "approval",
        "channel",
    ];
    let valid = match kind {
        "sha256" => hex.len() == 64 && identity::CONTENT_DOMAINS.contains(&domain),
        "r128" => hex.len() == 32 && domains.contains(&domain),
        _ => false,
    };
    valid
        && hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn check(
    input: &Value,
    schema: &Value,
    root: &Value,
    limits: Limits,
    left: &mut usize,
) -> Result<(), Error> {
    check_read(FieldRead::Value(input), schema, root, limits, left)
}

fn check_read(
    input: FieldRead<'_>,
    schema: &Value,
    root: &Value,
    limits: Limits,
    left: &mut usize,
) -> Result<(), Error> {
    check_read_with_meter(input, schema, root, limits, left, &mut |_| Ok(()))
}

fn check_read_with_meter(
    input: FieldRead<'_>,
    schema: &Value,
    root: &Value,
    limits: Limits,
    left: &mut usize,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    if *left == 0 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    *left -= 1;
    charge(1)?;
    if schema == &Value::Bool(true) {
        return Ok(());
    }
    if schema == &Value::Bool(false) {
        return Err(Error("INVALID_FIELDS"));
    }
    let allowed = [
        "$ref",
        "oneOf",
        "anyOf",
        "const",
        "enum",
        "type",
        "properties",
        "required",
        "additionalProperties",
        "items",
        "minItems",
        "minLength",
        "maxLength",
        "pattern",
        "title",
        "description",
    ];
    if schema
        .as_object()
        .ok_or(Error("UNSUPPORTED_SCHEMA"))?
        .keys()
        .any(|key| !allowed.contains(&key.as_str()))
    {
        return Err(Error("UNSUPPORTED_SCHEMA"));
    }
    if let Some(reference) = schema.get("$ref").and_then(Value::as_str) {
        if reference == "#/$defs/Value" {
            if let Some(value) = input.as_value() {
                return value::validate_with_meter(value, limits, charge);
            }
            return value::validate_read(input, limits);
        }
        let pointer = reference
            .strip_prefix('#')
            .ok_or(Error("UNSUPPORTED_SCHEMA"))?;
        return check_read_with_meter(
            input,
            root.pointer(pointer).ok_or(Error("UNSUPPORTED_SCHEMA"))?,
            root,
            limits,
            left,
            charge,
        );
    }
    for alternatives in ["oneOf", "anyOf"] {
        if let Some(branches) = schema.get(alternatives).and_then(Value::as_array) {
            let mut successes = 0;
            for branch in branches {
                match check_read_with_meter(input, branch, root, limits, left, charge) {
                    Ok(()) => successes += 1,
                    Err(
                        error
                        @ Error("RESOURCE_LIMIT" | "ARTIFACT_DEADLINE" | "UNSUPPORTED_SCHEMA"),
                    ) => {
                        return Err(error);
                    }
                    Err(_) => (),
                }
            }
            if successes == 0 || (alternatives == "oneOf" && successes != 1) {
                return Err(Error("INVALID_RECORD"));
            }
        }
    }
    if let Some(constant) = schema.get("const") {
        if !input.equals_value(constant)? {
            return Err(Error("INVALID_RECORD"));
        }
    }
    if let Some(items) = schema.get("enum").and_then(Value::as_array) {
        let mut found = false;
        for item in items {
            if input.equals_value(item)? {
                found = true;
                break;
            }
        }
        if !found {
            return Err(Error("INVALID_RECORD"));
        }
    }
    if let Some(kind) = schema.get("type").and_then(Value::as_str) {
        let valid = match kind {
            "object" => input.object_len()?.is_some(),
            "array" => input.array_len()?.is_some(),
            "string" => input.is_string(),
            "boolean" => input.is_boolean(),
            "null" => input.is_null(),
            "integer" => input.as_u64().is_some(),
            _ => return Err(Error("UNSUPPORTED_SCHEMA")),
        };
        if !valid {
            return Err(Error("INVALID_RECORD"));
        }
    }
    if input.object_len()?.is_some() {
        if let Some(required) = schema.get("required").and_then(Value::as_array) {
            for key in required {
                charge(1)?;
                if input
                    .member(key.as_str().ok_or(Error("UNSUPPORTED_SCHEMA"))?)?
                    .is_none()
                {
                    return Err(Error("INVALID_FIELDS"));
                }
            }
        }
        input.visit_object(&mut |key, item| {
            charge(key.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            if let Some(child) = schema.get("properties").and_then(|p| p.get(key)) {
                check_read_with_meter(item, child, root, limits, left, charge)?;
            } else if let Some(child) = schema.get("additionalProperties") {
                check_read_with_meter(item, child, root, limits, left, charge)?;
            }
            Ok(())
        })?;
    }
    if let Some(length) = input.array_len()? {
        if schema
            .get("minItems")
            .and_then(Value::as_u64)
            .is_some_and(|n| length < n as usize)
        {
            return Err(Error("INVALID_RECORD"));
        }
        if let Some(item_schema) = schema.get("items") {
            input.visit_array(&mut |_, item| {
                check_read_with_meter(item, item_schema, root, limits, left, charge)
            })?;
        }
    }
    if input.is_string() {
        let text = input.text(Error("INVALID_RECORD"))?;
        charge(text.len())?;
        let length = text.chars().count() as u64;
        if schema
            .get("minLength")
            .and_then(Value::as_u64)
            .is_some_and(|n| length < n)
            || schema
                .get("maxLength")
                .and_then(Value::as_u64)
                .is_some_and(|n| length > n)
        {
            return Err(Error("INVALID_RECORD"));
        }
    }
    if let Some(pattern) = schema.get("pattern").and_then(Value::as_str) {
        let text = input.text(Error("INVALID_RECORD"))?;
        charge(text.len())?;
        let valid = match pattern {
            "^[a-z][a-z0-9_]*:(sha256:[0-9a-f]{64}|r128:[0-9a-f]{32})$" => id(&text),
            "^contract:sha256:[0-9a-f]{64}$"
            | "^fingerprint:sha256:[0-9a-f]{64}$"
            | "^environment:sha256:[0-9a-f]{64}$" => {
                let prefix = pattern
                    .strip_prefix('^')
                    .and_then(|p| p.split_once('['))
                    .map(|(prefix, _)| prefix)
                    .ok_or(Error("UNSUPPORTED_SCHEMA"))?;
                text.strip_prefix(prefix).is_some_and(|hash| {
                    hash.len() == 64
                        && hash
                            .bytes()
                            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                })
            }
            "^sha256:[0-9a-f]{64}$" => text.strip_prefix("sha256:").is_some_and(|suffix| {
                suffix.len() == 64
                    && suffix
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            }),
            "^(0|[1-9][0-9]{0,19})$" => {
                !text.is_empty()
                    && (text == "0" || !text.starts_with('0'))
                    && text.bytes().all(|b| b.is_ascii_digit())
                    && text.parse::<u64>().is_ok()
            }
            _ => return Err(Error("UNSUPPORTED_SCHEMA")),
        };
        if !valid {
            return Err(Error("INVALID_RECORD"));
        }
    }
    Ok(())
}

/// Finite dispatch into the compiled catalog, never a caller-supplied schema.
pub(crate) fn validate_shape(record: &Value, kind: &str, limits: Limits) -> Result<(), Error> {
    validate_shape_read(FieldRead::Value(record), kind, limits)
}

/// Archive-owned Value seam into the same compiled schema walker. The callback
/// must be the caller's remaining invocation work/deadline gate, not a fresh cap.
pub(crate) fn validate_shape_with_meter(
    record: &Value,
    kind: &str,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    let schema = record_schema()?;
    let selected = schema["oneOf"]
        .as_array()
        .and_then(|cases| {
            cases
                .iter()
                .find(|case| case["properties"]["record_type"]["const"] == kind)
        })
        .ok_or(Error("UNSUPPORTED_SCHEMA"))?;
    let mut left = limits.nodes;
    check_read_with_meter(
        FieldRead::Value(record),
        selected,
        schema,
        limits,
        &mut left,
        charge,
    )
}

/// Portable schema checking only; a SOURCE view confers no native authority.
pub(crate) fn validate_result_shape_read(
    record: FieldRead<'_>,
    limits: Limits,
) -> Result<(), Error> {
    validate_shape_read(record, "result", limits)
}

fn validate_shape_read(record: FieldRead<'_>, kind: &str, limits: Limits) -> Result<(), Error> {
    let schema = record_schema()?;
    let selected = schema["oneOf"]
        .as_array()
        .and_then(|cases| {
            cases
                .iter()
                .find(|case| case["properties"]["record_type"]["const"] == kind)
        })
        .ok_or(Error("UNSUPPORTED_SCHEMA"))?;
    let mut left = limits.nodes;
    check_read(record, selected, schema, limits, &mut left)
}

pub(crate) fn normalized_task_path(path: &str, limits: Limits) -> Result<String, Error> {
    // Repeated segments within one path are legal; full paths must be unique.
    let mut segments = Vec::new();
    for segment in path.split('/') {
        segments.push(identity::normalized_identifiers(&[segment.to_owned()], limits)?.remove(0));
    }
    Ok(segments.join("/"))
}

pub fn validate(record: &Value, limits: Limits) -> Result<(), Error> {
    validate_read(FieldRead::Value(record), limits)
}

/// Validate portable Definition DATA, not graph or native execution authority.
/// Canonical input retains its SOURCE witness; current limits apply at the same
/// schema, binding and parameter gates as for the Value adapter.
pub fn validate_read(record: FieldRead<'_>, limits: Limits) -> Result<(), Error> {
    validate_read_with_meter(record, limits, &mut |_| Ok(()))
}

pub(crate) fn validate_read_with_meter(
    record: FieldRead<'_>,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    if let Some(value) = record.as_value() {
        validate_shape_with_meter(value, "definition", limits, charge)?;
    } else {
        validate_shape_read(record, "definition", limits)?;
    }
    let payload = record.member("payload")?.ok_or(Error("INVALID_RECORD"))?;
    let dag_id = payload.member("dag_id")?.ok_or(Error("INVALID_RECORD"))?;
    charge(
        dag_id
            .text(Error("INVALID_RECORD"))?
            .len()
            .checked_mul(12)
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    identity::normalized_identifiers(
        &[dag_id.text(Error("INVALID_RECORD"))?.into_owned()],
        limits,
    )?;
    let mut paths = BTreeSet::new();
    let mut parameters_checked = false;
    let tasks = payload.member("tasks")?.ok_or(Error("INVALID_RECORD"))?;
    if tasks.array_len()?.is_none() {
        return Err(Error("INVALID_RECORD"));
    }
    tasks.visit_array(&mut |_, task| {
        let path = task.member("path")?.ok_or(Error("INVALID_RECORD"))?;
        let path = path.text(Error("INVALID_RECORD"))?;
        charge(
            path.len()
                .checked_mul(12 + paths.len())
                .and_then(|n| n.checked_add(1))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if !paths.insert(normalized_task_path(&path, limits)?) {
            return Err(Error("IDENTIFIER_COLLISION"));
        }
        let bindings = task.member("bindings")?.ok_or(Error("INVALID_RECORD"))?;
        if bindings.object_len()?.is_none() {
            return Err(Error("INVALID_RECORD"));
        }
        bindings.visit_object(&mut |_, declaration| {
            if crate::binding::validate_read_with_meter(declaration, limits, charge)?
                == crate::binding::BindingKind::Parameter
                && !parameters_checked
            {
                let parameters = payload
                    .member("parameters")?
                    .ok_or(Error("INVALID_RECORD"))?;
                crate::binding::validate_parameters_read_with_meter(parameters, limits, charge)?;
                parameters_checked = true;
            }
            Ok(())
        })
    })
}

pub(crate) fn validate_type(input: &Value, name: &str, limits: Limits) -> Result<(), Error> {
    let schema = record_schema()?;
    let selected = schema["$defs"]
        .get(name)
        .ok_or(Error("UNSUPPORTED_SCHEMA"))?;
    let mut left = limits.nodes;
    check(input, selected, schema, limits, &mut left)
}
