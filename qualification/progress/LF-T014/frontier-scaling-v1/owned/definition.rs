//! Shape validation against the shipped, immutable design-derived schema.
//! This is not a user-supplied JSON Schema evaluator or execution authorization.

use crate::{Error, Limits, identity, value};
use serde_json::Value;
use std::collections::BTreeSet;

#[path = "definition_graph.rs"]
mod graph;
pub use graph::{GraphRejection, validate_graph, validate_graph_detailed};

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
    if *left == 0 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    *left -= 1;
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
            return value::validate(input, limits);
        }
        let pointer = reference
            .strip_prefix('#')
            .ok_or(Error("UNSUPPORTED_SCHEMA"))?;
        return check(
            input,
            root.pointer(pointer).ok_or(Error("UNSUPPORTED_SCHEMA"))?,
            root,
            limits,
            left,
        );
    }
    for alternatives in ["oneOf", "anyOf"] {
        if let Some(branches) = schema.get(alternatives).and_then(Value::as_array) {
            let mut successes = 0;
            for branch in branches {
                match check(input, branch, root, limits, left) {
                    Ok(()) => successes += 1,
                    Err(error @ Error("RESOURCE_LIMIT" | "UNSUPPORTED_SCHEMA")) => {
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
    if schema
        .get("const")
        .is_some_and(|constant| input != constant)
        || schema
            .get("enum")
            .and_then(Value::as_array)
            .is_some_and(|items| !items.contains(input))
    {
        return Err(Error("INVALID_RECORD"));
    }
    if let Some(kind) = schema.get("type").and_then(Value::as_str) {
        let valid = match kind {
            "object" => input.is_object(),
            "array" => input.is_array(),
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
    if let Some(map) = input.as_object() {
        if let Some(required) = schema.get("required").and_then(Value::as_array) {
            for key in required {
                if !map.contains_key(key.as_str().ok_or(Error("UNSUPPORTED_SCHEMA"))?) {
                    return Err(Error("INVALID_FIELDS"));
                }
            }
        }
        for (key, item) in map {
            if let Some(child) = schema.get("properties").and_then(|p| p.get(key)) {
                check(item, child, root, limits, left)?;
            } else if let Some(child) = schema.get("additionalProperties") {
                check(item, child, root, limits, left)?;
            }
        }
    }
    if let Some(items) = input.as_array() {
        if schema
            .get("minItems")
            .and_then(Value::as_u64)
            .is_some_and(|n| items.len() < n as usize)
        {
            return Err(Error("INVALID_RECORD"));
        }
        if let Some(item_schema) = schema.get("items") {
            for item in items {
                check(item, item_schema, root, limits, left)?;
            }
        }
    }
    if let Some(text) = input.as_str() {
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
        let text = input.as_str().ok_or(Error("INVALID_RECORD"))?;
        let valid = match pattern {
            "^[a-z][a-z0-9_]*:(sha256:[0-9a-f]{64}|r128:[0-9a-f]{32})$" => id(text),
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
    let schema: Value = serde_json::from_str(include_str!("records.schema.json"))
        .map_err(|_| Error("UNSUPPORTED_SCHEMA"))?;
    let selected = schema["oneOf"]
        .as_array()
        .and_then(|cases| {
            cases
                .iter()
                .find(|case| case["properties"]["record_type"]["const"] == kind)
        })
        .ok_or(Error("UNSUPPORTED_SCHEMA"))?;
    let mut left = limits.nodes;
    check(record, selected, &schema, limits, &mut left)
}

pub fn validate(record: &Value, limits: Limits) -> Result<(), Error> {
    validate_shape(record, "definition", limits)?;
    let payload = &record["payload"];
    identity::normalized_identifiers(
        &[payload["dag_id"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?
            .to_owned()],
        limits,
    )?;
    let mut paths = BTreeSet::new();
    let mut parameters_checked = false;
    for task in payload["tasks"].as_array().ok_or(Error("INVALID_RECORD"))? {
        let path = task["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
        // Repeated segments within one path are legal; full paths must be unique.
        let mut segments = Vec::new();
        for segment in path.split('/') {
            segments
                .push(identity::normalized_identifiers(&[segment.to_owned()], limits)?.remove(0));
        }
        if !paths.insert(segments.join("/")) {
            return Err(Error("IDENTIFIER_COLLISION"));
        }
        for declaration in task["bindings"]
            .as_object()
            .ok_or(Error("INVALID_RECORD"))?
            .values()
        {
            if let crate::binding::Binding::Parameter(_) =
                crate::binding::parse(declaration, limits)?
                && !parameters_checked
            {
                crate::binding::parameters(&payload["parameters"], limits)?;
                parameters_checked = true;
            }
        }
    }
    Ok(())
}

pub(crate) fn validate_type(input: &Value, name: &str, limits: Limits) -> Result<(), Error> {
    let schema: Value = serde_json::from_str(include_str!("records.schema.json"))
        .map_err(|_| Error("UNSUPPORTED_SCHEMA"))?;
    let selected = schema["$defs"]
        .get(name)
        .ok_or(Error("UNSUPPORTED_SCHEMA"))?;
    let mut left = limits.nodes;
    check(input, selected, &schema, limits, &mut left)
}
