//! Closed D03 binding declarations; syntax is never execution or secret authority.
use crate::{Error, Limits, identity, json::FieldRead, value};
use serde_json::Value;
use std::borrow::Cow;

pub const CONTEXT_FIELDS: &[&str] = &[
    "run_id",
    "attempt_id",
    "segment_id",
    "task_path",
    "mapped_key",
    "partition_key",
    "logical_interval",
    "invocation_kind",
    "configuration",
];
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Static,
    Plan,
    Runtime,
}
impl Phase {
    pub fn parse(text: &str) -> Result<Self, Error> {
        match text {
            "STATIC" => Ok(Self::Static),
            "PLAN" => Ok(Self::Plan),
            "RUNTIME" => Ok(Self::Runtime),
            _ => Err(Error("UNSUPPORTED_BINDING_PHASE")),
        }
    }
}
#[derive(Debug)]
pub enum Binding<'a> {
    Literal(&'a Value),
    Output {
        task_path: &'a str,
        output_name: &'a str,
        mapping_relation_id: Option<&'a str>,
    },
    Collection {
        task_path: &'a str,
        output_name: &'a str,
    },
    Context(&'a str),
    Parameter(&'a str),
    Secret {
        reference_id: &'a str,
        capability_scope: &'a str,
    },
}
/// Portable declaration classification, not execution or relation authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindingKind {
    Literal,
    Output,
    Collection,
    Context,
    Parameter,
    Secret,
}

fn field<'a>(input: FieldRead<'a>, name: &str) -> Result<FieldRead<'a>, Error> {
    input.member(name)?.ok_or(Error("INVALID_BINDING"))
}

fn text_read<'a>(input: FieldRead<'a>, name: &str) -> Result<Cow<'a, str>, Error> {
    let text = field(input, name)?.text(Error("INVALID_BINDING"))?;
    if text.is_empty() {
        return Err(Error("INVALID_BINDING"));
    }
    Ok(text)
}

fn text<'a>(input: &'a Value, name: &str) -> Result<&'a str, Error> {
    input[name]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or(Error("INVALID_BINDING"))
}
fn identifier(text: &str, limits: Limits) -> Result<(), Error> {
    if identity::normalized_identifiers(&[text.to_owned()], limits)?[0] != text {
        return Err(Error("NONCANONICAL_BINDING_IDENTIFIER"));
    }
    Ok(())
}
pub fn parse(input: &Value, limits: Limits) -> Result<Binding<'_>, Error> {
    // Validation is shared with encoded DATA. Projection below borrows only the
    // original Value, remains fallible, and does not repeat semantic admission.
    match validate_read(FieldRead::Value(input), limits)? {
        BindingKind::Literal => Ok(Binding::Literal(
            input.get("value").ok_or(Error("INVALID_BINDING"))?,
        )),
        BindingKind::Output => Ok(Binding::Output {
            task_path: text(input, "task_path")?,
            output_name: text(input, "output_name")?,
            mapping_relation_id: input
                .get("mapping_relation_id")
                .map(|_| text(input, "mapping_relation_id"))
                .transpose()?,
        }),
        BindingKind::Collection => Ok(Binding::Collection {
            task_path: text(input, "task_path")?,
            output_name: text(input, "output_name")?,
        }),
        BindingKind::Context => Ok(Binding::Context(text(input, "field")?)),
        BindingKind::Parameter => Ok(Binding::Parameter(text(input, "name")?)),
        BindingKind::Secret => Ok(Binding::Secret {
            reference_id: text(input, "reference_id")?,
            capability_scope: text(input, "capability_scope")?,
        }),
    }
}

/// Validate portable binding DATA without materializing literals or containers.
/// This does not establish producer, mapping-relation or secret authority.
pub fn validate_read(input: FieldRead<'_>, limits: Limits) -> Result<BindingKind, Error> {
    validate_read_with_meter(input, limits, &mut |_| Ok(()))
}

pub(crate) fn validate_read_with_meter(
    input: FieldRead<'_>,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<BindingKind, Error> {
    if let Some(value) = input.as_value() {
        identity::canonical_with_meter(value, limits, charge)?;
    } else {
        input.canonical_bytes(limits)?;
    }
    charge(16)?;
    // The fixed grammar has at most two identifier normalization passes (mapped
    // bindings validate both the mapping and ordinary references). Same 12-byte
    // normalization bound as the existing Targets admission, before allocation.
    for key in [
        "task_path",
        "output_name",
        "name",
        "field",
        "mapping_relation_id",
    ] {
        if let Some(text) = input.as_value().and_then(|v| v[key].as_str()) {
            charge(text.len().checked_mul(24).ok_or(Error("RESOURCE_LIMIT"))?)?;
        }
    }
    if input.object_len()?.is_none() {
        return Err(Error("INVALID_BINDING"));
    }
    let kind = input.member("kind")?;
    let kind = kind.and_then(|kind| kind.text(Error("INVALID_BINDING")).ok());
    match kind.as_deref() {
        Some("literal") => {
            input.exact_fields(&["kind", "value"])?;
            let literal = field(input, "value")?;
            if let Some(value) = literal.as_value() {
                value::validate_with_meter(value, limits, charge)?;
            } else {
                value::validate_read(literal, limits)?;
            }
            Ok(BindingKind::Literal)
        }
        Some("output") | Some("collection") => {
            let collection = kind.as_deref() == Some("collection");
            if collection {
                input.exact_fields(&["kind", "task_path", "output_name"])?;
            }
            if input.member("mapping_relation_id")?.is_some() {
                validate_mapped_read(input, limits)?;
                text_read(input, "mapping_relation_id")?;
            } else {
                input.exact_fields(&["kind", "task_path", "output_name"])?;
            }
            let path = text_read(input, "task_path")?;
            let port = text_read(input, "output_name")?;
            for segment in path.split('/') {
                identifier(segment, limits)?;
            }
            identifier(&port, limits)?;
            if collection {
                return Ok(BindingKind::Collection);
            }
            Ok(BindingKind::Output)
        }
        Some("context") => {
            input.exact_fields(&["kind", "field"])?;
            identifier(&text_read(input, "field")?, limits)?;
            Ok(BindingKind::Context)
        }
        Some("parameter") => {
            input.exact_fields(&["kind", "name"])?;
            identifier(&text_read(input, "name")?, limits)?;
            Ok(BindingKind::Parameter)
        }
        Some("secret") => {
            input.exact_fields(&["kind", "reference_id", "capability_scope"])?;
            text_read(input, "reference_id")?;
            text_read(input, "capability_scope")?;
            Ok(BindingKind::Secret)
        }
        _ => Err(Error("UNSUPPORTED_BINDING_KIND")),
    }
}

fn validate_mapped_read(input: FieldRead<'_>, limits: Limits) -> Result<(), Error> {
    // Keep MappedDataInput::parse_inner's ordered portable checks. That API
    // returns Value-backed borrows and cannot consume canonical DATA. The same
    // asset validators retain its identifier and content-reference semantics.
    limits.validate()?;
    if input.object_len()?.is_none() {
        return Err(Error("INVALID_MAPPED_DATA_INPUT"));
    }
    input.exact_fields(&["kind", "task_path", "output_name", "mapping_relation_id"])?;
    input.visit_object(&mut |_, value| {
        value.text(Error("INVALID_MAPPED_DATA_INPUT"))?;
        Ok(())
    })?;
    if limits.nodes < 5 || limits.depth < 1 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    // The standalone serde wire gate in MappedDataInput is dominated here by
    // the binding's upfront canonical gate: these exact four string fields
    // have identical serde/canonical byte lengths, five nodes and depth one.
    // No second encoding buffer or weaker mapped-input admission is needed.
    if field(input, "kind")?.text(Error("INVALID_MAPPED_DATA_INPUT"))? != "output" {
        return Err(Error("INVALID_MAPPED_DATA_INPUT"));
    }
    let path = field(input, "task_path")?.text(Error("INVALID_MAPPED_DATA_INPUT"))?;
    let port = field(input, "output_name")?.text(Error("INVALID_MAPPED_DATA_INPUT"))?;
    let relation = field(input, "mapping_relation_id")?.text(Error("INVALID_MAPPED_DATA_INPUT"))?;
    for segment in path.split('/') {
        crate::asset::identifier(segment, limits)?;
    }
    crate::asset::identifier(&port, limits)?;
    crate::asset::content_ref(&relation, "partition_mapping")
}
/// Durable declarations only: never resolves credentials into canonical Values.
pub fn secret_references(task: &Value, limits: Limits) -> Result<Value, Error> {
    let mut references = serde_json::Map::new();
    for (name, declaration) in task["bindings"]
        .as_object()
        .ok_or(Error("INVALID_TASK_BINDINGS"))?
    {
        if let Binding::Secret {
            reference_id,
            capability_scope,
        } = parse(declaration, limits)?
        {
            references.insert(name.clone(), serde_json::json!({"reference_id":reference_id,"capability_scope":capability_scope}));
        }
    }
    Ok(Value::Object(references))
}

pub fn parameters(
    parameters: &Value,
    limits: Limits,
) -> Result<&serde_json::Map<String, Value>, Error> {
    validate_parameters_read(FieldRead::Value(parameters), limits)?;
    parameters["entries"]
        .as_object()
        .ok_or(Error("INVALID_PARAMETERS"))
}

/// Complete parameter DATA validation, retaining the borrowed API's order.
pub fn validate_parameters_read(parameters: FieldRead<'_>, limits: Limits) -> Result<(), Error> {
    validate_parameters_read_with_meter(parameters, limits, &mut |_| Ok(()))
}

pub(crate) fn validate_parameters_read_with_meter(
    parameters: FieldRead<'_>,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    if let Some(value) = parameters.as_value() {
        value::validate_with_meter(value, limits, charge)?;
    } else {
        value::validate_read(parameters, limits)?;
    }
    let tag = parameters
        .member("tag")?
        .ok_or(Error("INVALID_PARAMETERS"))?;
    if tag.text(Error("INVALID_PARAMETERS"))? != "map" {
        return Err(Error("INVALID_PARAMETERS"));
    }
    let entries = parameters
        .member("entries")?
        .ok_or(Error("INVALID_PARAMETERS"))?;
    if entries.object_len()?.is_none() {
        return Err(Error("INVALID_PARAMETERS"));
    }
    entries.visit_object(&mut |key, _| {
        charge(
            key.len()
                .checked_mul(12)
                .and_then(|n| n.checked_add(1))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        identifier(key, limits)
    })
}
