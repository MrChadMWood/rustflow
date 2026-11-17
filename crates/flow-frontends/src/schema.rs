//! Strict finite 2020-12 subset: no retrieval, callbacks or validator substitution.
use crate::schema_ref::resolve;
use crate::typed_scalar::{Budget, Scalar};
use crate::{
    document::{Kind, Node, Writer},
    schema_number,
};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
};

const TYPES: [&str; 7] = [
    "null", "boolean", "integer", "number", "string", "array", "object",
];

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn local_pointer_buffers_cannot_escape_the_remaining_retained_allowance() {
        for source in [
            "{schema: {$defs: {plain: true}, $ref: '#/$defs/plain'}, instance: 1}",
            "{schema: {$defs: {'a b': true}, $ref: '#/$defs/a%20b'}, instance: 1}",
        ] {
            let limits = crate::Limits {
                bytes: 4096,
                depth: 64,
                events: 1024,
                key_bytes: 1024,
                scalar_bytes: 1048576,
                work: 100000,
            };
            let (root, _, _) =
                crate::document::construct_admitted(source, limits, 4096, 1048576, 1024).unwrap();
            // Exactly the existing /schema visiting/visited pointer charge remains;
            // there is no retained allowance for decoded reference-token storage.
            let mut budget = Budget {
                remaining: 10000,
                bytes: 14,
                integer_digits: 4096,
            };
            let error = validate_request(&root, &mut budget, 64)
                .err()
                .expect("decoded pointer allocation needs admission");
            assert_eq!(error.code, "RESOURCE_LIMIT");
        }
    }
}
const KEYWORDS: [&str; 22] = [
    "$schema",
    "$defs",
    "$ref",
    "type",
    "enum",
    "const",
    "properties",
    "required",
    "additionalProperties",
    "items",
    "minItems",
    "maxItems",
    "minLength",
    "maxLength",
    "minimum",
    "maximum",
    "exclusiveMinimum",
    "exclusiveMaximum",
    "title",
    "description",
    "default",
    "$comment",
];
#[derive(Debug)]
pub struct Fault {
    pub code: &'static str,
    pub schema_pointer: String,
    pub instance_pointer: Option<String>,
}
fn fault(code: &'static str, schema: &Node, instance: Option<&Node>) -> Fault {
    Fault {
        code,
        schema_pointer: schema.pointer.clone(),
        instance_pointer: instance.map(|node| node.pointer.clone()),
    }
}
fn charge(budget: &mut Budget, amount: usize, node: &Node) -> Result<(), Fault> {
    budget
        .charge(amount)
        .map_err(|code| fault(code, node, None))
}
fn map(node: &Node) -> Result<&BTreeMap<String, crate::document::Entry>, Fault> {
    if let Kind::Map(map) = &node.kind {
        Ok(map)
    } else {
        Err(fault("INVALID_PORTABLE_SCHEMA", node, None))
    }
}
fn text(node: &Node) -> Result<&str, Fault> {
    if let Kind::Scalar(Scalar::Text(text)) = &node.kind {
        Ok(text)
    } else {
        Err(fault("INVALID_PORTABLE_SCHEMA", node, None))
    }
}
fn list(node: &Node) -> Result<&[Node], Fault> {
    if let Kind::List(list) = &node.kind {
        Ok(list)
    } else {
        Err(fault("INVALID_PORTABLE_SCHEMA", node, None))
    }
}
fn number(node: &Node) -> Result<&Scalar, Fault> {
    if let Kind::Scalar(number) = &node.kind
        && schema_number::is_number(number)
    {
        Ok(number)
    } else {
        Err(fault("INVALID_PORTABLE_SCHEMA", node, None))
    }
}
fn numeric(
    left: &Scalar,
    right: &Scalar,
    budget: &mut Budget,
    node: &Node,
) -> Result<Ordering, Fault> {
    schema_number::compare(left, right, budget).map_err(|code| fault(code, node, None))
}
fn equal(
    left: &Node,
    right: &Node,
    budget: &mut Budget,
    depth: usize,
    limit: usize,
) -> Result<bool, Fault> {
    charge(budget, 1, left)?;
    if depth > limit {
        return Err(fault("RESOURCE_LIMIT", left, None));
    }
    Ok(match (&left.kind, &right.kind) {
        (Kind::Scalar(a), Kind::Scalar(b))
            if schema_number::is_number(a) && schema_number::is_number(b) =>
        {
            numeric(a, b, budget, left)? == Ordering::Equal
        }
        (Kind::Scalar(a), Kind::Scalar(b)) => a == b,
        (Kind::List(a), Kind::List(b)) => {
            if a.len() != b.len() {
                false
            } else {
                let mut same = true;
                for (a, b) in a.iter().zip(b) {
                    if !equal(a, b, budget, depth + 1, limit)? {
                        same = false;
                        break;
                    }
                }
                same
            }
        }
        (Kind::Map(a), Kind::Map(b)) => {
            if a.len() != b.len() {
                false
            } else {
                let mut same = true;
                for (key, a) in a {
                    if let Some(b) = b.get(key) {
                        if !equal(&a.node, &b.node, budget, depth + 1, limit)? {
                            same = false;
                            break;
                        }
                    } else {
                        same = false;
                        break;
                    }
                }
                same
            }
        }
        _ => false,
    })
}
fn types(node: &Node) -> Result<Vec<&str>, Fault> {
    let values = if matches!(node.kind, Kind::List(_)) {
        list(node)?
            .iter()
            .map(text)
            .collect::<Result<Vec<_>, _>>()?
    } else {
        vec![text(node)?]
    };
    let unique: BTreeSet<_> = values.iter().copied().collect();
    if values.is_empty()
        || unique.len() != values.len()
        || values.iter().any(|name| !TYPES.contains(name))
    {
        return Err(fault("INVALID_PORTABLE_SCHEMA", node, None));
    }
    Ok(values)
}
fn matches_type(node: &Node, name: &str) -> bool {
    match (&node.kind, name) {
        (Kind::Scalar(Scalar::Null), "null")
        | (Kind::Scalar(Scalar::Bool(_)), "boolean")
        | (Kind::Scalar(Scalar::Text(_)), "string")
        | (Kind::List(_), "array")
        | (Kind::Map(_), "object") => true,
        (Kind::Scalar(number), "number") => schema_number::is_number(number),
        (Kind::Scalar(number), "integer") => schema_number::is_integer(number),
        _ => false,
    }
}
fn nonnegative_integer(node: &Node, budget: &mut Budget) -> Result<(), Fault> {
    let n = number(node)?;
    if !schema_number::is_integer(n)
        || numeric(n, &Scalar::Int("0".into()), budget, node)? == Ordering::Less
    {
        return Err(fault("INVALID_PORTABLE_SCHEMA", node, None));
    }
    Ok(())
}

struct Compiler<'a> {
    root: &'a Node,
    budget: &'a mut Budget,
    depth_limit: usize,
    visiting: BTreeSet<String>,
    visited: BTreeSet<String>,
}
impl Compiler<'_> {
    fn schema(&mut self, node: &Node, depth: usize) -> Result<(), Fault> {
        charge(self.budget, 1, node)?;
        if depth > self.depth_limit {
            return Err(fault("RESOURCE_LIMIT", node, None));
        }
        if self.visiting.contains(&node.pointer) {
            return Err(fault("SCHEMA_REFERENCE_CYCLE", node, None));
        }
        if self.visited.contains(&node.pointer) {
            return Ok(());
        }
        if let Kind::Scalar(Scalar::Bool(_)) = &node.kind {
            return Ok(());
        }
        let entries = map(node)?;
        for (key, entry) in entries {
            charge(self.budget, 1, &entry.node)?;
            if !KEYWORDS.contains(&key.as_str()) || key == "$comment" {
                return Err(fault("UNSUPPORTED_SCHEMA_KEYWORD", &entry.node, None));
            }
        }
        self.budget.bytes = self
            .budget
            .bytes
            .checked_sub(node.pointer.len().saturating_mul(2))
            .ok_or_else(|| fault("RESOURCE_LIMIT", node, None))?;
        self.visiting.insert(node.pointer.clone());
        for name in ["$schema", "title", "description"] {
            if let Some(entry) = entries.get(name) {
                let value = text(&entry.node)?;
                if name == "$schema" && value != "https://json-schema.org/draft/2020-12/schema" {
                    return Err(fault("UNSUPPORTED_SCHEMA_DIALECT", &entry.node, None));
                }
            }
        }
        if let Some(entry) = entries.get("type") {
            types(&entry.node)?;
        }
        if let Some(entry) = entries.get("required") {
            let mut seen = BTreeSet::new();
            for item in list(&entry.node)? {
                charge(self.budget, 1, item)?;
                if !seen.insert(text(item)?) {
                    return Err(fault("INVALID_PORTABLE_SCHEMA", item, None));
                }
            }
        }
        if let Some(entry) = entries.get("enum") {
            let items = list(&entry.node)?;
            if items.is_empty() {
                return Err(fault("INVALID_PORTABLE_SCHEMA", &entry.node, None));
            }
            for (i, item) in items.iter().enumerate() {
                for earlier in &items[..i] {
                    if equal(item, earlier, self.budget, 0, self.depth_limit)? {
                        return Err(fault("INVALID_PORTABLE_SCHEMA", item, None));
                    }
                }
            }
        }
        for name in ["minItems", "maxItems", "minLength", "maxLength"] {
            if let Some(entry) = entries.get(name) {
                nonnegative_integer(&entry.node, self.budget)?;
            }
        }
        for name in ["minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum"] {
            if let Some(entry) = entries.get(name) {
                number(&entry.node)?;
            }
        }
        for name in ["$defs", "properties"] {
            if let Some(entry) = entries.get(name) {
                for child in map(&entry.node)?.values() {
                    self.schema(&child.node, depth + 1)?;
                }
            }
        }
        for name in ["items", "additionalProperties"] {
            if let Some(entry) = entries.get(name) {
                self.schema(&entry.node, depth + 1)?;
            }
        }
        if let Some(entry) = entries.get("$ref") {
            let target = resolve(self.root, &entry.node, self.budget)?;
            self.schema(target, depth + 1)?;
        }
        self.visiting.remove(&node.pointer);
        self.visited.insert(node.pointer.clone());
        Ok(())
    }
}

fn count_assertion(
    actual: usize,
    bound: &Node,
    lower: bool,
    budget: &mut Budget,
    instance: &Node,
) -> Result<(), Fault> {
    let order = numeric(
        &Scalar::Int(actual.to_string()),
        number(bound)?,
        budget,
        bound,
    )?;
    if (lower && order == Ordering::Less) || (!lower && order == Ordering::Greater) {
        return Err(fault("SCHEMA_SIZE_MISMATCH", bound, Some(instance)));
    }
    Ok(())
}
fn assertions(
    root: &Node,
    schema: &Node,
    instance: &Node,
    budget: &mut Budget,
    depth: usize,
    limit: usize,
) -> Result<(), Fault> {
    charge(budget, 1, schema)?;
    if depth > limit {
        return Err(fault("RESOURCE_LIMIT", schema, Some(instance)));
    }
    if let Kind::Scalar(Scalar::Bool(value)) = &schema.kind {
        return if *value {
            Ok(())
        } else {
            Err(fault("SCHEMA_FALSE", schema, Some(instance)))
        };
    }
    let entries = map(schema)?;
    if let Some(entry) = entries.get("$ref") {
        let target = resolve(root, &entry.node, budget)?;
        assertions(root, target, instance, budget, depth + 1, limit)?;
    }
    if let Some(entry) = entries.get("type")
        && !types(&entry.node)?
            .iter()
            .any(|kind| matches_type(instance, kind))
    {
        return Err(fault("SCHEMA_TYPE_MISMATCH", &entry.node, Some(instance)));
    }
    if let Some(entry) = entries.get("enum") {
        let mut found = false;
        for value in list(&entry.node)? {
            if equal(value, instance, budget, 0, limit)? {
                found = true;
                break;
            }
        }
        if !found {
            return Err(fault("SCHEMA_ENUM_MISMATCH", &entry.node, Some(instance)));
        }
    }
    if let Some(entry) = entries.get("const")
        && !equal(&entry.node, instance, budget, 0, limit)?
    {
        return Err(fault("SCHEMA_CONST_MISMATCH", &entry.node, Some(instance)));
    }
    match &instance.kind {
        Kind::Map(values) => {
            if let Some(entry) = entries.get("required") {
                for name in list(&entry.node)? {
                    charge(budget, 1, name)?;
                    if !values.contains_key(text(name)?) {
                        return Err(fault("SCHEMA_REQUIRED_FIELD", name, Some(instance)));
                    }
                }
            }
            let properties = entries
                .get("properties")
                .map(|entry| map(&entry.node))
                .transpose()?;
            for (name, value) in values {
                charge(budget, 1, &value.node)?;
                if let Some(property) = properties.and_then(|properties| properties.get(name)) {
                    assertions(root, &property.node, &value.node, budget, depth + 1, limit)?;
                } else if let Some(entry) = entries.get("additionalProperties") {
                    assertions(root, &entry.node, &value.node, budget, depth + 1, limit)?;
                }
            }
        }
        Kind::List(values) => {
            for (name, lower) in [("minItems", true), ("maxItems", false)] {
                if let Some(entry) = entries.get(name) {
                    count_assertion(values.len(), &entry.node, lower, budget, instance)?;
                }
            }
            if let Some(entry) = entries.get("items") {
                for value in values {
                    assertions(root, &entry.node, value, budget, depth + 1, limit)?;
                }
            }
        }
        Kind::Scalar(Scalar::Text(value)) => {
            if entries.contains_key("minLength") || entries.contains_key("maxLength") {
                charge(budget, value.len(), instance)?;
                let count = value.chars().count();
                for (name, lower) in [("minLength", true), ("maxLength", false)] {
                    if let Some(entry) = entries.get(name) {
                        count_assertion(count, &entry.node, lower, budget, instance)?;
                    }
                }
            }
        }
        Kind::Scalar(number) if schema_number::is_number(number) => {
            for (name, lower, exclusive) in [
                ("minimum", true, false),
                ("maximum", false, false),
                ("exclusiveMinimum", true, true),
                ("exclusiveMaximum", false, true),
            ] {
                if let Some(entry) = entries.get(name) {
                    let order = numeric(number, number_node(&entry.node)?, budget, &entry.node)?;
                    if (lower && order == Ordering::Less)
                        || (!lower && order == Ordering::Greater)
                        || (exclusive && order == Ordering::Equal)
                    {
                        return Err(fault("SCHEMA_NUMBER_MISMATCH", &entry.node, Some(instance)));
                    }
                }
            }
        }
        _ => {}
    }
    Ok(())
}
fn number_node(node: &Node) -> Result<&Scalar, Fault> {
    number(node)
}

pub struct Checked<'a> {
    pub schema: &'a Node,
    pub instance: &'a Node,
    pub validators: Vec<&'a str>,
}
pub fn validate_request<'a>(
    request: &'a Node,
    budget: &mut Budget,
    limit: usize,
) -> Result<Checked<'a>, Fault> {
    let entries = map(request)?;
    for (name, entry) in entries {
        charge(budget, 1, &entry.node)?;
        if !["schema", "instance", "required_validator_ids"].contains(&name.as_str()) {
            return Err(fault("SCHEMA_REQUEST_UNKNOWN_FIELD", &entry.node, None));
        }
    }
    let schema = &entries
        .get("schema")
        .ok_or_else(|| fault("SCHEMA_REQUEST_REQUIRED_FIELD", request, None))?
        .node;
    let instance = &entries
        .get("instance")
        .ok_or_else(|| fault("SCHEMA_REQUEST_REQUIRED_FIELD", request, None))?
        .node;
    let mut validators = Vec::new();
    if let Some(entry) = entries.get("required_validator_ids") {
        let mut seen = BTreeSet::new();
        for item in list(&entry.node)? {
            let id = text(item)?;
            if !crate::document::passive_id(id) || !seen.insert(id) {
                return Err(fault("INVALID_VALIDATOR_REFERENCE", item, None));
            }
            validators.push(id);
        }
    }
    Compiler {
        root: schema,
        budget,
        depth_limit: limit,
        visiting: BTreeSet::new(),
        visited: BTreeSet::new(),
    }
    .schema(schema, 0)?;
    assertions(schema, schema, instance, budget, 0, limit)?;
    Ok(Checked {
        schema,
        instance,
        validators,
    })
}

/// Editor metadata uses the same checked schema; numeric JSON remains finite.
pub(crate) fn plain(node: &Node, out: &mut Writer) -> Result<(), crate::document::Error> {
    match &node.kind {
        Kind::Scalar(Scalar::Null) => out.push("null"),
        Kind::Scalar(Scalar::Bool(v)) => out.push(if *v { "true" } else { "false" }),
        Kind::Scalar(Scalar::Int(v)) => out.push(v),
        Kind::Scalar(Scalar::Float(bits)) => {
            let value = f64::from_bits(*bits);
            let mut text = value.to_string();
            if !text.contains(['.', 'e', 'E']) {
                text.push_str(".0");
            }
            out.push(&text)
        }
        Kind::Scalar(Scalar::Text(v)) => out.quote(v),
        Kind::List(items) => {
            out.push("[")?;
            for (i, item) in items.iter().enumerate() {
                if i != 0 {
                    out.push(",")?;
                }
                plain(item, out)?;
            }
            out.push("]")
        }
        Kind::Map(entries) => {
            out.push("{")?;
            for (i, (key, entry)) in entries.iter().enumerate() {
                if i != 0 {
                    out.push(",")?;
                }
                out.quote(key)?;
                out.push(":")?;
                plain(&entry.node, out)?;
            }
            out.push("}")
        }
    }
}
pub fn report(checked: &Checked<'_>, bytes: usize) -> Result<String, crate::document::Error> {
    let mut out = Writer::new(bytes);
    out.push("{\"profile\":\"PORTABLE_SCHEMA_2020_12_CANDIDATE_2\",\"portable_assertions\":\"PASS\",\"execution_authorized\":false,\"apply_authorized\":false,\"default_application\":\"NOT_APPLIED_CFG1_ONLY\",\"instance\":")?;
    crate::document::value(checked.instance, &mut out)?;
    out.push(",\"editor_schema_json\":")?;
    let mut editor = Writer::new(bytes);
    plain(checked.schema, &mut editor)?;
    out.quote(&editor.text)?;
    out.push(",\"required_validators\":[")?;
    for (index, id) in checked.validators.iter().enumerate() {
        if index != 0 {
            out.push(",")?;
        }
        out.push("{\"id\":")?;
        out.quote(id)?;
        out.push(",\"status\":\"NOT_RUN\",\"resolution\":\"UNRESOLVED\"}")?;
    }
    out.push("],\"apply_blockers\":[\"NO_NORMALIZED_DEFINITION_OR_PERMISSION\"")?;
    if !checked.validators.is_empty() {
        out.push(",\"REQUIRED_VALIDATORS_NOT_RUN\"")?;
    }
    out.push("]}")?;
    Ok(out.text)
}
pub fn error_report(
    fault: &Fault,
    root: &Node,
    budget: &mut Budget,
    bytes: usize,
) -> Result<String, crate::document::Error> {
    let mut out = Writer::new(bytes);
    out.push("{\"schema_error\":{\"code\":")?;
    out.quote(fault.code)?;
    out.push(",\"schema_pointer\":")?;
    out.quote(&fault.schema_pointer)?;
    out.push(",\"instance_pointer\":")?;
    if let Some(pointer) = &fault.instance_pointer {
        out.quote(pointer)?;
    } else {
        out.push("null")?;
    }
    out.push(",\"schema_source\":")?;
    if let Some(at) = crate::document::origin_at(root, &fault.schema_pointer, budget) {
        crate::document::origin(&at, &mut out)?;
    } else {
        out.push("null")?;
    }
    out.push(",\"instance_source\":")?;
    if let Some(at) = fault
        .instance_pointer
        .as_ref()
        .and_then(|pointer| crate::document::origin_at(root, pointer, budget))
    {
        crate::document::origin(&at, &mut out)?;
    } else {
        out.push("null")?;
    }
    out.push("},\"execution_authorized\":false,\"apply_authorized\":false}")?;
    Ok(out.text)
}
