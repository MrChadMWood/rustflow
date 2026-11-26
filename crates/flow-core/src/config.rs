//! Literal CFG-1 resolution over explicit layers and a closed structural schema.
use flow_model::json::FieldRead;
use flow_model::{Error, Limits, identity, value};
use serde_json::{Map, Value, json};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
mod defaults;
#[cfg(test)]
mod read_tests;

const LAYERS: [&str; 6] = [
    "engine",
    "component",
    "project",
    "dag",
    "task",
    "invocation",
];
const TYPES: [&str; 7] = [
    "null", "boolean", "integer", "number", "string", "array", "object",
];
struct Budget {
    limits: Limits,
    work: usize,
    bytes: usize,
    schema_defaults: bool,
}
impl Budget {
    fn step(&mut self, depth: usize) -> Result<(), Error> {
        if depth > self.limits.depth {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.work = self.work.checked_sub(1).ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    }
    fn reserve(&mut self, value: &Value) -> Result<(), Error> {
        self.reserve_read(FieldRead::Value(value))
    }
    fn reserve_read(&mut self, value: FieldRead<'_>) -> Result<(), Error> {
        let n = value.canonical_bytes(self.limits)?.len();
        self.bytes = self.bytes.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    }
    fn pointer(&self, base: &str, key: &str) -> Result<String, Error> {
        let cap = base
            .len()
            .checked_add(key.len().checked_mul(2).ok_or(Error("RESOURCE_LIMIT"))?)
            .and_then(|n| n.checked_add(1))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if cap > self.limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(format!(
            "{base}/{}",
            key.replace('~', "~0").replace('/', "~1")
        ))
    }
}
fn field<'a>(value: FieldRead<'a>, name: &str, error: Error) -> Result<FieldRead<'a>, Error> {
    value.member(name)?.ok_or(error)
}
fn matches(value: FieldRead<'_>, name: &str, expected: &Value) -> Result<bool, Error> {
    flow_model::json::indexed_matches(value.member(name)?, expected)
}
fn object(value: FieldRead<'_>, error: Error) -> Result<FieldRead<'_>, Error> {
    value.object_len()?.ok_or(error)?;
    Ok(value)
}
fn array(value: FieldRead<'_>, error: Error) -> Result<FieldRead<'_>, Error> {
    value.array_len()?.ok_or(error)?;
    Ok(value)
}
fn closed_members<'a, const N: usize>(
    value: FieldRead<'a>,
    names: [&str; N],
    shape_error: Error,
) -> Result<[Option<FieldRead<'a>>; N], Error> {
    let (count, fields) = value.members(names)?;
    let count = count.ok_or(shape_error)?;
    if count != N || fields.iter().any(Option::is_none) {
        return Err(Error("INVALID_FIELDS"));
    }
    Ok(fields)
}
fn types_field(kind: Option<FieldRead<'_>>) -> Result<Vec<Cow<'_, str>>, Error> {
    let kind = kind.ok_or(Error("INVALID_CONFIG_SCHEMA"))?;
    let result = if kind.is_string() {
        vec![kind.text(Error("INVALID_CONFIG_SCHEMA"))?]
    } else {
        let mut result = Vec::new();
        array(kind, Error("INVALID_CONFIG_SCHEMA"))?.visit_array(&mut |_, item| {
            result.push(item.text(Error("INVALID_CONFIG_SCHEMA"))?);
            Ok(())
        })?;
        result
    };
    let unique: BTreeSet<_> = result.iter().map(|s| s.as_ref()).collect();
    if result.is_empty()
        || result.len() != unique.len()
        || result.iter().any(|s| !TYPES.contains(&s.as_ref()))
    {
        return Err(Error("UNSUPPORTED_CONFIG_SCHEMA"));
    }
    Ok(result)
}
fn props(schema: FieldRead<'_>) -> Result<FieldRead<'_>, Error> {
    object(
        field(schema, "properties", Error("INVALID_CONFIG_SCHEMA"))?,
        Error("INVALID_CONFIG_SCHEMA"),
    )
}
fn schema_check(schema: FieldRead<'_>, budget: &mut Budget, depth: usize) -> Result<(), Error> {
    budget.step(depth)?;
    object(schema, Error("INVALID_CONFIG_SCHEMA"))?.visit_object(&mut |key, _| {
        if ![
            "type",
            "properties",
            "required",
            "additionalProperties",
            "items",
            "title",
            "description",
            "$schema",
            "default",
        ]
        .contains(&key)
            || (key == "default" && !budget.schema_defaults)
        {
            return Err(Error("UNSUPPORTED_CONFIG_SCHEMA"));
        }
        Ok(())
    })?;
    // Select fixed fields together, but only after the old whitelist gate. The
    // read view retains ranges, not hydrated schema/default containers.
    let (
        _,
        [
            title,
            description,
            dialect,
            kind,
            properties,
            required,
            additional,
            items,
        ],
    ) = schema.members([
        "title",
        "description",
        "$schema",
        "type",
        "properties",
        "required",
        "additionalProperties",
        "items",
    ])?;
    for annotation in [title, description] {
        if annotation.is_some_and(|v| !v.is_string()) {
            return Err(Error("INVALID_CONFIG_SCHEMA"));
        }
    }
    if let Some(annotation) = dialect
        && !annotation.equals_value(&json!("https://json-schema.org/draft/2020-12/schema"))?
    {
        return Err(Error("UNSUPPORTED_CONFIG_SCHEMA"));
    }
    let kinds = types_field(kind)?;
    if kinds.iter().any(|s| s.as_ref() == "object") {
        if !flow_model::json::indexed_matches(additional, &json!(false))? {
            return Err(Error("UNSUPPORTED_CONFIG_SCHEMA"));
        }
        let properties = object(
            properties.ok_or(Error("INVALID_CONFIG_SCHEMA"))?,
            Error("INVALID_CONFIG_SCHEMA"),
        )?;
        if let Some(required) = required {
            let mut seen = BTreeSet::new();
            array(required, Error("INVALID_CONFIG_SCHEMA"))?.visit_array(&mut |_, name| {
                budget.step(depth)?;
                let name = name.text(Error("INVALID_CONFIG_SCHEMA"))?;
                if properties.member(&name)?.is_none() || !seen.insert(name) {
                    return Err(Error("INVALID_CONFIG_SCHEMA"));
                }
                Ok(())
            })?;
        }
        properties.visit_object(&mut |_, child| schema_check(child, budget, depth + 1))?;
    } else {
        if [properties, required, additional]
            .iter()
            .any(Option::is_some)
        {
            return Err(Error("INVALID_CONFIG_SCHEMA"));
        }
    }
    if kinds.iter().any(|s| s.as_ref() == "array") {
        schema_check(
            items.ok_or(Error("INVALID_CONFIG_SCHEMA"))?,
            budget,
            depth + 1,
        )?;
    } else if items.is_some() {
        return Err(Error("INVALID_CONFIG_SCHEMA"));
    }
    defaults::validate_annotation(schema, budget, depth)?;
    Ok(())
}
fn check(
    schema: FieldRead<'_>,
    instance: FieldRead<'_>,
    final_value: bool,
    budget: &mut Budget,
    depth: usize,
) -> Result<(), Error> {
    budget.step(depth)?;
    // Selections borrow the same admitted DATA. Batch only lookups, not their
    // semantic checks: type/shape errors and recursive budget steps stay below
    // at their original positions, including the empty-list items behavior.
    let (_, [tag, entries, items]) = instance.members(["tag", "entries", "items"])?;
    let tag = tag
        .ok_or(Error("INVALID_VALUE"))?
        .text(Error("INVALID_VALUE"))?;
    let logical = match tag.as_ref() {
        "null" => "null",
        "bool" => "boolean",
        "int" => "integer",
        "f64" => "number",
        "text" => "string",
        "list" => "array",
        "map" => "object",
        _ => return Err(Error("UNSUPPORTED_CONFIG_VALUE")),
    };
    let (_, [kind, properties, required, item_schema]) =
        schema.members(["type", "properties", "required", "items"])?;
    let kinds = types_field(kind)?;
    if !kinds.iter().any(|s| s.as_ref() == logical)
        && !(logical == "integer" && kinds.iter().any(|s| s.as_ref() == "number"))
    {
        return Err(Error("CONFIG_TYPE_MISMATCH"));
    }
    if tag == "map" {
        let properties = object(
            properties.ok_or(Error("INVALID_CONFIG_SCHEMA"))?,
            Error("INVALID_CONFIG_SCHEMA"),
        )?;
        let entries = object(
            entries.ok_or(Error("INVALID_VALUE"))?,
            Error("INVALID_VALUE"),
        )?;
        entries.visit_object(&mut |name, item| {
            check(
                field(properties, name, Error("UNKNOWN_CONFIG_FIELD"))?,
                item,
                final_value,
                budget,
                depth + 1,
            )
        })?;
        if final_value
            && let Some(required) = required
            && required.array_len()?.is_some()
        {
            required.visit_array(&mut |_, name| {
                budget.step(depth)?;
                if entries
                    .member(&name.text(Error("INVALID_CONFIG_SCHEMA"))?)?
                    .is_none()
                {
                    return Err(Error("MISSING_CONFIG_FIELD"));
                }
                Ok(())
            })?;
        }
    } else if tag == "list" {
        let items = array(items.ok_or(Error("INVALID_VALUE"))?, Error("INVALID_VALUE"))?;
        items.visit_array(&mut |_, item| {
            check(
                item_schema.ok_or(Error("INVALID_CONFIG_SCHEMA"))?,
                item,
                final_value,
                budget,
                depth + 1,
            )
        })?;
    }
    Ok(())
}
fn pointer_parts(pointer: &str) -> Result<Vec<String>, Error> {
    if pointer.is_empty() {
        return Ok(vec![]);
    }
    if !pointer.starts_with('/') {
        return Err(Error("INVALID_CONFIG_POINTER"));
    }
    pointer[1..]
        .split('/')
        .map(|part| {
            let mut result = String::new();
            let mut chars = part.chars();
            while let Some(c) = chars.next() {
                if c == '~' {
                    result.push(match chars.next() {
                        Some('0') => '~',
                        Some('1') => '/',
                        _ => return Err(Error("INVALID_CONFIG_POINTER")),
                    });
                } else {
                    result.push(c);
                }
            }
            Ok(result)
        })
        .collect()
}
fn allowed(path: &str, allow: &[String]) -> bool {
    allow.iter().any(|prefix| {
        prefix.is_empty()
            || path == prefix
            || (path.starts_with(prefix) && path.as_bytes().get(prefix.len()) == Some(&b'/'))
    })
}
struct Resolver<'a> {
    budget: Budget,
    allow: &'a [String],
    origins: BTreeMap<String, Value>,
}
struct LayerOrigin<'a> {
    layer: Cow<'a, str>,
    source_id: Cow<'a, str>,
}
impl Resolver<'_> {
    fn merge(
        &mut self,
        current: &mut Value,
        incoming: FieldRead<'_>,
        path: &str,
        source_pointer: &str,
        layer: &LayerOrigin<'_>,
        depth: usize,
    ) -> Result<(), Error> {
        self.budget.step(depth)?;
        let (_, [tag, incoming_entries]) = incoming.members(["tag", "entries"])?;
        let entry_count = if flow_model::json::indexed_matches(tag, &json!("map"))? {
            match incoming_entries {
                Some(entries) => entries.object_len()?,
                None => None,
            }
        } else {
            None
        };
        let entries = incoming_entries.filter(|_| entry_count.is_some());
        let atomic = entry_count.is_none_or(|count| count == 0);
        if layer.layer == "invocation" && !path.is_empty() && atomic && !allowed(path, self.allow) {
            return Err(Error("FORBIDDEN_CONFIG_OVERRIDE"));
        }
        let origin = json!({"origin":{"layer":layer.layer,"source_id":layer.source_id,"pointer":source_pointer},
            "presence":if layer.layer=="engine" || layer.layer=="component"{"DEFAULTED"}else{"EXPLICIT"}});
        self.budget.reserve(&origin)?;
        if let Some(entries) = entries {
            if current["tag"] != "map" {
                self.origins.retain(|key, _| {
                    !(key == path
                        || (key.starts_with(path) && key.as_bytes().get(path.len()) == Some(&b'/')))
                });
                *current = json!({"tag":"map","entries":{}});
            }
            self.origins.insert(path.into(), origin);
            let target = current["entries"]
                .as_object_mut()
                .ok_or(Error("INVALID_VALUE"))?;
            entries.visit_object(&mut |key, item| {
                let child = self.budget.pointer(path, key)?;
                let pointer = self.budget.pointer(source_pointer, key)?;
                self.merge(
                    target.entry(key.to_owned()).or_insert(Value::Null),
                    item,
                    &child,
                    &pointer,
                    layer,
                    depth + 1,
                )
            })?;
        } else {
            self.budget.reserve_read(incoming)?;
            self.origins.retain(|key, _| {
                !(key == path
                    || (key.starts_with(path) && key.as_bytes().get(path.len()) == Some(&b'/')))
            });
            self.origins.insert(path.into(), origin);
            // All incoming layers passed full D03 validation before merge. This
            // is the original atomic clone gate, after reserve, not a request or
            // schema materialization path.
            *current = match incoming {
                FieldRead::Value(value) => value.clone(),
                FieldRead::Canonical(slice) => {
                    flow_model::json::parse(slice.bytes(), self.budget.limits)?
                }
            };
        }
        Ok(())
    }
    fn leaves(
        &mut self,
        schema: FieldRead<'_>,
        current: Option<&mut Value>,
        path: &str,
        result: &mut Map<String, Value>,
        depth: usize,
    ) -> Result<(), Error> {
        self.budget.step(depth)?;
        let Some(current) = current else {
            let record = json!({"presence":"ABSENT","origin":null});
            self.budget.reserve(&record)?;
            result.insert(path.into(), record);
            return Ok(());
        };
        let leaf = current["entries"]
            .as_object()
            .filter(|_| current["tag"] == "map")
            .is_none_or(|values| values.is_empty());
        if leaf && !path.is_empty() {
            let mut record = self
                .origins
                .remove(path)
                .ok_or(Error("INVALID_CONFIG_ORIGIN"))?;
            // Each leaf origin is used only here. Move both owned values into
            // the record so its original whole-record gate precedes the copy.
            record["value"] = std::mem::take(current);
            self.budget.reserve(&record)?;
            *current = record["value"].clone();
            result.insert(path.into(), record);
        }
        let is_map = current["tag"] == "map";
        let entries = current
            .get_mut("entries")
            .and_then(Value::as_object_mut)
            .filter(|_| is_map);
        if let Some(entries) = entries {
            props(schema)?.visit_object(&mut |key, child_schema| {
                let child = self.budget.pointer(path, key)?;
                self.leaves(
                    child_schema,
                    entries.get_mut(key),
                    &child,
                    result,
                    depth + 1,
                )
            })?;
        }
        Ok(())
    }
}

/// Resolve explicit nonsecret literal layers. No references are evaluated here.
pub fn resolve(request: &Value, limits: Limits, work: usize) -> Result<Value, Error> {
    resolve_read(FieldRead::Value(request), limits, work)
}

/// Resolve a structural read view with the same gates and CFG-1 occurrence
/// budget as [`resolve`]. Raw traversal rescans and decoded key scratch are real
/// additional work; this pure API does not establish a native aggregate bound.
pub fn resolve_read(request: FieldRead<'_>, limits: Limits, work: usize) -> Result<Value, Error> {
    limits.validate()?;
    request.canonical_bytes(limits)?;
    if work == 0 {
        return Err(Error("INVALID_LIMITS"));
    }
    let (root_len, [schema_version, schema, layers, overrides, default_origin]) =
        request.members([
            "schema_version",
            "schema",
            "layers",
            "invocation_overrides",
            "schema_defaults",
        ])?;
    root_len.ok_or(Error("INVALID_CONFIG_REQUEST"))?;
    if root_len != Some(4 + usize::from(default_origin.is_some()))
        || [schema_version, schema, layers, overrides]
            .iter()
            .any(Option::is_none)
    {
        return Err(Error("INVALID_FIELDS"));
    }
    if !flow_model::json::indexed_matches(schema_version, &json!(1))? {
        return Err(Error("UNSUPPORTED_FORMAT"));
    }
    let mut budget = Budget {
        limits,
        work,
        bytes: limits.bytes,
        schema_defaults: default_origin.is_some(),
    };
    let default_origin = if let Some(origin) = default_origin {
        let [layer, source_id, pointer] = closed_members(
            origin,
            ["layer", "source_id", "pointer"],
            Error("INVALID_SCHEMA_DEFAULT_ORIGIN"),
        )?;
        let layer = layer
            .ok_or(Error("INVALID_FIELDS"))?
            .text(Error("INVALID_SCHEMA_DEFAULT_ORIGIN"))?;
        if !["engine", "component"].contains(&layer.as_ref()) {
            return Err(Error("INVALID_SCHEMA_DEFAULT_ORIGIN"));
        }
        let source_id = source_id
            .ok_or(Error("INVALID_FIELDS"))?
            .text(Error("INVALID_SCHEMA_DEFAULT_ORIGIN"))?;
        if source_id.is_empty() {
            return Err(Error("INVALID_SCHEMA_DEFAULT_ORIGIN"));
        }
        let pointer = pointer
            .ok_or(Error("INVALID_FIELDS"))?
            .text(Error("INVALID_SCHEMA_DEFAULT_ORIGIN"))?;
        pointer_parts(&pointer)?;
        Some((LayerOrigin { layer, source_id }, pointer))
    } else {
        None
    };
    let schema = schema.ok_or(Error("INVALID_FIELDS"))?;
    schema_check(schema, &mut budget, 0)?;
    if !matches(schema, "type", &json!("object"))? {
        return Err(Error("INVALID_CONFIG_SCHEMA"));
    }
    let mut allow = Vec::new();
    let mut seen = BTreeSet::new();
    array(
        overrides.ok_or(Error("INVALID_FIELDS"))?,
        Error("INVALID_CONFIG_REQUEST"),
    )?
    .visit_array(&mut |_, pointer| {
        budget.step(0)?;
        let pointer = pointer.text(Error("INVALID_CONFIG_POINTER"))?;
        if !seen.insert(pointer.clone()) {
            return Err(Error("INVALID_CONFIG_POINTER"));
        }
        let mut selected_schema = schema;
        for key in pointer_parts(&pointer)? {
            budget.step(0)?;
            selected_schema = field(props(selected_schema)?, &key, Error("UNKNOWN_CONFIG_FIELD"))?;
        }
        allow.push(pointer.into_owned());
        Ok(())
    })?;
    let layers = layers.ok_or(Error("INVALID_FIELDS"))?;
    let layer_count = layers.array_len()?.ok_or(Error("INVALID_CONFIG_REQUEST"))?;
    if layer_count != LAYERS.len() {
        return Err(Error("INVALID_CONFIG_LAYER_ORDER"));
    }
    let mut resolver = Resolver {
        budget,
        allow: &allow,
        origins: BTreeMap::new(),
    };
    let mut effective = json!({"tag":"map","entries":{}});
    layers.visit_array(&mut |index, layer| {
        let [layer_name, source_id, pointer, values] = closed_members(layer, ["layer", "source_id", "pointer", "values"], Error("INVALID_CONFIG_REQUEST"))?;
        if !flow_model::json::indexed_matches(layer_name, &json!(LAYERS[index]))? {
            return Err(Error("INVALID_CONFIG_LAYER_ORDER"));
        }
        let source_id = source_id.ok_or(Error("INVALID_FIELDS"))?.text(Error("INVALID_CONFIG_ORIGIN"))?;
        if source_id.is_empty() {
            return Err(Error("INVALID_CONFIG_ORIGIN"));
        }
        let layer = LayerOrigin { layer: Cow::Borrowed(LAYERS[index]), source_id };
        let pointer = pointer.ok_or(Error("INVALID_FIELDS"))?.text(Error("INVALID_CONFIG_POINTER"))?;
        pointer_parts(&pointer)?;
        let values = values.ok_or(Error("INVALID_FIELDS"))?;
        value::validate_read(values, limits)?;
        if !matches(values, "tag", &json!("map"))? {
            return Err(Error("CONFIG_TYPE_MISMATCH"));
        }
        check(
            schema,
            values,
            false,
            &mut resolver.budget,
            0,
        )?;
        if let Some((origin, default_pointer)) = default_origin.as_ref().filter(|(origin, _)| origin.layer == layer.layer) {
            let (incoming, origins) = defaults::lower(
                schema,
                default_pointer,
                &mut resolver.budget,
            )?;
            resolver.merge(&mut effective, FieldRead::Value(&incoming), "", "", origin, 0)?;
            for (path, pointer) in origins {
                resolver.origins.insert(path, json!({"presence":"DEFAULTED","origin":{"layer":origin.layer,"source_id":origin.source_id,"pointer":pointer}}));
            }
        }
        resolver.merge(&mut effective, values, "", &pointer, &layer, 0)
    })?;
    check(
        schema,
        FieldRead::Value(&effective),
        true,
        &mut resolver.budget,
        0,
    )?;
    let mut leaves = Map::new();
    resolver.leaves(schema, Some(&mut effective), "", &mut leaves, 0)?;
    let presence: Map<String, Value> = leaves
        .iter()
        .map(|(path, record)| (path.clone(), record["presence"].clone()))
        .collect();
    let identity_payload = json!({"effective":effective,"presence":presence});
    resolver.budget.reserve(&identity_payload)?;
    let fingerprint = identity::content_id("fingerprint", &identity_payload, limits)?;
    let result = json!({"schema_version":1,"schema_profile":if default_origin.is_some(){"CFG1_STRUCTURAL_DEFAULTS_CANDIDATE"}else{"CFG1_STRUCTURAL_TYPES_CANDIDATE"},"effective":effective,"leaves":leaves,
        "identity_payload":identity_payload,"fingerprint_id":fingerprint,"origin_authority":"CALLER_SUPPLIED_NOT_REGISTERED","reference_binding":"NOT_RESOLVED"});
    identity::canonical(&result, limits)?;
    Ok(result)
}
