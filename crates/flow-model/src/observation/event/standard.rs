//! Pinned OpenLineage 2-0-2 envelope. Optional facet schemas are identifiers,
//! not fetch targets. Unknown content stays in the exact event/facet bytes.
use super::*;
use std::collections::BTreeSet;

pub const STANDARD_SCHEMA: &str = "https://openlineage.io/spec/2-0-2/OpenLineage.json";
const LIFECYCLE_SCHEMA: &str =
    "https://openlineage.io/spec/facets/1-0-0/LifecycleStateChangeDatasetFacet.json";

#[derive(Clone, Copy)]
pub(super) enum Family {
    Run,
    Job,
    Dataset,
}
impl Family {
    fn name(self) -> &'static str {
        match self {
            Self::Run => "RunEvent",
            Self::Job => "JobEvent",
            Self::Dataset => "DatasetEvent",
        }
    }
}

pub fn parse_standard<'a>(bytes: &'a [u8], b: &mut Budget) -> Result<ValidatedEvent<'a>, Error> {
    let root = syntax(bytes, b)?;
    let m = root.object()?;
    let family = match (
        m.contains_key("run"),
        m.contains_key("job"),
        m.contains_key("dataset"),
    ) {
        (true, true, false) => Family::Run,
        (false, true, false) => Family::Job,
        (false, false, true) => Family::Dataset,
        _ => return Err(Error("INVALID_OBSERVATION_EVENT")),
    };
    let schema = field(m, "schemaURL")?.text()?;
    if schema != STANDARD_SCHEMA
        && !schema
            .strip_prefix(STANDARD_SCHEMA)
            .and_then(|v| v.strip_prefix("#/$defs/"))
            .is_some_and(|name| name == family.name())
    {
        return Err(Error("UNSUPPORTED_OBSERVATION_EVENT"));
    }
    base(m)?;
    match family {
        Family::Run => {
            run(field(m, "run")?, false)?;
            if let Some(state) = m.get("eventType") {
                lifecycle(state)?;
            }
        }
        Family::Job | Family::Dataset if m.contains_key("eventType") => {
            return Err(Error("INVALID_OBSERVATION_EVENT"));
        }
        _ => {}
    }
    if let Some(job) = m.get("job") {
        entity(job, &["facets"])?;
    }
    if let Some(dataset) = m.get("dataset") {
        entity(dataset, &["facets"])?;
    }
    for (side, group) in [("inputs", "inputFacets"), ("outputs", "outputFacets")] {
        if let Some(items) = m.get(side) {
            if matches!(family, Family::Dataset) {
                return Err(Error("INVALID_OBSERVATION_EVENT"));
            }
            for dataset in array(items)? {
                entity(dataset, &["facets", group])?;
            }
        }
    }
    Ok(ValidatedEvent {
        bytes,
        root,
        family: Some(family),
    })
}

fn array(node: &Node) -> Result<&[Node], Error> {
    match node {
        Node::Array(items) => Ok(items),
        _ => Err(Error("INVALID_OBSERVATION_EVENT")),
    }
}

fn entity(node: &Node, groups: &[&str]) -> Result<(), Error> {
    let m = node.object()?;
    name(m)?;
    for group in ["facets", "inputFacets", "outputFacets"] {
        if let Some(v) = m.get(group) {
            if !groups.contains(&group) {
                return Err(Error("INVALID_OBSERVATION_EVENT"));
            }
            facets(v)?;
        }
    }
    Ok(())
}

fn name(m: &BTreeMap<String, Node>) -> Result<[&str; 2], Error> {
    Ok([field(m, "namespace")?.text()?, field(m, "name")?.text()?])
}

pub(super) fn summary(
    bytes: &[u8],
    m: &BTreeMap<String, Node>,
    family: Family,
    b: &mut Budget,
) -> Result<Value, Error> {
    let job = m.get("job").map(|n| name(n.object()?)).transpose()?;
    let run = m
        .get("run")
        .map(|n| field(n.object()?, "runId")?.text())
        .transpose()?
        .map(str::to_ascii_lowercase);
    let run = run.as_deref();
    let dataset = m.get("dataset").map(|n| name(n.object()?)).transpose()?;
    let event_type = m.get("eventType").map(Node::text).transpose()?;
    let mut facets = Vec::new();
    if let Some(n) = m.get("job") {
        // Job lineage on a RunEvent is run-observed, not a design-time update.
        collect(
            bytes,
            n,
            ("job", "facets", None),
            &object!([job, run]),
            family,
            &mut facets,
            b,
        )?;
    }
    if let Some(n) = m.get("run") {
        collect(
            bytes,
            n,
            ("run", "facets", None),
            &object!([job, run]),
            family,
            &mut facets,
            b,
        )?;
    }
    if let Some(n) = m.get("dataset") {
        collect(
            bytes,
            n,
            ("dataset", "facets", None),
            &object!(dataset),
            family,
            &mut facets,
            b,
        )?;
    }
    let mut sides = [Vec::new(), Vec::new()];
    for (i, (side, group)) in [("inputs", "inputFacets"), ("outputs", "outputFacets")]
        .into_iter()
        .enumerate()
    {
        if let Some(nodes) = m.get(side) {
            for (index, n) in array(nodes)?.iter().enumerate() {
                let id = name(n.object()?)?;
                sides[i].push(id);
                // Position and role remain distinct even for a prior target
                // repeated in both arrays or multiple entries on one side.
                let owner_bytes = job.map_or(0, |[namespace, name]| namespace.len() + name.len());
                b.bytes(owner_bytes, 2)?;
                b.memory(owner_bytes.checked_mul(8).ok_or(Error("RESOURCE_LIMIT"))?)?;
                let context = object!([job, run, id]);
                collect(
                    bytes,
                    n,
                    (side, "facets", Some(index)),
                    &context,
                    family,
                    &mut facets,
                    b,
                )?;
                collect(
                    bytes,
                    n,
                    (side, group, Some(index)),
                    &context,
                    family,
                    &mut facets,
                    b,
                )?;
            }
        }
    }
    let lineage = lineage_view(&facets, job, dataset, family);
    Ok(
        object!({"job":job,"run":run,"event_type":event_type,"facets":facets,
        "standard_event":{"family":family.name(),"event_type":event_type,"event_time":field(m,"eventTime")?.text()?,
            "producer":field(m,"producer")?.text()?,"schema_url":field(m,"schemaURL")?.text()?,
            "job":job,"run":run,"dataset":dataset,"inputs":sides[0],"outputs":sides[1],"lineage":lineage}}),
    )
}

fn collect(
    bytes: &[u8],
    node: &Node,
    scope: (&str, &str, Option<usize>),
    context: &Value,
    family: Family,
    out: &mut Vec<Value>,
    b: &mut Budget,
) -> Result<(), Error> {
    let (role, group, position) = scope;
    if let Some(map) = node.object()?.get(group) {
        let context_bytes = identity::canonical_size(context, b.limits)?;
        for (key, facet) in map.object()? {
            b.bytes(context_bytes, 2)?;
            b.memory(
                context_bytes
                    .checked_mul(8)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            let Node::Object(fields, span) = facet else {
                return Err(Error("INVALID_OBSERVATION_EVENT"));
            };
            let schema = field(fields, "_schemaURL")?.text()?;
            let producer = field(fields, "_producer")?.text()?;
            let raw = std::str::from_utf8(&bytes[span.clone()])
                .map_err(|_| Error("INVALID_OBSERVATION_EVENT"))?;
            let normalized = if matches!(family, Family::Run)
                && (role, group, key.as_str()) == ("outputs", "facets", "lifecycleStateChange")
                && matches!(
                    schema.strip_prefix(LIFECYCLE_SCHEMA),
                    Some("" | "#/$defs/LifecycleStateChangeDatasetFacet")
                ) {
                lifecycle_change(fields)?
            } else {
                normalize(role, group, key, schema, raw)
            };
            out.push(object!({"context":["openlineage",role,context],"group":group,"name":key,"schema_url":schema,
                "producer":producer,"position":position.map(|i|i.to_string()),"raw":raw,"support":if normalized.is_some(){"NORMALIZED"}else{"UNKNOWN"},"normalized":normalized}));
        }
    }
    Ok(())
}

fn lifecycle_change(fields: &BTreeMap<String, Node>) -> Result<Option<Value>, Error> {
    const KIND: &str = "dataset_lifecycle";
    match fields.get("_deleted") {
        Some(Node::Bool(true)) => return Ok(Some(object!({"kind":KIND,"deleted":true}))),
        None | Some(Node::Bool(false)) => {}
        Some(_) => return Err(Error("INVALID_OBSERVATION_EVENT")),
    }
    let change = field(fields, "lifecycleStateChange")?.text()?;
    let previous = fields
        .get("previousIdentifier")
        .map(|node| name(node.object()?))
        .transpose()?;
    match (change, previous) {
        ("RENAME", Some([namespace, name])) => Ok(Some(object!({"kind":KIND,
            "body":{"lifecycleStateChange":change,"previousIdentifier":{"namespace":namespace,"name":name}}}))),
        ("RENAME" | "ALTER" | "CREATE" | "DROP" | "OVERWRITE" | "TRUNCATE", _) => Ok(None),
        _ => Err(Error("INVALID_OBSERVATION_EVENT")),
    }
}

fn normalize(role: &str, group: &str, key: &str, schema: &str, raw: &str) -> Option<Value> {
    let short = schema
        .strip_prefix("https://openlineage.io/spec/facets/")
        .or_else(|| (schema == "urn:rustflow:openlineage:transform:1").then_some(schema))?;
    let (kind, members): (_, &[&str]) = match (role, group, key, short) {
        (
            "job",
            "facets",
            "sql",
            "1-0-0/SQLJobFacet.json#/$defs/SQLJobFacet"
            | "1-1-0/SQLJobFacet.json#/$defs/SQLJobFacet",
        ) => ("sql", &["query", "dialect"]),
        (
            "dataset" | "inputs" | "outputs",
            "facets",
            "schema",
            "1-1-1/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet"
            | "1-2-0/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet",
        ) => ("schema", &["fields"]),
        (
            "dataset" | "inputs" | "outputs",
            "facets",
            "version",
            "1-0-0/DatasetVersionDatasetFacet.json#/$defs/DatasetVersionDatasetFacet",
        ) => ("dataset_version", &["datasetVersion"]),
        ("job", "facets", "lineage", "1-0-0/LineageFacet.json#/$defs/LineageJobFacet") => {
            ("job_lineage", &["entries"])
        }
        ("dataset", "facets", "lineage", "1-0-0/LineageFacet.json#/$defs/LineageDatasetFacet") => {
            ("dataset_lineage", &["inputs", "fields"])
        }
        (
            "dataset" | "outputs",
            "facets",
            "columnLineage",
            "1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet",
        ) => ("column_lineage", &["fields", "dataset"]),
        (
            "inputs",
            "inputFacets",
            "subset",
            "1-1-0/BaseSubsetDatasetFacet.json#/$defs/InputSubsetDatasetFacet",
        ) => ("input_subset", &["inputCondition"]),
        (
            "outputs",
            "outputFacets",
            "subset",
            "1-1-0/BaseSubsetDatasetFacet.json#/$defs/OutputSubsetDatasetFacet",
        ) => ("output_subset", &["outputCondition"]),
        ("job", "facets", "rustflow_transform", "urn:rustflow:openlineage:transform:1") => (
            "merge_summary",
            &[
                "operation",
                "matchPredicate",
                "matchKeys",
                "branches",
                "captureMethod",
            ],
        ),
        _ => return None,
    };
    let mut v: Value = serde_json::from_str(raw).ok()?;
    let fields = v.as_object_mut()?;
    if fields.get("_deleted").is_some_and(|v| !v.is_boolean()) {
        return None;
    }
    if fields.get("_deleted") == Some(&Value::Bool(true)) {
        return Some(object!({"kind":kind,"deleted":true}));
    }
    // Advertise normalization only when the interpreted members have the
    // expected shape. Opaque extension data stays solely in the exact raw slice.
    let shaped = match kind {
        "sql" => {
            fields.get("query").is_some_and(Value::is_string)
                && fields.get("dialect").is_none_or(Value::is_string)
        }
        "schema" => fields
            .get("fields")
            .is_some_and(|v| v.as_array().is_some_and(|a| a.iter().all(schema_field))),
        "dataset_version" => fields.get("datasetVersion").is_some_and(Value::is_string),
        "job_lineage" => fields
            .get("entries")
            .and_then(Value::as_array)
            .is_some_and(|entries| {
                entries.iter().all(|v| {
                    lineage_entity(v, true) && lineage_body(v.get("inputs"), v.get("fields"))
                })
            }),
        "dataset_lineage" => lineage_body(fields.get("inputs"), fields.get("fields")),
        "column_lineage" => {
            fields
                .get("fields")
                .and_then(Value::as_object)
                .is_some_and(|m| {
                    m.values()
                        .all(|v| valid_inputs(&v["inputFields"], column_input))
                })
                && fields
                    .get("dataset")
                    .is_none_or(|v| valid_inputs(v, column_input))
        }
        "input_subset" => fields.get("inputCondition").is_some_and(subset),
        "output_subset" => fields.get("outputCondition").is_some_and(subset),
        "merge_summary" => {
            fields.get("operation").and_then(Value::as_str) == Some("MERGE")
                && fields.get("matchPredicate").is_some_and(Value::is_string)
                && fields
                    .get("captureMethod")
                    .and_then(Value::as_str)
                    .is_some_and(|v| ["declared", "parsed", "observed"].contains(&v))
                && fields
                    .get("branches")
                    .and_then(Value::as_array)
                    .is_some_and(|branches| {
                        !branches.is_empty()
                            && branches.iter().all(|branch| {
                                branch["when"].is_string()
                                    && branch["action"].is_string()
                                    && branch.get("predicate").is_none_or(Value::is_string)
                                    && branch.get("assignments").is_none_or(|v| {
                                        v.as_object()
                                            .is_some_and(|m| m.values().all(Value::is_string))
                                    })
                            })
                    })
        }
        _ => false,
    };
    if !shaped {
        return None;
    }
    fields.retain(|k, _| members.contains(&k.as_str()));
    if contains_number(&v) {
        // Don't expose coerced floating-point or unsupported numeric metadata.
        return None;
    }
    Some(object!({"kind":kind,"body":v}))
}

fn contains_number(value: &Value) -> bool {
    match value {
        Value::Number(v) => v
            .as_i64()
            .is_none_or(|v| v.unsigned_abs() > 9_007_199_254_740_991),
        Value::Array(v) => v.iter().any(contains_number),
        Value::Object(v) => v.values().any(contains_number),
        _ => false,
    }
}

fn schema_field(v: &Value) -> bool {
    v["name"].is_string()
        && v.get("type").is_none_or(Value::is_string)
        && v.get("fields")
            .is_none_or(|v| v.as_array().is_some_and(|a| a.iter().all(schema_field)))
}

fn valid_inputs(v: &Value, valid: impl Fn(&Value) -> bool) -> bool {
    v.as_array().is_some_and(|a| a.iter().all(valid))
}

fn lineage_entity(v: &Value, target: bool) -> bool {
    let named = v["namespace"].is_string() && v["name"].is_string();
    match v["type"].as_str() {
        Some("JOB") => {
            (named || (v.get("namespace").is_none() && v.get("name").is_none()))
                && (!target || v.get("fields").is_none())
        }
        Some("DATASET") => named,
        _ => false,
    }
}

fn lineage_body(inputs: Option<&Value>, fields: Option<&Value>) -> bool {
    let input = |v: &Value| lineage_entity(v, false) && transformations(v);
    inputs.is_none_or(|v| valid_inputs(v, input))
        && fields.is_none_or(|v| {
            v.as_object()
                .is_some_and(|m| m.values().all(|v| valid_inputs(&v["inputs"], input)))
        })
}

fn subset(v: &Value) -> bool {
    match v["type"].as_str() {
        Some("location") => valid_inputs(&v["locations"], Value::is_string),
        Some("partition") => valid_inputs(&v["partitions"], |p| p["dimensions"].is_object()),
        Some("compare") => {
            v["comparison"].is_string() && v["left"].is_object() && v["right"].is_object()
        }
        Some("binary") => v["operator"].is_string() && subset(&v["left"]) && subset(&v["right"]),
        _ => false,
    }
}

fn column_input(v: &Value) -> bool {
    ["namespace", "name", "field"]
        .iter()
        .all(|k| v[*k].is_string())
        && transformations(v)
}

fn transformations(v: &Value) -> bool {
    v.get("transformations")
        .is_none_or(|v| valid_inputs(v, |v| v["type"].is_string()))
}

fn lineage_view(
    facets: &[Value],
    job: Option<[&str; 2]>,
    dataset: Option<[&str; 2]>,
    family: Family,
) -> Value {
    let mut explicit = Vec::new();
    let mut columns = Vec::new();
    let mut unknown_explicit = false;
    for facet in facets {
        let normalized = &facet["normalized"];
        let body = &normalized["body"];
        match normalized["kind"].as_str() {
            Some("job_lineage") => {
                if let Some(entries) = body["entries"].as_array() {
                    explicit.extend(entries.iter().cloned());
                }
            }
            Some("dataset_lineage") if body.is_object() => {
                if let Some([namespace, name]) = dataset {
                    let mut entry = body.clone();
                    entry["type"] = object!("DATASET");
                    entry["namespace"] = object!(namespace);
                    entry["name"] = object!(name);
                    explicit.push(entry);
                }
            }
            Some("column_lineage") if body.is_object() => {
                let target = if let Some(id) = dataset {
                    object!(id)
                } else {
                    facet["context"][2][2].clone()
                };
                columns.push((target, body));
            }
            _ => {
                unknown_explicit |= facet["name"] == "lineage"
                    && ["dataset", "job"]
                        .iter()
                        .any(|role| facet["context"][1] == *role)
            }
        }
    }
    let targets: BTreeSet<_> = explicit
        .iter()
        .filter(|v| v["type"] == "DATASET")
        .filter_map(|v| Some((v["namespace"].as_str()?, v["name"].as_str()?)))
        .collect();
    let legacy: Vec<_> = columns
        .into_iter()
        .map(|(id, body)| {
            let suppressed = id[0]
                .as_str()
                .zip(id[1].as_str())
                .is_some_and(|id| targets.contains(&id));
            let effective = if suppressed {
                Some(false)
            } else if unknown_explicit {
                None
            } else {
                Some(true)
            };
            object!({"dataset":id,"body":body,"effective":effective})
        })
        .collect();
    object!({"entity_scope":job,"kind":match family {Family::Run=>"observed",Family::Job=>"declared",Family::Dataset=>"structural"},
        "explicit":explicit,"legacy_columns":legacy})
}
