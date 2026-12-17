//! The owner-selected view of a single exact transform event. Raw facets and
//! unrecognized properties are never copied into this publication shape.
use super::*;

const UNAVAILABLE: Error = Error("OBSERVATION_TRANSFORM_UNAVAILABLE");

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransformSelection {
    pub turn_intent: String,
    pub turn_record_id: String,
    pub occurrence: String,
    pub payload_digest: String,
    pub target: [String; 2],
}

pub(super) fn bounded_text(value: &str, max: usize) -> Result<&str, Error> {
    if value.trim().is_empty() || value.len() > max {
        return Err(UNAVAILABLE);
    }
    Ok(value)
}

fn bounded(value: &Value, max: usize) -> Result<&str, Error> {
    bounded_text(value.as_str().ok_or(UNAVAILABLE)?, max)
}

fn optional(value: &Value, max: usize) -> Result<Option<&str>, Error> {
    (!value.is_null()).then(|| bounded(value, max)).transpose()
}

fn body<'a>(facet: &'a Value, kind: &str) -> Result<&'a Value, Error> {
    let normalized = &facet["normalized"];
    if normalized["kind"] != kind || !normalized["body"].is_object() {
        return Err(UNAVAILABLE);
    }
    Ok(&normalized["body"])
}

fn unique<'a>(
    facets: &'a [Value],
    mut predicate: impl FnMut(&Value) -> bool,
) -> Result<Option<&'a Value>, Error> {
    let mut matches = facets.iter().filter(|facet| predicate(facet));
    let first = matches.next();
    if matches.next().is_some() {
        return Err(UNAVAILABLE);
    }
    Ok(first)
}

fn branch_summary(facet: &Value) -> Result<Value, Error> {
    let v = body(facet, "merge_summary")?;
    let mut branches = Vec::new();
    for branch in v["branches"]
        .as_array()
        .filter(|a| a.len() <= 8)
        .ok_or(UNAVAILABLE)?
    {
        let mut assignments = Vec::new();
        if let Some(fields) = branch["assignments"].as_object() {
            if fields.len() > 16 {
                return Err(UNAVAILABLE);
            }
            for (name, expression) in fields {
                assignments.push(object!([
                    bounded_text(name, 256)?,
                    bounded(expression, 1024)?
                ]));
            }
        }
        branches.push(object!({
            "when":bounded(&branch["when"], 256)?,"action":bounded(&branch["action"], 256)?,
            "predicate":optional(&branch["predicate"], 1024)?,"assignments":assignments
        }));
    }
    Ok(
        object!({"operation":"MERGE","match_predicate":bounded(&v["matchPredicate"], 1024)?,
        "capture_method":bounded(&v["captureMethod"], 32)?,"branches":branches}),
    )
}

pub fn transform_metadata(
    summary: &Value,
    selection: &TransformSelection,
    b: &mut Budget,
) -> Result<Value, Error> {
    let event = &summary["standard_event"];
    if event["family"] != "RunEvent" {
        return Err(UNAVAILABLE);
    }
    let target = object!(selection.target);
    let facets = summary["facets"].as_array().ok_or(UNAVAILABLE)?;
    let job = |name: &str| {
        unique(facets, |f| {
            f["context"][1] == "job" && f["group"] == "facets" && f["name"] == name
        })
    };
    let sql = body(job("sql")?.ok_or(UNAVAILABLE)?, "sql")?;
    let version = |side: &str| -> Result<&str, Error> {
        let datasets = event[side].as_array().ok_or(UNAVAILABLE)?;
        if datasets
            .iter()
            .filter(|dataset| **dataset == target)
            .count()
            != 1
        {
            return Err(UNAVAILABLE);
        }
        let facet = unique(facets, |f| {
            f["context"][1] == side
                && f["context"][2][2] == target
                && f["group"] == "facets"
                && f["name"] == "version"
        })?
        .ok_or(UNAVAILABLE)?;
        bounded(&body(facet, "dataset_version")?["datasetVersion"], 256)
    };
    let mut remaining = 32;
    let mut edges = Vec::new();
    for edge in super::lineage_read::event_edges(event, &mut remaining, true, b)? {
        let to = &edge["to"];
        if to["kind"] != "DATASET" || to["namespace"] != target[0] || to["name"] != target[1] {
            continue;
        }
        let from = &edge["from"];
        edges.push(object!({
            "from":[bounded(&from["kind"], 16)?, bounded(&from["namespace"], 256)?,
                bounded(&from["name"], 256)?, optional(&from["field"], 256)?],
            "to_field":optional(&to["field"], 256)?,"relation":edge["relation"],
            "evidence":edge["evidence"],"subtypes":edge["subtypes"]
        }));
    }
    if edges.is_empty() {
        return Err(UNAVAILABLE);
    }
    let value = object!({
        "event_time":bounded(&event["event_time"], 64)?,
        "sql":{"query":bounded(&sql["query"], 4096)?,"dialect":optional(&sql["dialect"], 128)?},
        "before":version("inputs")?,"after":version("outputs")?,
        "edges":edges,"merge":job("rustflow_transform")?.map(branch_summary).transpose()?
    });
    if identity::canonical_size(&value, b.limits)? > 16 * 1024 {
        return Err(UNAVAILABLE);
    }
    Ok(value)
}
