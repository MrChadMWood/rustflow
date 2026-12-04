//! Captured Blueprint field and declaration geometry. Diagnostics never authorize construction.
use flow_frontends::document::{Kind, Node};
use flow_model::{
    Error, identity,
    profile::OperationalProfile,
    source::{self, CapturedSource},
    value::exact_fields,
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeSet;

#[path = "generated_predecessor_diagnostic.rs"]
mod predecessor;

const INVALID: Error = Error("INVALID_BLUEPRINT_DIAGNOSTIC");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Target {
    coordinate: String,
    field: String,
}

fn select<'a>(root: &'a Node, pointer: &str, work: &mut usize) -> Result<&'a Node, Error> {
    let mut node = root;
    for segment in pointer.strip_prefix('/').ok_or(INVALID)?.split('/') {
        *work = work.checked_sub(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let key = segment.replace("~1", "/").replace("~0", "~");
        if key.replace('~', "~0").replace('/', "~1") != segment {
            return Err(INVALID);
        }
        node = match &node.kind {
            Kind::Map(entries) => &entries.get(&key).ok_or(INVALID)?.node,
            Kind::List(entries) => entries
                .get(key.parse::<usize>().map_err(|_| INVALID)?)
                .ok_or(INVALID)?,
            _ => return Err(INVALID),
        };
    }
    Ok(node)
}

pub fn validate(
    code: Error,
    diagnostic: &Value,
    capture: &CapturedSource,
    profile: &OperationalProfile,
) -> Result<(Option<Value>, Vec<CapturedSource>), Error> {
    if diagnostic["kind"] == "GENERATED_PREDECESSOR_CONFLICT_V1" {
        return predecessor::validate(code, diagnostic, capture, profile);
    }
    exact_fields(
        diagnostic.as_object().ok_or(INVALID)?,
        &["kind", "origin", "instantiations", "site"],
    )?;
    if diagnostic["kind"] != "BLUEPRINT_EXPANSION_ERROR_V1"
        || !flow_model::blueprint::AUTHORING_ERRORS.contains(&code.0)
    {
        return Err(INVALID);
    }
    identity::canonical(diagnostic, profile.limits)?;
    let origin: Target =
        serde_json::from_value(diagnostic["origin"].clone()).map_err(|_| INVALID)?;
    let sites: Vec<Target> =
        serde_json::from_value(diagnostic["instantiations"].clone()).map_err(|_| INVALID)?;
    if sites.len() >= profile.limit("blueprint_depth")? || sites.len() + 2 > profile.query_rows {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let source_text = std::str::from_utf8(capture.bytes()).map_err(|_| INVALID)?;
    let (manifests, project) = flow_model::blueprint::registry(source_text, profile.limits)?;
    let policy = capture.record()["payload"]["capture_policy_id"]
        .as_str()
        .ok_or(INVALID)?;
    let sources = flow_model::prepared_project::source_records(&project, policy, profile.limits)?;
    let (registry_text, registry_record) = sources
        .iter()
        .find(|(_, record)| record["payload"]["language"] == "json")
        .ok_or(INVALID)?;
    let parser = flow_frontends::Limits {
        bytes: profile.limit("source_bytes")?,
        depth: profile.limit("source_depth")?,
        events: profile.limit("source_tokens")?,
        key_bytes: profile.limit("map_key_bytes")?,
        scalar_bytes: profile.limit("inline_value_bytes")?,
        work: profile.limit("parser_work")?,
    };
    // The shared YAML-1 document parser requires a mapping root. Wrap the JSON
    // array without rewriting any original bytes, then remove this exact prefix
    // from geometry before the native captured-source span check.
    let prefix = "{\"registry\":";
    if registry_text
        .len()
        .checked_add(prefix.len() + 1)
        .is_none_or(|size| size > parser.bytes)
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let wrapped = format!("{prefix}{registry_text}}}");
    let (tree, budget, _) = flow_frontends::document::construct_admitted(
        &wrapped,
        parser,
        profile.limits.integer_digits,
        profile.limits.bytes,
        profile.limits.nodes,
    )
    .map_err(|error| Error(error.code))?;
    let mut work = budget.remaining.min(profile.limit("blueprint_work")?);
    let mut spans = Vec::new();
    let mut current = origin.coordinate.clone();
    for (index, target) in std::iter::once(&origin).chain(sites.iter()).enumerate() {
        if !target.field.starts_with("/builder/") || target.field.len() > 1024 {
            return Err(INVALID);
        }
        let manifest_index = manifests
            .iter()
            .position(|manifest| manifest.coordinate() == target.coordinate)
            .ok_or(INVALID)?;
        let pointer = format!("/{manifest_index}{}", target.field);
        let node = select(&tree, &format!("/registry{pointer}"), &mut work)?;
        if index > 0 {
            if !matches!(&node.kind, Kind::Scalar(flow_frontends::typed_scalar::Scalar::Text(value)) if value == &current)
            {
                return Err(INVALID);
            }
            current = target.coordinate.clone();
        }
        let at = node.origin.as_ref().ok_or(INVALID)?;
        let start = at
            .start
            .ok_or(INVALID)?
            .checked_sub(prefix.len())
            .ok_or(INVALID)?;
        let end = at
            .end
            .ok_or(INVALID)?
            .checked_sub(prefix.len())
            .ok_or(INVALID)?;
        let column = if at.line == 1 {
            at.column.checked_sub(prefix.len()).ok_or(INVALID)?
        } else {
            at.column
        };
        let span = json!({"source_id":registry_record["record_id"], "byte_start":start.to_string(),
            "byte_end":end.to_string(), "line":at.line.to_string(), "column":column.to_string(), "expansion_sites":[]});
        spans.push((
            span,
            if index == 0 { "ERROR" } else { "INSTANTIATION" },
            pointer,
        ));
    }
    spans.push((diagnostic["site"].clone(), "INSTANTIATION", String::new()));
    let root_id = capture.record()["record_id"].as_str().ok_or(INVALID)?;
    let mut additional = BTreeSet::new();
    for (span, _, _) in &spans {
        let id = span["source_id"].as_str().ok_or(INVALID)?;
        if id != root_id {
            additional.insert(id);
        }
    }
    let ids: Vec<_> = std::iter::once(root_id).chain(additional).collect();
    let payload = json!({"source_snapshot_ids":ids, "entries":spans.iter().map(|(span, _, pointer)|
        json!({"semantic_pointer":pointer, "span":span})).collect::<Vec<_>>()});
    let mapping = json!({"schema_version":1,"record_type":"source_map", "record_id":identity::content_id("source_map", &payload, profile.limits)?, "payload":payload});
    let modules = flow_model::prepared_project::map_captures(
        capture,
        &mapping,
        profile.limits,
        profile.limit("source_bytes")?,
    )?;
    let captures: Vec<_> = std::iter::once(capture).chain(modules.iter()).collect();
    source::validate_precise_map_refs(
        &mapping,
        &captures,
        profile.limits,
        profile.limit("source_bytes")?,
    )?;
    let mut public = Vec::new();
    for (span, role, pointer) in spans {
        let selected = captures
            .iter()
            .find(|candidate| candidate.record()["record_id"] == span["source_id"])
            .ok_or(INVALID)?;
        let number =
            |field: &str| flow_model::worker::unsigned(span[field].as_str().ok_or(INVALID)?);
        let path = match selected.record()["payload"]["language"].as_str() {
            Some("json") => flow_model::blueprint::REGISTRY_RESOURCE,
            Some("yaml") => flow_model::prepared_project::YAML_SOURCE_PATH,
            _ => "",
        };
        public.push(json!({"role":role, "source_id":span["source_id"], "source_path":path,
            "source_sha256":selected.record()["payload"]["original_digest"], "start_byte":number("byte_start")?,
            "end_byte":number("byte_end")?, "line":number("line")?, "column":number("column")?,
            "coverage":"CAPTURED_FIELD_OR_CALL_RANGE", "pointer":pointer}));
    }
    let report = json!({"code":code.0, "source_spans":public, "cause_codes":[], "details":{
        "diagnostic_status":"AVAILABLE", "source_location_status":"PRESENT", "blueprint_coordinate":origin.coordinate,
        "blueprint_diagnostic":diagnostic,
        "source_path":"", "source_id":capture.record()["record_id"], "source_sha256":capture.record()["payload"]["original_digest"]}});
    if identity::canonical(&report, profile.limits)?.len() > profile.query_bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok((Some(report), modules))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[ignore = "requires actual native rejection capture and diagnostic fixture"]
    fn captured_blueprint_diagnostic_forgery_controls() {
        let fixture: Value = serde_json::from_slice(
            &std::fs::read(std::env::var("RUSTFLOW_BLUEPRINT_DIAGNOSTIC_FIXTURE").unwrap())
                .unwrap(),
        )
        .unwrap();
        let mut profile = flow_model::profile::parse(
            &std::fs::read(std::env::var("RUSTFLOW_BLUEPRINT_PERMISSION_PROFILE").unwrap())
                .unwrap(),
            true,
        )
        .unwrap();
        let capture = CapturedSource::from_retained(
            fixture["record"].clone(),
            fixture["source"].as_str().unwrap().as_bytes().to_vec(),
            profile.limits,
            profile.limit("source_bytes").unwrap(),
        )
        .unwrap();
        let code = Error("BLUEPRINT_CONFIG_MISSING");
        let diagnostic = &fixture["diagnostic"];
        validate(code, diagnostic, &capture, &profile).unwrap();
        for (pointer, replacement) in [
            (
                "/origin/field",
                json!("/builder/tasks/999/bindings/x/config"),
            ),
            ("/origin/field", json!("/builder/../../outside")),
            ("/origin/field", json!("/builder/tasks/~2/config")),
            ("/origin/coordinate", json!("outside.missing@v1")),
            ("/instantiations/0/coordinate", json!("local.four@v1")),
            ("/instantiations/0/field", json!("/builder/tasks/0/config")),
            ("/site/source_id", json!("source_snapshot:sha256:invalid")),
            ("/site/byte_end", json!("18446744073709551615")),
            ("/site/byte_start", json!("18446744073709551615")),
            ("/site/line", json!("999999")),
        ] {
            let mut forged = diagnostic.clone();
            *forged.pointer_mut(pointer).unwrap() = replacement;
            assert!(
                validate(code, &forged, &capture, &profile).is_err(),
                "{pointer}"
            );
        }
        for pointer in ["", "/origin", "/site", "/instantiations/0"] {
            let mut forged = diagnostic.clone();
            forged
                .pointer_mut(pointer)
                .unwrap()
                .as_object_mut()
                .unwrap()
                .insert("unknown".into(), json!(true));
            assert!(
                validate(code, &forged, &capture, &profile).is_err(),
                "{pointer}"
            );
        }
        profile.query_rows = 1;
        assert!(matches!(
            validate(code, diagnostic, &capture, &profile),
            Err(Error("RESOURCE_LIMIT"))
        ));
        // Same omission fallback used by the runtime after diagnostic exhaustion.
        let (omitted, captures) = crate::authoring_diagnostic::validate_prepared(
            code,
            &Value::Null,
            &json!(true),
            &capture,
            &profile,
        )
        .unwrap();
        let omitted = omitted.unwrap();
        assert_eq!(omitted["code"], code.0);
        assert_eq!(omitted["source_spans"], json!([]));
        assert_eq!(omitted["cause_codes"], json!(["DIAGNOSTIC_RESOURCE_LIMIT"]));
        assert!(captures.is_empty());
    }
}
