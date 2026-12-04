//! Bounded diagnostic geometry, never authoring success or execution authority.
use flow_model::{
    Error, identity,
    profile::OperationalProfile,
    source::{self, CapturedSource},
    value::exact_fields,
    worker,
};
use serde_json::{Value, json};

pub fn rejection_code(code: &str) -> Option<Error> {
    if let Some(code) = flow_model::blueprint::AUTHORING_ERRORS
        .iter()
        .find(|known| **known == code)
    {
        return Some(Error(code));
    }
    Some(Error(match code {
        "UNSUPPORTED_PYTHON_CALLABLE" => "UNSUPPORTED_PYTHON_CALLABLE",
        "UNSUPPORTED_AUTHORING_CODEC" => "UNSUPPORTED_AUTHORING_CODEC",
        "AUTHORING_RESOURCE_LIMIT" => "RESOURCE_LIMIT",
        "INVALID_AUTHORING_DEFINITION" => "INVALID_AUTHORING_DEFINITION",
        "DUPLICATE_ASSET_DECLARATION" => "DUPLICATE_ASSET_DECLARATION",
        _ => return None,
    }))
}

pub fn public_code(code: &str) -> Option<Error> {
    if code == "REGISTERED_ASSET_BINDING_NOT_FOUND" {
        return Some(Error("REGISTERED_ASSET_BINDING_NOT_FOUND"));
    }
    if code == "REGISTERED_ASSET_TARGET_MISMATCH" {
        return Some(Error("REGISTERED_ASSET_TARGET_MISMATCH"));
    }
    if code == "INVALID_ASSET_GRAPH_CYCLE" {
        return Some(Error("INVALID_ASSET_GRAPH_CYCLE"));
    }
    if matches!(code, "RESOURCE_LIMIT" | "GRAPH_CYCLE") {
        return Some(Error(if code == "GRAPH_CYCLE" {
            "GRAPH_CYCLE"
        } else {
            "RESOURCE_LIMIT"
        }));
    }
    rejection_code(code).filter(|error| error.0 == code)
}

/// Classify only a result of native Definition validation. Unknown fields are
/// an invalid authoring definition, not a worker protocol response. Reuse the
/// existing terminal report code so retained readers need no new error grammar.
pub fn native_rejection_code(error: Error) -> Option<Error> {
    if error == Error("INVALID_FIELDS") {
        Some(Error("INVALID_AUTHORING_DEFINITION"))
    } else {
        public_code(error.0)
    }
}

pub fn validate(
    code: Error,
    diagnostic: &Value,
    omitted: &Value,
    capture: &CapturedSource,
    profile: &OperationalProfile,
) -> Result<Option<Value>, Error> {
    validate_prepared(code, diagnostic, omitted, capture, profile).map(|result| result.0)
}

fn diagnostic_task_path<'a>(
    value: &'a Value,
    profile: &OperationalProfile,
) -> Result<&'a str, Error> {
    let path = value
        .as_str()
        .filter(|path| path.len() <= 1024 && path.is_ascii())
        .ok_or(Error("INVALID_BUILDER_PROPOSAL"))?;
    for segment in path.split('/') {
        if identity::normalized_identifiers(&[segment.into()], profile.limits)?[0] != segment {
            return Err(Error("INVALID_BUILDER_PROPOSAL"));
        }
    }
    Ok(path)
}

/// Module bytes are derived from the retained root, never supplied by the worker.
/// The caller may persist these captures only after normal builder quiescence.
pub fn validate_prepared(
    code: Error,
    diagnostic: &Value,
    omitted: &Value,
    capture: &CapturedSource,
    profile: &OperationalProfile,
) -> Result<(Option<Value>, Vec<CapturedSource>), Error> {
    let omitted = omitted.as_bool().ok_or(Error("INVALID_BUILDER_PROPOSAL"))?;
    if omitted && !diagnostic.is_null() {
        return Err(Error("INVALID_BUILDER_PROPOSAL"));
    }
    if diagnostic.is_null() && !omitted {
        return Ok((None, Vec::new()));
    }
    let mut output = json!({"code":code.0,"source_spans":[],"cause_codes":[],"details":{
        "source_path":"","source_sha256":capture.record()["payload"]["original_digest"],"source_id":capture.record()["record_id"],
        "diagnostic_status":"AVAILABLE","source_location_status":"PRESENT"}});
    if omitted {
        omit(&mut output);
        return Ok((Some(output), Vec::new()));
    }
    if matches!(
        diagnostic["kind"].as_str(),
        Some("BLUEPRINT_EXPANSION_ERROR_V1" | "GENERATED_PREDECESSOR_CONFLICT_V1")
    ) {
        return crate::blueprint::validate_diagnostic(code, diagnostic, capture, profile);
    }
    let fields = diagnostic
        .as_object()
        .ok_or(Error("INVALID_BUILDER_PROPOSAL"))?;
    let path = diagnostic_task_path(&diagnostic["task_path"], profile)?;
    match (code.0, diagnostic["kind"].as_str()) {
        ("INVALID_AUTHORING_DEFINITION", Some("DUPLICATE_TASK_PATH")) => {
            exact_fields(fields, &["kind", "task_path", "primary", "first"])?;
        }
        ("DUPLICATE_ASSET_DECLARATION", Some("DUPLICATE_ASSET_PRODUCER")) => {
            exact_fields(
                fields,
                &[
                    "kind",
                    "task_path",
                    "related_task_path",
                    "asset_key",
                    "primary",
                    "first",
                ],
            )?;
            let first_path = diagnostic_task_path(&diagnostic["related_task_path"], profile)?;
            if first_path == path {
                return Err(Error("INVALID_BUILDER_PROPOSAL"));
            }
            let key: flow_model::asset::AssetKey =
                serde_json::from_value(diagnostic["asset_key"].clone())
                    .map_err(|_| Error("INVALID_BUILDER_PROPOSAL"))?;
            flow_model::asset_graph::key_id(&key, profile.limits)?;
            output["details"]["asset_key"] = diagnostic["asset_key"].clone();
            output["details"]["related_task_path"] = first_path.into();
        }
        _ => {
            return Err(Error("INVALID_BUILDER_PROPOSAL"));
        }
    }
    let mut ids = vec![capture.record()["record_id"].clone()];
    for key in ["primary", "first"] {
        let span = &diagnostic[key];
        exact_fields(
            span.as_object().ok_or(Error("INVALID_SOURCE_SPAN"))?,
            &[
                "source_id",
                "byte_start",
                "byte_end",
                "line",
                "column",
                "expansion_sites",
            ],
        )?;
        if span["expansion_sites"] != json!([]) {
            return Err(Error("INVALID_BUILDER_PROPOSAL"));
        }
        for field in ["byte_start", "byte_end", "line", "column"] {
            worker::unsigned(span[field].as_str().ok_or(Error("INVALID_SOURCE_SPAN"))?)?;
        }
        let id = diagnostic[key]["source_id"]
            .as_str()
            .ok_or(Error("INVALID_SOURCE_SPAN"))?;
        if !id
            .strip_prefix("source_snapshot:sha256:")
            .is_some_and(|digest| {
                digest.len() == 64
                    && digest
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            })
        {
            return Err(Error("INVALID_SOURCE_REFERENCE"));
        }
        if !ids.iter().any(|known| known == id) {
            ids.push(id.into());
        }
    }
    if ids.len() > profile.query_rows {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let payload = json!({"source_snapshot_ids":ids,"entries":[
        {"semantic_pointer":"","span":diagnostic["primary"]},{"semantic_pointer":"","span":diagnostic["first"]}]});
    let record = json!({"schema_version":1,"record_type":"source_map","record_id":identity::content_id("source_map",&payload,profile.limits)?,"payload":payload});
    let modules = flow_model::prepared_project::map_captures(
        capture,
        &record,
        profile.limits,
        profile.limit("source_bytes")?,
    )?;
    let captures: Vec<_> = std::iter::once(capture).chain(modules.iter()).collect();
    let mut metadata_left = profile.query_bytes;
    for source in &captures {
        metadata_left = metadata_left
            .checked_sub(identity::canonical(source.record(), profile.limits)?.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
    }
    source::validate_precise_map_refs(
        &record,
        &captures,
        profile.limits,
        profile.limit("source_bytes")?,
    )?;
    let mut render_left = profile.query_bytes;
    for (key, role) in [("primary", "ERROR"), ("first", "FIRST_DEFINITION")] {
        let span = &diagnostic[key];
        let public = public_span(span, role, capture, &modules, profile, &mut render_left)?;
        output["source_spans"]
            .as_array_mut()
            .ok_or(Error("INVALID_BUILDER_PROPOSAL"))?
            .push(public);
    }
    output["details"]["task_path"] = path.into();
    Ok((Some(output), modules))
}

fn public_span(
    span: &Value,
    role: &str,
    root: &CapturedSource,
    modules: &[CapturedSource],
    profile: &OperationalProfile,
    render_left: &mut usize,
) -> Result<Value, Error> {
    let number =
        |field: &str| worker::unsigned(span[field].as_str().ok_or(Error("INVALID_SOURCE_SPAN"))?);
    let mut public = json!({"role":role,"start_byte":number("byte_start")?,"end_byte":number("byte_end")?,"line":number("line")?,"column":number("column")?,"coverage":"CANDIDATE_RANGE"});
    if span["source_id"] != root.record()["record_id"] {
        let selected = modules
            .iter()
            .find(|source| source.record()["record_id"] == span["source_id"])
            .ok_or(Error("SOURCE_BINDING_MISMATCH"))?;
        let manifest = flow_model::prepared_project::parse(
            std::str::from_utf8(root.bytes()).map_err(|_| Error("INVALID_SOURCE_ENCODING"))?,
            profile.limits,
        )?
        .ok_or(Error("SOURCE_BINDING_MISMATCH"))?;
        let mut paths = Vec::new();
        for module in manifest["modules"]
            .as_array()
            .ok_or(Error("INVALID_PREPARED_PROJECT"))?
            .iter()
            .filter(|module| {
                selected.record()["payload"]["language"] == "python"
                    && module["digest"] == selected.record()["payload"]["original_digest"]
            })
        {
            let name = module["name"]
                .as_str()
                .ok_or(Error("INVALID_PREPARED_MODULE"))?;
            let suffix = if module["package"] == 1 {
                "/__init__.py"
            } else {
                ".py"
            };
            *render_left = render_left
                .checked_sub(
                    name.len()
                        .checked_add(suffix.len())
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )
                .ok_or(Error("RESOURCE_LIMIT"))?;
            paths.push(format!("{}{}", name.replace('.', "/"), suffix));
        }
        if selected.record()["payload"]["language"] == "yaml" {
            let path = flow_model::prepared_project::YAML_SOURCE_PATH;
            *render_left = render_left
                .checked_sub(path.len())
                .ok_or(Error("RESOURCE_LIMIT"))?;
            paths.push(path.to_owned());
        }
        public["source_origin"] = json!({"source_id":selected.record()["record_id"],"source_sha256":selected.record()["payload"]["original_digest"],"module_paths":paths});
    }
    Ok(public)
}

/// Reconstitute only bounded geometry for native retained-byte revalidation.
/// This temporary map is not published or evidence of a successful Definition.
pub fn retained_rejection_map(
    report: &Value,
    root_id: &Value,
    profile: &OperationalProfile,
) -> Result<(Value, Value), Error> {
    let source_identity = |value: &Value| {
        value.as_str().is_some_and(|id| {
            id.strip_prefix("source_snapshot:sha256:")
                .is_some_and(|digest| {
                    digest.len() == 64
                        && digest
                            .bytes()
                            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
                })
        })
    };
    if !source_identity(root_id) {
        return Err(Error("INVALID_SOURCE_REFERENCE"));
    }
    let path = report["details"]["task_path"]
        .as_str()
        .filter(|path| path.len() <= 1024)
        .ok_or(Error("INVALID_BUILDER_PROPOSAL"))?;
    let cycle = report["code"] == "GRAPH_CYCLE";
    let roles = if cycle {
        retained_cycle_roles(report, profile)?
    } else {
        vec!["ERROR", "FIRST_DEFINITION"]
    };
    let spans = report["source_spans"]
        .as_array()
        .filter(|spans| spans.len() == roles.len())
        .ok_or(Error("INVALID_BUILDER_PROPOSAL"))?;
    let mut private = Vec::new();
    let mut ids = vec![root_id.clone()];
    for (span, role) in spans.iter().zip(roles) {
        let mut fields = vec![
            "role",
            "start_byte",
            "end_byte",
            "line",
            "column",
            "coverage",
        ];
        if span.get("source_origin").is_some() {
            fields.push("source_origin");
        }
        exact_fields(
            span.as_object().ok_or(Error("INVALID_BUILDER_PROPOSAL"))?,
            &fields,
        )?;
        if span["role"] != role || span["coverage"] != "CANDIDATE_RANGE" {
            return Err(Error("INVALID_BUILDER_PROPOSAL"));
        }
        if let Some(origin) = span.get("source_origin") {
            exact_fields(
                origin
                    .as_object()
                    .ok_or(Error("INVALID_BUILDER_PROPOSAL"))?,
                &["source_id", "source_sha256", "module_paths"],
            )?;
            if !source_identity(&origin["source_id"])
                || origin["source_sha256"]
                    .as_str()
                    .is_none_or(|digest| digest.len() != 71)
            {
                return Err(Error("INVALID_SOURCE_REFERENCE"));
            }
            let paths = origin["module_paths"]
                .as_array()
                .filter(|paths| !paths.is_empty() && paths.len() <= 128)
                .ok_or(Error("INVALID_BUILDER_PROPOSAL"))?;
            if paths.iter().any(|path| {
                path.as_str()
                    .is_none_or(|path| path.is_empty() || path.len() > 4096)
            }) {
                return Err(Error("INVALID_BUILDER_PROPOSAL"));
            }
        }
        let source_id = span
            .get("source_origin")
            .map(|origin| &origin["source_id"])
            .unwrap_or(root_id);
        if !ids.contains(source_id) {
            ids.push(source_id.clone());
        }
        let number = |field: &str| {
            span[field]
                .as_u64()
                .map(|number| number.to_string())
                .ok_or(Error("INVALID_SOURCE_SPAN"))
        };
        private.push(json!({"source_id":source_id,"byte_start":number("start_byte")?,"byte_end":number("end_byte")?,"line":number("line")?,"column":number("column")?,"expansion_sites":[]}));
    }
    let diagnostic = if cycle {
        Value::Null
    } else if report["code"] == "DUPLICATE_ASSET_DECLARATION" {
        json!({"kind":"DUPLICATE_ASSET_PRODUCER","task_path":path,
            "related_task_path":report["details"]["related_task_path"],
            "asset_key":report["details"]["asset_key"],"primary":private[0],"first":private[1]})
    } else {
        json!({"kind":"DUPLICATE_TASK_PATH","task_path":path,"primary":private[0],"first":private[1]})
    };
    let entries: Vec<_> = private
        .into_iter()
        .map(|span| json!({"semantic_pointer":"","span":span}))
        .collect();
    let payload = json!({"source_snapshot_ids":ids,"entries":entries});
    let mapping = json!({"schema_version":1,"record_type":"source_map","record_id":identity::content_id("source_map", &payload, profile.limits)?,"payload":payload});
    Ok((diagnostic, mapping))
}

fn retained_cycle_roles(
    report: &Value,
    profile: &OperationalProfile,
) -> Result<Vec<&'static str>, Error> {
    let paths = report["details"]["cycle_paths"]
        .as_array()
        .filter(|paths| {
            paths.len() >= 2
                && paths.len() <= 1025
                && paths.len() <= profile.limit("graph_nodes").unwrap_or(0).saturating_add(1)
        })
        .ok_or(Error("INVALID_GRAPH_WITNESS"))?;
    if paths.first() != paths.last()
        || report["details"]["task_path"] != paths[0]
        || (paths.len() > 2 && report["details"]["related_task_path"] != paths[1])
        || (paths.len() == 2 && report["details"].get("related_task_path").is_some())
    {
        return Err(Error("INVALID_GRAPH_WITNESS"));
    }
    let mut members = std::collections::BTreeSet::new();
    for path in &paths[..paths.len() - 1] {
        let path = path
            .as_str()
            .filter(|path| path.len() <= 1024)
            .ok_or(Error("INVALID_GRAPH_WITNESS"))?;
        for segment in path.split('/') {
            if identity::normalized_identifiers(&[segment.into()], profile.limits)?[0] != segment {
                return Err(Error("INVALID_GRAPH_WITNESS"));
            }
        }
        if !members.insert(path) {
            return Err(Error("INVALID_GRAPH_WITNESS"));
        }
    }
    let spans = report["source_spans"]
        .as_array()
        .ok_or(Error("INVALID_SOURCE_SPAN"))?;
    let expected = (paths.len() - 1).min(2);
    if spans.len() > expected {
        return Err(Error("INVALID_SOURCE_SPAN"));
    }
    let mut roles = Vec::new();
    for span in spans {
        let role = match span["role"].as_str() {
            Some("ERROR") if roles.is_empty() => "ERROR",
            Some("RELATED_TASK") if expected == 2 && !roles.contains(&"RELATED_TASK") => {
                "RELATED_TASK"
            }
            _ => return Err(Error("INVALID_SOURCE_SPAN")),
        };
        roles.push(role);
    }
    let status = if spans.len() == expected {
        "PRESENT"
    } else if spans.is_empty() {
        "UNAVAILABLE"
    } else {
        "PARTIAL"
    };
    if report["details"]["source_location_status"] != status
        || report["details"]["diagnostic_status"] != "AVAILABLE"
    {
        return Err(Error("INVALID_SOURCE_SPAN"));
    }
    Ok(roles)
}

/// Retained native witness testimony is not a worker-supplied graph. Recheck its
/// closed bounded shape and all rendered origins against retained native bytes.
/// Edge authenticity remains the original native validation at rejection.
pub fn validate_retained_cycle(
    report: &Value,
    mapping: &Value,
    captures: &[CapturedSource],
    profile: &OperationalProfile,
) -> Result<Value, Error> {
    let roles = retained_cycle_roles(report, profile)?;
    let root = captures.first().ok_or(Error("SOURCE_BINDING_MISMATCH"))?;
    source::validate_precise_map_bytes(
        mapping,
        captures,
        profile.limits,
        profile.limit("source_bytes")?,
    )?;
    let mut metadata_left = profile.query_bytes;
    for source in captures {
        metadata_left = metadata_left
            .checked_sub(identity::canonical(source.record(), profile.limits)?.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
    }
    // Verify membership and shared capture allowance independently of stored labels.
    flow_model::prepared_project::map_captures(
        root,
        mapping,
        profile.limits,
        profile.limit("source_bytes")?,
    )?;
    let mut expected = report.clone();
    let mut spans = Vec::new();
    let mut render_left = profile.query_bytes;
    for (entry, role) in mapping["payload"]["entries"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
        .iter()
        .zip(roles)
    {
        spans.push(public_span(
            &entry["span"],
            role,
            root,
            &captures[1..],
            profile,
            &mut render_left,
        )?);
    }
    expected["source_spans"] = json!(spans);
    Ok(expected)
}

fn omit(diagnostic: &mut Value) {
    diagnostic["source_spans"] = json!([]);
    diagnostic["cause_codes"] = json!(["DIAGNOSTIC_RESOURCE_LIMIT"]);
    diagnostic["details"]["diagnostic_status"] = "OMITTED_RESOURCE_LIMIT".into();
    diagnostic["details"]["source_location_status"] = "UNAVAILABLE".into();
    diagnostic["details"]
        .as_object_mut()
        .expect("diagnostic object")
        .remove("task_path");
}

/// The witness comes from native link validation, not from a Python rejection
/// claim. Only uniquely mapped task pointers become public call origins.
pub fn graph_rejection(
    rejection: &flow_model::definition::GraphRejection,
    candidate: &Value,
    mapping: &Value,
    capture: &CapturedSource,
    profile: &OperationalProfile,
) -> Result<Option<Value>, Error> {
    graph_rejection_prepared(rejection, candidate, mapping, capture, profile).map(|result| result.0)
}

/// Native cycle witness plus a fully validated candidate map. Only the captures
/// used by the two public witness origins leave this pure validation boundary.
pub fn graph_rejection_prepared(
    rejection: &flow_model::definition::GraphRejection,
    candidate: &Value,
    mapping: &Value,
    capture: &CapturedSource,
    profile: &OperationalProfile,
) -> Result<(Option<Value>, Vec<CapturedSource>), Error> {
    if rejection.error != Error("GRAPH_CYCLE") {
        return Ok((None, Vec::new()));
    }
    if mapping["payload"]["source_snapshot_ids"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
        .len()
        > profile.query_rows
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let modules = flow_model::prepared_project::map_captures(
        capture,
        mapping,
        profile.limits,
        profile.limit("source_bytes")?,
    )?;
    let captures: Vec<_> = std::iter::once(capture).chain(modules.iter()).collect();
    let mut metadata_left = profile.query_bytes;
    for source in &captures {
        metadata_left = metadata_left
            .checked_sub(identity::canonical(source.record(), profile.limits)?.len())
            .ok_or(Error("RESOURCE_LIMIT"))?;
    }
    source::validate_precise_map_refs(
        mapping,
        &captures,
        profile.limits,
        profile.limit("source_bytes")?,
    )?;
    // Python task pointers address canonical path order, not call order. Validate
    // every pointer, including late non-witness entries, before using any origin.
    let tasks = candidate["tasks"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?;
    if tasks.len() > profile.limit("graph_nodes")? {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let mut ordered: Vec<_> = tasks.iter().collect();
    ordered.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
    for entry in mapping["payload"]["entries"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        let pointer = entry["semantic_pointer"]
            .as_str()
            .ok_or(Error("INVALID_SOURCE_POINTER"))?;
        let target = if let Some(rest) = pointer.strip_prefix("/tasks/") {
            let (index, suffix) = rest
                .find('/')
                .map(|split| (&rest[..split], &rest[split..]))
                .unwrap_or((rest, ""));
            index
                .parse::<usize>()
                .ok()
                .filter(|number| number.to_string() == index)
                .and_then(|index| ordered.get(index))
                .and_then(|task| task.pointer(suffix))
        } else {
            candidate.pointer(pointer)
        };
        if target.is_none() {
            return Err(Error("SOURCE_POINTER_NOT_FOUND"));
        }
    }
    let paths = &rejection.cycle_paths;
    if paths.len() < 2
        || paths.first() != paths.last()
        || paths.len() > profile.limit("graph_nodes")?.saturating_add(1)
    {
        return Err(Error("INVALID_GRAPH_WITNESS"));
    }
    let mut output = json!({"code":"GRAPH_CYCLE","source_spans":[],"cause_codes":[],"details":{
        "source_path":"","source_sha256":capture.record()["payload"]["original_digest"],"source_id":capture.record()["record_id"],
        "diagnostic_status":"AVAILABLE","source_location_status":"UNAVAILABLE"}});
    let mut render_left = profile.query_bytes;
    let witness_fits = paths.len() <= 1025
        && paths.iter().all(|path| {
            path.len() <= 1024
                && path
                    .len()
                    .checked_add(3)
                    .and_then(|bytes| render_left.checked_sub(bytes))
                    .is_some_and(|left| {
                        render_left = left;
                        true
                    })
        });
    if !witness_fits {
        omit(&mut output);
        return Ok((Some(output), Vec::new()));
    }
    let task_paths: Vec<&str> = ordered
        .iter()
        .map(|task| task["path"].as_str().ok_or(Error("INVALID_RECORD")))
        .collect::<Result<_, _>>()?;
    let members: std::collections::BTreeSet<_> = paths[..paths.len() - 1].iter().collect();
    if members.len() != paths.len() - 1
        || members
            .iter()
            .any(|path| task_paths.binary_search(&path.as_str()).is_err())
    {
        return Err(Error("INVALID_GRAPH_WITNESS"));
    }
    let edges: std::collections::BTreeSet<_> = candidate["edges"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
        .iter()
        .map(|edge| {
            Ok((
                edge["from_task"].as_str().ok_or(Error("INVALID_RECORD"))?,
                edge["to_task"].as_str().ok_or(Error("INVALID_RECORD"))?,
            ))
        })
        .collect::<Result<_, Error>>()?;
    if paths
        .windows(2)
        .any(|pair| !edges.contains(&(pair[0].as_str(), pair[1].as_str())))
    {
        return Err(Error("INVALID_GRAPH_WITNESS"));
    }
    output["details"]["cycle_paths"] = json!(paths);
    output["details"]["task_path"] = paths[0].clone().into();
    if paths.len() > 2 {
        output["details"]["related_task_path"] = paths[1].clone().into();
    }
    let expected = (paths.len() - 1).min(2);
    for (index, path) in paths.iter().take(expected).enumerate() {
        let task_index = task_paths
            .binary_search(&path.as_str())
            .map_err(|_| Error("INVALID_GRAPH_WITNESS"))?;
        let pointer = format!("/tasks/{task_index}");
        let mut entries = mapping["payload"]["entries"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
            .iter()
            .filter(|entry| entry["semantic_pointer"] == pointer);
        if let Some(entry) = entries.next().filter(|_| entries.next().is_none()) {
            let span = &entry["span"];
            if span["expansion_sites"] != json!([]) {
                continue;
            }
            let public = public_span(
                span,
                if index == 0 { "ERROR" } else { "RELATED_TASK" },
                capture,
                &modules,
                profile,
                &mut render_left,
            )?;
            output["source_spans"]
                .as_array_mut()
                .ok_or(Error("INVALID_RECORD"))?
                .push(public);
        }
    }
    let found = output["source_spans"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
        .len();
    output["details"]["source_location_status"] = if found == expected {
        "PRESENT"
    } else if found == 0 {
        "UNAVAILABLE"
    } else {
        "PARTIAL"
    }
    .into();
    let modules = modules
        .into_iter()
        .filter(|source| {
            output["source_spans"].as_array().is_some_and(|spans| {
                spans
                    .iter()
                    .any(|span| span["source_origin"]["source_id"] == source.record()["record_id"])
            })
        })
        .collect();
    Ok((Some(output), modules))
}

/// Only the native caller supplies a display path. Optional attachments spend the
/// existing query-byte allowance; the essential error code survives quota loss.
pub fn bind_display_path(
    mut diagnostic: Value,
    path: &str,
    command_id: &str,
    operation: &str,
    profile: &OperationalProfile,
) -> Result<Value, Error> {
    diagnostic["details"]["source_path"] = path.into();
    let code = diagnostic["code"]
        .as_str()
        .and_then(public_code)
        .ok_or(Error("INVALID_BUILDER_PROPOSAL"))?;
    let mut envelope = flow_model::command::envelope(
        Some(command_id),
        operation,
        Value::Null,
        flow_model::command::no_domain_outcomes(),
        Some(code),
    );
    for key in ["source_spans", "cause_codes", "details"] {
        envelope["error"][key] = diagnostic[key].clone();
    }
    if serde_json::to_vec(&envelope)
        .map_err(|_| Error("ENCODE_FAILED"))?
        .len()
        > profile.limit("query_bytes")?
    {
        omit(&mut diagnostic);
        diagnostic
            .as_object_mut()
            .ok_or(Error("INVALID_BUILDER_PROPOSAL"))?
            .remove("details");
    }
    Ok(diagnostic)
}
#[cfg(test)]
mod tests {
    use super::*;

    pub(super) fn prepared_fixture() -> (OperationalProfile, CapturedSource, Value) {
        let (profile, _, _) = fixture();
        let policy = format!("policy:sha256:{}", "1".repeat(64));
        let first = "# é\r\nfirst()\r\n";
        let second = "second()\n";
        let manifest = json!({"schema_version":1,"python":{"implementation":"cpython","version":[3,13,15],"abi":"cpython-313-x86_64-linux-gnu"},"modules":[
            {"name":"pkg","package":1,"source":first,"digest":identity::blob_digest(first.as_bytes())},
            {"name":"alias","package":0,"source":first,"digest":identity::blob_digest(first.as_bytes())},
            {"name":"ops","package":0,"source":second,"digest":identity::blob_digest(second.as_bytes())}],
            "resources":[],"distributions":[],"archive_hex":"00","archive_digest":identity::blob_digest(&[0])});
        let text = format!(
            "{}{}\npass\n",
            flow_model::prepared_project::PREFIX,
            manifest
        );
        let root =
            CapturedSource::capture(text.as_bytes(), "python", &policy, profile.limits, 4096)
                .unwrap();
        let record = |text: &str| {
            CapturedSource::capture(text.as_bytes(), "python", &policy, profile.limits, 4096)
                .unwrap()
                .record()
                .clone()
        };
        let diagnostic = json!({"kind":"DUPLICATE_TASK_PATH","task_path":"g/same",
            "primary":{"source_id":record(second)["record_id"],"byte_start":"0","byte_end":"8","line":"1","column":"1","expansion_sites":[]},
            "first":{"source_id":record(first)["record_id"],"byte_start":"6","byte_end":"13","line":"2","column":"1","expansion_sites":[]}});
        (profile, root, diagnostic)
    }

    #[test]
    fn prepared_duplicates_validate_root_members_bytes_geometry_and_shared_budget() {
        let (mut profile, root, diagnostic) = prepared_fixture();
        let (report, captures) = validate_prepared(
            Error("INVALID_AUTHORING_DEFINITION"),
            &diagnostic,
            &json!(false),
            &root,
            &profile,
        )
        .unwrap();
        assert_eq!(captures.len(), 2);
        let report = report.unwrap();
        assert_eq!(
            report["source_spans"][1]["source_origin"]["module_paths"],
            json!(["pkg/__init__.py", "alias.py"])
        );
        let (private, mapping) =
            retained_rejection_map(&report, &root.record()["record_id"], &profile).unwrap();
        assert_eq!(private, diagnostic);
        assert_eq!(
            mapping["payload"]["source_snapshot_ids"]
                .as_array()
                .unwrap()
                .len(),
            3
        );
        let required = root.bytes().len()
            + captures
                .iter()
                .map(|capture| capture.bytes().len())
                .sum::<usize>();
        profile.payload["limits"]["source_bytes"] = required.to_string().into();
        assert!(
            validate_prepared(
                Error("INVALID_AUTHORING_DEFINITION"),
                &diagnostic,
                &json!(false),
                &root,
                &profile
            )
            .is_ok()
        );
        profile.payload["limits"]["source_bytes"] = (required - 1).to_string().into();
        assert!(matches!(
            validate_prepared(
                Error("INVALID_AUTHORING_DEFINITION"),
                &diagnostic,
                &json!(false),
                &root,
                &profile
            ),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }

    #[test]
    fn prepared_rejection_late_invalid_and_foreign_origins_never_escape_validation() {
        let (profile, root, diagnostic) = prepared_fixture();
        for (pointer, value) in [
            ("/first", json!(null)),
            ("/first/line", json!("1")),
            ("/first/column", json!("2")),
            ("/first/byte_end", json!("99999")),
            ("/first/byte_start", json!("3")), // middle of é
            (
                "/first/source_id",
                json!(format!("source_snapshot:sha256:{}", "f".repeat(64))),
            ),
            (
                "/first/source_id",
                json!(format!("definition:sha256:{}", "f".repeat(64))),
            ),
            ("/first/expansion_sites", json!([null])),
            ("/first/line", json!(1)),
            ("/task_path", json!("g/../same")),
        ] {
            let mut forged = diagnostic.clone();
            *forged.pointer_mut(pointer).unwrap() = value;
            let before = forged.clone();
            assert!(
                validate_prepared(
                    Error("INVALID_AUTHORING_DEFINITION"),
                    &forged,
                    &json!(false),
                    &root,
                    &profile
                )
                .is_err(),
                "{pointer}"
            );
            assert_eq!(forged, before);
        }
        let mut forged = diagnostic;
        forged["first"]["extra"] = true.into();
        assert!(
            validate_prepared(
                Error("INVALID_AUTHORING_DEFINITION"),
                &forged,
                &json!(false),
                &root,
                &profile
            )
            .is_err()
        );
        for primitive in [json!(null), json!(1), json!([]), json!("text")] {
            assert!(
                validate_prepared(
                    Error("INVALID_AUTHORING_DEFINITION"),
                    &primitive,
                    &json!(false),
                    &root,
                    &profile
                )
                .is_err()
                    || primitive.is_null()
            );
        }
    }
    #[test]
    fn native_field_validation_uses_existing_report_code_not_worker_protocol() {
        assert_eq!(
            native_rejection_code(Error("INVALID_FIELDS")),
            Some(Error("INVALID_AUTHORING_DEFINITION"))
        );
        assert_eq!(public_code("INVALID_FIELDS"), None);
        assert_eq!(rejection_code("INVALID_FIELDS"), None);
        for code in [
            "INVALID_BUILDER_PROPOSAL",
            "BUILDER_BINDING_MISMATCH",
            "IPC_TRUNCATED",
            "BUILDER_EXIT_FAILED",
            "UNSUPPORTED_SCHEMA",
        ] {
            assert_eq!(native_rejection_code(Error(code)), None);
        }
        for code in [
            "GRAPH_CYCLE",
            "RESOURCE_LIMIT",
            "INVALID_AUTHORING_DEFINITION",
        ] {
            assert_eq!(native_rejection_code(Error(code)), public_code(code));
        }
    }

    fn fixture() -> (OperationalProfile, CapturedSource, Value) {
        let profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let capture = CapturedSource::capture(
            b"first()\nsecond()\n",
            "python",
            &format!("policy:sha256:{}", "1".repeat(64)),
            profile.limits,
            4096,
        )
        .unwrap();
        let span = |start: &str, end: &str, line: &str| json!({"source_id":capture.record()["record_id"],"byte_start":start,"byte_end":end,"line":line,"column":"1","expansion_sites":[]});
        let diagnostic = json!({"kind":"DUPLICATE_TASK_PATH","task_path":"group/same","primary":span("8","16","2"),"first":span("0","7","1")});
        (profile, capture, diagnostic)
    }

    #[test]
    fn forged_origins_and_protocol_shapes_are_not_accepted() {
        let (profile, capture, diagnostic) = fixture();
        assert!(
            validate(
                Error("INVALID_AUTHORING_DEFINITION"),
                &diagnostic,
                &json!(false),
                &capture,
                &profile
            )
            .unwrap()
            .is_some()
        );
        for (pointer, value) in [
            ("/primary/line", json!("1")),
            ("/first/byte_end", json!("9999")),
            (
                "/primary/source_id",
                json!(format!("source_snapshot:sha256:{}", "0".repeat(64))),
            ),
            (
                "/first/expansion_sites",
                json!(["source_snapshot:sha256:unobserved"]),
            ),
            ("/kind", json!("GRAPH_CYCLE")),
            ("/task_path", json!("../escape")),
        ] {
            let mut forged = diagnostic.clone();
            *forged.pointer_mut(pointer).unwrap() = value;
            assert!(
                validate(
                    Error("INVALID_AUTHORING_DEFINITION"),
                    &forged,
                    &json!(false),
                    &capture,
                    &profile
                )
                .is_err(),
                "{pointer}"
            );
        }
        assert!(
            validate(
                Error("INVALID_AUTHORING_DEFINITION"),
                &diagnostic,
                &json!(true),
                &capture,
                &profile
            )
            .is_err()
        );
        assert!(
            validate(
                Error("INVALID_AUTHORING_DEFINITION"),
                &Value::Null,
                &json!("false"),
                &capture,
                &profile
            )
            .is_err()
        );
        assert!(
            validate(
                Error("UNSUPPORTED_PYTHON_CALLABLE"),
                &diagnostic,
                &json!(false),
                &capture,
                &profile
            )
            .is_err()
        );
    }

    #[test]
    fn quota_loss_keeps_essential_code_and_explicit_omission() {
        let (mut profile, capture, diagnostic) = fixture();
        let validated = validate(
            Error("INVALID_AUTHORING_DEFINITION"),
            &diagnostic,
            &json!(false),
            &capture,
            &profile,
        )
        .unwrap()
        .unwrap();
        profile.payload["limits"]["query_bytes"] = "1".into();
        let bounded = bind_display_path(
            validated,
            "display.py",
            "command:r128:00000000000000000000000000000000",
            "compile",
            &profile,
        )
        .unwrap();
        assert_eq!(bounded["code"], "INVALID_AUTHORING_DEFINITION");
        assert_eq!(bounded["source_spans"], json!([]));
        assert_eq!(bounded["cause_codes"], json!(["DIAGNOSTIC_RESOURCE_LIMIT"]));
        assert!(bounded.get("details").is_none());
        let private_omitted = validate(
            Error("INVALID_AUTHORING_DEFINITION"),
            &Value::Null,
            &json!(true),
            &capture,
            &profile,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            private_omitted["details"]["source_location_status"],
            "UNAVAILABLE"
        );
        assert!(
            validate(
                Error("INVALID_AUTHORING_DEFINITION"),
                &Value::Null,
                &json!(false),
                &capture,
                &profile
            )
            .unwrap()
            .is_none()
        );
    }
}
#[cfg(test)]
mod graph_tests {
    use super::*;
    #[test]
    fn prepared_cycle_origins_share_the_original_root_and_module_byte_allowance() {
        let (mut profile, root, duplicate) = super::tests::prepared_fixture();
        let payload = json!({"source_snapshot_ids":[root.record()["record_id"],duplicate["primary"]["source_id"],duplicate["first"]["source_id"]],"entries":[{"semantic_pointer":"/tasks/0","span":duplicate["primary"]},{"semantic_pointer":"/tasks/1","span":duplicate["first"]}]});
        let mapping = json!({"schema_version":1,"record_type":"source_map","record_id":identity::content_id("source_map",&payload,profile.limits).unwrap(),"payload":payload});
        let candidate = json!({"tasks":[{"path":"b"},{"path":"a"}],"edges":[{"from_task":"a","to_task":"b"},{"from_task":"b","to_task":"a"}]});
        let rejection = flow_model::definition::GraphRejection {
            error: Error("GRAPH_CYCLE"),
            cycle_paths: vec!["a".into(), "b".into(), "a".into()],
        };
        let (report, captures) =
            graph_rejection_prepared(&rejection, &candidate, &mapping, &root, &profile).unwrap();
        let report = report.unwrap();
        assert_eq!(
            report["source_spans"][0]["source_origin"]["module_paths"],
            json!(["ops.py"])
        );
        assert_eq!(
            report["source_spans"][1]["source_origin"]["module_paths"],
            json!(["pkg/__init__.py", "alias.py"])
        );
        let required = root.bytes().len()
            + captures
                .iter()
                .map(|capture| capture.bytes().len())
                .sum::<usize>();
        profile.payload["limits"]["source_bytes"] = required.to_string().into();
        graph_rejection_prepared(&rejection, &candidate, &mapping, &root, &profile).unwrap();
        profile.payload["limits"]["source_bytes"] = (required - 1).to_string().into();
        assert!(matches!(
            graph_rejection_prepared(&rejection, &candidate, &mapping, &root, &profile),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }
    fn fixture() -> (
        OperationalProfile,
        CapturedSource,
        Value,
        Value,
        flow_model::definition::GraphRejection,
    ) {
        let profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let capture = CapturedSource::capture(
            b"a()\nb()\n",
            "python",
            &format!("policy:sha256:{}", "1".repeat(64)),
            profile.limits,
            4096,
        )
        .unwrap();
        let span = |start: &str, end: &str, line: &str| json!({"source_id":capture.record()["record_id"],"byte_start":start,"byte_end":end,"line":line,"column":"1","expansion_sites":[]});
        let payload = json!({"source_snapshot_ids":[capture.record()["record_id"]],"entries":[{"semantic_pointer":"/tasks/0","span":span("0","3","1")},{"semantic_pointer":"/tasks/1","span":span("4","7","2")}]});
        let mapping = json!({"schema_version":1,"record_type":"source_map","record_id":identity::content_id("source_map",&payload,profile.limits).unwrap(),"payload":payload});
        let candidate = json!({"tasks":[{"path":"b"},{"path":"a"}],"edges":[{"from_task":"a","to_task":"b"},{"from_task":"b","to_task":"a"}]});
        let rejection = flow_model::definition::GraphRejection {
            error: Error("GRAPH_CYCLE"),
            cycle_paths: vec!["a".into(), "b".into(), "a".into()],
        };
        (profile, capture, candidate, mapping, rejection)
    }

    #[test]
    fn cycle_metadata_must_join_real_task_names_and_directed_edges() {
        let (profile, capture, mut candidate, mapping, mut rejection) = fixture();
        let valid = graph_rejection(&rejection, &candidate, &mapping, &capture, &profile)
            .unwrap()
            .unwrap();
        assert_eq!(valid["details"]["cycle_paths"], json!(["a", "b", "a"]));
        candidate["edges"].as_array_mut().unwrap().pop();
        assert!(graph_rejection(&rejection, &candidate, &mapping, &capture, &profile).is_err());
        rejection.cycle_paths = vec!["a".into(), "foreign".into(), "a".into()];
        assert!(graph_rejection(&rejection, &candidate, &mapping, &capture, &profile).is_err());
        rejection.cycle_paths = vec!["a".into(), "b".into()];
        assert!(graph_rejection(&rejection, &candidate, &mapping, &capture, &profile).is_err());
        rejection.error = Error("UNKNOWN_OUTPUT_REFERENCE");
        assert!(
            graph_rejection(&rejection, &candidate, &mapping, &capture, &profile)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn ambiguous_call_origins_and_quota_loss_do_not_invent_cycle_locations() {
        let (mut profile, capture, candidate, mut mapping, rejection) = fixture();
        let entries = mapping["payload"]["entries"].as_array().unwrap().clone();
        mapping["payload"]["entries"]
            .as_array_mut()
            .unwrap()
            .extend(entries);
        mapping["record_id"] =
            identity::content_id("source_map", &mapping["payload"], profile.limits)
                .unwrap()
                .into();
        let absent = graph_rejection(&rejection, &candidate, &mapping, &capture, &profile)
            .unwrap()
            .unwrap();
        assert_eq!(absent["source_spans"], json!([]));
        assert_eq!(absent["details"]["source_location_status"], "UNAVAILABLE");
        profile.payload["limits"]["query_bytes"] = "1".into();
        let omitted = bind_display_path(
            absent,
            "graph.py",
            "command:r128:00000000000000000000000000000000",
            "compile",
            &profile,
        )
        .unwrap();
        assert_eq!(omitted["code"], "GRAPH_CYCLE");
        assert_eq!(omitted["cause_codes"], json!(["DIAGNOSTIC_RESOURCE_LIMIT"]));
        assert!(omitted.get("details").is_none());
    }
}
