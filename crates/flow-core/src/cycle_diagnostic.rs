//! Bounded native rejection evidence, never a Definition or execution permit.
use flow_model::{Error, definition, identity, profile::OperationalProfile, value::exact_fields};
use serde_json::{Value, json};
use std::collections::BTreeSet;

/// Construction requires the actual native graph rejection and validated map.
/// The serialized projection is private diagnostic testimony, not graph truth.
pub struct NativeCycleEvidence(Value);

impl NativeCycleEvidence {
    pub fn capture(
        candidate: Value,
        mapping: &Value,
        root: &flow_model::source::CapturedSource,
        profile: &OperationalProfile,
    ) -> Result<(Self, Vec<flow_model::source::CapturedSource>), Error> {
        // Admit the complete input before building the envelope or projection.
        // This is a component bound, not an aggregate allocator/RSS theorem.
        let bytes = identity::canonical_size(&candidate, profile.limits)?
            .checked_add(identity::canonical_size(mapping, profile.limits)?)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if bytes > profile.query_bytes || bytes > profile.limit("parser_memory_bytes")? / 8 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let record_id = identity::content_id("definition", &candidate, profile.limits)?;
        let mut envelope =
            json!({"schema_version":1,"record_type":"definition","record_id":record_id});
        envelope["payload"] = candidate;
        let rejection = definition::validate_graph_detailed(&envelope, profile)
            .err()
            .filter(|rejection| rejection.error == Error("GRAPH_CYCLE"))
            .ok_or(Error("INVALID_GRAPH_WITNESS"))?;
        let candidate = &envelope["payload"];
        let (diagnostic, captures) = crate::authoring_diagnostic::graph_rejection_prepared(
            &rejection, candidate, mapping, root, profile,
        )?;
        let diagnostic = diagnostic.ok_or(Error("INVALID_GRAPH_WITNESS"))?;
        if diagnostic["details"]["diagnostic_status"] != "AVAILABLE" {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut tasks: Vec<_> = candidate["tasks"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
            .iter()
            .map(|task| task["path"].clone())
            .collect();
        tasks.sort_by(|a, b| a.as_str().cmp(&b.as_str()));
        let mut edges: Vec<_> = candidate["edges"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
            .iter()
            .map(|edge| json!([edge["from_task"], edge["to_task"]]))
            .collect();
        edges.sort_by(|a, b| (a[0].as_str(), a[1].as_str()).cmp(&(b[0].as_str(), b[1].as_str())));
        edges.dedup();
        let mut origins = Vec::new();
        for span in diagnostic["source_spans"]
            .as_array()
            .ok_or(Error("INVALID_SOURCE_SPAN"))?
        {
            let index = if span["role"] == "ERROR" { 0 } else { 1 };
            let task = &diagnostic["details"]["cycle_paths"][index];
            let position = tasks
                .iter()
                .position(|path| path == task)
                .ok_or(Error("INVALID_GRAPH_WITNESS"))?;
            origins.push(json!({"task_path":task,"semantic_pointer":format!("/tasks/{position}")}));
        }
        let value = json!({"version":1,"tasks":tasks,"edges":edges,"origins":origins,"diagnostic":diagnostic});
        Self::validate(&value, profile)?;
        Ok((Self(value), captures))
    }

    pub fn diagnostic(&self) -> &Value {
        &self.0["diagnostic"]
    }
    pub fn value(&self) -> &Value {
        &self.0
    }

    pub fn into_value(self) -> Value {
        self.0
    }

    /// Display paths come only from the native SOURCE caller. Quota omission
    /// cannot be relabeled as a precise proof-backed rejection.
    pub fn bind_report(
        mut self,
        report: &Value,
        profile: &OperationalProfile,
    ) -> Result<Self, Error> {
        self.0["diagnostic"]["details"]["source_path"] = report["details"]["source_path"].clone();
        if self.0["diagnostic"] != *report {
            return Err(Error("INVALID_GRAPH_WITNESS"));
        }
        Self::validate(&self.0, profile)?;
        Ok(self)
    }

    pub fn validate(value: &Value, profile: &OperationalProfile) -> Result<(), Error> {
        exact_fields(
            value.as_object().ok_or(Error("INVALID_GRAPH_WITNESS"))?,
            &["version", "tasks", "edges", "origins", "diagnostic"],
        )?;
        if value["version"] != 1 {
            return Err(Error("INVALID_GRAPH_WITNESS"));
        }
        let bytes = identity::canonical(value, profile.limits)?.len();
        if bytes > profile.query_bytes
            || bytes > profile.limits.bytes
            || bytes > profile.limit("parser_memory_bytes")? / 8
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let tasks = value["tasks"]
            .as_array()
            .filter(|tasks| {
                !tasks.is_empty() && tasks.len() <= profile.limit("graph_nodes").unwrap_or(0)
            })
            .ok_or(Error("INVALID_GRAPH_WITNESS"))?;
        let mut previous = None;
        let mut members = BTreeSet::new();
        for task in tasks {
            let path = task
                .as_str()
                .filter(|path| path.len() <= 1024)
                .ok_or(Error("INVALID_GRAPH_WITNESS"))?;
            if previous.is_some_and(|previous| previous >= path) {
                return Err(Error("INVALID_GRAPH_WITNESS"));
            }
            for segment in path.split('/') {
                if identity::normalized_identifiers(&[segment.into()], profile.limits)?[0]
                    != segment
                {
                    return Err(Error("INVALID_GRAPH_WITNESS"));
                }
            }
            members.insert(path);
            previous = Some(path);
        }
        let edges = value["edges"]
            .as_array()
            .filter(|edges| edges.len() <= profile.limit("graph_edges").unwrap_or(0))
            .ok_or(Error("INVALID_GRAPH_WITNESS"))?;
        let mut relation = BTreeSet::new();
        let mut previous = None;
        for edge in edges {
            let pair = edge
                .as_array()
                .filter(|pair| pair.len() == 2)
                .ok_or(Error("INVALID_GRAPH_WITNESS"))?;
            let pair = (
                pair[0].as_str().ok_or(Error("INVALID_GRAPH_WITNESS"))?,
                pair[1].as_str().ok_or(Error("INVALID_GRAPH_WITNESS"))?,
            );
            if !members.contains(pair.0)
                || !members.contains(pair.1)
                || previous.is_some_and(|previous| previous >= pair)
            {
                return Err(Error("INVALID_GRAPH_WITNESS"));
            }
            relation.insert(pair);
            previous = Some(pair);
        }
        let diagnostic = &value["diagnostic"];
        if diagnostic["code"] != "GRAPH_CYCLE" {
            return Err(Error("INVALID_GRAPH_WITNESS"));
        }
        // Also checks closed unique witness, roles, status and bounded identifiers.
        crate::authoring_diagnostic::retained_rejection_map(
            diagnostic,
            &diagnostic["details"]["source_id"],
            profile,
        )?;
        let paths = diagnostic["details"]["cycle_paths"]
            .as_array()
            .ok_or(Error("INVALID_GRAPH_WITNESS"))?;
        for pair in paths.windows(2) {
            if !relation.contains(&(
                pair[0].as_str().ok_or(Error("INVALID_GRAPH_WITNESS"))?,
                pair[1].as_str().ok_or(Error("INVALID_GRAPH_WITNESS"))?,
            )) {
                return Err(Error("INVALID_GRAPH_WITNESS"));
            }
        }
        let origins = value["origins"]
            .as_array()
            .filter(|origins| origins.len() <= 2)
            .ok_or(Error("INVALID_GRAPH_WITNESS"))?;
        let spans = diagnostic["source_spans"]
            .as_array()
            .ok_or(Error("INVALID_SOURCE_SPAN"))?;
        if origins.len() != spans.len() {
            return Err(Error("INVALID_SOURCE_SPAN"));
        }
        for (origin, span) in origins.iter().zip(spans) {
            exact_fields(
                origin.as_object().ok_or(Error("INVALID_SOURCE_SPAN"))?,
                &["task_path", "semantic_pointer"],
            )?;
            let index = if span["role"] == "ERROR" { 0 } else { 1 };
            let path = &paths[index];
            let position = tasks
                .iter()
                .position(|task| task == path)
                .ok_or(Error("INVALID_GRAPH_WITNESS"))?;
            if origin["task_path"] != *path
                || origin["semantic_pointer"] != format!("/tasks/{position}")
            {
                return Err(Error("INVALID_SOURCE_SPAN"));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> (OperationalProfile, Value) {
        let profile = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let root = format!("source_snapshot:sha256:{}", "1".repeat(64));
        let span = |role: &str, line: u64| json!({"role":role,"start_byte":0,"end_byte":3,"line":line,"column":1,"coverage":"CANDIDATE_RANGE"});
        let diagnostic = json!({"code":"GRAPH_CYCLE","source_spans":[span("ERROR",1),span("RELATED_TASK",2)],"cause_codes":[],"details":{"source_id":root,"source_sha256":format!("sha256:{}","2".repeat(64)),"source_path":"display.py","diagnostic_status":"AVAILABLE","source_location_status":"PRESENT","task_path":"a","related_task_path":"b","cycle_paths":["a","b","c","a"]}});
        let value = json!({"version":1,"tasks":["a","b","c"],"edges":[["a","b"],["b","c"],["c","a"]],"origins":[{"task_path":"a","semantic_pointer":"/tasks/0"},{"task_path":"b","semantic_pointer":"/tasks/1"}],"diagnostic":diagnostic});
        (profile, value)
    }

    #[test]
    fn all_native_witness_members_and_directed_edges_and_origin_pointers_are_checked() {
        let (profile, value) = fixture();
        NativeCycleEvidence::validate(&value, &profile).unwrap();
        for (pointer, replacement) in [
            ("/edges/1", json!(["c", "b"])),
            ("/edges/2", json!(["c", "foreign"])),
            ("/tasks/2", json!("b")),
            ("/origins/1/semantic_pointer", json!("/tasks/2")),
            ("/origins/1/task_path", json!("c")),
            ("/diagnostic/details/cycle_paths/2", json!("foreign")),
            ("/diagnostic/details/cycle_paths/3", json!("b")),
        ] {
            let mut changed = value.clone();
            *changed.pointer_mut(pointer).unwrap() = replacement;
            assert!(
                NativeCycleEvidence::validate(&changed, &profile).is_err(),
                "{pointer}"
            );
        }
        let mut changed = value.clone();
        changed["diagnostic"]["details"]["cycle_paths"] = json!(["a", "a"]);
        changed["diagnostic"]["details"]
            .as_object_mut()
            .unwrap()
            .remove("related_task_path");
        changed["diagnostic"]["source_spans"]
            .as_array_mut()
            .unwrap()
            .truncate(1);
        changed["origins"].as_array_mut().unwrap().truncate(1);
        assert!(NativeCycleEvidence::validate(&changed, &profile).is_err());
        changed["edges"] = json!([["a", "a"]]);
        NativeCycleEvidence::validate(&changed, &profile).unwrap();
    }

    #[test]
    fn projection_existing_query_byte_cap_is_exact_and_not_renewed() {
        let (mut profile, value) = fixture();
        let size = identity::canonical(&value, profile.limits).unwrap().len();
        profile.query_bytes = size;
        NativeCycleEvidence::validate(&value, &profile).unwrap();
        let mut report = value["diagnostic"].clone();
        report["details"]["source_path"] = "display.py!".into();
        let proof = NativeCycleEvidence(value.clone());
        assert_eq!(
            proof.bind_report(&report, &profile).err(),
            Some(Error("RESOURCE_LIMIT"))
        );
        profile.query_bytes = size - 1;
        assert_eq!(
            NativeCycleEvidence::validate(&value, &profile),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
}
