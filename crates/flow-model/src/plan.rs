//! Passive plan shape/identity/unit-reference validation. No scheduling,
//! prerequisite truth, policy approval or execution authority is supplied here.
use crate::{Error, Limits, definition, identity};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

fn content(domain: &str, value: &Value) -> bool {
    value
        .as_str()
        .is_some_and(|text| content_reference(domain, text))
}

pub(crate) fn content_reference(domain: &str, text: &str) -> bool {
    text.strip_prefix(&format!("{domain}:sha256:"))
        .is_some_and(|hex| {
            hex.len() == 64
                && hex
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}

fn event(domain: &str, value: &Value) -> bool {
    value
        .as_str()
        .is_some_and(|text| identity::is_event_id(domain, text))
}

fn unit_key(unit: &Value, limits: Limits) -> Result<Vec<u8>, Error> {
    let path = unit["task_path"]
        .as_str()
        .ok_or(Error("INVALID_PLAN_UNIT"))?;
    for segment in path.split('/') {
        if identity::normalized_identifiers(&[segment.to_owned()], limits)?[0] != segment {
            return Err(Error("INVALID_PLAN_UNIT"));
        }
    }
    if !unit["output_name"].is_null() {
        let output = unit["output_name"]
            .as_str()
            .ok_or(Error("INVALID_PLAN_UNIT"))?;
        if identity::normalized_identifiers(&[output.to_owned()], limits)?[0] != output {
            return Err(Error("INVALID_PLAN_UNIT"));
        }
    }
    identity::canonical(unit, limits)
}

pub fn validate_selection(units: &Value, limits: Limits) -> Result<(), Error> {
    identity::canonical(units, limits)?;
    let mut keys = BTreeSet::new();
    for unit in units.as_array().ok_or(Error("INVALID_PLAN_UNIT"))? {
        definition::validate_type(unit, "OutputUnit", limits)?;
        if !keys.insert(unit_key(unit, limits)?) {
            return Err(Error("DUPLICATE_PLAN_SELECTION"));
        }
    }
    Ok(())
}

pub fn validate(record: &Value, limits: Limits) -> Result<(), Error> {
    identity::canonical(record, limits)?;
    definition::validate_shape(record, "plan", limits)?;
    let payload = &record["payload"];
    if record["record_id"] != identity::content_id("plan", payload, limits)? {
        return Err(Error("IDENTITY_MISMATCH"));
    }
    for (field, domain) in [
        ("workspace_id", "workspace"),
        ("incarnation", "incarnation"),
        ("baseline_acceptance_event", "acceptance"),
        ("request_id", "command"),
    ] {
        if !event(domain, &payload[field]) {
            return Err(Error("INVALID_PLAN_REFERENCE"));
        }
    }
    for (field, domain) in [
        ("definition_id", "definition"),
        ("source_map_id", "source_map"),
        ("environment_id", "environment"),
        ("profile_id", "profile"),
        ("expires_policy_id", "policy"),
    ] {
        if !content(domain, &payload[field]) {
            return Err(Error("INVALID_PLAN_REFERENCE"));
        }
    }
    for (field, domain) in [
        ("observation_ids", "observation"),
        ("approval_ids", "approval"),
        ("expansion_contract_ids", "contract"),
        ("effect_scope_ids", "scope"),
    ] {
        for id in payload[field].as_array().ok_or(Error("INVALID_RECORD"))? {
            if !content(domain, id) && !(domain == "approval" && event(domain, id)) {
                return Err(Error("INVALID_PLAN_REFERENCE"));
            }
        }
    }
    let units = payload["units"].as_array().ok_or(Error("INVALID_RECORD"))?;
    let mut indexes = BTreeMap::new();
    for (index, unit) in units.iter().enumerate() {
        if unit["unit"]["output_name"].is_null()
            && (!unit["expected_result_id"].is_null()
                || ["REUSE", "VALIDATE", "PUBLISH"]
                    .iter()
                    .any(|action| unit["action"] == *action))
        {
            return Err(Error("INVALID_TASK_ONLY_PLAN_UNIT"));
        }
        if !unit["expected_result_id"].is_null() && !content("result", &unit["expected_result_id"])
        {
            return Err(Error("INVALID_PLAN_REFERENCE"));
        }
        if indexes
            .insert(unit_key(&unit["unit"], limits)?, index)
            .is_some()
        {
            return Err(Error("DUPLICATE_PLAN_UNIT"));
        }
    }
    let mut selected = BTreeSet::new();
    for unit in payload["selected_units"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        let key = unit_key(unit, limits)?;
        if !indexes.contains_key(&key) {
            return Err(Error("UNACCOUNTED_PLAN_UNIT"));
        }
        if !selected.insert(key) {
            return Err(Error("DUPLICATE_PLAN_SELECTION"));
        }
    }
    // Iterative structural cycle validation; this does not select or run work.
    let mut counts = vec![0usize; units.len()];
    let mut successors = vec![Vec::new(); units.len()];
    for (index, unit) in units.iter().enumerate() {
        let mut seen = BTreeSet::new();
        for dependency in unit["dependency_units"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
        {
            let key = unit_key(dependency, limits)?;
            let predecessor = *indexes.get(&key).ok_or(Error("MISSING_PLAN_DEPENDENCY"))?;
            if !seen.insert(predecessor) {
                return Err(Error("DUPLICATE_PLAN_DEPENDENCY"));
            }
            counts[index] += 1;
            successors[predecessor].push(index);
        }
    }
    let mut roots: VecDeque<_> = counts
        .iter()
        .enumerate()
        .filter_map(|(i, n)| (*n == 0).then_some(i))
        .collect();
    let mut visited = 0usize;
    while let Some(index) = roots.pop_front() {
        visited += 1;
        for &next in &successors[index] {
            counts[next] -= 1;
            if counts[next] == 0 {
                roots.push_back(next);
            }
        }
    }
    if visited != units.len() {
        return Err(Error("CYCLIC_PLAN_UNITS"));
    }
    Ok(())
}

/// Check only named task/output membership. Input closure, mapping/partition
/// meaning, policies and actual implementation/environment remain separate gates.
pub fn match_definition(plan: &Value, definition: &Value, limits: Limits) -> Result<(), Error> {
    validate(plan, limits)?;
    identity::canonical(definition, limits)?;
    definition::validate(definition, limits)?;
    if definition["record_id"]
        != identity::content_id("definition", &definition["payload"], limits)?
        || plan["payload"]["definition_id"] != definition["record_id"]
    {
        return Err(Error("PLAN_DEFINITION_MISMATCH"));
    }
    let tasks = definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?;
    let mut outputs = BTreeSet::new();
    for task in tasks {
        let path = task["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
        let ports = task["outputs"].as_array().ok_or(Error("INVALID_RECORD"))?;
        if ports.is_empty() {
            outputs.insert((path, None));
        }
        for output in ports {
            if !outputs.insert((
                path,
                Some(output["name"].as_str().ok_or(Error("INVALID_RECORD"))?),
            )) {
                return Err(Error("PLAN_DEFINITION_MISMATCH"));
            }
        }
    }
    for entry in plan["payload"]["units"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        let unit = &entry["unit"];
        if !outputs.contains(&(
            unit["task_path"].as_str().ok_or(Error("INVALID_RECORD"))?,
            unit["output_name"].as_str(),
        )) {
            return Err(Error("PLAN_DEFINITION_MISMATCH"));
        }
    }
    Ok(())
}
