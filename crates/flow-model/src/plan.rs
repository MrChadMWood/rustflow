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
    unit_key_with_meter(unit, limits, &mut |_| Ok(()))
}

fn unit_key_with_meter(
    unit: &Value,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Vec<u8>, Error> {
    let path = unit["task_path"]
        .as_str()
        .ok_or(Error("INVALID_PLAN_UNIT"))?;
    charge(path.len().checked_mul(12).ok_or(Error("RESOURCE_LIMIT"))?)?;
    for segment in path.split('/') {
        if identity::normalized_identifiers(&[segment.to_owned()], limits)?[0] != segment {
            return Err(Error("INVALID_PLAN_UNIT"));
        }
    }
    if !unit["output_name"].is_null() {
        let output = unit["output_name"]
            .as_str()
            .ok_or(Error("INVALID_PLAN_UNIT"))?;
        charge(
            output
                .len()
                .checked_mul(12)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if identity::normalized_identifiers(&[output.to_owned()], limits)?[0] != output {
            return Err(Error("INVALID_PLAN_UNIT"));
        }
    }
    identity::canonical_with_meter(unit, limits, charge)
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
    validate_with_meter(record, limits, &mut |_| Ok(()))
}

/// Construct a passive Plan with its own computed identity. The envelope and
/// semantic checks are still required; only recomputing that same ID is redundant.
pub(crate) fn construct_for_archive(
    payload: &Value,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Value, Error> {
    let id = identity::content_id_with_meter("plan", payload, limits, charge)?;
    identity::admit_value_copy(payload, charge)?;
    let record = serde_json::json!({
        "schema_version": 1, "record_type": "plan", "record_id": id, "payload": payload,
    });
    validate_envelope(&record, limits, charge)?;
    validate_payload(&record["payload"], limits, charge)?;
    Ok(record)
}

fn validate_with_meter(
    record: &Value,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    validate_envelope(record, limits, charge)?;
    let payload = &record["payload"];
    if record["record_id"] != identity::content_id_with_meter("plan", payload, limits, charge)? {
        return Err(Error("IDENTITY_MISMATCH"));
    }
    validate_payload(payload, limits, charge)
}

fn validate_envelope(
    record: &Value,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    identity::canonical_with_meter(record, limits, charge)?;
    definition::validate_shape_with_meter(record, "plan", limits, charge)
}

fn validate_payload(
    payload: &Value,
    limits: Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    for (field, domain) in [
        ("workspace_id", "workspace"),
        ("incarnation", "incarnation"),
        ("baseline_acceptance_event", "acceptance"),
        ("request_id", "command"),
    ] {
        charge(80)?;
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
        charge(128)?;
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
            charge(128)?;
            if !content(domain, id) && !(domain == "approval" && event(domain, id)) {
                return Err(Error("INVALID_PLAN_REFERENCE"));
            }
        }
    }
    let units = payload["units"].as_array().ok_or(Error("INVALID_RECORD"))?;
    let mut indexes = BTreeMap::new();
    for (index, unit) in units.iter().enumerate() {
        charge(128)?;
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
        let key = unit_key_with_meter(&unit["unit"], limits, charge)?;
        charge(
            (key.len() + 1)
                .checked_mul(indexes.len() + 1)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if indexes.insert(key, index).is_some() {
            return Err(Error("DUPLICATE_PLAN_UNIT"));
        }
    }
    let mut selected = BTreeSet::new();
    for unit in payload["selected_units"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        let key = unit_key_with_meter(unit, limits, charge)?;
        charge(
            (key.len() + 1)
                .checked_mul(indexes.len() + selected.len() + 2)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if !indexes.contains_key(&key) {
            return Err(Error("UNACCOUNTED_PLAN_UNIT"));
        }
        if !selected.insert(key) {
            return Err(Error("DUPLICATE_PLAN_SELECTION"));
        }
    }
    // Iterative structural cycle validation; this does not select or run work.
    charge(units.len().checked_mul(4).ok_or(Error("RESOURCE_LIMIT"))?)?;
    let mut counts = vec![0usize; units.len()];
    let mut successors = vec![Vec::new(); units.len()];
    for (index, unit) in units.iter().enumerate() {
        let mut seen = BTreeSet::new();
        for dependency in unit["dependency_units"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
        {
            let key = unit_key_with_meter(dependency, limits, charge)?;
            charge(
                (key.len() + 1)
                    .checked_mul(indexes.len() + seen.len() + 2)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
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
        charge(1)?;
        visited += 1;
        for &next in &successors[index] {
            charge(1)?;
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
