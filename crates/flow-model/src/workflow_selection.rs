//! Borrowed explicit targets and finite ancestor closure for the existing
//! workflow planner. Selecting a port never narrows a task's execution footprint.
use crate::{Error, Limits, identity, value, workflow::completion::Presence};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub struct Targets<'a> {
    items: &'a [Value],
}

impl<'a> Targets<'a> {
    pub fn parse(input: &'a Value, limits: Limits, max_work: usize) -> Result<Self, Error> {
        let mut remaining = max_work;
        Self::parse_with_meter(input, limits, &mut |amount| {
            remaining = remaining
                .checked_sub(amount)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        })
    }

    pub(crate) fn parse_with_meter(
        input: &'a Value,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        let items = input.as_array().ok_or(Error("INVALID_WORKFLOW_TARGETS"))?;
        if items.is_empty() {
            return Err(Error("EMPTY_WORKFLOW_TARGETS"));
        }
        if items.len() > limits.nodes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        if limits.depth < 2
            || items
                .len()
                .checked_mul(3)
                .and_then(|n| n.checked_add(1))
                .is_none_or(|n| n > limits.nodes)
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let mut encoded = 2usize
            .checked_add(items.len() - 1)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        // Complete borrowed shape/representation admission before identifier
        // normalization allocates even the first proportional string copy.
        for item in items {
            charge(32)?;
            value::exact_fields(
                item.as_object().ok_or(Error("INVALID_WORKFLOW_TARGETS"))?,
                &["task_path", "output_name"],
            )?;
            let path = item["task_path"]
                .as_str()
                .ok_or(Error("INVALID_WORKFLOW_TARGETS"))?;
            let output = match &item["output_name"] {
                Value::Null => None,
                Value::String(name) => Some(name.as_str()),
                _ => return Err(Error("INVALID_WORKFLOW_TARGETS")),
            };
            charge(
                path.len()
                    .checked_add(output.map(str::len).unwrap_or(0))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            encoded = encoded
                .checked_add(b"{\"task_path\":,\"output_name\":}".len())
                .and_then(|n| n.checked_add(quoted_len(path)))
                .and_then(|n| n.checked_add(output.map(quoted_len).unwrap_or(4)))
                .filter(|n| *n <= limits.bytes)
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        let mut previous = None;
        for item in items {
            charge(32)?;
            value::exact_fields(
                item.as_object().ok_or(Error("INVALID_WORKFLOW_TARGETS"))?,
                &["task_path", "output_name"],
            )?;
            let path = item["task_path"]
                .as_str()
                .ok_or(Error("INVALID_WORKFLOW_TARGETS"))?;
            charge(path.len().checked_mul(12).ok_or(Error("RESOURCE_LIMIT"))?)?;
            for part in path.split('/') {
                if identity::normalized_identifiers(&[part.to_owned()], limits)?[0] != part {
                    return Err(Error("INVALID_TASK_PATH"));
                }
            }
            let output = match &item["output_name"] {
                Value::Null => None,
                Value::String(name) => {
                    charge(name.len().checked_mul(12).ok_or(Error("RESOURCE_LIMIT"))?)?;
                    if identity::normalized_identifiers(std::slice::from_ref(name), limits)?[0]
                        != *name
                    {
                        return Err(Error("INVALID_WORKFLOW_TARGETS"));
                    }
                    Some(name.as_str())
                }
                _ => return Err(Error("INVALID_WORKFLOW_TARGETS")),
            };
            if previous.is_some_and(|prior| prior >= (path, output)) {
                return Err(Error("NONCANONICAL_WORKFLOW_TARGETS"));
            }
            previous = Some((path, output));
        }
        Ok(Self { items })
    }

    pub(crate) fn index(
        &self,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<TargetIndex<'a>, Error> {
        let mut paths: BTreeMap<&str, BTreeSet<Option<&str>>> = BTreeMap::new();
        for item in self.items {
            let path = item["task_path"]
                .as_str()
                .ok_or(Error("INVALID_WORKFLOW_TARGETS"))?;
            charge(
                (path.len() + 32)
                    .checked_mul(2 + self.items.len().ilog2() as usize)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            paths
                .entry(path)
                .or_default()
                .insert(item["output_name"].as_str());
        }
        Ok(TargetIndex { paths })
    }
}

fn quoted_len(text: &str) -> usize {
    // Identifier validation rejects controls/backslashes. Quotes alone need
    // escaping; UTF-8 is emitted unchanged by the canonical encoder.
    2 + text.len() + text.bytes().filter(|byte| *byte == b'"').count()
}

pub(crate) struct TargetIndex<'a> {
    paths: BTreeMap<&'a str, BTreeSet<Option<&'a str>>>,
}
impl TargetIndex<'_> {
    pub(crate) fn classify(
        &self,
        path: &str,
        output: Option<&str>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(bool, bool, bool), Error> {
        charge(
            (path.len() + output.map(str::len).unwrap_or(0) + 32)
                .checked_mul(2 + self.paths.len().max(1).ilog2() as usize)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let Some(ports) = self.paths.get(path) else {
            return Ok((false, false, false));
        };
        charge(
            (output.map(str::len).unwrap_or(0) + 16)
                .checked_mul(2 + ports.len().max(1).ilog2() as usize)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let port_goal = output.is_some() && ports.contains(&output);
        Ok((ports.contains(&None) || port_goal, true, port_goal))
    }
}

/// Presence projection only: native callers separately verify task success and
/// the producing completion/output proofs before treating a goal as satisfied.
/// Missing tasks are unmet goals. Existing tasks must have explicit, well-formed
/// requested slots; an earlier unmet goal does not mask a later malformed slot.
pub fn requested_outputs_present(
    targets: Option<&Value>,
    completed: &serde_json::Map<String, Value>,
    limits: Limits,
    max_work: usize,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<bool, Error> {
    requested_outputs_present_with_lookup(
        targets,
        completed.len(),
        |path| completed.get(path),
        limits,
        max_work,
        charge,
    )
}

/// Presence-only projection over borrowed receipts; native producer/output
/// authentication remains independent of this portable selection check.
pub fn requested_outputs_present_borrowed<K, V>(
    targets: Option<&Value>,
    completed: &std::collections::BTreeMap<K, V>,
    limits: Limits,
    max_work: usize,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<bool, Error>
where
    K: Ord + std::borrow::Borrow<str>,
    V: std::ops::Deref<Target = Value>,
{
    requested_outputs_present_with_lookup(
        targets,
        completed.len(),
        |path| completed.get(path).map(|value| &**value),
        limits,
        max_work,
        charge,
    )
}

fn requested_outputs_present_with_lookup<'a>(
    targets: Option<&Value>,
    completed_count: usize,
    mut lookup: impl FnMut(&str) -> Option<&'a Value>,
    limits: Limits,
    max_work: usize,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<bool, Error> {
    let Some(raw) = targets else {
        return Ok(true);
    };
    let mut remaining = max_work;
    let mut spend = |amount| {
        remaining = remaining
            .checked_sub(amount)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        charge(amount)
    };
    let targets = Targets::parse_with_meter(raw, limits, &mut spend)?;
    let mut present = true;
    for item in targets.items {
        let Some(port) = item["output_name"].as_str() else {
            continue;
        };
        let path = item["task_path"]
            .as_str()
            .ok_or(Error("INVALID_WORKFLOW_TARGETS"))?;
        spend(
            (path.len() + port.len() + 32)
                .checked_mul(2 + completed_count.max(1).ilog2() as usize)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let Some(task) = lookup(path) else {
            present = false;
            continue;
        };
        let outputs = task["outputs"].as_object().ok_or(Error("INVALID_RECORD"))?;
        spend(
            (port.len() + 16)
                .checked_mul(2 + outputs.len().max(1).ilog2() as usize)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let slot = outputs.get(port).ok_or(Error("INVALID_RECORD"))?;
        present &= Presence::parse(slot)?.is_present();
    }
    Ok(present)
}

/// Resolve against the definition's exact task/port names. Callers retain full
/// definition validation; this also rejects duplicate/missing graph endpoints.
/// Every DATA and CONTROL ancestor is included; no synthetic completion/reuse.
pub fn resolve<'d>(
    definition: &'d Value,
    targets: Option<&Value>,
    limits: Limits,
    max_work: usize,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<BTreeSet<&'d str>, Error> {
    let mut remaining = max_work;
    let mut spend = |amount| {
        remaining = remaining
            .checked_sub(amount)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        charge(amount)
    };
    let tasks = definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?;
    let mut by_path = BTreeMap::new();
    for task in tasks {
        crate::frontier_observer::count!("selection_tasks");
        let path = task["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
        spend(
            path.len()
                .checked_mul(1 + (tasks.len().max(1).ilog2() as usize))
                .and_then(|n| n.checked_add(16))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if by_path.insert(path, task).is_some() {
            return Err(Error("INVALID_RECORD"));
        }
    }
    let Some(raw) = targets else {
        return Ok(by_path.into_keys().collect());
    };
    let targets = Targets::parse_with_meter(raw, limits, &mut spend)?;
    let mut selected = BTreeSet::new();
    let mut pending = Vec::new();
    for target in targets.items {
        let path = target["task_path"]
            .as_str()
            .ok_or(Error("INVALID_WORKFLOW_TARGETS"))?;
        let (&path, task) = by_path
            .get_key_value(path)
            .ok_or(Error("WORKFLOW_TARGET_NOT_FOUND"))?;
        if let Some(port) = target["output_name"].as_str() {
            let outputs = task["outputs"].as_array().ok_or(Error("INVALID_RECORD"))?;
            let mut found = false;
            for output in outputs {
                spend(port.len() + 1)?;
                found |= output["name"] == port;
            }
            if !found {
                return Err(Error("WORKFLOW_TARGET_NOT_FOUND"));
            }
        }
        spend(path.len() + 16)?;
        if selected.insert(path) {
            pending.push(path);
        }
    }
    let mut parents: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for edge in definition["payload"]["edges"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        crate::frontier_observer::count!("selection_edges");
        let from = edge["from_task"].as_str().ok_or(Error("INVALID_RECORD"))?;
        let to = edge["to_task"].as_str().ok_or(Error("INVALID_RECORD"))?;
        spend(
            (from.len() + to.len())
                .checked_mul(1 + tasks.len().max(1).ilog2() as usize)
                .and_then(|n| n.checked_add(16))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        if !by_path.contains_key(from)
            || !by_path.contains_key(to)
            || !matches!(edge["kind"].as_str(), Some("DATA" | "CONTROL"))
        {
            return Err(Error("INVALID_RECORD"));
        }
        parents.entry(to).or_default().push(from);
    }
    while let Some(path) = pending.pop() {
        for &parent in parents.get(path).into_iter().flatten() {
            crate::frontier_observer::count!("selected_parent_visits");
            spend(
                parent
                    .len()
                    .checked_mul(1 + tasks.len().max(1).ilog2() as usize)
                    .and_then(|n| n.checked_add(16))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            if selected.insert(parent) {
                pending.push(parent);
            }
        }
    }
    Ok(selected)
}
