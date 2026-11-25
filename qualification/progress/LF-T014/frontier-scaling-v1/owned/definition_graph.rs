//! Finite semantic link/cycle validation, shared by frontend proposals.
use super::*;
use crate::profile::OperationalProfile;
use std::collections::{BTreeMap, VecDeque};

pub fn validate_graph(record: &Value, profile: &OperationalProfile) -> Result<(), Error> {
    validate_graph_detailed(record, profile).map_err(|rejection| rejection.error)
}

#[derive(Debug)]
pub struct GraphRejection {
    pub error: Error,
    pub cycle_paths: Vec<String>,
}

pub fn validate_graph_detailed(
    record: &Value,
    profile: &OperationalProfile,
) -> Result<(), GraphRejection> {
    let mut cycle_paths = Vec::new();
    validate_graph_inner(record, profile, &mut cycle_paths)
        .map_err(|error| GraphRejection { error, cycle_paths })
}

fn validate_graph_inner(
    record: &Value,
    profile: &OperationalProfile,
    cycle_paths: &mut Vec<String>,
) -> Result<(), Error> {
    validate(record, profile.limits)?;
    let payload = &record["payload"];
    let tasks = payload["tasks"].as_array().ok_or(Error("INVALID_RECORD"))?;
    let edges = payload["edges"].as_array().ok_or(Error("INVALID_RECORD"))?;
    let graph_nodes = profile.limit("graph_nodes")?;
    if tasks.len() > graph_nodes || edges.len() > profile.limit("graph_edges")? {
        return Err(Error("RESOURCE_LIMIT"));
    }
    if let Some(assets) = payload.get("assets")
        && assets
            .as_array()
            .ok_or(Error("INVALID_ASSET_DECLARATION"))?
            .len()
            > graph_nodes
    {
        return Err(Error("RESOURCE_LIMIT"));
    }
    crate::asset::declarations(payload, profile.limits)?;
    let data_limits = crate::Limits {
        bytes: profile
            .limits
            .bytes
            .min(profile.limit("inline_value_bytes")?),
        ..profile.limits
    };
    crate::value::validate(&payload["parameters"], data_limits)?;
    for task in tasks {
        crate::value::validate(&task["configuration"], data_limits)?;
        for binding in task["bindings"]
            .as_object()
            .ok_or(Error("INVALID_RECORD"))?
            .values()
        {
            if binding["kind"] == "literal" {
                crate::value::validate(&binding["value"], data_limits)?;
            }
        }
    }
    let index: BTreeMap<&str, usize> = tasks
        .iter()
        .enumerate()
        .map(|(i, task)| {
            task["path"]
                .as_str()
                .map(|name| (name, i))
                .ok_or(Error("INVALID_RECORD"))
        })
        .collect::<Result<_, _>>()?;
    let mut data = BTreeSet::new();
    let mut control = BTreeSet::new();
    let mut pairs = BTreeSet::new();
    let mut ports = BTreeSet::new();
    for (i, task) in tasks.iter().enumerate() {
        for port in task["outputs"].as_array().ok_or(Error("INVALID_RECORD"))? {
            if !ports.insert((i, port["name"].as_str().ok_or(Error("INVALID_RECORD"))?)) {
                return Err(Error("IDENTIFIER_COLLISION"));
            }
        }
    }
    for edge in edges {
        let from = edge["from_task"].as_str().ok_or(Error("INVALID_RECORD"))?;
        let to = edge["to_task"].as_str().ok_or(Error("INVALID_RECORD"))?;
        let producer = *index.get(from).ok_or(Error("UNKNOWN_TASK_REFERENCE"))?;
        let consumer = *index.get(to).ok_or(Error("UNKNOWN_TASK_REFERENCE"))?;
        if edge["kind"] == "DATA" {
            let output = edge["output_name"]
                .as_str()
                .ok_or(Error("INVALID_DATA_EDGE"))?;
            let input = edge["input_name"]
                .as_str()
                .ok_or(Error("INVALID_DATA_EDGE"))?;
            if !ports.contains(&(producer, output)) {
                return Err(Error("UNKNOWN_OUTPUT_REFERENCE"));
            }
            let binding = &tasks[consumer]["bindings"][input];
            if binding["kind"] != "output"
                || binding["task_path"] != from
                || binding["output_name"] != output
            {
                return Err(Error("INVALID_DATA_EDGE"));
            }
            if !data.insert((from, to, output, input)) {
                return Err(Error("DUPLICATE_EDGE"));
            }
        } else {
            if !edge["output_name"].is_null() || !edge["input_name"].is_null() {
                return Err(Error("INVALID_CONTROL_EDGE"));
            }
            if !control.insert((from, to)) {
                return Err(Error("DUPLICATE_EDGE"));
            }
        }
        pairs.insert((producer, consumer));
    }
    for task in tasks {
        for (input, binding) in task["bindings"]
            .as_object()
            .ok_or(Error("INVALID_RECORD"))?
        {
            if binding["kind"] == "output"
                && !data.contains(&(
                    binding["task_path"]
                        .as_str()
                        .ok_or(Error("INVALID_RECORD"))?,
                    task["path"].as_str().ok_or(Error("INVALID_RECORD"))?,
                    binding["output_name"]
                        .as_str()
                        .ok_or(Error("INVALID_RECORD"))?,
                    input.as_str(),
                ))
            {
                return Err(Error("MISSING_DATA_EDGE"));
            }
        }
    }
    let mut outgoing = vec![Vec::new(); tasks.len()];
    let mut incoming = vec![Vec::new(); tasks.len()];
    let mut counts = vec![0usize; tasks.len()];
    for (from, to) in pairs {
        outgoing[from].push(to);
        incoming[to].push(from);
        counts[to] += 1;
    }
    let mut ready: VecDeque<usize> = counts
        .iter()
        .enumerate()
        .filter_map(|(i, count)| (*count == 0).then_some(i))
        .collect();
    let mut visited = 0;
    while let Some(node) = ready.pop_front() {
        visited += 1;
        for &child in &outgoing[node] {
            counts[child] -= 1;
            if counts[child] == 0 {
                ready.push_back(child);
            }
        }
    }
    if visited != tasks.len() {
        // A Kahn residual also contains acyclic downstream nodes. Following a
        // residual predecessor must reach a repeated node; only that repeated
        // segment is a cycle. No recursion or second graph authority is used.
        let mut node = *index
            .values()
            .find(|&&i| counts[i] != 0)
            .ok_or(Error("INVALID_GRAPH_STATE"))?;
        let mut walk: Vec<usize> = Vec::new();
        let mut seen: BTreeMap<usize, usize> = BTreeMap::new();
        loop {
            if let Some(&start) = seen.get(&node) {
                let mut cycle = walk[start..].to_vec();
                cycle.reverse();
                let first = (0..cycle.len())
                    .min_by_key(|&i| tasks[cycle[i]]["path"].as_str().unwrap_or(""))
                    .ok_or(Error("INVALID_GRAPH_STATE"))?;
                cycle.rotate_left(first);
                cycle.push(cycle[0]);
                *cycle_paths = cycle
                    .iter()
                    .map(|&i| tasks[i]["path"].as_str().unwrap_or("").to_owned())
                    .collect();
                break;
            }
            seen.insert(node, walk.len());
            walk.push(node);
            node = *incoming[node]
                .iter()
                .filter(|&&i| counts[i] != 0)
                .min_by_key(|&&i| tasks[i]["path"].as_str().unwrap_or(""))
                .ok_or(Error("INVALID_GRAPH_STATE"))?;
        }
        return Err(Error("GRAPH_CYCLE"));
    }
    Ok(())
}
