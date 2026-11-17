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
    validate_graph_inner(record, profile, &mut cycle_paths, &mut |_| Ok(()), false)
        .map(|_| ())
        .map_err(|error| GraphRejection { error, cycle_paths })
}

/// Retained only for the duration of a pure computation. Constructed exclusively
/// by complete schema/link/cycle/declaration admission using this one graph.
pub(crate) struct AdmittedGraph<'a> {
    pub(crate) index: BTreeMap<&'a str, usize>,
    pub(crate) outgoing: Vec<Vec<usize>>,
    pub(crate) incoming: Vec<Vec<usize>>,
}

pub(crate) fn admit_graph_with_meter<'a>(
    record: &'a Value,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<AdmittedGraph<'a>, Error> {
    validate_graph_inner(record, profile, &mut Vec::new(), charge, false)
}

pub(crate) fn admit_archive_graph<'a>(
    record: &'a Value,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<AdmittedGraph<'a>, Error> {
    validate_graph_inner(record, profile, &mut Vec::new(), charge, true)
}

fn validate_graph_inner<'a>(
    record: &'a Value,
    profile: &OperationalProfile,
    cycle_paths: &mut Vec<String>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
    composed: bool,
) -> Result<AdmittedGraph<'a>, Error> {
    charge(1)?;
    if composed {
        validate_read_with_meter(FieldRead::Value(record), profile.limits, charge)?;
    } else {
        validate(record, profile.limits)?;
    }
    let payload = &record["payload"];
    if payload.get("blueprint_provenance").is_some() {
        // The portable archive contract has no captured blueprint proof closure.
        // Do not enter the native blueprint validator with a fresh local budget
        // from the archive's composed, single-budget reconstruction path.
        if composed {
            return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"));
        }
        crate::blueprint::validate_definition(payload, profile.limits)?;
    }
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
    let managed = crate::asset::declarations(payload, profile.limits)?;
    let asset_graph = crate::asset_graph::AssetGraph::parse(payload, profile)?;
    let data_limits = crate::Limits {
        bytes: profile
            .limits
            .bytes
            .min(profile.limit("inline_value_bytes")?),
        ..profile.limits
    };
    let mut data = |value: &Value| {
        if composed {
            crate::value::validate_with_meter(value, data_limits, charge)
        } else {
            crate::value::validate(value, data_limits)
        }
    };
    data(&payload["parameters"])?;
    drop(data);
    for task in tasks {
        charge(1)?;
        if composed {
            crate::value::validate_with_meter(&task["configuration"], data_limits, charge)?;
        } else {
            crate::value::validate(&task["configuration"], data_limits)?;
        }
        for binding in task["bindings"]
            .as_object()
            .ok_or(Error("INVALID_RECORD"))?
            .values()
        {
            if binding["kind"] == "literal" {
                if composed {
                    crate::value::validate_with_meter(&binding["value"], data_limits, charge)?;
                } else {
                    crate::value::validate(&binding["value"], data_limits)?;
                }
            }
        }
    }
    // Window references are shared Definition semantics, not a Python- or
    // workflow-only check. Bound the complete batch, never reset per group.
    let mut window_work = profile.limit("parser_work")?;
    for task in tasks {
        if let Some(groups) = task.get("input_windows") {
            crate::workflow::input_windows::RequiredInputWindows::parse(
                groups,
                task["bindings"]
                    .as_object()
                    .ok_or(Error("INVALID_RECORD"))?,
                profile.limits,
                &mut |n| {
                    window_work = window_work.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                    if composed { charge(n) } else { Ok(()) }
                },
            )?;
        }
    }
    if let Some(groups) = payload.get("partition_predecessors") {
        crate::workflow::predecessors::PredecessorGroups::parse(
            groups,
            tasks,
            profile.limits,
            &mut |n| {
                window_work = window_work.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                if composed { charge(n) } else { Ok(()) }
            },
        )?;
    }
    let index: BTreeMap<&str, usize> = tasks
        .iter()
        .enumerate()
        .map(|(i, task)| {
            if composed {
                charge(
                    (task["path"].as_str().map(str::len).unwrap_or(0) + 1)
                        .checked_mul(tasks.len() + 1)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
            }
            task["path"]
                .as_str()
                .map(|name| (name, i))
                .ok_or(Error("INVALID_RECORD"))
        })
        .collect::<Result<_, _>>()?;
    let mut data = BTreeSet::new();
    let mut control = BTreeSet::new();
    let mut control_children = BTreeSet::new();
    let mut pairs = BTreeSet::new();
    let mut ports = BTreeSet::new();
    for (i, task) in tasks.iter().enumerate() {
        for port in task["outputs"].as_array().ok_or(Error("INVALID_RECORD"))? {
            if composed {
                charge(
                    (port["name"].as_str().map(str::len).unwrap_or(0) + 1)
                        .checked_mul(ports.len() + 1)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
            }
            if !ports.insert((i, port["name"].as_str().ok_or(Error("INVALID_RECORD"))?)) {
                return Err(Error("IDENTIFIER_COLLISION"));
            }
        }
    }
    for edge in edges {
        charge(1)?;
        if composed {
            for key in ["from_task", "to_task", "output_name", "input_name"] {
                charge(
                    (edge[key].as_str().map(str::len).unwrap_or(0) + 1)
                        .checked_mul(tasks.len() + edges.len() + ports.len() + 1)
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
            }
        }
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
            if !matches!(binding["kind"].as_str(), Some("output" | "collection"))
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
            control_children.insert(to);
        }
        pairs.insert((producer, consumer));
    }
    for task in tasks {
        if composed {
            charge(
                (task["path"].as_str().map(str::len).unwrap_or(0) + 1)
                    .checked_mul(tasks.len() + edges.len() + 1)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
        }
        let rule = crate::workflow::supported_control_rule(task)?;
        let path = task["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
        if !control_children.contains(path) && !rule.allows_root() {
            return Err(Error("INVALID_ROOT_CONTROL_RULE"));
        }
        for (input, binding) in task["bindings"]
            .as_object()
            .ok_or(Error("INVALID_RECORD"))?
        {
            if composed {
                for key in ["task_path", "output_name"] {
                    charge(
                        (binding[key].as_str().map(str::len).unwrap_or(0) + input.len() + 1)
                            .checked_mul(edges.len() + 1)
                            .ok_or(Error("RESOURCE_LIMIT"))?,
                    )?;
                }
            }
            if matches!(binding["kind"].as_str(), Some("output" | "collection"))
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
    let nodes = if let Some(graph) = &asset_graph {
        graph.extend(payload, &managed, &index, &mut pairs, profile)?
    } else {
        tasks.len()
    };
    if composed {
        charge(nodes.checked_mul(4).ok_or(Error("RESOURCE_LIMIT"))?)?;
    }
    let mut outgoing = vec![Vec::new(); nodes];
    let mut incoming = vec![Vec::new(); nodes];
    let mut counts = vec![0usize; nodes];
    for (from, to) in pairs {
        charge(1)?;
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
        charge(1)?;
        visited += 1;
        for &child in &outgoing[node] {
            charge(1)?;
            counts[child] -= 1;
            if counts[child] == 0 {
                ready.push_back(child);
            }
        }
    }
    if visited != nodes {
        // Logical vertices are admission-only. Do not fabricate a task-only
        // source-map witness for a cycle involving a nonmaterialized asset.
        if counts[tasks.len()..].iter().any(|count| *count != 0) {
            return Err(Error("INVALID_ASSET_GRAPH_CYCLE"));
        }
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
    crate::keyed_expansions::validate_definition(record, profile, &index, &outgoing, &mut |n| {
        window_work = window_work.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
        charge(n)
    })?;
    Ok(AdmittedGraph {
        index,
        outgoing,
        incoming,
    })
}
