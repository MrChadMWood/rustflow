//! Finite A14 observer. Shipping functions are timed; owned copies only count work.
pub use flow_model::{
    Error, Limits, asset, binding, identity, json, partition, profile, task_context, task_output,
    value,
};
#[path = "../../../qualification/progress/LF-T014/frontier-scaling-v1/owned/definition.rs"]
#[rustfmt::skip]
pub mod definition;
use serde_json::{Map, Value, json as object};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs,
    hint::black_box,
    path::Path,
    time::Instant,
};
#[path = "../../../qualification/progress/LF-T014/frontier-scaling-v1/owned/plan.rs"]
#[rustfmt::skip]
pub mod plan;
#[path = "../../../qualification/progress/LF-T014/frontier-scaling-v1/owned/workflow.rs"]
#[rustfmt::skip]
pub mod workflow;
#[path = "../../../qualification/progress/LF-T014/frontier-scaling-v1/owned/workflow_selection.rs"]
#[rustfmt::skip]
pub mod workflow_selection;

pub mod observer {
    use super::*;
    use std::cell::RefCell;
    thread_local! { static COUNTS: RefCell<BTreeMap<&'static str,u64>> = const { RefCell::new(BTreeMap::new()) }; }
    pub fn add(name: &'static str, count: u64) {
        COUNTS.with(|state| *state.borrow_mut().entry(name).or_default() += count);
    }
    pub fn visit(name: &'static str) {
        add(name, 1);
    }
    fn take() -> BTreeMap<&'static str, u64> {
        COUNTS.with(|state| std::mem::take(&mut *state.borrow_mut()))
    }
    pub fn reset() {
        take();
    }
    pub fn result() -> Value {
        object!(take())
    }
}

fn name(index: usize, n: usize, reverse: bool) -> String {
    format!("n{:05}", if reverse { n - 1 - index } else { index })
}

fn fixture(family: &str, n: usize, slots: usize) -> (Value, Value, Map<String, Value>) {
    let reverse = matches!(family, "failure" | "barrier");
    let names = (0..n).map(|i| name(i, n, reverse)).collect::<Vec<_>>();
    let mut tasks = Vec::new();
    let mut edges = Vec::new();
    let mut completed = Map::new();
    let mut last_data = None;
    for i in 0..n {
        let ports = if family == "slots" {
            (0..slots).map(|p| format!("p{p:03}")).collect::<Vec<_>>()
        } else if family == "mixed" && i % 4 == 0 {
            vec![]
        } else if family == "mixed" && i % 4 == 1 {
            vec!["data".into(), "other".into()]
        } else {
            vec!["data".into()]
        };
        tasks.push(object!({"path":names[i],"outputs":ports.iter().map(|p|object!({"name":p})).collect::<Vec<_>>()}));
        let mut add = |parent: usize, kind: &str| {
            edges.push(object!({"from_task":names[parent],"to_task":names[i],
            "kind":kind,"output_name":if kind=="DATA"{Some("data")}else{None}}))
        };
        match family {
            "chain" if i > 0 => add(i - 1, "DATA"),
            "failure" | "barrier" if i > 0 && i < n - 1 => {
                add(i - 1, if i % 2 == 0 { "DATA" } else { "CONTROL" })
            }
            "fanin" if i > 0 && i < n - 1 => add(0, "DATA"),
            "fanin" if i == n - 1 => {
                for parent in 1..n - 1 {
                    add(parent, "CONTROL");
                }
            }
            "mixed" => {
                if i % 2 == 1 {
                    add(i - 1, "CONTROL");
                }
                if !ports.is_empty() {
                    if let Some(parent) = last_data {
                        add(parent, "DATA");
                    }
                    last_data = Some(i);
                }
            }
            _ => {}
        }
        let fail = reverse && i == 0;
        let done = fail
            || (family == "barrier" && i == n / 2)
            || (matches!(family, "chain" | "wide" | "mixed" | "slots") && i < n / 2)
            || (family == "fanin" && (i == 0 || (i < n - 1 && i % 2 == 0)));
        if done {
            let outputs = if fail {
                Map::new()
            } else {
                ports.iter().map(|p|(p.clone(),object!({"presence":
                if family=="mixed" && (i==1 || i==n/2-1) && p=="data" {"ABSENT"}else{"PRESENT"},"value":null}))).collect()
            };
            completed.insert(names[i].clone(),object!({"execution":if fail{"FAILED"}else if family=="mixed" && i%3==1{"REUSED"}else{"SUCCEEDED"},
                "required_outputs":if fail{"NOT_RUN"}else{"COMPLETE"},"outputs":outputs}));
        }
    }
    tasks.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
    let command = if family == "small_selection" {
        object!({"arguments":{"targets":[{"task_path":names[0],"output_name":"data"}]}})
    } else {
        object!({"arguments":{}})
    };
    (
        command,
        object!({"payload":{"tasks":tasks,"edges":edges}}),
        completed,
    )
}

fn permits(receipt: &Value, edge: &Value) -> bool {
    matches!(receipt["execution"].as_str(), Some("SUCCEEDED" | "REUSED"))
        && receipt["required_outputs"] == "COMPLETE"
        && (edge["kind"] == "CONTROL"
            || receipt["outputs"][edge["output_name"].as_str().unwrap()]["presence"] == "PRESENT")
}

// Independent specification: topological state evaluation, not blocked-node worklist.
fn specification(
    command: &Value,
    graph: &Value,
    completed: &Map<String, Value>,
) -> (Vec<String>, Vec<String>, usize, usize) {
    let tasks = graph["payload"]["tasks"].as_array().unwrap();
    let edges = graph["payload"]["edges"].as_array().unwrap();
    let mut selected = if let Some(targets) = command["arguments"].get("targets") {
        targets
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["task_path"].as_str().unwrap())
            .collect::<BTreeSet<_>>()
    } else {
        tasks.iter().map(|t| t["path"].as_str().unwrap()).collect()
    };
    loop {
        let before = selected.len();
        for edge in edges {
            if selected.contains(edge["to_task"].as_str().unwrap()) {
                selected.insert(edge["from_task"].as_str().unwrap());
            }
        }
        if selected.len() == before {
            break;
        }
    }
    let mut parents: BTreeMap<&str, Vec<&Value>> = BTreeMap::new();
    let mut children: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut remaining = selected
        .iter()
        .map(|p| (*p, 0usize))
        .collect::<BTreeMap<_, _>>();
    let mut selected_edges = 0;
    for edge in edges {
        let parent = edge["from_task"].as_str().unwrap();
        let child = edge["to_task"].as_str().unwrap();
        if !selected.contains(child) {
            continue;
        }
        selected_edges += 1;
        parents.entry(child).or_default().push(edge);
        children.entry(parent).or_default().push(child);
        *remaining.get_mut(child).unwrap() += 1;
    }
    let mut pending = remaining
        .iter()
        .filter_map(|(p, n)| (*n == 0).then_some(*p))
        .collect::<VecDeque<_>>();
    let mut blocked = BTreeSet::new();
    let mut ready = BTreeSet::new();
    let mut visited = 0;
    while let Some(path) = pending.pop_front() {
        visited += 1;
        if !completed.contains_key(path) {
            let mut waits = false;
            let mut fails = false;
            for edge in parents.get(path).into_iter().flatten() {
                let parent = edge["from_task"].as_str().unwrap();
                if let Some(receipt) = completed.get(parent) {
                    fails |= !permits(receipt, edge);
                } else {
                    fails |= blocked.contains(parent);
                    waits = true;
                }
            }
            if fails {
                blocked.insert(path);
            } else if !waits {
                ready.insert(path);
            }
        }
        for child in children.get(path).into_iter().flatten() {
            let count = remaining.get_mut(child).unwrap();
            *count -= 1;
            if *count == 0 {
                pending.push_back(child);
            }
        }
    }
    assert_eq!(visited, selected.len());
    (
        ready.into_iter().map(str::to_owned).collect(),
        blocked.into_iter().map(str::to_owned).collect(),
        selected.len(),
        selected_edges,
    )
}

// Deliberately simple historical scan-to-fixed-point oracle; bounded to small N.
fn fixed_point(graph: &Value, completed: &Map<String, Value>) -> ((Vec<String>, Vec<String>), u64) {
    let tasks = graph["payload"]["tasks"].as_array().unwrap();
    let edges = graph["payload"]["edges"].as_array().unwrap();
    let mut blocked = BTreeSet::new();
    let mut scans = 0;
    loop {
        let before = blocked.len();
        for task in tasks {
            let path = task["path"].as_str().unwrap();
            if completed.contains_key(path) {
                continue;
            }
            for edge in edges {
                scans += 1;
                if edge["to_task"] != path {
                    continue;
                }
                let parent = edge["from_task"].as_str().unwrap();
                if blocked.contains(parent)
                    || completed.get(parent).is_some_and(|r| !permits(r, edge))
                {
                    blocked.insert(path);
                    break;
                }
            }
        }
        if blocked.len() == before {
            break;
        }
    }
    let mut ready = Vec::new();
    for task in tasks {
        let path = task["path"].as_str().unwrap();
        if completed.contains_key(path) || blocked.contains(path) {
            continue;
        }
        let mut waits = false;
        for edge in edges {
            scans += 1;
            if edge["to_task"] == path
                && !completed.contains_key(edge["from_task"].as_str().unwrap())
            {
                waits = true;
            }
        }
        if !waits {
            ready.push(path.to_owned());
        }
    }
    ready.sort();
    (
        (ready, blocked.into_iter().map(str::to_owned).collect()),
        scans,
    )
}

fn batch(
    calls: usize,
    command: &Value,
    graph: &Value,
    completed: &Map<String, Value>,
    profile: &profile::OperationalProfile,
) -> u128 {
    let start = Instant::now();
    for _ in 0..calls {
        black_box(
            flow_model::workflow::frontier_for_with_meter(
                black_box(command),
                black_box(graph),
                black_box(completed),
                black_box(profile),
                &mut |_| Ok(()),
            )
            .unwrap(),
        );
    }
    start.elapsed().as_nanos()
}

fn case(
    family: &str,
    n: usize,
    slots: usize,
    p: &profile::OperationalProfile,
    protocol: &Value,
) -> Value {
    let (command, graph, completed) = fixture(family, n, slots);
    let expected = specification(&command, &graph, &completed);
    let mut charges = Vec::new();
    let actual =
        flow_model::workflow::frontier_for_with_meter(&command, &graph, &completed, p, &mut |x| {
            charges.push(x);
            Ok(())
        })
        .unwrap();
    assert_eq!((&actual.0, &actual.1), (&expected.0, &expected.1));
    let reference = if n <= protocol["fixed_point_oracle_max_nodes"].as_u64().unwrap() as usize
        && family != "small_selection"
    {
        let (reference, scans) = fixed_point(&graph, &completed);
        assert_eq!(reference, actual);
        Some(scans)
    } else {
        None
    };
    observer::reset();
    let mut observed_charges = Vec::new();
    let observed = workflow::frontier_for_with_meter(&command, &graph, &completed, p, &mut |x| {
        observed_charges.push(x);
        Ok(())
    })
    .unwrap();
    assert_eq!(observed, actual);
    assert_eq!(observed_charges, charges);
    let counters = observer::result();
    let count = |key: &str| counters[key].as_u64().unwrap_or(0) as usize;
    let e = graph["payload"]["edges"].as_array().unwrap().len();
    let outputs = completed
        .values()
        .map(|r| r["outputs"].as_object().unwrap().len())
        .sum::<usize>();
    assert_eq!(count("frontier_tasks"), n);
    assert_eq!(count("frontier_edges"), e);
    assert_eq!(count("selection_tasks"), n);
    assert_eq!(count("completed_entries"), completed.len());
    assert_eq!(count("output_slots"), outputs);
    assert_eq!(count("ready_candidates"), expected.2);
    assert_eq!(count("adjacency_insertions"), expected.3);
    assert_eq!(
        count("queue_pops"),
        count("queue_initial") + count("queue_pushes")
    );
    assert!(count("queue_pops") <= expected.2 && count("propagated_edges") <= expected.3);
    assert_eq!(count("ready_emissions"), actual.0.len());
    assert_eq!(count("blocked_emissions"), actual.1.len());
    if family == "small_selection" {
        assert_eq!(count("selection_edges"), e);
    }
    let cost = charges.iter().sum::<usize>();
    for cap in [cost - 1, cost] {
        let mut left = cap;
        let checked = flow_model::workflow::frontier_for_with_meter(
            &command,
            &graph,
            &completed,
            p,
            &mut |x| {
                left = left.checked_sub(x).ok_or(Error("RESOURCE_LIMIT"))?;
                Ok(())
            },
        );
        if cap == cost {
            assert_eq!(checked.unwrap(), actual);
        } else {
            assert_eq!(checked, Err(Error("RESOURCE_LIMIT")));
        }
    }
    let min = protocol["timing"]["calibration_minimum_ns"]
        .as_u64()
        .unwrap() as u128;
    let max = protocol["timing"]["maximum_batch_calls"].as_u64().unwrap() as usize;
    let mut calls = 1;
    let mut calibration = Vec::new();
    loop {
        let ns = batch(calls, &command, &graph, &completed, p);
        eprintln!(
            "{}",
            object!({"family":family,"v":n,"slots":slots,"stage":"calibration","calls":calls,"ns":ns})
        );
        calibration.push(object!({"calls":calls,"ns":ns}));
        if ns >= min {
            break;
        }
        if calls == max {
            break;
        }
        calls = (calls * 2).min(max);
    }
    let warmups = (0..protocol["timing"]["warmup_batches"].as_u64().unwrap())
        .map(|_| batch(calls, &command, &graph, &completed, p))
        .collect::<Vec<_>>();
    let samples = (0..protocol["timing"]["measured_batches"].as_u64().unwrap())
        .map(|_| batch(calls, &command, &graph, &completed, p))
        .collect::<Vec<_>>();
    eprintln!(
        "{}",
        object!({"family":family,"v":n,"slots":slots,"stage":"samples","calls":calls,"warmups_ns":warmups,"samples_ns":samples})
    );
    let calibrated = calibration.last().unwrap()["ns"].as_u64().unwrap() as u128 >= min;
    let mut per_call = samples
        .iter()
        .map(|x| *x as f64 / calls as f64)
        .collect::<Vec<_>>();
    per_call.sort_by(f64::total_cmp);
    let median = per_call[per_call.len() / 2];
    let mut deviations = per_call
        .iter()
        .map(|x| (x - median).abs())
        .collect::<Vec<_>>();
    deviations.sort_by(f64::total_cmp);
    let mad = deviations[deviations.len() / 2];
    let normalizer =
        (n + e + completed.len() + outputs + expected.2 + actual.0.len() + actual.1.len()) as f64
            * (1.0 + (n.max(2) as f64).log2());
    object!({"family":family,"v":n,"e":e,"completed":completed.len(),"output_slots":outputs,
        "selected_v":expected.2,"selected_e":expected.3,"ready":actual.0,"blocked":actual.1,
        "counts":counters,"callback_work":cost,"callback_stream_sha256":identity::blob_digest(&serde_json::to_vec(&charges).unwrap()),
        "fixed_point_edge_inspections":reference,"input_sha256":identity::blob_digest(&serde_json::to_vec(&object!({"command":command,"graph":graph,"completed":completed})).unwrap()),
        "calibration":calibration,"calls_per_batch":calls,"warmups_ns":warmups,"samples_ns":samples,
        "median_ns_per_call":median,"relative_mad":mad/median,"timing_calibrated":calibrated,"timing_stable":mad/median<=0.5,"normalizer":normalizer,"normalized_median":median/normalizer})
}

fn reason_check(command: &Value, graph: &Value, records: &Value) {
    let empty = Map::new();
    let (_, _, _, _) = specification(command, graph, &empty);
    let tasks = graph["payload"]["tasks"].as_array().unwrap();
    let edges = graph["payload"]["edges"].as_array().unwrap();
    let targets = command["arguments"]
        .get("targets")
        .map(|x| x.as_array().unwrap());
    let mut selected = if let Some(targets) = targets {
        targets
            .iter()
            .map(|t| t["task_path"].as_str().unwrap())
            .collect::<BTreeSet<_>>()
    } else {
        tasks.iter().map(|t| t["path"].as_str().unwrap()).collect()
    };
    loop {
        let before = selected.len();
        for edge in edges {
            if selected.contains(edge["to_task"].as_str().unwrap()) {
                selected.insert(edge["from_task"].as_str().unwrap());
            }
        }
        if selected.len() == before {
            break;
        }
    }
    let mut expected = BTreeMap::new();
    for task in tasks {
        let path = task["path"].as_str().unwrap();
        if !selected.contains(path) {
            continue;
        }
        let ports = task["outputs"].as_array().unwrap();
        let names = if ports.is_empty() {
            vec![None]
        } else {
            ports.iter().map(|p| p["name"].as_str()).collect()
        };
        for port in names {
            let roots = targets.map(|ts| {
                ts.iter()
                    .filter(|t| t["task_path"] == path)
                    .collect::<Vec<_>>()
            });
            let root = roots.as_ref().is_some_and(|ts| !ts.is_empty());
            let port_goal = roots.as_ref().is_some_and(|ts| {
                ts.iter()
                    .any(|t| port.is_some() && t["output_name"].as_str() == port)
            });
            let explicit = targets.is_none()
                || roots
                    .as_ref()
                    .is_some_and(|ts| ts.iter().any(|t| t["output_name"].is_null()))
                || port_goal;
            let reason = if targets.is_none() {
                "EXPLICIT_WORKFLOW"
            } else if explicit {
                "EXPLICIT_WORKFLOW_TARGET"
            } else if root {
                "WHOLE_TASK_OUTPUT_FOOTPRINT"
            } else {
                "REQUIRED_WORKFLOW_ANCESTOR"
            };
            expected.insert((path, port), (reason, port_goal, explicit));
        }
    }
    let units = records["plan"]["payload"]["units"].as_array().unwrap();
    assert_eq!(units.len(), expected.len());
    let mut expected_selected = BTreeSet::new();
    for unit in units {
        let key = (
            unit["unit"]["task_path"].as_str().unwrap(),
            unit["unit"]["output_name"].as_str(),
        );
        let &(reason, port, explicit) = expected.get(&key).unwrap();
        assert_eq!(unit["reason_code"], reason);
        assert_eq!(unit["action"], "EXECUTE");
        assert_eq!(
            unit["reason_arguments"]["entries"]
                .get("target_requirement")
                .is_some(),
            port
        );
        if port {
            assert_eq!(
                unit["reason_arguments"]["entries"]["target_requirement"]["value"],
                "EXPLICIT_PORT_PRESENT"
            );
        }
        if explicit {
            expected_selected.insert(key);
        }
    }
    let actual_selected = records["plan"]["payload"]["selected_units"]
        .as_array()
        .unwrap()
        .iter()
        .map(|u| (u["task_path"].as_str().unwrap(), u["output_name"].as_str()))
        .collect::<BTreeSet<_>>();
    assert_eq!(actual_selected, expected_selected);
}

fn invocation(n: usize, p: &profile::OperationalProfile) -> Value {
    let (command, graph, _) = fixture("chain", n, 1);
    let mut completed = Map::new();
    let mut totals = BTreeMap::<String, u64>::new();
    let mut work = 0usize;
    let mut elapsed = 0u128;
    for index in 0..n {
        observer::reset();
        let mut charges = Vec::new();
        let observed =
            workflow::frontier_for_with_meter(&command, &graph, &completed, p, &mut |x| {
                charges.push(x);
                Ok(())
            })
            .unwrap();
        let start = Instant::now();
        let actual = flow_model::workflow::frontier_for_with_meter(
            &command,
            &graph,
            &completed,
            p,
            &mut |_| Ok(()),
        )
        .unwrap();
        elapsed += start.elapsed().as_nanos();
        assert_eq!(observed, actual);
        assert_eq!(actual, (vec![name(index, n, false)], vec![]));
        work += charges.iter().sum::<usize>();
        for (key, count) in observer::result().as_object().unwrap() {
            *totals.entry(key.clone()).or_default() += count.as_u64().unwrap();
        }
        completed.insert(name(index,n,false),object!({"execution":"SUCCEEDED","required_outputs":"COMPLETE","outputs":{"data":{"presence":"PRESENT","value":null}}}));
    }
    assert_eq!(totals["frontier_tasks"], (n * n) as u64);
    assert_eq!(totals["selection_tasks"], (n * n) as u64);
    assert_eq!(totals["frontier_edges"], (n * (n - 1)) as u64);
    assert_eq!(totals["completed_entries"], (n * (n - 1) / 2) as u64);
    object!({"v":n,"calls":n,"counts":totals,"callback_work":work,"uninstrumented_sum_ns":elapsed,
        "scope":"Repeated per-call model reconstruction, not physical task execution or delta-only scheduling"})
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    assert_eq!(args.len(), 4);
    let p = profile::parse(&fs::read(&args[1])?, true).unwrap();
    if args[0] == "series" {
        let protocol: Value = serde_json::from_slice(&fs::read(&args[2])?)?;
        let mut rows = Vec::new();
        for family in protocol["families"].as_array().unwrap() {
            for n in protocol["sizes"].as_array().unwrap() {
                rows.push(case(
                    family.as_str().unwrap(),
                    n.as_u64().unwrap() as usize,
                    1,
                    &p,
                    &protocol,
                ));
            }
        }
        for slots in protocol["completion_slot_sensitivity"]["slots"]
            .as_array()
            .unwrap()
        {
            rows.push(case(
                "slots",
                64,
                slots.as_u64().unwrap() as usize,
                &p,
                &protocol,
            ));
        }
        let mut spreads = BTreeMap::new();
        for family in protocol["families"].as_array().unwrap() {
            let values = rows
                .iter()
                .filter(|r| r["family"] == *family)
                .map(|r| r["normalized_median"].as_f64().unwrap())
                .collect::<Vec<_>>();
            let low = values.iter().copied().fold(f64::INFINITY, f64::min);
            let high = values.iter().copied().fold(0.0, f64::max);
            spreads.insert(family.as_str().unwrap(), high / low);
        }
        let invocations = [32, 64, 128, 256]
            .into_iter()
            .map(|n| invocation(n, &p))
            .collect::<Vec<_>>();
        let qualified = rows
            .iter()
            .all(|row| row["timing_stable"] == true && row["timing_calibrated"] == true)
            && spreads.values().all(|spread| *spread <= 8.0);
        fs::write(
            &args[3],
            serde_json::to_vec_pretty(
                &object!({"checks_passed":qualified,"rows":rows,"normalized_spreads":spreads,"invocations":invocations,"clock":"UNINSTRUMENTED_RELEASE_INSTANT"}),
            )?,
        )?;
        assert!(
            qualified,
            "timing qualification failed; all raw samples retained"
        );
    } else if args[0] == "plan" {
        let input: Value = serde_json::from_slice(&fs::read(&args[2])?)?;
        flow_model::workflow::validate_definition(&input["outcome"]["definition"], &p).unwrap();
        let mut charges = Vec::new();
        let start = Instant::now();
        let records = flow_model::workflow::records_with_meter(
            &input["command"],
            &input["outcome"],
            input["baseline"].as_str().unwrap(),
            input["run"].as_str().unwrap(),
            input["generation"].as_str().unwrap(),
            &p,
            &mut |x| {
                charges.push(x);
                Ok(())
            },
        )
        .unwrap();
        let plan_constructor_ns = start.elapsed().as_nanos();
        observer::reset();
        let mut observer_charges = Vec::new();
        let observed = workflow::records_with_meter(
            &input["command"],
            &input["outcome"],
            input["baseline"].as_str().unwrap(),
            input["run"].as_str().unwrap(),
            input["generation"].as_str().unwrap(),
            &p,
            &mut |x| {
                observer_charges.push(x);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(records, observed);
        assert_eq!(charges, observer_charges);
        reason_check(&input["command"], &input["outcome"]["definition"], &records);
        fs::write(
            Path::new(&args[3]),
            serde_json::to_vec_pretty(
                &object!({"checks_passed":true,"records":records,"counts":observer::result(),"callback_work":charges.iter().sum::<usize>(),"complete_reason_oracle":true,"single_plan_constructor_ns":plan_constructor_ns}),
            )?,
        )?;
    } else {
        panic!("unsupported mode");
    }
    Ok(())
}
fn main() {
    run().unwrap();
}
