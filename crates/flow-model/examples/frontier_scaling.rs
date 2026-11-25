//! A14 development measurement over the current portable model.
use flow_model::{Error, identity, profile, workflow};
use serde_json::{Map, Value, json as object};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs,
    hint::black_box,
    time::Instant,
};

// An instrumented binary reports logical work but never wall-clock measurements.
const OBSERVING: bool = cfg!(feature = "frontier-observer");

fn observe<T>(measure: impl FnOnce() -> T) -> (T, Option<BTreeMap<&'static str, usize>>) {
    #[cfg(feature = "frontier-observer")]
    {
        let (result, counts) = flow_model::observe_frontier_work(measure);
        (result, Some(counts))
    }
    #[cfg(not(feature = "frontier-observer"))]
    {
        (measure(), None)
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
            "small_selection" if i > 0 && i != 3 => add(i - 1, "DATA"),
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
        object!({"arguments":{"targets":[{"task_path":names[2],"output_name":"data"}]}})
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
            workflow::frontier_for_with_meter(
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
    let (actual, counters) = observe(|| {
        workflow::frontier_for_with_meter(&command, &graph, &completed, p, &mut |x| {
            charges.push(x);
            Ok(())
        })
        .unwrap()
    });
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
    let e = graph["payload"]["edges"].as_array().unwrap().len();
    let outputs = completed
        .values()
        .map(|r| r["outputs"].as_object().unwrap().len())
        .sum::<usize>();
    if let Some(counters) = &counters {
        let count = |key: &str| counters.get(key).copied().unwrap_or(0);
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
            assert_eq!(count("selected_parent_visits"), expected.3);
        }
    }
    let cost = charges.iter().sum::<usize>();
    for cap in [cost - 1, cost] {
        let mut left = cap;
        let checked =
            workflow::frontier_for_with_meter(&command, &graph, &completed, p, &mut |x| {
                left = left.checked_sub(x).ok_or(Error("RESOURCE_LIMIT"))?;
                Ok(())
            });
        if cap == cost {
            assert_eq!(checked.unwrap(), actual);
        } else {
            assert_eq!(checked, Err(Error("RESOURCE_LIMIT")));
        }
    }
    let mut report = object!({"family":family,"v":n,"e":e,"completed":completed.len(),"output_slots":outputs,
        "selected_v":expected.2,"selected_e":expected.3,"ready":actual.0,"blocked":actual.1,
        "counts":counters,"callback_work":cost,"callback_stream_sha256":identity::blob_digest(&serde_json::to_vec(&charges).unwrap()),
        "fixed_point_edge_inspections":reference,"input_sha256":identity::blob_digest(&serde_json::to_vec(&object!({"command":command,"graph":graph,"completed":completed})).unwrap())});
    if OBSERVING {
        return report;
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
    report["timing"] = object!({"calibration":calibration,"calls_per_batch":calls,"warmups_ns":warmups,"samples_ns":samples,
        "median_ns_per_call":median,"relative_mad":mad/median,"timing_calibrated":calibrated,"timing_stable":mad/median<=0.5,"normalizer":normalizer,"normalized_median":median/normalizer});
    report
}

// Independent oracle for unpartitioned, unmapped EXECUTE-only static plans.
// Scan the fixture edges per unit, rather than constructing the model's index.
fn check_static_plan(command: &Value, graph: &Value, records: &Value) -> Result<(), String> {
    for field in ["partition", "task_partitions", "reuse_eligible"] {
        if command["arguments"].get(field).is_some() {
            return Err(format!("static plan oracle does not cover {field}"));
        }
    }
    if graph["payload"].get("keyed_expansions").is_some() {
        return Err("static plan oracle does not cover keyed expansions".into());
    }
    let tasks = graph["payload"]["tasks"].as_array().unwrap();
    let edges = graph["payload"]["edges"].as_array().unwrap();
    let targets = command["arguments"]
        .get("targets")
        .map(|x| x.as_array().unwrap());
    let mut selected: BTreeSet<_> = match targets {
        None => tasks.iter().map(|t| t["path"].as_str().unwrap()).collect(),
        Some(ts) => ts
            .iter()
            .map(|t| t["task_path"].as_str().unwrap())
            .collect(),
    };
    loop {
        let before = selected.len();
        for edge in edges {
            if selected.contains(edge["to_task"].as_str().unwrap()) {
                selected.insert(edge["from_task"].as_str().unwrap());
            }
        }
        if before == selected.len() {
            break;
        }
    }
    let units: BTreeSet<_> = tasks
        .iter()
        .flat_map(|task| {
            let path = task["path"].as_str().unwrap();
            let outputs = task["outputs"].as_array().unwrap();
            let ports = if outputs.is_empty() {
                vec![None]
            } else {
                outputs
                    .iter()
                    .map(|port| Some(port["name"].as_str().unwrap()))
                    .collect()
            };
            ports.into_iter().map(move |port| (path, port))
        })
        .filter(|(path, _)| selected.contains(path))
        .collect();
    let wire = |(path, port): (&str, Option<&str>)| object!({"task_path":path,"output_name":port,"mapped_key":null,"partition_key":null});
    let mut expected = BTreeMap::new();
    let mut explicit_units = BTreeMap::new();
    for &(path, port) in &units {
        let roots = targets
            .into_iter()
            .flatten()
            .filter(|target| target["task_path"] == path);
        let port_goal = port.is_some() && roots.clone().any(|t| t["output_name"].as_str() == port);
        let explicit =
            targets.is_none() || port_goal || roots.clone().any(|t| t["output_name"].is_null());
        let reason = match (targets.is_none(), explicit, roots.count() != 0) {
            (true, _, _) => "EXPLICIT_WORKFLOW",
            (_, true, _) => "EXPLICIT_WORKFLOW_TARGET",
            (_, _, true) => "WHOLE_TASK_OUTPUT_FOOTPRINT",
            _ => "REQUIRED_WORKFLOW_ANCESTOR",
        };
        let mut dependencies = BTreeSet::new();
        for edge in edges.iter().filter(|edge| edge["to_task"] == path) {
            let parent = edge["from_task"].as_str().unwrap();
            match edge["kind"].as_str().unwrap() {
                "DATA" => {
                    dependencies.insert((parent, Some(edge["output_name"].as_str().unwrap())));
                }
                "CONTROL" => {
                    dependencies.extend(units.iter().copied().filter(|(task, _)| *task == parent))
                }
                other => return Err(format!("unexpected fixture dependency {other}")),
            }
        }
        let entries = if port_goal {
            object!({"target_requirement":{"tag":"text","value":"EXPLICIT_PORT_PRESENT"}})
        } else {
            object!({})
        };
        if explicit {
            explicit_units.insert((path, port), wire((path, port)));
        }
        expected.insert(
            (path, port),
            object!({
                "unit":wire((path, port)),"action":"EXECUTE","reason_code":reason,
                "expected_result_id":null,"reason_arguments":{"tag":"map","entries":entries},
                "eligibility":if dependencies.is_empty() { "READY" } else { "PENDING" },
                "dependency_units":dependencies.into_iter().map(wire).collect::<Vec<_>>()
            }),
        );
    }
    let payload = &records["plan"]["payload"];
    for (field, mut remaining) in [("units", expected), ("selected_units", explicit_units)] {
        for row in payload[field]
            .as_array()
            .ok_or_else(|| format!("{field} is not an array"))?
        {
            let key = if field == "units" { &row["unit"] } else { row };
            let path = key["task_path"]
                .as_str()
                .ok_or_else(|| format!("missing task_path in {field}"))?;
            let key = (path, key["output_name"].as_str());
            let expected_row = remaining
                .remove(&key)
                .ok_or_else(|| format!("unexpected or repeated {key:?} in {field}"))?;
            if *row != expected_row {
                return Err(format!("incorrect {field} row for {key:?}"));
            }
        }
        if !remaining.is_empty() {
            return Err(format!("omitted {field}: {:?}", remaining.keys()));
        }
    }
    Ok(())
}

fn invocation(n: usize, p: &profile::OperationalProfile) -> Value {
    let (command, graph, _) = fixture("chain", n, 1);
    let mut completed = Map::new();
    let mut totals = BTreeMap::<&str, usize>::new();
    let mut work = 0usize;
    let mut elapsed = 0u128;
    for index in 0..n {
        let (actual, counts) = observe(|| {
            workflow::frontier_for_with_meter(&command, &graph, &completed, p, &mut |amount| {
                work += amount;
                Ok(())
            })
            .unwrap()
        });
        assert_eq!(actual, (vec![name(index, n, false)], vec![]));
        if let Some(counts) = counts {
            for (key, count) in counts {
                *totals.entry(key).or_default() += count;
            }
        } else {
            elapsed += batch(1, &command, &graph, &completed, p);
        }
        completed.insert(name(index,n,false),object!({"execution":"SUCCEEDED","required_outputs":"COMPLETE","outputs":{"data":{"presence":"PRESENT","value":null}}}));
    }
    if OBSERVING {
        assert_eq!(totals["frontier_tasks"], n * n);
        assert_eq!(totals["selection_tasks"], n * n);
        assert_eq!(totals["frontier_edges"], n * (n - 1));
        assert_eq!(totals["completed_entries"], n * (n - 1) / 2);
    }
    object!({"v":n,"calls":n,"counts":OBSERVING.then_some(totals),"callback_work":work,
        "uninstrumented_sum_ns":(!OBSERVING).then_some(elapsed),
        "scope":"Repeated per-call model reconstruction, not physical task execution or delta-only scheduling"})
}

fn series(p: &profile::OperationalProfile, protocol: &Value) -> Value {
    let mut rows = Vec::new();
    for family in protocol["families"].as_array().unwrap() {
        for n in protocol["sizes"].as_array().unwrap() {
            rows.push(case(
                family.as_str().unwrap(),
                n.as_u64().unwrap() as usize,
                1,
                p,
                protocol,
            ));
        }
    }
    let slot_spec = &protocol["completion_slot_sensitivity"];
    for slots in slot_spec["slots"].as_array().unwrap() {
        rows.push(case(
            "slots",
            slot_spec["nodes"].as_u64().unwrap() as usize,
            slots.as_u64().unwrap() as usize,
            p,
            protocol,
        ));
    }
    let invocations = [32, 64, 128, 256]
        .into_iter()
        .map(|n| invocation(n, p))
        .collect::<Vec<_>>();
    if OBSERVING {
        return object!({"checks_passed":true,"rows":rows,"invocations":invocations,"clock":"NOT_RUN_INSTRUMENTED"});
    }
    let mut spreads = BTreeMap::new();
    for family in protocol["families"].as_array().unwrap() {
        let values = rows
            .iter()
            .filter(|r| r["family"] == *family)
            .map(|r| r["timing"]["normalized_median"].as_f64().unwrap())
            .collect::<Vec<_>>();
        let low = values.iter().copied().fold(f64::INFINITY, f64::min);
        let high = values.iter().copied().fold(0.0, f64::max);
        spreads.insert(family.as_str().unwrap(), high / low);
    }
    let qualified = rows.iter().all(|row| {
        row["timing"]["timing_stable"] == true && row["timing"]["timing_calibrated"] == true
    }) && spreads.values().all(|spread| *spread <= 8.0);
    object!({"checks_passed":qualified,"rows":rows,"normalized_spreads":spreads,"invocations":invocations,"clock":"UNINSTRUMENTED_RELEASE_INSTANT"})
}

fn plan(p: &profile::OperationalProfile, input: &Value) -> Value {
    workflow::validate_definition(&input["outcome"]["definition"], p).unwrap();
    let construct = |charge: &mut dyn FnMut(usize) -> Result<(), Error>| {
        workflow::records_with_meter(
            &input["command"],
            &input["outcome"],
            input["baseline"].as_str().unwrap(),
            input["run"].as_str().unwrap(),
            input["generation"].as_str().unwrap(),
            p,
            &mut |amount| charge(amount),
        )
        .unwrap()
    };
    let mut charges = Vec::new();
    let (records, counts) = observe(|| {
        construct(&mut |amount| {
            charges.push(amount);
            Ok(())
        })
    });
    check_static_plan(&input["command"], &input["outcome"]["definition"], &records)
        .expect("independent static plan oracle");
    let elapsed = (!OBSERVING).then(|| {
        let start = Instant::now();
        black_box(construct(&mut |_| Ok(())));
        start.elapsed().as_nanos()
    });
    object!({"checks_passed":true,"records":records,"counts":counts,"callback_work":charges.iter().sum::<usize>(),
        "callback_stream_sha256":identity::blob_digest(&serde_json::to_vec(&charges).unwrap()),
        "oracle_scope":"STATIC_UNPARTITIONED_UNMAPPED_EXECUTE_PLAN_UNITS","single_plan_constructor_ns":elapsed})
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.len() != 4 || !matches!(args[0].as_str(), "series" | "plan") {
        return Err("usage: frontier_scaling <series|plan> PROFILE INPUT OUTPUT".into());
    }
    if !OBSERVING && cfg!(debug_assertions) {
        return Err("build with --release for uninstrumented timings".into());
    }
    let p = profile::parse(&fs::read(&args[1])?, true).unwrap();
    let input: Value = serde_json::from_slice(&fs::read(&args[2])?)?;
    let report = if args[0] == "series" {
        series(&p, &input)
    } else {
        plan(&p, &input)
    };
    fs::write(&args[3], serde_json::to_vec_pretty(&report)?)?;
    if report["checks_passed"] != true {
        return Err("timing criteria not met; all raw samples retained".into());
    }
    Ok(())
}

fn main() {
    run().unwrap();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn static_plan_oracle_rejects_missing_duplicate_and_corrupt_units() {
        let profile = profile::parse(
            include_bytes!("../../../benchmarks/frontier/profile-v1.json"),
            true,
        )
        .unwrap();
        let input: Value =
            serde_json::from_str(include_str!("../../../benchmarks/frontier/plan-v1.json"))
                .unwrap();
        let mut command = input["command"].clone();
        let outcome = &input["outcome"];
        let graph = &outcome["definition"];
        let construct = |command: &Value| {
            workflow::records(
                command,
                outcome,
                input["baseline"].as_str().unwrap(),
                input["run"].as_str().unwrap(),
                input["generation"].as_str().unwrap(),
                &profile,
            )
            .unwrap()
        };
        let records = construct(&command);
        assert_eq!(check_static_plan(&command, graph, &records), Ok(()));
        let mut changed = records.clone();
        let rows = changed["plan"]["payload"]["units"].as_array_mut().unwrap();
        let ancestors: Vec<_> = rows
            .iter()
            .enumerate()
            .filter(|(_, row)| row["reason_code"] == "REQUIRED_WORKFLOW_ANCESTOR")
            .map(|(i, _)| i)
            .collect();
        rows[ancestors[1]] = rows[ancestors[0]].clone();
        assert!(
            check_static_plan(&command, graph, &changed)
                .unwrap_err()
                .contains("repeated")
        );
        for (field, replacement) in [
            ("dependency_units", object!([])),
            ("eligibility", object!("READY")),
            ("expected_result_id", object!("forged")),
            (
                "reason_arguments",
                object!({"tag":"map","entries":{"unrelated":null}}),
            ),
        ] {
            let mut changed = records.clone();
            let row = changed["plan"]["payload"]["units"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|row| row["eligibility"] == "PENDING")
                .unwrap();
            row[field] = replacement;
            assert!(
                check_static_plan(&command, graph, &changed)
                    .unwrap_err()
                    .contains("incorrect")
            );
        }
        let mut changed = records.clone();
        let rows = changed["plan"]["payload"]["selected_units"]
            .as_array_mut()
            .unwrap();
        rows.push(rows[0].clone());
        assert!(
            check_static_plan(&command, graph, &changed)
                .unwrap_err()
                .contains("repeated")
        );
        command["arguments"]
            .as_object_mut()
            .unwrap()
            .remove("targets");
        assert_eq!(
            check_static_plan(&command, graph, &construct(&command)),
            Ok(())
        );
    }
}
