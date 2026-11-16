//! Structural callee controls. State Cartesian products are NOT native histories.
use flow_model::{
    Error, asset_graph, identity,
    keyed_expansions::GenerationPlan,
    profile::{self, OperationalProfile},
    workflow::{self, NonExecutionState as N},
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

fn profile() -> OperationalProfile {
    profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}
fn base() -> Value {
    serde_json::from_str(include_str!(
        "../../../tests/fixtures/generation-frontier-author/definition.json"
    ))
    .unwrap()
}
fn seal(d: &mut Value, p: &OperationalProfile) {
    d["record_id"] = identity::content_id("definition", &d["payload"], p.limits)
        .unwrap()
        .into();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    Missing,
    Success,
    Failed,
    Incomplete,
    Absent,
    Reused,
    Skipped,
    Canceled,
    Blocked,
    Uncertain,
}
use State::*;
const STATES: [State; 10] = [
    Missing, Success, Failed, Incomplete, Absent, Reused, Skipped, Canceled, Blocked, Uncertain,
];
impl State {
    fn receipt(self) -> Option<Value> {
        match self {
            Success | Failed | Incomplete | Absent | Reused => Some(json!({
                "execution": match self {Failed=>"FAILED",Reused=>"REUSED",_=>"SUCCEEDED"},
                "required_outputs": if self == Incomplete {"MISSING"} else {"COMPLETE"},
                "outputs":{"result":{"presence":if self == Absent {"ABSENT"} else {"PRESENT"}}}})),
            _ => None,
        }
    }
    fn classification(self) -> Option<N> {
        match self {
            Skipped => Some(N::Skipped),
            Canceled => Some(N::Canceled),
            Blocked => Some(N::Blocked),
            Uncertain => Some(N::Uncertain),
            _ => None,
        }
    }
    fn resolved(self) -> bool {
        self.receipt().is_some() || matches!(self, Skipped | Canceled)
    }
    fn good(self) -> bool {
        matches!(self, Success | Reused | Absent)
    }
}

// A declarative fixture specification, NOT extracted from GenerationPlan.
#[derive(Clone)]
struct Spec {
    tasks: Vec<&'static str>,
    edges: Vec<(&'static str, &'static str, bool)>, // true = actual DATA binding
    templates: Vec<(&'static str, &'static str)>,
    cohorts: Vec<Vec<&'static str>>,
    rules: BTreeMap<&'static str, &'static str>,
}
impl Spec {
    fn three() -> Self {
        Self {
            tasks: vec![
                "p", "q", "a", "x", "b", "bx", "c", "y", "h", "hy", "e", "z", "tail", "tailz",
                "free",
            ],
            edges: vec![
                ("p", "a", false),
                ("q", "x", false),
                ("a", "b", true),
                ("x", "bx", true),
                ("b", "c", false),
                ("bx", "y", false),
                ("c", "h", true),
                ("y", "hy", true),
                ("h", "e", false),
                ("hy", "z", false),
                ("e", "tail", true),
                ("z", "tailz", true),
            ],
            templates: vec![
                ("a", "p"),
                ("c", "b"),
                ("e", "h"),
                ("x", "q"),
                ("y", "bx"),
                ("z", "hy"),
            ],
            cohorts: vec![vec!["a", "x"], vec!["c", "y"], vec!["e", "z"]],
            rules: BTreeMap::new(),
        }
    }
    fn definition(&self, p: &OperationalProfile) -> Value {
        let mut d = base();
        let shape = d["payload"]["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["path"] == "rows")
            .unwrap()
            .clone();
        let mut tasks = Vec::new();
        for &path in &self.tasks {
            let mut t = shape.clone();
            t["path"] = path.into();
            t["bindings"] = json!({});
            let template = self.templates.iter().any(|(name, _)| *name == path);
            if template {
                t["bindings"]["chunk"] = json!({"kind":"literal","value":{"tag":"null"}});
            }
            t["outputs"][0]["codec"] = if template { "json" } else { "file" }.into();
            // Optional ABSENT is meaningful on these ports; template outputs remain required.
            t["outputs"][0]["optional"] = (!template).into();
            if self.templates.iter().any(|(_, producer)| *producer == path) {
                t["outputs"][0]["optional"] = false.into();
            }
            t["control_rule"] = self
                .rules
                .get(path)
                .copied()
                .unwrap_or("all_success")
                .into();
            for &(parent, child, data) in &self.edges {
                if data && child == path {
                    t["bindings"][format!("in_{parent}")] = json!({"kind":if self.templates.iter().any(|(n,_)| *n==parent) {"collection"} else {"output"},"task_path":parent,"output_name":"result"});
                }
            }
            tasks.push(t);
        }
        tasks.sort_by_key(|t| t["path"].as_str().unwrap().to_owned());
        d["payload"]["tasks"] = tasks.into();
        d["payload"]["edges"] = self.edges.iter().map(|&(a,b,data)| json!({"from_task":a,"to_task":b,"kind":if data {"DATA"} else {"CONTROL"},"output_name":if data {json!("result")} else {Value::Null},"input_name":if data {json!(format!("in_{a}"))} else {Value::Null}})).collect::<Vec<_>>().into();
        d["payload"]["keyed_expansions"] = json!({"format_version":2,"templates":self.templates.iter().map(|&(t,p)|json!({"task_path":t,"producer":{"task_path":p,"output_name":"result"},"input_names":["chunk"]})).collect::<Vec<_>>()});
        seal(&mut d, p);
        d
    }
}

// Independent truth-table predicates. 0=eligible, 1=waiting, 2=barrier.
// Deliberately no call to the production control evaluator.
fn control(rule: &str, parents: &[State]) -> u8 {
    if parents
        .iter()
        .any(|s| matches!(s, Incomplete | Blocked | Uncertain))
    {
        return 2;
    }
    let pending = parents.contains(&Missing);
    let any_success = parents.iter().any(|s| s.good());
    let forbidden = match rule {
        "all_success" => parents
            .iter()
            .any(|s| matches!(s, Failed | Skipped | Canceled)),
        "all_failed" => parents
            .iter()
            .any(|s| s.good() || matches!(s, Skipped | Canceled)),
        "none_failed_min_one_success" => parents.iter().any(|s| matches!(s, Failed | Canceled)),
        _ => false,
    };
    if forbidden {
        return 2;
    }
    match rule {
        "always" => 0,
        "one_success" if any_success => 0,
        "one_failed" if parents.contains(&Failed) => 0,
        "one_done" if any_success || parents.contains(&Failed) => 0,
        _ if pending => 1,
        "none_failed_min_one_success" | "one_success" | "all_done_min_one_success"
            if !any_success =>
        {
            2
        }
        "one_failed" | "one_done" => 2,
        _ => 0,
    }
}

// Scan ALL constraints repeatedly to a fixed point. No work queue, rank ordering,
// incremental adjacency or use of under-test cohorts. Ready is not execution proof.
fn reference(spec: &Spec, states: &BTreeMap<&str, State>) -> (Vec<String>, Vec<String>, bool) {
    let state = |p: &str| states.get(p).copied().unwrap_or(Missing);
    let mut blocked: BTreeSet<&str> = spec
        .tasks
        .iter()
        .copied()
        .filter(|p| matches!(state(p), Blocked | Uncertain))
        .collect();
    let mut waiting = BTreeSet::new();
    for &task in &spec.tasks {
        if state(task).resolved() {
            continue;
        }
        let mut control_parents = Vec::new();
        for &(parent, child, data) in &spec.edges {
            if child != task {
                continue;
            }
            if data {
                match state(parent) {
                    Missing => {
                        waiting.insert(task);
                    }
                    Success | Reused => {}
                    _ => {
                        blocked.insert(task);
                    }
                }
            } else {
                control_parents.push(state(parent));
            }
        }
        match control(
            spec.rules.get(task).copied().unwrap_or("all_success"),
            &control_parents,
        ) {
            1 => {
                waiting.insert(task);
            }
            2 => {
                blocked.insert(task);
            }
            _ => {}
        }
    }
    loop {
        let before = (blocked.clone(), waiting.clone());
        for &(a, b, _) in &spec.edges {
            if blocked.contains(a) && !state(b).resolved() {
                blocked.insert(b);
            }
        }
        // Reverse order makes this intentionally unlike the ascending implementation.
        for cohort in spec.cohorts.iter().rev() {
            let barrier = cohort
                .iter()
                .any(|p| blocked.contains(p) || matches!(state(p), Skipped | Canceled));
            let wait = cohort
                .iter()
                .any(|p| !state(p).resolved() && waiting.contains(p));
            for &p in cohort {
                if !state(p).resolved() {
                    if barrier {
                        blocked.insert(p);
                    } else if wait {
                        waiting.insert(p);
                    }
                }
            }
        }
        if before == (blocked.clone(), waiting.clone()) {
            break;
        }
    }
    let mut ready: Vec<_> = spec
        .tasks
        .iter()
        .filter(|p| !state(p).resolved() && !blocked.contains(**p) && !waiting.contains(**p))
        .map(|p| p.to_string())
        .collect();
    ready.sort();
    (
        ready,
        blocked.into_iter().map(str::to_owned).collect(),
        states.values().all(|s| s.receipt().is_none() || s.good()),
    )
}
fn check(spec: &Spec, plan: &GenerationPlan<'_>, states: &BTreeMap<&str, State>) {
    let receipts: Vec<_> = states
        .iter()
        .filter_map(|(&p, &s)| s.receipt().map(|v| (p, v)))
        .collect();
    let classified: Vec<_> = states
        .iter()
        .filter_map(|(&p, &s)| s.classification().map(|v| (p, v)))
        .collect();
    let receipts_before = receipts.clone();
    let expected = reference(spec, states);
    let actual = workflow::frontier_summary_for_generation_plan_with_meter(
        plan,
        receipts.iter().map(|(p, v)| (*p, v)),
        &classified,
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(
        (
            actual.ready(),
            actual.blocked(),
            actual.all_supplied_completions_succeeded()
        ),
        (expected.0.as_slice(), expected.1.as_slice(), expected.2),
        "{states:?}"
    );
    assert_eq!(receipts, receipts_before);
}

#[test]
fn independent_three_cohort_cartesian_fixed_point() {
    let p = profile();
    let spec = Spec::three();
    let d = spec.definition(&p);
    let plan = GenerationPlan::new_with_meter(&d, &p, &spec.tasks, &mut |_| Ok(())).unwrap();
    assert_eq!(
        plan.cohorts()
            .iter()
            .map(|c| c.templates().to_vec())
            .collect::<Vec<_>>(),
        spec.cohorts
    );
    let before = d.clone();
    let mut cases = 0;
    for (slots, done) in [
        (["q", "a", "x"], vec!["p"]),
        (["bx", "c", "y"], vec!["p", "q", "a", "x", "b"]),
        (
            ["hy", "e", "z"],
            vec!["p", "q", "a", "x", "b", "bx", "c", "y", "h"],
        ),
    ] {
        for s0 in STATES {
            for s1 in STATES {
                for s2 in STATES {
                    let mut states: BTreeMap<_, _> = done.iter().map(|&p| (p, Success)).collect();
                    states.extend([(slots[0], s0), (slots[1], s1), (slots[2], s2)]);
                    check(&spec, &plan, &states);
                    cases += 1;
                }
            }
        }
    }
    assert_eq!(cases, 3000);
    assert_eq!(d, before);
    println!("ORACLE_CASES three_cohort={cases}");
}

const RULES: [&str; 7] = [
    "all_success",
    "all_failed",
    "all_done",
    "one_failed",
    "one_success",
    "one_done",
    "all_done_min_one_success",
];
#[test]
fn ordinary_seven_rules_plus_required_data_cartesian() {
    let p = profile();
    let mut cases = 0;
    for rule in RULES {
        let mut spec = Spec::three();
        spec.tasks.extend(["left", "right", "data", "join"]);
        spec.edges.extend([
            ("left", "join", false),
            ("right", "join", false),
            ("data", "join", true),
        ]);
        spec.rules.insert("join", rule);
        let d = spec.definition(&p);
        let plan = GenerationPlan::new_with_meter(&d, &p, &spec.tasks, &mut |_| Ok(())).unwrap();
        for a in STATES {
            for b in STATES {
                for data in [Missing, Success, Absent, Incomplete] {
                    check(
                        &spec,
                        &plan,
                        &BTreeMap::from([("left", a), ("right", b), ("data", data)]),
                    );
                    cases += 1;
                }
            }
        }
    }
    assert_eq!(cases, 2800);
    println!("ORACLE_CASES ordinary_rules={cases}");
}

#[test]
fn named_sibling_later_final_barriers_and_resolved_exemption() {
    let p = profile();
    let spec = Spec::three();
    let d = spec.definition(&p);
    let plan = GenerationPlan::new_with_meter(&d, &p, &spec.tasks, &mut |_| Ok(())).unwrap();
    for (bad, required_block) in [
        ("x", vec!["a", "b", "c", "h", "e", "tail"]),
        ("y", vec!["c", "h", "e", "tail"]),
        ("z", vec!["e", "tail"]),
    ] {
        let mut states = BTreeMap::from([
            ("p", Success),
            ("q", Success),
            ("b", Success),
            ("bx", Success),
            ("h", Success),
            ("hy", Success),
        ]);
        // Avoid resolving the paths whose newly introduced barriers are under test.
        for name in &required_block {
            states.remove(name);
        }
        states.insert(bad, Skipped);
        check(&spec, &plan, &states);
        let summary = workflow::frontier_summary_for_generation_plan_with_meter(
            &plan,
            states.iter().filter_map(|_| None::<(&str, &Value)>),
            &[],
            &mut |_| Ok(()),
        )
        .unwrap();
        assert_eq!(summary.ready(), ["free", "p", "q"]);
        let expected = reference(&spec, &states);
        for path in required_block {
            assert!(expected.1.contains(&path.to_owned()), "{bad} -> {path}");
        }
        states.insert("a", Success);
        check(&spec, &plan, &states);
        assert!(!reference(&spec, &states).1.contains(&"a".to_owned()));
    }
    println!("ORACLE_CASES named_barriers=6");
}

#[test]
fn scope_conflicts_full_receipt_scan_and_immutable_borrows() {
    let p = profile();
    let spec = Spec::three();
    let d = spec.definition(&p);
    let before = d.clone();
    for selection in [vec![], vec!["free"], vec!["p", "a"]] {
        let plan = GenerationPlan::new_with_meter(&d, &p, &selection, &mut |_| Ok(())).unwrap();
        let s =
            workflow::frontier_summary_for_generation_plan_with_meter(&plan, [], &[], &mut |_| {
                Ok(())
            })
            .unwrap();
        assert_eq!(
            s.ready(),
            if selection.is_empty() {
                vec![]
            } else if selection == ["free"] {
                vec!["free"]
            } else {
                vec!["p"]
            }
        );
        let receipt = Success.receipt().unwrap();
        assert_eq!(
            workflow::frontier_summary_for_generation_plan_with_meter(
                &plan,
                [("tail", &receipt)],
                &[],
                &mut |_| Ok(())
            )
            .err(),
            Some(Error("WORKFLOW_SCOPE_MISMATCH"))
        );
        if selection == ["p", "a"] {
            let failed = Failed.receipt().unwrap();
            let summary = workflow::frontier_summary_for_generation_plan_with_meter(
                &plan,
                [("p", &failed)],
                &[],
                &mut |_| Ok(()),
            )
            .unwrap();
            assert_eq!(summary.blocked(), ["a"]);
            assert!(summary.ready().is_empty());
        }
    }
    let plan = GenerationPlan::new_with_meter(&d, &p, &spec.tasks, &mut |_| Ok(())).unwrap();
    let s = Success.receipt().unwrap();
    for completed in [vec![("bogus", &s)], vec![("p", &s), ("p", &s)]] {
        assert_eq!(
            workflow::frontier_summary_for_generation_plan_with_meter(
                &plan,
                completed,
                &[],
                &mut |_| Ok(())
            )
            .err(),
            Some(Error("WORKFLOW_SCOPE_MISMATCH"))
        );
    }
    for classified in [
        vec![("p", N::Skipped), ("p", N::Blocked)],
        vec![("bogus", N::Canceled)],
    ] {
        assert_eq!(
            workflow::frontier_summary_for_generation_plan_with_meter(
                &plan,
                [],
                &classified,
                &mut |_| Ok(())
            )
            .err(),
            Some(Error("WORKFLOW_SCOPE_MISMATCH"))
        );
    }
    assert_eq!(
        workflow::frontier_summary_for_generation_plan_with_meter(
            &plan,
            [("p", &s)],
            &[("p", N::Uncertain)],
            &mut |_| Ok(())
        )
        .err(),
        Some(Error("WORKFLOW_SCOPE_MISMATCH"))
    );
    let invalid = json!({"execution":"SUCCEEDED","required_outputs":"COMPLETE","outputs":{"late":{"presence":"INVALID"}}});
    assert_eq!(
        workflow::frontier_summary_for_generation_plan_with_meter(
            &plan,
            [("p", &s), ("tailz", &invalid)],
            &[],
            &mut |_| Ok(())
        )
        .err(),
        Some(Error("INVALID_RECORD"))
    );
    let unknown = json!({"execution":"UNKNOWN","required_outputs":"NOT_RUN","outputs":{}});
    assert_eq!(
        workflow::frontier_summary_for_generation_plan_with_meter(
            &plan,
            [("p", &unknown)],
            &[],
            &mut |_| Ok(())
        )
        .err(),
        Some(Error("INVALID_RECORD"))
    );
    let bare_missing = json!({"execution":"SUCCEEDED","required_outputs":"COMPLETE","outputs":{}});
    assert_eq!(
        workflow::frontier_summary_for_generation_plan_with_meter(
            &plan,
            [("a", &bare_missing)],
            &[],
            &mut |_| Ok(())
        )
        .err(),
        Some(Error("INVALID_RECORD"))
    );
    let not_run = json!({"execution":"SUCCEEDED","required_outputs":"NOT_RUN","outputs":{"result":{"presence":"PRESENT"}}});
    let summary = workflow::frontier_summary_for_generation_plan_with_meter(
        &plan,
        [("p", &not_run)],
        &[],
        &mut |_| Ok(()),
    )
    .unwrap();
    assert!(summary.blocked().contains(&"a".to_owned()));
    assert!(!summary.all_supplied_completions_succeeded());
    for (paths, error) in [
        (vec!["p", "p"], "INVALID_WORKFLOW_SCOPE"),
        (vec!["unknown"], "UNKNOWN_TASK_REFERENCE"),
        (vec!["h", "e"], "INCOMPLETE_EXPANSION_GENERATION_SELECTION"),
    ] {
        assert_eq!(
            GenerationPlan::new_with_meter(&d, &p, &paths, &mut |_| Ok(())).err(),
            Some(Error(error))
        );
    }
    assert_eq!(d, before);
    assert_eq!(plan.definition(), &before);
}

#[test]
fn independently_derived_cohort_work_and_inherited_failure_latch() {
    let p = profile();
    let spec = Spec::three();
    let d = spec.definition(&p);
    let plan = GenerationPlan::new_with_meter(&d, &p, &spec.tasks, &mut |_| Ok(())).unwrap();
    // All receipts missing: no blocked propagation, no completion parser or special rule.
    let expected = 2 * spec.tasks.iter().map(|s| s.len() + 16).sum::<usize>()
        + spec
            .edges
            .iter()
            .map(|(a, b, _)| a.len() + b.len() + 16)
            .sum::<usize>()
        + spec
            .templates
            .iter()
            .map(|(s, _)| s.len() + 16 + 2)
            .sum::<usize>();
    let mut actual = 0;
    workflow::frontier_summary_for_generation_plan_with_meter(&plan, [], &[], &mut |n| {
        actual += n;
        Ok(())
    })
    .unwrap();
    assert_eq!(actual, expected);
    for allowance in [0, expected - 1, expected] {
        let mut left = allowance;
        let result =
            workflow::frontier_summary_for_generation_plan_with_meter(&plan, [], &[], &mut |n| {
                left = left.checked_sub(n).ok_or(Error("INHERITED_LIMIT"))?;
                Ok(())
            });
        assert_eq!(
            result.err(),
            if allowance == expected {
                None
            } else {
                Some(Error("INHERITED_LIMIT"))
            }
        );
    }
    let mut calls = 0;
    let mut failed = false;
    let result =
        workflow::frontier_summary_for_generation_plan_with_meter(&plan, [], &[], &mut |_| {
            assert!(!failed, "callback called after refusal");
            calls += 1;
            if calls == 4 {
                failed = true;
                Err(Error("DISTINCT_CALLBACK_FAILURE"))
            } else {
                Ok(())
            }
        });
    assert_eq!(result.err(), Some(Error("DISTINCT_CALLBACK_FAILURE")));
    assert_eq!(calls, 4);
    println!("INDEPENDENT_EXPECTED_WORK {expected}");
}

#[test]
fn legal_original_profile_plan_then_frontier_local_work_exhaustion() {
    let p = profile();
    assert_eq!(p.limit("parser_work").unwrap(), 100000);
    let mut spec = Spec::three();
    spec.tasks = vec!["p", "a"];
    spec.edges = vec![("p", "a", false)];
    spec.templates = vec![("a", "p")];
    spec.cohorts = vec![vec!["a"]];
    let d = spec.definition(&p);
    let plan = GenerationPlan::new_with_meter(&d, &p, &spec.tasks, &mut |_| Ok(()))
        .expect("legal plan must precede frontier budget probe");
    let mut huge = Success.receipt().unwrap();
    huge["outputs"] = Value::Object(
        (0..3000)
            .map(|i| (format!("port_{i:024}"), json!({"presence":"PRESENT"})))
            .collect(),
    );
    let bytes = serde_json::to_vec(&huge).unwrap();
    assert!(bytes.len() < p.limits.bytes);
    // Each output object has only three value nodes: below the original node bound.
    assert!(3 * 3000 + 10 < p.limits.nodes);
    let mut charged = 0;
    let result = workflow::frontier_summary_for_generation_plan_with_meter(
        &plan,
        [("p", &huge)],
        &[],
        &mut |n| {
            charged += n;
            Ok(())
        },
    );
    assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
    assert!(charged <= 100000);
    assert!(charged > 99000);
    println!(
        "LOCAL_FRONTIER_REFUSAL successful_inherited_debits={charged} bytes={}",
        bytes.len()
    );
}

fn key(name: &str) -> Value {
    json!({"namespace":"independent","path":[name]})
}
fn scope() -> Value {
    json!({"name":["local"],"account_scope":"local","resource_scope":"local"})
}

#[test]
fn admitted_managed_alias_nested_view_mirrors_and_exact_missing_view_gate() {
    let p = profile();
    for kind in ["managed", "alias", "nested_view"] {
        let mut spec = Spec::three();
        spec.tasks.extend(["producer", "consumer"]);
        // Managed/alias DATA is real output provenance, never synthetic CONTROL.
        spec.edges
            .push(("producer", "consumer", kind != "nested_view"));
        // Put the logical path between rank0 A and rank1 C, rather than testing
        // an asset component unrelated to the independently declared cohorts.
        spec.edges
            .extend([("a", "producer", true), ("consumer", "c", false)]);
        let mut d = spec.definition(&p);
        d["payload"]["assets"] = json!([{"key":key("managed"),"scope":scope(),"task_path":"producer","output_name":"result","producer_name":"producer"}]);
        d["payload"]["asset_graph"] = json!({"external":[],"aliases":[],"reads":[]});
        let requested = if kind == "alias" {
            key("alias")
        } else if kind == "nested_view" {
            key("outer")
        } else {
            key("managed")
        };
        if kind == "alias" {
            d["payload"]["asset_graph"]["aliases"] =
                json!([{"key":key("alias"),"target":key("managed"),"scope":scope()}]);
        }
        let consumer = d["payload"]["tasks"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|t| t["path"] == "consumer")
            .unwrap();
        if kind == "nested_view" {
            let outer = json!({"key":key("outer"),"inputs":[key("inner")],"scope":scope(),"expression":"outer opaque"});
            let parsed: asset_graph::ViewDeclaration =
                serde_json::from_value(outer.clone()).unwrap();
            consumer["bindings"]["view"] = json!({"kind":"literal","value":asset_graph::view_descriptor_value(&parsed.key,&parsed,p.limits).unwrap()});
            d["payload"]["asset_graph"]["views"] = json!([{"key":key("inner"),"inputs":[key("managed")],"scope":scope(),"expression":"inner opaque"},outer]);
        }
        d["payload"]["asset_graph"]["reads"] = json!([{"task_path":"consumer","input_name":if kind=="nested_view" {"view"} else {"in_producer"},"key":requested}]);
        seal(&mut d, &p);
        let plan = GenerationPlan::new_with_meter(&d, &p, &spec.tasks, &mut |_| Ok(()))
            .unwrap_or_else(|e| panic!("ADMITTED {kind}: {e:?}"));
        for state in STATES {
            check(&spec, &plan, &BTreeMap::from([("producer", state)]));
        }
        // Even a permissive pure control predicate is not materialized-view proof.
        if kind == "nested_view" {
            let mut no_edge = d.clone();
            no_edge["payload"]["edges"]
                .as_array_mut()
                .unwrap()
                .retain(|e| !(e["from_task"] == "producer" && e["to_task"] == "consumer"));
            seal(&mut no_edge, &p);
            assert_eq!(
                GenerationPlan::new_with_meter(&no_edge, &p, &spec.tasks, &mut |_| Ok(())).err(),
                Some(Error("VIEW_PREREQUISITE_MISMATCH"))
            );
            let t = d["payload"]["tasks"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|t| t["path"] == "consumer")
                .unwrap();
            t["control_rule"] = "all_done".into();
            seal(&mut d, &p);
            let permissive =
                GenerationPlan::new_with_meter(&d, &p, &spec.tasks, &mut |_| Ok(())).unwrap();
            let failed = Failed.receipt().unwrap();
            let s = workflow::frontier_summary_for_generation_plan_with_meter(
                &permissive,
                [("producer", &failed)],
                &[],
                &mut |_| Ok(()),
            )
            .unwrap();
            assert!(s.ready().contains(&"consumer".to_owned()));
        }
    }
    println!(
        "ORACLE_CASES admitted_assets=30; declaration-only view readiness is NOT native asset proof"
    );
}
