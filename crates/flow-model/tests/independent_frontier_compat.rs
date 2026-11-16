//! Identical historical raw/selected API controls compile on frozen Model V2.
//! Minimal fixtures are intentional: these APIs do not admit full Definitions.
use flow_model::{
    Error, profile,
    workflow::{self, NonExecutionState as N},
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
const PATHS: [&str; 6] = ["a", "free", "p", "q", "tail", "x"];
const EDGES: [(&str, &str); 3] = [("p", "a"), ("q", "x"), ("a", "tail")];
fn fixture() -> Value {
    json!({"payload":{
    "tasks":PATHS.iter().map(|p|json!({"path":p})).collect::<Vec<_>>(),
    "edges":EDGES.iter().map(|(a,b)|json!({"from_task":a,"to_task":b,"kind":"CONTROL","output_name":null})).collect::<Vec<_>>(),
    "keyed_expansions":{"format_version":1,"templates":[{"task_path":"a"},{"task_path":"x"}]}}})
}
// 0 missing, 1 S, 2 F, 3 incomplete, 4 absent optional, 5 reused, 6 K, 7 C, 8 B, 9 U.
fn receipt(s: u8) -> Option<Value> {
    if (1..=5).contains(&s) {
        Some(
            json!({"execution":if s==2 {"FAILED"}else if s==5 {"REUSED"}else{"SUCCEEDED"},"required_outputs":if s==3 {"MISSING"}else{"COMPLETE"},"outputs":{"result":{"presence":if s==4 {"ABSENT"}else{"PRESENT"}}}}),
        )
    } else {
        None
    }
}
fn classification(s: u8) -> Option<N> {
    match s {
        6 => Some(N::Skipped),
        7 => Some(N::Canceled),
        8 => Some(N::Blocked),
        9 => Some(N::Uncertain),
        _ => None,
    }
}
fn good(s: u8) -> bool {
    matches!(s, 1 | 4 | 5)
}
fn resolved(s: u8) -> bool {
    (1..=7).contains(&s)
}
fn oracle(states: &BTreeMap<&str, u8>) -> (Vec<String>, Vec<String>, bool, usize) {
    let state = |p: &str| *states.get(p).unwrap_or(&0);
    let mut b: BTreeSet<_> = PATHS
        .into_iter()
        .filter(|p| matches!(state(p), 8 | 9))
        .collect();
    let mut w = BTreeSet::new();
    for (a, c) in EDGES {
        if !resolved(state(c)) {
            if state(a) == 0 {
                w.insert(c);
            } else if !good(state(a)) {
                b.insert(c);
            }
        }
    }
    loop {
        let before = (b.clone(), w.clone());
        for (a, c) in EDGES {
            if b.contains(a) && !resolved(state(c)) {
                b.insert(c);
            }
        }
        let barrier = ["a", "x"]
            .iter()
            .any(|p| b.contains(p) || matches!(state(p), 6 | 7));
        let wait = ["a", "x"]
            .iter()
            .any(|p| !resolved(state(p)) && w.contains(p));
        for p in ["a", "x"] {
            if !resolved(state(p)) {
                if barrier {
                    b.insert(p);
                } else if wait {
                    w.insert(p);
                }
            }
        }
        if before == (b.clone(), w.clone()) {
            break;
        }
    }
    let ready = PATHS
        .into_iter()
        .filter(|p| !resolved(state(p)) && !b.contains(p) && !w.contains(p))
        .map(str::to_owned)
        .collect();
    // Independent finite summation; not measuring then calling that measurement an oracle.
    let work = 2 * PATHS.iter().map(|p| p.len() + 16).sum::<usize>()
        + EDGES
            .iter()
            .map(|(a, c)| a.len() + c.len() + 16)
            .sum::<usize>()
        + states
            .iter()
            .filter(|(_, s)| receipt(**s).is_some())
            .map(|(p, _)| p.len() + 16 + "result".len() + 16)
            .sum::<usize>()
        + states
            .iter()
            .filter(|(_, s)| classification(**s).is_some())
            .map(|(p, _)| p.len() + 32)
            .sum::<usize>()
        + EDGES
            .iter()
            .filter(|(a, _)| b.contains(a))
            .map(|(a, c)| a.len() + c.len() + 16)
            .sum::<usize>()
        + ["a", "x"].iter().map(|p| p.len() + 1 + 2).sum::<usize>()
        + b.iter().map(|p| p.len() + 16).sum::<usize>();
    (
        ready,
        b.into_iter().map(str::to_owned).collect(),
        states.values().all(|s| receipt(*s).is_none() || good(*s)),
        work,
    )
}
fn run(states: BTreeMap<&str, u8>, raw: bool) -> usize {
    let d = fixture();
    let before = d.clone();
    let p = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let command = json!({"arguments":{}});
    let completed: serde_json::Map<_, _> = states
        .iter()
        .filter_map(|(p, s)| receipt(*s).map(|v| (p.to_string(), v)))
        .collect();
    let classified: Vec<_> = states
        .iter()
        .filter_map(|(&p, &s)| classification(s).map(|v| (p, v)))
        .collect();
    let expected = oracle(&states);
    // No-target selection scans every task; floor(log2(6)) = 2.
    let selection = PATHS.iter().map(|p| p.len() * 3 + 16).sum::<usize>();
    let mut charged = 0;
    let summary = workflow::frontier_summary_for_classified_with_meter(
        &command,
        &d,
        completed.iter().map(|(p, v)| (p.as_str(), v)),
        &classified,
        &p,
        &mut |n| {
            charged += n;
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(
        (
            summary.ready(),
            summary.blocked(),
            summary.all_supplied_completions_succeeded()
        ),
        (expected.0.as_slice(), expected.1.as_slice(), expected.2),
        "{states:?}"
    );
    assert_eq!(charged, expected.3 + selection, "{states:?}");
    if raw {
        assert!(classified.is_empty());
        assert_eq!(
            workflow::frontier(&d, &completed).unwrap(),
            (expected.0.clone(), expected.1.clone())
        );
        let mut owned_work = 0;
        assert_eq!(
            workflow::frontier_for_with_meter(&command, &d, &completed, &p, &mut |n| {
                owned_work += n;
                Ok(())
            })
            .unwrap(),
            (expected.0.clone(), expected.1.clone())
        );
        let mut borrowed_work = 0;
        assert_eq!(
            workflow::frontier_for_borrowed_with_meter(
                &command,
                &d,
                completed.iter().map(|(p, v)| (p.as_str(), v)),
                &p,
                &mut |n| {
                    borrowed_work += n;
                    Ok(())
                }
            )
            .unwrap(),
            (expected.0, expected.1)
        );
        assert_eq!(owned_work, charged);
        assert_eq!(borrowed_work, charged);
    }
    assert_eq!(d, before);
    charged
}
#[test]
fn v1_receipt_cartesian_raw_selected_borrowed_exact_counteroracle() {
    let mut total = 0;
    let mut cases = 0;
    for a in 0..6 {
        for b in 0..6 {
            for family in 0..6 {
                total += run(BTreeMap::from([("p", a), ("q", b), ("a", family)]), true);
                cases += 1;
            }
        }
    }
    assert_eq!(cases, 216);
    println!("V1_ORACLE_CASES receipts={cases} summed_classified_work={total}");
}
#[test]
fn v1_classified_families_late_barriers_and_resolved_exact_counteroracle() {
    let mut total = 0;
    let mut cases = 0;
    for a in 0..10 {
        for x in 0..10 {
            total += run(
                BTreeMap::from([("p", 1), ("q", 1), ("a", a), ("x", x)]),
                false,
            );
            cases += 1;
        }
    }
    assert_eq!(cases, 100);
    println!("V1_ORACLE_CASES classifications={cases} summed_classified_work={total}");
}
#[test]
fn raw_non1_requires_checked_plan_not_implicit_legacy_batch() {
    let mut d = fixture();
    let p = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let command = json!({"arguments":{}});
    let empty = serde_json::Map::new();
    for version in [json!(2), json!(3), Value::Null, json!("2")] {
        d["payload"]["keyed_expansions"]["format_version"] = version;
        assert_eq!(
            workflow::frontier(&d, &empty),
            Err(Error("GENERATION_PLAN_REQUIRED"))
        );
        assert_eq!(
            workflow::frontier_for_with_meter(&command, &d, &empty, &p, &mut |_| Ok(())),
            Err(Error("GENERATION_PLAN_REQUIRED"))
        );
        assert_eq!(
            workflow::frontier_for_borrowed_with_meter(&command, &d, [], &p, &mut |_| Ok(())),
            Err(Error("GENERATION_PLAN_REQUIRED"))
        );
        assert_eq!(
            workflow::frontier_summary_for_classified_with_meter(
                &command,
                &d,
                [],
                &[],
                &p,
                &mut |_| Ok(())
            )
            .err(),
            Some(Error("GENERATION_PLAN_REQUIRED"))
        );
    }
}
