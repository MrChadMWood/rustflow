//! Non-execution classifications are separate from output completion receipts.
use flow_model::{
    Error,
    workflow::{NonExecutionState, frontier_summary_for_classified_with_meter},
};
use serde_json::{Value, json};

fn profile() -> flow_model::profile::OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

fn graph(rule: &str, data: bool) -> Value {
    let mut graph = json!({"payload":{"tasks":[{"path":"p"},
        {"path":"join","control_rule":rule}],"edges":[
        {"from_task":"p","to_task":"join","kind":"CONTROL","output_name":null}]}});
    if data {
        graph["payload"]["edges"]
            .as_array_mut()
            .unwrap()
            .push(json!(
                {"from_task":"p","to_task":"join","kind":"DATA","output_name":"data"}
            ));
    }
    graph
}

#[test]
fn skip_and_cancel_are_terminal_control_facts_but_never_data_production() {
    let p = profile();
    let command = json!({"arguments":{}});
    for state in [NonExecutionState::Skipped, NonExecutionState::Canceled] {
        for rule in [
            "all_success",
            "all_failed",
            "all_done",
            "none_failed_min_one_success",
            "one_success",
            "always",
        ] {
            for data in [false, true] {
                let definition = graph(rule, data);
                let summary = frontier_summary_for_classified_with_meter(
                    &command,
                    &definition,
                    [],
                    &[("p", state)],
                    &p,
                    &mut |_| Ok(()),
                )
                .unwrap();
                let permitted = !data && matches!(rule, "all_done" | "always");
                let expected_ready = if permitted { vec!["join"] } else { vec![] };
                let expected_blocked = if permitted { vec![] } else { vec!["join"] };
                assert_eq!(summary.ready(), expected_ready);
                assert_eq!(summary.blocked(), expected_blocked);
            }
        }
    }
}

#[test]
fn uncertainty_and_prerequisite_classifications_block_even_always() {
    let p = profile();
    for state in [NonExecutionState::Blocked, NonExecutionState::Uncertain] {
        let definition = graph("always", false);
        let summary = frontier_summary_for_classified_with_meter(
            &json!({"arguments":{}}),
            &definition,
            [],
            &[("p", state)],
            &p,
            &mut |_| Ok(()),
        )
        .unwrap();
        assert!(summary.ready().is_empty());
        assert_eq!(summary.blocked(), &["join", "p"]);
    }
}

#[test]
fn pending_native_decision_is_waiting_not_terminal_failure_or_skip() {
    let p = profile();
    for data in [false, true] {
        let definition = graph("all_success", data);
        let summary = frontier_summary_for_classified_with_meter(
            &json!({"arguments":{}}),
            &definition,
            [],
            &[("p", NonExecutionState::Waiting)],
            &p,
            &mut |_| Ok(()),
        )
        .unwrap();
        assert!(summary.ready().is_empty());
        assert!(summary.blocked().is_empty());
    }
}

#[test]
fn classifications_cannot_override_receipts_or_escape_scope_or_repeat() {
    let p = profile();
    let definition = graph("all_done", false);
    let command = json!({"arguments":{}});
    let receipt = json!({"execution":"SUCCEEDED","required_outputs":"COMPLETE","outputs":{}});
    for classified in [
        vec![("missing", NonExecutionState::Skipped)],
        vec![
            ("p", NonExecutionState::Skipped),
            ("p", NonExecutionState::Canceled),
        ],
    ] {
        assert_eq!(
            frontier_summary_for_classified_with_meter(
                &command,
                &definition,
                [],
                &classified,
                &p,
                &mut |_| Ok(()),
            )
            .err(),
            Some(Error("WORKFLOW_SCOPE_MISMATCH"))
        );
    }
    assert_eq!(
        frontier_summary_for_classified_with_meter(
            &command,
            &definition,
            [("p", &receipt)],
            &[("p", NonExecutionState::Skipped)],
            &p,
            &mut |_| Ok(()),
        )
        .err(),
        Some(Error("WORKFLOW_SCOPE_MISMATCH"))
    );
    // Target p excludes join; even a well-typed classification cannot extend it.
    assert_eq!(
        frontier_summary_for_classified_with_meter(
            &json!({"arguments":{"targets":[{"task_path":"p","output_name":null}]}}),
            &definition,
            [],
            &[("join", NonExecutionState::Skipped)],
            &p,
            &mut |_| Ok(()),
        )
        .err(),
        Some(Error("WORKFLOW_SCOPE_MISMATCH"))
    );
}

#[test]
fn classified_frontier_matches_independent_seven_state_oracle() {
    let p = profile();
    let command = json!({"arguments":{}});
    let mut comparisons = 0;
    for rule in [
        "all_success",
        "all_failed",
        "all_done",
        "none_failed_min_one_success",
        "one_success",
        "always",
    ] {
        for left in 0..7 {
            for right in 0..7 {
                for data_mask in 0..4 {
                    let states = [left, right];
                    let mut definition = json!({"payload":{"tasks":[{"path":"p"},{"path":"q"},
                        {"path":"join","control_rule":rule}],"edges":[
                        {"from_task":"p","to_task":"join","kind":"CONTROL","output_name":null},
                        {"from_task":"q","to_task":"join","kind":"CONTROL","output_name":null}]}});
                    let mut completed = Vec::new();
                    let mut classified = Vec::new();
                    let mut ready = Vec::new();
                    let mut blocked = Vec::new();
                    let mut data_blocked = false;
                    let mut data_waiting = false;
                    for (index, path) in ["p", "q"].into_iter().enumerate() {
                        match states[index] {
                            0 | 1 => completed.push((path, json!({
                                "execution":if states[index] == 0 { "SUCCEEDED" } else { "FAILED" },
                                "required_outputs":"COMPLETE","outputs":{"data":{"presence":"PRESENT"}}
                            }))),
                            2 => {
                                classified.push((path, NonExecutionState::Blocked));
                                blocked.push(path.to_owned());
                            }
                            3 => ready.push(path.to_owned()),
                            4 => classified.push((path, NonExecutionState::Skipped)),
                            5 => classified.push((path, NonExecutionState::Canceled)),
                            6 => {
                                classified.push((path, NonExecutionState::Uncertain));
                                blocked.push(path.to_owned());
                            }
                            _ => unreachable!(),
                        }
                        if data_mask & (1 << index) != 0 {
                            definition["payload"]["edges"].as_array_mut().unwrap().push(json!(
                                {"from_task":path,"to_task":"join","kind":"DATA","output_name":"data"}
                            ));
                            data_waiting |= states[index] == 3;
                            data_blocked |= !matches!(states[index], 0 | 3);
                        }
                    }
                    // Independent truth conditions; no call to the shared
                    // predicate, parser or completion projection in the oracle.
                    let success = states.contains(&0);
                    let pending = states.contains(&3);
                    let satisfied = match rule {
                        "all_success" => states.iter().all(|s| *s == 0),
                        "all_failed" => states.iter().all(|s| *s == 1),
                        "all_done" => !pending,
                        "none_failed_min_one_success" => {
                            !pending && success && states.iter().all(|s| matches!(s, 0 | 4))
                        }
                        "one_success" => success,
                        "always" => true,
                        _ => unreachable!(),
                    };
                    let impossible = match rule {
                        "all_success" => states.iter().any(|s| matches!(s, 1 | 4 | 5)),
                        "all_failed" => states.iter().any(|s| matches!(s, 0 | 4 | 5)),
                        "none_failed_min_one_success" => {
                            states.iter().any(|s| matches!(s, 1 | 5)) || (!success && !pending)
                        }
                        "one_success" => !success && !pending,
                        _ => false,
                    };
                    let join_blocked =
                        data_blocked || states.contains(&2) || states.contains(&6) || impossible;
                    if join_blocked {
                        blocked.push("join".into());
                    } else if !data_waiting && satisfied {
                        ready.push("join".into());
                    }
                    ready.sort();
                    blocked.sort();
                    let summary = frontier_summary_for_classified_with_meter(
                        &command,
                        &definition,
                        completed.iter().map(|(path, value)| (*path, value)),
                        &classified,
                        &p,
                        &mut |_| Ok(()),
                    )
                    .unwrap();
                    assert_eq!(
                        summary.ready(),
                        ready,
                        "rule={rule} states={states:?} data={data_mask}"
                    );
                    assert_eq!(
                        summary.blocked(),
                        blocked,
                        "rule={rule} states={states:?} data={data_mask}"
                    );
                    comparisons += 1;
                }
            }
        }
    }
    assert_eq!(comparisons, 1176);
}

#[test]
fn classifications_are_metered_and_stop_without_mutating_inputs() {
    let p = profile();
    let command = json!({"arguments":{}});
    let definition = graph("all_done", false);
    let classified = [("p", NonExecutionState::Skipped)];
    let original = (definition.clone(), classified);
    let mut work = 0;
    frontier_summary_for_classified_with_meter(
        &command,
        &definition,
        [],
        &classified,
        &p,
        &mut |n| {
            work += n;
            Ok(())
        },
    )
    .unwrap();
    for allowance in [work, work - 1, 0] {
        let mut left = allowance;
        let mut failed = false;
        let result = frontier_summary_for_classified_with_meter(
            &command,
            &definition,
            [],
            &classified,
            &p,
            &mut |n| {
                assert!(!failed);
                match left.checked_sub(n) {
                    Some(next) => {
                        left = next;
                        Ok(())
                    }
                    None => {
                        failed = true;
                        Err(Error("RESOURCE_LIMIT"))
                    }
                }
            },
        );
        if allowance == work {
            assert_eq!(result.unwrap().ready(), &["join"]);
            assert_eq!(left, 0);
        } else {
            assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
            assert!(failed);
        }
        assert_eq!((&definition, classified), (&original.0, original.1));
    }
}

#[test]
fn upstream_barriers_do_not_rewrite_terminal_skip_or_cancel_facts() {
    let p = profile();
    for upstream in [NonExecutionState::Blocked, NonExecutionState::Uncertain] {
        for terminal in [NonExecutionState::Skipped, NonExecutionState::Canceled] {
            let mut definition = json!({"payload":{"tasks":[{"path":"p"},
                {"path":"terminal"},{"path":"join","control_rule":"all_done"}],"edges":[
                {"from_task":"p","to_task":"terminal","kind":"CONTROL","output_name":null},
                {"from_task":"terminal","to_task":"join","kind":"CONTROL","output_name":null}]}});
            let command = json!({"arguments":{}});
            let classified = [("p", upstream), ("terminal", terminal)];
            let summary = frontier_summary_for_classified_with_meter(
                &command,
                &definition,
                [],
                &classified,
                &p,
                &mut |_| Ok(()),
            )
            .unwrap();
            // This is a direct-parent projection, not a bypass of relevant
            // invocation/scope barriers. Those still require native guards.
            assert_eq!(summary.ready(), &["join"]);
            assert_eq!(summary.blocked(), &["p"]);
            definition["payload"]["edges"][0]
                .as_object_mut()
                .unwrap()
                .remove("output_name");
            assert_eq!(
                frontier_summary_for_classified_with_meter(
                    &command,
                    &definition,
                    [],
                    &classified,
                    &p,
                    &mut |_| Ok(()),
                )
                .err(),
                Some(Error("INVALID_RECORD"))
            );
        }
    }
}

#[test]
fn empty_classifications_preserve_legacy_borrowed_results_and_charge_sequence() {
    let p = profile();
    let command = json!({"arguments":{}});
    for rule in ["all_success", "all_failed", "one_success", "all_done"] {
        for data in [false, true] {
            for execution in ["SUCCEEDED", "FAILED"] {
                let definition = graph(rule, data);
                let receipt = json!({"execution":execution,"required_outputs":"COMPLETE",
                    "outputs":{"data":{"presence":"PRESENT"}}});
                let mut old_charges = Vec::new();
                let old = flow_model::workflow::frontier_summary_for_borrowed_with_meter(
                    &command,
                    &definition,
                    [("p", &receipt)],
                    &p,
                    &mut |n| {
                        old_charges.push(n);
                        Ok(())
                    },
                )
                .unwrap();
                let mut new_charges = Vec::new();
                let new = frontier_summary_for_classified_with_meter(
                    &command,
                    &definition,
                    [("p", &receipt)],
                    &[],
                    &p,
                    &mut |n| {
                        new_charges.push(n);
                        Ok(())
                    },
                )
                .unwrap();
                assert_eq!(old.ready(), new.ready());
                assert_eq!(old.blocked(), new.blocked());
                assert_eq!(
                    old.all_supplied_completions_succeeded(),
                    new.all_supplied_completions_succeeded()
                );
                assert_eq!(old_charges, new_charges);
            }
        }
    }
}

const SELECTED_JOIN: &str = "all_done_min_one_success";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum JoinParent {
    Succeeded,
    Failed,
    Canceled,
    Skipped,
    Waiting,
    Blocked,
    Uncertain,
}

impl JoinParent {
    const ALL: [Self; 7] = [
        Self::Succeeded,
        Self::Failed,
        Self::Canceled,
        Self::Skipped,
        Self::Waiting,
        Self::Blocked,
        Self::Uncertain,
    ];
}

fn selected_join_graph(parents: &[&str], data_mask: usize) -> Value {
    selected_control_graph(SELECTED_JOIN, parents, data_mask)
}

fn selected_control_graph(rule: &str, parents: &[&str], data_mask: usize) -> Value {
    let mut tasks: Vec<Value> = parents.iter().map(|path| json!({"path":path})).collect();
    tasks.push(json!({"path":"join","control_rule":rule}));
    let mut edges = Vec::new();
    for (index, path) in parents.iter().enumerate() {
        edges.push(json!({"from_task":path,"to_task":"join",
            "kind":"CONTROL","output_name":null}));
        if data_mask & (1 << index) != 0 {
            edges.push(json!({"from_task":path,"to_task":"join",
                "kind":"DATA","output_name":"data"}));
        }
    }
    json!({"payload":{"tasks":tasks,"edges":edges}})
}

fn join_receipt(execution: &str) -> Value {
    json!({"execution":execution,"required_outputs":"COMPLETE",
        "outputs":{"data":{"presence":"PRESENT"}}})
}

#[test]
fn selected_join_matches_independent_two_and_three_parent_oracle() {
    use JoinParent::*;

    let p = profile();
    let command = json!({"arguments":{}});
    let mut comparisons = 0;
    for parent_count in [2, 3] {
        let paths = &["p", "q", "r"][..parent_count];
        for mut encoded in 0..7_usize.pow(parent_count as u32) {
            let mut states = Vec::new();
            for _ in paths {
                states.push(JoinParent::ALL[encoded % 7]);
                encoded /= 7;
            }
            for data_mask in 0..(1 << parent_count) {
                let definition = selected_join_graph(paths, data_mask);
                let mut completed = Vec::new();
                let mut classified = Vec::new();
                let mut ready = Vec::new();
                let mut blocked = Vec::new();
                for (&path, state) in paths.iter().zip(&states) {
                    match state {
                        Succeeded => completed.push((path, join_receipt("SUCCEEDED"))),
                        Failed => completed.push((path, join_receipt("FAILED"))),
                        Canceled => classified.push((path, NonExecutionState::Canceled)),
                        Skipped => classified.push((path, NonExecutionState::Skipped)),
                        Waiting => ready.push(path),
                        Blocked | Uncertain => {
                            classified.push((
                                path,
                                if *state == Blocked {
                                    NonExecutionState::Blocked
                                } else {
                                    NonExecutionState::Uncertain
                                },
                            ));
                            blocked.push(path);
                        }
                    }
                }
                // Independent conditions, not the shared predicate or parser.
                // A success plus a failure cannot hide a late W, B or U.
                let barrier = states
                    .iter()
                    .any(|state| matches!(state, Blocked | Uncertain));
                let waiting = states.contains(&Waiting);
                let success = states.contains(&Succeeded);
                let data_blocked = states.iter().enumerate().any(|(index, state)| {
                    data_mask & (1 << index) != 0 && !matches!(state, Succeeded | Waiting)
                });
                let data_waiting = states
                    .iter()
                    .enumerate()
                    .any(|(index, state)| data_mask & (1 << index) != 0 && *state == Waiting);
                if barrier || data_blocked || (!waiting && !success) {
                    blocked.push("join");
                } else if !waiting && !data_waiting && success {
                    ready.push("join");
                }
                // Pending means join is in neither collection. Compare the
                // entire frontier as well as its exact join outcome.
                ready.sort();
                blocked.sort();
                let summary = frontier_summary_for_classified_with_meter(
                    &command,
                    &definition,
                    completed.iter().map(|(path, value)| (*path, value)),
                    &classified,
                    &p,
                    &mut |_| Ok(()),
                )
                .unwrap();
                assert_eq!(summary.ready(), ready, "states={states:?} data={data_mask}");
                assert_eq!(
                    summary.blocked(),
                    blocked,
                    "states={states:?} data={data_mask}"
                );
                comparisons += 1;
            }
        }
    }
    assert_eq!(comparisons, 2940);
}

#[test]
fn selected_join_rejects_noncanonical_rules_but_preserves_missing_legacy_default() {
    let p = profile();
    let command = json!({"arguments":{}});
    let receipt = join_receipt("SUCCEEDED");
    for invalid in [
        json!(false),
        Value::Null,
        json!("ALL_DONE_MIN_ONE_SUCCESS"),
        json!("all_done_min_one_success "),
        json!("all_skipped"),
        json!("none_failed"),
        json!("none_skipped"),
    ] {
        let mut definition = selected_join_graph(&["p"], 0);
        definition["payload"]["tasks"][1]["control_rule"] = invalid;
        let original = definition.clone();
        assert_eq!(
            frontier_summary_for_classified_with_meter(
                &command,
                &definition,
                [("p", &receipt)],
                &[],
                &p,
                &mut |_| Ok(()),
            )
            .err(),
            Some(Error("INVALID_CONTROL_RULE"))
        );
        assert_eq!(definition, original);
    }
    let mut definition = selected_join_graph(&["p"], 0);
    definition["payload"]["tasks"][1]
        .as_object_mut()
        .unwrap()
        .remove("control_rule");
    let summary = frontier_summary_for_classified_with_meter(
        &command,
        &definition,
        [("p", &receipt)],
        &[],
        &p,
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(summary.ready(), &["join"]);
    assert!(summary.blocked().is_empty());
    // Workflow's narrow activation must not broaden the public legacy parser.
    assert_eq!(
        flow_model::control::ControlRule::try_from(SELECTED_JOIN).err(),
        Some(Error("INVALID_CONTROL_RULE"))
    );
}

#[test]
fn selected_join_validates_late_receipts_edges_and_classifications_before_returning() {
    selected_control_validates_late_evidence(SELECTED_JOIN, "SUCCEEDED");
}

#[test]
fn one_failed_validates_late_receipts_edges_and_classifications_before_returning() {
    selected_control_validates_late_evidence("one_failed", "FAILED");
}

fn selected_control_validates_late_evidence(rule: &str, execution: &str) {
    let p = profile();
    let command = json!({"arguments":{}});
    let definition = selected_control_graph(rule, &["p", "q", "r"], 0);
    let satisfying_receipt = join_receipt(execution);
    let failure = join_receipt("FAILED");
    let mut invalid_receipts = vec![json!(false), Value::Null];
    let mut invalid = join_receipt("SUCCEEDED");
    invalid["outputs"] = json!([]);
    invalid_receipts.push(invalid);
    let mut invalid = join_receipt("SUCCEEDED");
    invalid["outputs"]["data"]["presence"] = json!(false);
    invalid_receipts.push(invalid);
    let mut invalid = join_receipt("SUCCEEDED");
    invalid["required_outputs"] = Value::Null;
    invalid_receipts.push(invalid);
    for invalid in &invalid_receipts {
        let original = (command.clone(), definition.clone(), invalid.clone());
        assert_eq!(
            frontier_summary_for_classified_with_meter(
                &command,
                &definition,
                [("p", &satisfying_receipt), ("q", &failure), ("r", invalid)],
                &[],
                &p,
                &mut |_| Ok(()),
            )
            .err(),
            Some(Error("INVALID_RECORD"))
        );
        assert_eq!(
            (&command, &definition, invalid),
            (&original.0, &original.1, &original.2)
        );
    }
    let mut invalid_definition = definition.clone();
    invalid_definition["payload"]["edges"][2]
        .as_object_mut()
        .unwrap()
        .remove("output_name");
    let original = invalid_definition.clone();
    assert_eq!(
        frontier_summary_for_classified_with_meter(
            &command,
            &invalid_definition,
            [("p", &satisfying_receipt), ("q", &failure)],
            &[("r", NonExecutionState::Skipped)],
            &p,
            &mut |_| Ok(()),
        )
        .err(),
        Some(Error("INVALID_RECORD"))
    );
    assert_eq!(invalid_definition, original);
    for classified in [
        vec![
            ("r", NonExecutionState::Skipped),
            ("r", NonExecutionState::Canceled),
        ],
        vec![
            ("r", NonExecutionState::Skipped),
            ("missing", NonExecutionState::Uncertain),
        ],
        vec![
            ("r", NonExecutionState::Skipped),
            ("p", NonExecutionState::Blocked),
        ],
    ] {
        let original = classified.clone();
        assert_eq!(
            frontier_summary_for_classified_with_meter(
                &command,
                &definition,
                [("p", &satisfying_receipt), ("q", &failure)],
                &classified,
                &p,
                &mut |_| Ok(()),
            )
            .err(),
            Some(Error("WORKFLOW_SCOPE_MISMATCH"))
        );
        assert_eq!(classified, original);
    }
}

#[test]
fn selected_join_meters_all_classifications_with_exact_short_and_zero_allowances() {
    selected_control_meters_all_classifications(SELECTED_JOIN, "SUCCEEDED");
}

#[test]
fn one_failed_meters_all_classifications_with_exact_short_and_zero_allowances() {
    selected_control_meters_all_classifications("one_failed", "FAILED");
}

fn selected_control_meters_all_classifications(rule: &str, execution: &str) {
    let p = profile();
    let command = json!({"arguments":{}});
    let definition = selected_control_graph(rule, &["p", "q", "r"], 0);
    let satisfying_receipt = join_receipt(execution);
    for state in [
        NonExecutionState::Skipped,
        NonExecutionState::Blocked,
        NonExecutionState::Uncertain,
    ] {
        let classified = [("q", NonExecutionState::Canceled), ("r", state)];
        let original = (
            command.clone(),
            definition.clone(),
            satisfying_receipt.clone(),
            classified,
        );
        let mut charges = Vec::new();
        frontier_summary_for_classified_with_meter(
            &command,
            &definition,
            [("p", &satisfying_receipt)],
            &classified,
            &p,
            &mut |n| {
                charges.push(n);
                Ok(())
            },
        )
        .unwrap();
        // Each one-byte path's classification is charged len + 32, even
        // after a satisfying terminal receipt or when the last parent is a barrier.
        assert_eq!(
            charges.iter().filter(|&&n| n == 33).count(),
            classified.len()
        );
        assert_eq!(charges.iter().filter(|&&n| n == 1).count(), 3);
        let work: usize = charges.iter().sum();
        for allowance in [work, work - 1, 0] {
            let mut left = allowance;
            let mut failed = false;
            let result = frontier_summary_for_classified_with_meter(
                &command,
                &definition,
                [("p", &satisfying_receipt)],
                &classified,
                &p,
                &mut |n| {
                    assert!(!failed, "no work may follow a rejected charge");
                    match left.checked_sub(n) {
                        Some(next) => {
                            left = next;
                            Ok(())
                        }
                        None => {
                            failed = true;
                            Err(Error("RESOURCE_LIMIT"))
                        }
                    }
                },
            );
            if allowance == work {
                let summary = result.unwrap();
                assert_eq!(left, 0);
                assert!(!failed);
                if state == NonExecutionState::Skipped {
                    assert_eq!(summary.ready(), &["join"]);
                    assert!(summary.blocked().is_empty());
                } else {
                    assert!(summary.ready().is_empty());
                    assert_eq!(summary.blocked(), &["join", "r"]);
                }
            } else {
                assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
                assert!(failed);
            }
            assert_eq!(
                (&command, &definition, &satisfying_receipt, classified),
                (&original.0, &original.1, &original.2, original.3)
            );
        }
    }
}

#[test]
fn one_failed_matches_independent_two_and_three_parent_and_data_absence_oracle() {
    use JoinParent::*;

    let p = profile();
    let command = json!({"arguments":{}});
    let mut comparisons = 0;
    for parent_count in [2, 3] {
        let paths = &["p", "q", "r"][..parent_count];
        for mut encoded in 0..7_usize.pow(parent_count as u32) {
            let mut states = Vec::new();
            for _ in paths {
                states.push(JoinParent::ALL[encoded % 7]);
                encoded /= 7;
            }
            for data_mask in 0..(1 << parent_count) {
                for absent in [false, true] {
                    let definition = selected_control_graph("one_failed", paths, data_mask);
                    let mut completed = Vec::new();
                    let mut classified = Vec::new();
                    let mut ready = Vec::new();
                    let mut blocked = Vec::new();
                    for (&path, state) in paths.iter().zip(&states) {
                        match state {
                            Succeeded | Failed => {
                                let mut receipt = join_receipt(if *state == Succeeded {
                                    "SUCCEEDED"
                                } else {
                                    "FAILED"
                                });
                                if absent {
                                    receipt["outputs"]["data"]["presence"] = json!("ABSENT");
                                }
                                completed.push((path, receipt));
                            }
                            Canceled => classified.push((path, NonExecutionState::Canceled)),
                            Skipped => classified.push((path, NonExecutionState::Skipped)),
                            Waiting => ready.push(path),
                            Blocked | Uncertain => {
                                classified.push((
                                    path,
                                    if *state == Blocked {
                                        NonExecutionState::Blocked
                                    } else {
                                        NonExecutionState::Uncertain
                                    },
                                ));
                                blocked.push(path);
                            }
                        }
                    }
                    // Pure classes only, not fabricated durable/native proof.
                    // Independent conditions: F + W satisfies CONTROL early;
                    // no F + W waits; terminal S/K/C without F is impossible.
                    // Every position is visited, including B/U after an early F.
                    let failure = states.contains(&Failed);
                    let waiting = states.contains(&Waiting);
                    let barrier = states
                        .iter()
                        .any(|state| matches!(state, Blocked | Uncertain));
                    let data_blocked = states.iter().enumerate().any(|(index, state)| {
                        data_mask & (1 << index) != 0
                            && (!matches!(state, Succeeded | Waiting)
                                || (*state == Succeeded && absent))
                    });
                    let data_waiting = states
                        .iter()
                        .enumerate()
                        .any(|(index, state)| data_mask & (1 << index) != 0 && *state == Waiting);
                    if barrier || data_blocked || (!failure && !waiting) {
                        blocked.push("join");
                    } else if failure && !data_waiting {
                        ready.push("join");
                    }
                    ready.sort();
                    blocked.sort();
                    let summary = frontier_summary_for_classified_with_meter(
                        &command,
                        &definition,
                        completed.iter().map(|(path, value)| (*path, value)),
                        &classified,
                        &p,
                        &mut |_| Ok(()),
                    )
                    .unwrap();
                    assert_eq!(
                        summary.ready(),
                        ready,
                        "states={states:?} data={data_mask} absent={absent}"
                    );
                    assert_eq!(
                        summary.blocked(),
                        blocked,
                        "states={states:?} data={data_mask} absent={absent}"
                    );
                    comparisons += 1;
                }
            }
        }
    }
    assert_eq!(comparisons, 5880);
}

#[test]
fn one_failed_is_exactly_selected_without_broadening_the_legacy_parser() {
    let p = profile();
    let command = json!({"arguments":{}});
    let failure = join_receipt("FAILED");
    for invalid in [
        json!(false),
        Value::Null,
        json!({}),
        json!([]),
        json!("ONE_FAILED"),
        json!("one_failed "),
        json!(" one_failed"),
        json!("all_skipped"),
        json!("none_failed"),
        json!("none_skipped"),
    ] {
        let mut definition = selected_control_graph("one_failed", &["p"], 0);
        definition["payload"]["tasks"][1]["control_rule"] = invalid;
        let original = (command.clone(), definition.clone(), failure.clone());
        assert_eq!(
            frontier_summary_for_classified_with_meter(
                &command,
                &definition,
                [("p", &failure)],
                &[],
                &p,
                &mut |_| Ok(()),
            )
            .err(),
            Some(Error("INVALID_CONTROL_RULE"))
        );
        assert_eq!(
            (&command, &definition, &failure),
            (&original.0, &original.1, &original.2)
        );
    }
    // Omission still means all_success, not the newly selected failure handler.
    let mut definition = selected_control_graph("one_failed", &["p"], 0);
    definition["payload"]["tasks"][1]
        .as_object_mut()
        .unwrap()
        .remove("control_rule");
    let summary = frontier_summary_for_classified_with_meter(
        &command,
        &definition,
        [("p", &failure)],
        &[],
        &p,
        &mut |_| Ok(()),
    )
    .unwrap();
    assert!(summary.ready().is_empty());
    assert_eq!(summary.blocked(), &["join"]);
    assert_eq!(
        flow_model::control::ControlRule::try_from("one_failed").err(),
        Some(Error("INVALID_CONTROL_RULE"))
    );
}

#[test]
fn early_completion_pair_matches_independent_two_and_three_parent_data_oracle() {
    use JoinParent::*;

    let p = profile();
    let command = json!({"arguments":{}});
    for rule in ["one_success", "one_done"] {
        let mut comparisons = 0;
        for parent_count in [2, 3] {
            let paths = &["p", "q", "r"][..parent_count];
            for mut encoded in 0..7_usize.pow(parent_count as u32) {
                let mut states = Vec::new();
                for _ in paths {
                    states.push(JoinParent::ALL[encoded % 7]);
                    encoded /= 7;
                }
                for data_mask in 0..(1 << parent_count) {
                    for absent in [false, true] {
                        let definition = selected_control_graph(rule, paths, data_mask);
                        let mut completed = Vec::new();
                        let mut classified = Vec::new();
                        let mut ready = Vec::new();
                        let mut blocked = Vec::new();
                        for (&path, state) in paths.iter().zip(&states) {
                            match state {
                                Succeeded | Failed => {
                                    let mut receipt = join_receipt(if *state == Succeeded {
                                        "SUCCEEDED"
                                    } else {
                                        "FAILED"
                                    });
                                    if absent {
                                        receipt["outputs"]["data"]["presence"] = json!("ABSENT");
                                    }
                                    completed.push((path, receipt));
                                }
                                Canceled => classified.push((path, NonExecutionState::Canceled)),
                                Skipped => classified.push((path, NonExecutionState::Skipped)),
                                Waiting => ready.push(path),
                                Blocked | Uncertain => {
                                    classified.push((
                                        path,
                                        if *state == Blocked {
                                            NonExecutionState::Blocked
                                        } else {
                                            NonExecutionState::Uncertain
                                        },
                                    ));
                                    blocked.push(path);
                                }
                            }
                        }
                        // Independent truth conditions, not the shared predicate.
                        // S + W is ready for both; F + W only for one_done.
                        // C is terminal but not done: C + W still waits.
                        let qualifying = states.contains(&Succeeded)
                            || (rule == "one_done" && states.contains(&Failed));
                        let waiting = states.contains(&Waiting);
                        let barrier = states
                            .iter()
                            .any(|state| matches!(state, Blocked | Uncertain));
                        let data_blocked = states.iter().enumerate().any(|(index, state)| {
                            data_mask & (1 << index) != 0
                                && (!matches!(state, Succeeded | Waiting)
                                    || (*state == Succeeded && absent))
                        });
                        let data_waiting = states.iter().enumerate().any(|(index, state)| {
                            data_mask & (1 << index) != 0 && *state == Waiting
                        });
                        // Late B/U outranks an already satisfied CONTROL rule.
                        // Impossible joins are blocked, never invented skips.
                        if barrier || data_blocked || (!qualifying && !waiting) {
                            blocked.push("join");
                        } else if qualifying && !data_waiting {
                            ready.push("join");
                        }
                        ready.sort();
                        blocked.sort();
                        let summary = frontier_summary_for_classified_with_meter(
                            &command,
                            &definition,
                            completed.iter().map(|(path, value)| (*path, value)),
                            &classified,
                            &p,
                            &mut |_| Ok(()),
                        )
                        .unwrap();
                        assert_eq!(
                            summary.ready(),
                            ready,
                            "rule={rule} states={states:?} data={data_mask} absent={absent}"
                        );
                        assert_eq!(
                            summary.blocked(),
                            blocked,
                            "rule={rule} states={states:?} data={data_mask} absent={absent}"
                        );
                        comparisons += 1;
                    }
                }
            }
        }
        assert_eq!(comparisons, 5880, "rule={rule}");
    }
}

#[test]
fn early_completion_pair_preserves_baseline_try_from_and_closed_workflow_names() {
    use flow_model::control::ControlRule;

    // one_success was already BaselineV1 grammar and a pure frontier rule.
    assert_eq!(
        ControlRule::try_from("one_success"),
        Ok(ControlRule::OneSuccess)
    );
    assert_eq!(
        ControlRule::try_from("one_done").err(),
        Some(Error("INVALID_CONTROL_RULE"))
    );
    let p = profile();
    let command = json!({"arguments":{}});
    let receipt = join_receipt("SUCCEEDED");
    for rule in ["one_success", "one_done"] {
        for invalid in [
            json!(false),
            Value::Null,
            json!({}),
            json!([]),
            json!(rule.to_uppercase()),
            json!(format!("{rule} ")),
            json!(format!(" {rule}")),
            json!("all_skipped"),
            json!("none_failed"),
            json!("none_skipped"),
        ] {
            let mut definition = selected_control_graph(rule, &["p"], 0);
            definition["payload"]["tasks"][1]["control_rule"] = invalid;
            let original = (command.clone(), definition.clone(), receipt.clone());
            assert_eq!(
                frontier_summary_for_classified_with_meter(
                    &command,
                    &definition,
                    [("p", &receipt)],
                    &[],
                    &p,
                    &mut |_| Ok(()),
                )
                .err(),
                Some(Error("INVALID_CONTROL_RULE"))
            );
            assert_eq!(
                (&command, &definition, &receipt),
                (&original.0, &original.1, &original.2)
            );
        }
    }
}

#[test]
fn early_completion_pair_validates_late_receipts_data_edges_and_states() {
    let p = profile();
    let command = json!({"arguments":{}});
    for (rule, execution) in [
        ("one_success", "SUCCEEDED"),
        ("one_done", "SUCCEEDED"),
        ("one_done", "FAILED"),
    ] {
        selected_control_validates_late_evidence(rule, execution);
        let definition = selected_control_graph(rule, &["p", "q", "r"], 4);
        let satisfying = join_receipt(execution);
        let mut invalid_receipt = join_receipt("SUCCEEDED");
        invalid_receipt["outputs"]["data"]["presence"] = json!(false);
        let original = (command.clone(), definition.clone(), invalid_receipt.clone());
        assert_eq!(
            frontier_summary_for_classified_with_meter(
                &command,
                &definition,
                [("p", &satisfying), ("r", &invalid_receipt)],
                &[],
                &p,
                &mut |_| Ok(()),
            )
            .err(),
            Some(Error("INVALID_RECORD"))
        );
        assert_eq!(
            (&command, &definition, &invalid_receipt),
            (&original.0, &original.1, &original.2)
        );
        let mut invalid_definition = definition.clone();
        invalid_definition["payload"]["edges"][3]
            .as_object_mut()
            .unwrap()
            .remove("output_name");
        let original = invalid_definition.clone();
        assert_eq!(
            frontier_summary_for_classified_with_meter(
                &command,
                &invalid_definition,
                [("p", &satisfying)],
                &[("r", NonExecutionState::Skipped)],
                &p,
                &mut |_| Ok(()),
            )
            .err(),
            Some(Error("INVALID_RECORD"))
        );
        assert_eq!(invalid_definition, original);
    }
}

#[test]
fn early_completion_pair_meters_every_parent_with_exact_short_and_zero_allowances() {
    for (rule, execution) in [
        ("one_success", "SUCCEEDED"),
        ("one_done", "SUCCEEDED"),
        ("one_done", "FAILED"),
    ] {
        selected_control_meters_all_classifications(rule, execution);
    }
}
