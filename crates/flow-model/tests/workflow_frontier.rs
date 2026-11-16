//! Differential frontier controls use the independent scan-to-fixed-point oracle.
use flow_model::{Error, workflow::frontier};
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;

fn reference(definition: &Value, completed: &Map<String, Value>) -> (Vec<String>, Vec<String>) {
    let tasks = definition["payload"]["tasks"].as_array().unwrap();
    let edges = definition["payload"]["edges"].as_array().unwrap();
    let mut blocked = BTreeSet::new();
    loop {
        let before = blocked.len();
        for task in tasks {
            let path = task["path"].as_str().unwrap();
            if completed.contains_key(path) {
                continue;
            }
            if edges.iter().filter(|edge| edge["to_task"] == path).any(|edge| {
                let parent = edge["from_task"].as_str().unwrap();
                blocked.contains(parent) || completed.get(parent).is_some_and(|receipt| {
                    receipt["execution"] != "SUCCEEDED" || receipt["required_outputs"] != "COMPLETE"
                    || (edge["kind"] == "DATA" && receipt["outputs"][edge["output_name"].as_str().unwrap()]["presence"] != "PRESENT")
                })
            }) { blocked.insert(path.to_owned()); }
        }
        if blocked.len() == before {
            break;
        }
    }
    let mut ready = Vec::new();
    for task in tasks {
        let path = task["path"].as_str().unwrap();
        if !completed.contains_key(path)
            && !blocked.contains(path)
            && edges
                .iter()
                .filter(|edge| edge["to_task"] == path)
                .all(|edge| completed.contains_key(edge["from_task"].as_str().unwrap()))
        {
            ready.push(path.to_owned());
        }
    }
    ready.sort();
    (ready, blocked.into_iter().collect())
}
fn receipt(state: usize) -> Value {
    json!({"execution":if state == 1 { "FAILED" } else { "SUCCEEDED" },
        "required_outputs":if state == 2 { "MISSING" } else { "COMPLETE" },
        "outputs":{"data":{"presence":if state == 3 { "ABSENT" } else { "PRESENT" }}}})
}

fn profile() -> flow_model::profile::OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

#[test]
fn control_failure_can_enable_handler_but_never_supply_required_data() {
    let graph = json!({"payload":{"tasks":[
        {"path":"p"}, {"path":"handler","control_rule":"all_failed"},
        {"path":"consumer","control_rule":"always"}],"edges":[
        {"from_task":"p","to_task":"handler","kind":"CONTROL","output_name":null},
        {"from_task":"p","to_task":"consumer","kind":"DATA","output_name":"data"}]}});
    let completed = Map::from_iter([("p".into(), receipt(1))]);
    assert_eq!(
        frontier(&graph, &completed).unwrap(),
        (vec!["handler".into()], vec!["consumer".into()])
    );
    // Definitive failure is not successful requested production merely because
    // an eligible handler exists; the authenticated completion is unchanged.
    assert_eq!(completed["p"]["execution"], "FAILED");
}

#[test]
fn declared_batch_waits_for_all_families_without_stalling_an_ordinary_producer() {
    let graph = json!({"payload":{"tasks":[{"path":"rows_a"},{"path":"rows_b"},{"path":"first"},{"path":"second"}],
        "edges":[{"from_task":"rows_a","to_task":"first","kind":"CONTROL","output_name":null},
            {"from_task":"rows_b","to_task":"second","kind":"CONTROL","output_name":null}],
        "keyed_expansions":{"format_version":1,"templates":[{"task_path":"first"},{"task_path":"second"}]}}});
    let completed = Map::from_iter([("rows_a".into(), receipt(0))]);
    assert_eq!(
        frontier(&graph, &completed).unwrap(),
        (vec!["rows_b".into()], vec![])
    );
    let completed = Map::from_iter([("rows_a".into(), receipt(0)), ("rows_b".into(), receipt(0))]);
    assert_eq!(
        frontier(&graph, &completed).unwrap(),
        (vec!["first".into(), "second".into()], vec![])
    );
    let completed = Map::from_iter([
        ("rows_a".into(), receipt(0)),
        ("rows_b".into(), receipt(0)),
        ("first".into(), receipt(1)),
    ]);
    assert_eq!(
        frontier(&graph, &completed).unwrap(),
        (vec!["second".into()], vec![])
    );
}

#[test]
fn declared_batch_failure_is_a_barrier_not_partial_launch_or_synthetic_failure() {
    let graph = json!({"payload":{"tasks":[{"path":"rows_a"},{"path":"rows_b"},{"path":"middle"},{"path":"first"},{"path":"second"},{"path":"collector","control_rule":"all_done"}],
        "edges":[{"from_task":"rows_a","to_task":"middle","kind":"CONTROL","output_name":null},
            {"from_task":"middle","to_task":"first","kind":"CONTROL","output_name":null},
            {"from_task":"rows_b","to_task":"second","kind":"CONTROL","output_name":null},
            {"from_task":"second","to_task":"collector","kind":"CONTROL","output_name":null}],
        "keyed_expansions":{"format_version":1,"templates":[{"task_path":"first"},{"task_path":"second"}]}}});
    let completed = Map::from_iter([("rows_a".into(), receipt(1)), ("rows_b".into(), receipt(0))]);
    let before = completed.clone();
    assert_eq!(
        frontier(&graph, &completed).unwrap(),
        (
            vec![],
            vec![
                "collector".into(),
                "first".into(),
                "middle".into(),
                "second".into()
            ]
        )
    );
    assert_eq!(completed, before);
    assert!(!completed.contains_key("first"));
    assert!(!completed.contains_key("second"));
}

#[test]
fn early_control_success_does_not_wait_for_ordinary_parent_or_bypass_data() {
    let mut graph = json!({"payload":{"tasks":[
        {"path":"s"}, {"path":"w"}, {"path":"join","control_rule":"one_success"}],"edges":[
        {"from_task":"s","to_task":"join","kind":"CONTROL","output_name":null},
        {"from_task":"w","to_task":"join","kind":"CONTROL","output_name":null}]}});
    let completed = Map::from_iter([("s".into(), receipt(0))]);
    assert_eq!(
        frontier(&graph, &completed).unwrap(),
        (vec!["join".into(), "w".into()], vec![])
    );
    graph["payload"]["edges"]
        .as_array_mut()
        .unwrap()
        .push(json!({"from_task":"w","to_task":"join","kind":"DATA","output_name":"data"}));
    assert_eq!(
        frontier(&graph, &completed).unwrap(),
        (vec!["w".into()], vec![])
    );
    let completed = Map::from_iter([("s".into(), receipt(0)), ("w".into(), receipt(1))]);
    assert_eq!(
        frontier(&graph, &completed).unwrap(),
        (vec![], vec!["join".into()])
    );
}

#[test]
fn frontier_control_grammar_preserves_omission_but_rejects_null_and_unfenced_names() {
    let mut graph = json!({"payload":{"tasks":[{"path":"root"}],"edges":[]}});
    assert_eq!(frontier(&graph, &Map::new()).unwrap().0, vec!["root"]);
    for invalid in [
        Value::Null,
        json!("all_skipped"),
        json!("ALL_SUCCESS"),
        json!(42),
    ] {
        graph["payload"]["tasks"][0]["control_rule"] = invalid;
        assert_eq!(
            frontier(&graph, &Map::new()),
            Err(Error("INVALID_CONTROL_RULE"))
        );
    }
    for rule in ["all_failed", "one_success", "one_done"] {
        graph["payload"]["tasks"][0]["control_rule"] = json!(rule);
        assert_eq!(
            frontier(&graph, &Map::new()),
            Err(Error("INVALID_ROOT_CONTROL_RULE"))
        );
    }
}

#[test]
fn baseline_control_and_data_join_match_independent_two_parent_oracle() {
    let mut comparisons = 0;
    for rule in [
        "all_success",
        "all_failed",
        "all_done",
        "none_failed_min_one_success",
        "one_success",
        "always",
    ] {
        for left in 0..5 {
            for right in 0..5 {
                for data_mask in 0..4 {
                    let states = [left, right];
                    let mut graph = json!({"payload":{"tasks":[{"path":"p"},{"path":"q"},
                        {"path":"join","control_rule":rule}],"edges":[
                        {"from_task":"p","to_task":"join","kind":"CONTROL","output_name":null},
                        {"from_task":"q","to_task":"join","kind":"CONTROL","output_name":null}]}});
                    let mut completed = Map::new();
                    let mut ready = Vec::new();
                    let mut data_blocked = false;
                    let mut data_waiting = false;
                    for (index, path) in ["p", "q"].into_iter().enumerate() {
                        let state = states[index];
                        if state == 4 {
                            ready.push(path.to_owned());
                        } else {
                            completed.insert(path.into(), receipt(state));
                        }
                        if data_mask & (1 << index) != 0 {
                            graph["payload"]["edges"].as_array_mut().unwrap().push(json!(
                                {"from_task":path,"to_task":"join","kind":"DATA","output_name":"data"}
                            ));
                            data_waiting |= state == 4;
                            data_blocked |= matches!(state, 1..=3);
                        }
                    }
                    // Independent direct truth conditions: 0/3 are successful
                    // control parents; 1 is F, 2 is B, 4 is ordinary pending.
                    let success = states.iter().any(|s| matches!(s, 0 | 3));
                    let pending = states.contains(&4);
                    let satisfied = match rule {
                        "all_success" => states.iter().all(|s| matches!(s, 0 | 3)),
                        "all_failed" => states.iter().all(|s| *s == 1),
                        "all_done" => !pending,
                        "none_failed_min_one_success" => {
                            !pending && !states.contains(&1) && success
                        }
                        "one_success" => success,
                        "always" => true,
                        _ => unreachable!(),
                    };
                    let impossible = match rule {
                        "all_success" | "none_failed_min_one_success" => states.contains(&1),
                        "all_failed" => success,
                        "one_success" => !success && !pending,
                        _ => false,
                    };
                    let blocked = data_blocked || states.contains(&2) || impossible;
                    let expected_blocked = if blocked { vec!["join".into()] } else { vec![] };
                    if !blocked && !data_waiting && satisfied {
                        ready.push("join".into());
                    }
                    ready.sort();
                    assert_eq!(
                        frontier(&graph, &completed).unwrap(),
                        (ready, expected_blocked),
                        "rule={rule} states={states:?} data_mask={data_mask}"
                    );
                    comparisons += 1;
                }
            }
        }
    }
    assert_eq!(comparisons, 600);
}

#[test]
fn propagated_nonpermission_is_a_barrier_not_a_synthetic_failed_parent() {
    let graph = json!({"payload":{"tasks":[{"path":"f"},{"path":"s"},
        {"path":"blocked"},{"path":"join","control_rule":"one_success"},
        {"path":"handler","control_rule":"all_failed"}],"edges":[
        {"from_task":"f","to_task":"blocked","kind":"CONTROL","output_name":null},
        {"from_task":"blocked","to_task":"join","kind":"CONTROL","output_name":null},
        {"from_task":"s","to_task":"join","kind":"CONTROL","output_name":null},
        {"from_task":"blocked","to_task":"handler","kind":"CONTROL","output_name":null}]}});
    let completed = Map::from_iter([("f".into(), receipt(1)), ("s".into(), receipt(0))]);
    assert_eq!(
        frontier(&graph, &completed).unwrap(),
        (
            vec![],
            vec!["blocked".into(), "handler".into(), "join".into()]
        )
    );
    assert!(!completed.contains_key("blocked"));
}

#[test]
fn data_predecessor_is_not_a_control_parent_for_root_rule_validity() {
    let mut graph = json!({"payload":{"tasks":[{"path":"p"},
        {"path":"child","control_rule":"all_failed"}],"edges":[
        {"from_task":"p","to_task":"child","kind":"DATA","output_name":"data"}]}});
    let completed = Map::from_iter([("p".into(), receipt(0))]);
    assert_eq!(
        frontier(&graph, &completed),
        Err(Error("INVALID_ROOT_CONTROL_RULE"))
    );
    graph["payload"]["tasks"][1]["control_rule"] = json!("all_done");
    assert_eq!(
        frontier(&graph, &completed).unwrap(),
        (vec!["child".into()], vec![])
    );
}

#[test]
fn selected_borrowed_failure_handler_has_exact_metering_and_preserves_failure() {
    use flow_model::workflow::{
        frontier_summary_for_borrowed_with_meter, frontier_summary_for_with_meter,
    };

    let graph = json!({"payload":{"tasks":[{"path":"p"},
        {"path":"handler","control_rule":"all_failed"}],"edges":[
        {"from_task":"p","to_task":"handler","kind":"CONTROL","output_name":null}]}});
    let command = json!({"arguments":{"targets":[{"task_path":"handler","output_name":null}]}});
    let completed = Map::from_iter([("p".into(), receipt(1))]);
    let original = (graph.clone(), completed.clone());
    let p = profile();
    let mut work = 0;
    let owned = frontier_summary_for_with_meter(&command, &graph, &completed, &p, &mut |n| {
        work += n;
        Ok(())
    })
    .unwrap();
    assert_eq!(owned.ready(), &["handler"]);
    assert!(owned.blocked().is_empty());
    assert!(!owned.all_supplied_completions_succeeded());
    for allowance in [work, work - 1, 0] {
        let mut left = allowance;
        let mut failed = false;
        let result = frontier_summary_for_borrowed_with_meter(
            &command,
            &graph,
            completed.iter().map(|(path, value)| (path.as_str(), value)),
            &p,
            &mut |amount| {
                assert!(!failed, "no callback may follow a meter failure");
                match left.checked_sub(amount) {
                    Some(remaining) => {
                        left = remaining;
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
            assert_eq!(summary.ready(), owned.ready());
            assert_eq!(summary.blocked(), owned.blocked());
            assert!(!summary.all_supplied_completions_succeeded());
            assert_eq!(left, 0);
        } else {
            assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
            assert!(failed);
        }
        assert_eq!((&graph, &completed), (&original.0, &original.1));
    }
}

#[test]
fn borrowed_summary_and_output_presence_preserve_owned_meaning_and_work() {
    use flow_model::{workflow, workflow_selection};
    let p = profile();
    let graph = json!({"payload":{"tasks":[{"path":"a"},{"path":"b"}],"edges":[]}});
    let command = json!({"arguments":{}});
    for state in 0..4 {
        let completed = Map::from_iter([("a".into(), receipt(state))]);
        let borrowed = completed
            .iter()
            .map(|(path, receipt)| (path.as_str(), receipt))
            .collect();
        let mut owned_work = 0;
        let owned =
            workflow::frontier_summary_for_with_meter(&command, &graph, &completed, &p, &mut |n| {
                owned_work += n;
                Ok(())
            })
            .unwrap();
        let mut borrowed_work = 0;
        let summary = workflow::frontier_summary_for_borrowed_with_meter(
            &command,
            &graph,
            completed
                .iter()
                .map(|(path, receipt)| (path.as_str(), receipt)),
            &p,
            &mut |n| {
                borrowed_work += n;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(owned.ready(), summary.ready());
        assert_eq!(owned.blocked(), summary.blocked());
        assert_eq!(
            owned.all_supplied_completions_succeeded(),
            summary.all_supplied_completions_succeeded()
        );
        assert_eq!(owned_work, borrowed_work);
        for targets in [None, Some(json!([{"task_path":"a","output_name":"data"}]))] {
            let mut owned_work = 0;
            let owned = workflow_selection::requested_outputs_present(
                targets.as_ref(),
                &completed,
                p.limits,
                p.limit("parser_work").unwrap(),
                &mut |n| {
                    owned_work += n;
                    Ok(())
                },
            );
            let mut borrowed_work = 0;
            let borrowed = workflow_selection::requested_outputs_present_borrowed(
                targets.as_ref(),
                &borrowed,
                p.limits,
                p.limit("parser_work").unwrap(),
                &mut |n| {
                    borrowed_work += n;
                    Ok(())
                },
            );
            assert_eq!(owned, borrowed);
            assert_eq!(owned_work, borrowed_work);
        }
    }
}

#[test]
fn borrowed_frontier_rejects_duplicate_completion_paths_in_either_order() {
    let p = profile();
    let command = json!({"arguments":{}});
    let graph = json!({"payload":{"tasks":[{"path":"a"},{"path":"b"}],"edges":[]}});
    let succeeded = receipt(0);
    let failed = receipt(1);
    for completed in [
        [("a", &succeeded), ("a", &failed)],
        [("a", &failed), ("a", &succeeded)],
        [("a", &succeeded), ("a", &succeeded)],
    ] {
        assert_eq!(
            flow_model::workflow::frontier_for_borrowed_with_meter(
                &command,
                &graph,
                completed,
                &p,
                &mut |_| Ok(())
            ),
            Err(Error("WORKFLOW_SCOPE_MISMATCH"))
        );
    }
    let completed = Map::from_iter([("a".into(), succeeded.clone())]);
    assert_eq!(
        flow_model::workflow::frontier_for_borrowed_with_meter(
            &command,
            &graph,
            [("a", &succeeded)],
            &p,
            &mut |_| Ok(())
        )
        .unwrap(),
        flow_model::workflow::frontier_for(&command, &graph, &completed, &p).unwrap()
    );
}

#[test]
fn summary_success_quantifies_only_supplied_completions_not_workflow_coverage() {
    let p = profile();
    let command = json!({"arguments":{}});
    let graph = json!({"payload":{"tasks":[{"path":"a"},{"path":"b"}],"edges":[]}});
    for execution in ["SUCCEEDED", "REUSED", "FAILED"] {
        for required in ["COMPLETE", "MISSING", "NOT_RUN"] {
            let completed = Map::from_iter([(
                "a".into(),
                json!({
                    "execution":execution,"required_outputs":required,"outputs":{}
                }),
            )]);
            let summary = flow_model::workflow::frontier_summary_for_with_meter(
                &command,
                &graph,
                &completed,
                &p,
                &mut |_| Ok(()),
            )
            .unwrap();
            assert_eq!(
                summary.all_supplied_completions_succeeded(),
                execution != "FAILED" && required == "COMPLETE"
            );
            assert_eq!(summary.ready(), &["b"]);
            assert!(summary.blocked().is_empty());
        }
    }
    let summary = flow_model::workflow::frontier_summary_for_with_meter(
        &command,
        &graph,
        &Map::new(),
        &p,
        &mut |_| Ok(()),
    )
    .unwrap();
    assert!(summary.all_supplied_completions_succeeded());
    assert_eq!(summary.ready(), &["a", "b"]);
    let completed = Map::from_iter([("a".into(), receipt(0)), ("b".into(), receipt(0))]);
    let summary = flow_model::workflow::frontier_summary_for_with_meter(
        &command,
        &graph,
        &completed,
        &p,
        &mut |_| Ok(()),
    )
    .unwrap();
    assert!(summary.all_supplied_completions_succeeded());
    assert!(summary.ready().is_empty());
}

#[test]
fn summary_preserves_full_admission_scope_and_tuple_charge_stream() {
    let p = profile();
    let command = json!({"arguments":{}});
    let graph = json!({"payload":{"tasks":[{"path":"a"},{"path":"b"}],"edges":[]}});
    let invalid = Map::from_iter([("a".into(), receipt(1)), ("b".into(), Value::Null)]);
    assert_eq!(
        flow_model::workflow::frontier_summary_for_with_meter(
            &command,
            &graph,
            &invalid,
            &p,
            &mut |_| Ok(())
        )
        .err(),
        Some(Error("INVALID_RECORD"))
    );
    let completed = Map::from_iter([("a".into(), receipt(1)), ("b".into(), receipt(0))]);
    let original = (graph.clone(), completed.clone());
    let mut tuple_charges = Vec::new();
    let expected =
        flow_model::workflow::frontier_for_with_meter(&command, &graph, &completed, &p, &mut |n| {
            tuple_charges.push(n);
            Ok(())
        })
        .unwrap();
    let mut summary_charges = Vec::new();
    let summary = flow_model::workflow::frontier_summary_for_with_meter(
        &command,
        &graph,
        &completed,
        &p,
        &mut |n| {
            summary_charges.push(n);
            Ok(())
        },
    )
    .unwrap();
    assert!(!summary.all_supplied_completions_succeeded());
    assert_eq!(summary.into_parts(), expected);
    assert_eq!(summary_charges, tuple_charges);
    let cost: usize = summary_charges.iter().sum();
    for allowance in [0, cost - 1, cost] {
        let mut left = allowance;
        let result = flow_model::workflow::frontier_summary_for_with_meter(
            &command,
            &graph,
            &completed,
            &p,
            &mut |n| {
                left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                Ok(())
            },
        );
        if allowance == cost {
            assert_eq!(result.unwrap().into_parts(), expected);
        } else {
            assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
        }
    }
    assert_eq!(
        flow_model::workflow::frontier_summary_for_with_meter(
            &command,
            &graph,
            &completed,
            &p,
            &mut |_| Err(Error("ARTIFACT_DEADLINE"))
        )
        .err(),
        Some(Error("ARTIFACT_DEADLINE"))
    );
    let selected = json!({"arguments":{"targets":[{"task_path":"a","output_name":null}]}});
    assert_eq!(
        flow_model::workflow::frontier_summary_for_with_meter(
            &selected,
            &graph,
            &completed,
            &p,
            &mut |_| Ok(())
        )
        .err(),
        Some(Error("WORKFLOW_SCOPE_MISMATCH"))
    );
    assert_eq!((graph, completed), original);
}

#[test]
fn malformed_completion_is_not_a_failed_or_finished_task() {
    let definition = json!({"payload":{"tasks":[{"path":"leaf"}],"edges":[]}});
    for value in [
        Value::Null,
        json!({}),
        json!({"execution":null,"required_outputs":"COMPLETE","outputs":{}}),
        json!({"execution":"MYSTERY","required_outputs":"COMPLETE","outputs":{}}),
        json!({"execution":"SUCCEEDED","required_outputs":null,"outputs":{}}),
        json!({"execution":"SUCCEEDED","required_outputs":"COMPLETE","outputs":null}),
    ] {
        assert_eq!(
            frontier(&definition, &Map::from_iter([("leaf".into(), value)])),
            Err(Error("INVALID_RECORD"))
        );
    }
}

#[test]
fn reused_resolution_not_run_and_failed_missing_are_explicit_states() {
    let definition = json!({"payload":{"tasks":[{"path":"p"},{"path":"data"},{"path":"control"}],"edges":[
        {"from_task":"p","to_task":"data","kind":"DATA","output_name":"data"},
        {"from_task":"p","to_task":"control","kind":"CONTROL","output_name":null}]}});
    let reused = json!({"execution":"REUSED","required_outputs":"COMPLETE","outputs":{"data":{"presence":"PRESENT","value":null}}});
    let completed = Map::from_iter([("p".into(), reused.clone())]);
    assert_eq!(
        frontier(&definition, &completed).unwrap(),
        (vec!["control".into(), "data".into()], vec![])
    );
    let leaf = json!({"payload":{"tasks":[{"path":"p"}],"edges":[]}});
    assert_eq!(frontier(&leaf, &completed).unwrap(), (vec![], vec![]));
    for (execution, required) in [("SUCCEEDED", "NOT_RUN"), ("FAILED", "MISSING")] {
        let completed = Map::from_iter([(
            "p".into(),
            json!({"execution":execution,"required_outputs":required,"outputs":{}}),
        )]);
        assert_eq!(
            frontier(&definition, &completed).unwrap(),
            (vec![], vec!["control".into(), "data".into()])
        );
    }
}

#[test]
fn completion_fields_and_edge_nulls_are_admitted_even_for_finished_children() {
    let graph = json!({"payload":{"tasks":[{"path":"p"},{"path":"c"}],"edges":[{"from_task":"p","to_task":"c","kind":"DATA","output_name":"data"}]}});
    let done = json!({"execution":"SUCCEEDED","required_outputs":"COMPLETE","outputs":{}});
    let completed = Map::from_iter([("p".into(), done.clone()), ("c".into(), done.clone())]);
    assert_eq!(frontier(&graph, &completed), Err(Error("INVALID_RECORD")));
    let leaf = json!({"payload":{"tasks":[{"path":"p"}],"edges":[]}});
    for field in ["execution", "required_outputs", "outputs"] {
        for missing in [true, false] {
            let mut value = done.clone();
            if missing {
                value.as_object_mut().unwrap().remove(field);
            } else {
                value[field] = Value::Null;
            }
            assert_eq!(
                frontier(&leaf, &Map::from_iter([("p".into(), value)])),
                Err(Error("INVALID_RECORD"))
            );
        }
    }
    let invalid = json!({"execution":"SUCCEEDED","required_outputs":"COMPLETE","outputs":{"unreferenced":{"presence":"UNKNOWN"}}});
    assert_eq!(
        frontier(&leaf, &Map::from_iter([("p".into(), invalid)])),
        Err(Error("INVALID_RECORD"))
    );
    let mut control = graph.clone();
    control["payload"]["edges"][0]["kind"] = "CONTROL".into();
    control["payload"]["edges"][0]["output_name"] = Value::Null;
    assert!(frontier(&control, &Map::new()).is_ok());
    control["payload"]["edges"][0]
        .as_object_mut()
        .unwrap()
        .remove("output_name");
    assert_eq!(
        frontier(&control, &Map::new()),
        Err(Error("INVALID_RECORD"))
    );
    let mut data = graph;
    data["payload"]["edges"][0]["output_name"] = "".into();
    assert_eq!(frontier(&data, &Map::new()), Err(Error("INVALID_RECORD")));
}

#[test]
fn selected_frontier_scope_and_completion_admission_are_metered_exactly() {
    let profile = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let graph = json!({"payload":{"tasks":[{"path":"p"},{"path":"other"}],"edges":[]}});
    let command = json!({"arguments":{}});
    let completed = Map::from_iter([("p".into(), receipt(0)), ("other".into(), receipt(0))]);
    let original = (graph.clone(), completed.clone());
    let mut cost = 0;
    let expected = flow_model::workflow::frontier_for_with_meter(
        &command,
        &graph,
        &completed,
        &profile,
        &mut |amount| {
            cost += amount;
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(expected, (vec![], vec![]));
    assert!(cost > 0);
    for allowance in [cost, cost - 1, 0] {
        let mut left = allowance;
        let result = flow_model::workflow::frontier_for_with_meter(
            &command,
            &graph,
            &completed,
            &profile,
            &mut |amount| {
                left = left.checked_sub(amount).ok_or(Error("RESOURCE_LIMIT"))?;
                Ok(())
            },
        );
        if allowance == cost {
            assert_eq!(result.unwrap(), expected);
            assert_eq!(left, 0);
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!((&graph, &completed), (&original.0, &original.1));
    }
    let selected = json!({"arguments":{"targets":[{"task_path":"p","output_name":null}]}});
    assert_eq!(
        flow_model::workflow::frontier_for(&selected, &graph, &completed, &profile),
        Err(Error("WORKFLOW_SCOPE_MISMATCH"))
    );
    let unknown = Map::from_iter([("unknown".into(), receipt(0))]);
    assert_eq!(
        frontier(&graph, &unknown),
        Err(Error("WORKFLOW_SCOPE_MISMATCH"))
    );
    let valid = Map::from_iter([("p".into(), receipt(0))]);
    assert_eq!(
        flow_model::workflow::frontier_for(&selected, &graph, &valid, &profile).unwrap(),
        (vec![], vec![])
    );
}

#[test]
fn missing_referenced_presence_does_not_mean_optional_absence() {
    let definition = json!({"payload":{"tasks":[{"path":"p"},{"path":"c"}],"edges":[{"from_task":"p","to_task":"c","kind":"DATA","output_name":"data"}]}});
    for outputs in [
        json!({}),
        json!({"data":null}),
        json!({"data":{}}),
        json!({"data":{"presence":null}}),
        json!({"data":{"presence":"UNKNOWN"}}),
    ] {
        let completed = Map::from_iter([(
            "p".into(),
            json!({"execution":"SUCCEEDED","required_outputs":"COMPLETE","outputs":outputs}),
        )]);
        assert_eq!(
            frontier(&definition, &completed),
            Err(Error("INVALID_RECORD"))
        );
    }
}
#[test]
fn data_absence_control_and_completed_nodes_have_independent_meanings() {
    let definition = json!({"payload":{"tasks":[{"path":"a"},{"path":"b"},{"path":"c"},{"path":"d"}],
        "edges":[{"from_task":"a","to_task":"b","kind":"DATA","output_name":"data"},
        {"from_task":"a","to_task":"c","kind":"CONTROL","output_name":null},
        {"from_task":"b","to_task":"d","kind":"CONTROL","output_name":null}]}});
    let mut completed = Map::from_iter([("a".into(), receipt(3))]);
    assert_eq!(
        frontier(&definition, &completed).unwrap(),
        (vec!["c".to_owned()], vec!["b".to_owned(), "d".to_owned()])
    );
    // An independently retained completion is authoritative; never retroactively
    // mark it blocked or propagate failure through it from an older ancestor.
    completed.insert("b".into(), receipt(0));
    assert_eq!(
        frontier(&definition, &completed).unwrap(),
        (vec!["c".to_owned(), "d".to_owned()], vec![])
    );
}
#[test]
fn exact_port_fan_in_blocks_absence_without_confusing_present_null_or_control() {
    let definition = json!({"payload":{"tasks":[{"path":"p"},{"path":"full"},{"path":"empty"},{"path":"control"},{"path":"join"}],"edges":[
        {"from_task":"p","to_task":"full","kind":"DATA","output_name":"left"},
        {"from_task":"p","to_task":"empty","kind":"DATA","output_name":"right"},
        {"from_task":"p","to_task":"control","kind":"CONTROL","output_name":null},
        {"from_task":"p","to_task":"join","kind":"DATA","output_name":"left"},
        {"from_task":"p","to_task":"join","kind":"DATA","output_name":"right"}]}});
    let completed = Map::from_iter([(
        "p".into(),
        json!({"execution":"SUCCEEDED","required_outputs":"COMPLETE", "outputs":{
        "left":{"presence":"PRESENT","value":null},"right":{"presence":"ABSENT"}}}),
    )]);
    assert_eq!(
        frontier(&definition, &completed).unwrap(),
        (
            vec!["control".to_owned(), "full".to_owned()],
            vec!["empty".to_owned(), "join".to_owned()]
        )
    );
    assert_eq!(
        frontier(&definition, &completed).unwrap(),
        reference(&definition, &completed)
    );
}

#[test]
fn mixed_dags_receipt_states_and_permutations_match_independent_fixed_point() {
    let p = profile();
    let command = json!({"arguments":{}});
    let mut seed = 1234567u64;
    for _ in 0..128 {
        let names: Vec<_> = (0..24).map(|i| format!("n{i:02}")).collect();
        let mut tasks: Vec<_> = names.iter().map(|name| json!({"path":name})).collect();
        let mut edges = Vec::new();
        let mut completed = Map::new();
        for (i, name) in names.iter().enumerate() {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            if !seed.is_multiple_of(3) {
                completed.insert(name.clone(), receipt((seed % 4) as usize));
            }
            for parent in names.iter().skip(i + 1) {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                if seed.is_multiple_of(7) {
                    edges.push(json!({"from_task":parent,"to_task":name,"kind":if seed.is_multiple_of(2) { "CONTROL" } else { "DATA" },"output_name":if seed.is_multiple_of(2) { json!(null) } else { json!("data") }}));
                }
            }
        }
        let definition = json!({"payload":{"tasks":tasks,"edges":edges}});
        let expected = reference(&definition, &completed);
        assert_eq!(frontier(&definition, &completed).unwrap(), expected);
        let summary = flow_model::workflow::frontier_summary_for_with_meter(
            &command,
            &definition,
            &completed,
            &p,
            &mut |_| Ok(()),
        )
        .unwrap();
        assert_eq!(summary.into_parts(), expected);
        tasks.reverse();
        edges.reverse();
        let shuffled = json!({"payload":{"tasks":tasks,"edges":edges}});
        assert_eq!(frontier(&shuffled, &completed).unwrap(), expected);
    }
}
#[test]
fn reverse_ordered_failure_chain_avoids_repeated_fixed_point_scans() {
    let names: Vec<_> = (0..512).map(|i| format!("n{i:04}")).collect();
    let tasks: Vec<_> = names.iter().map(|name| json!({"path":name})).collect();
    let edges: Vec<_> = names.windows(2).map(|pair| json!({"from_task":pair[1],"to_task":pair[0],"kind":"CONTROL","output_name":null})).collect();
    let definition = json!({"payload":{"tasks":tasks,"edges":edges}});
    let completed = Map::from_iter([(names.last().unwrap().clone(), receipt(1))]);
    let before = std::time::Instant::now();
    let expected = reference(&definition, &completed);
    let reference_elapsed = before.elapsed();
    let before = std::time::Instant::now();
    let actual = frontier(&definition, &completed).unwrap();
    let elapsed = before.elapsed();
    assert_eq!(actual, expected);
    assert!(actual.0.is_empty());
    assert_eq!(actual.1.len(), 511);
    eprintln!(
        "frontier nodes=512 edges=511 reference_us={} actual_us={}",
        reference_elapsed.as_micros(),
        elapsed.as_micros()
    );
}
#[test]
fn malformed_endpoints_and_edge_kinds_refuse_before_any_ready_result() {
    let definition = json!({"payload":{"tasks":[{"path":"a"}],"edges":[{"from_task":"missing","to_task":"a","kind":"CONTROL","output_name":null}]}});
    assert_eq!(
        frontier(&definition, &Map::new()),
        Err(Error("INVALID_RECORD"))
    );
    let mut invalid = definition;
    invalid["payload"]["edges"][0]["from_task"] = "a".into();
    invalid["payload"]["edges"][0]["kind"] = "UNKNOWN".into();
    assert_eq!(
        frontier(&invalid, &Map::new()),
        Err(Error("INVALID_RECORD"))
    );
    invalid["payload"]["edges"][0]["kind"] = "CONTROL".into();
    invalid["payload"]["edges"][0]["to_task"] = "unknown".into();
    assert_eq!(
        frontier(&invalid, &Map::new()),
        Err(Error("INVALID_RECORD"))
    );
    invalid["payload"]["edges"][0]["to_task"] = "a".into();
    invalid["payload"]["tasks"]
        .as_array_mut()
        .unwrap()
        .push(json!({"path":"a"}));
    assert_eq!(
        frontier(&invalid, &Map::new()),
        Err(Error("INVALID_RECORD"))
    );
    invalid["payload"]["tasks"].as_array_mut().unwrap().pop();
    invalid["payload"]["edges"][0]["kind"] = "DATA".into();
    for output in [json!(null), json!(false), json!({})] {
        invalid["payload"]["edges"][0]["output_name"] = output;
        assert_eq!(
            frontier(&invalid, &Map::new()),
            Err(Error("INVALID_RECORD"))
        );
    }
}
