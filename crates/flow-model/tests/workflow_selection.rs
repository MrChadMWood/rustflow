use flow_model::{
    Error, identity, profile, workflow,
    workflow_selection::{self, Targets},
};
use serde_json::{Value, json};
use std::collections::BTreeSet;

#[test]
fn targets_and_original_requests_enforce_exact_representation_bounds() {
    let mut p = profile();
    let raw = json!([{"task_path":"a\"é","output_name":"r\"é"}]);
    let bytes = identity::canonical(&raw, p.limits).unwrap().len();
    let exact = flow_model::Limits {
        bytes,
        nodes: 4,
        depth: 2,
        ..p.limits
    };
    Targets::parse(&raw, exact, 100000).unwrap();
    for limits in [
        flow_model::Limits {
            bytes: bytes - 1,
            ..exact
        },
        flow_model::Limits { nodes: 3, ..exact },
        flow_model::Limits { depth: 1, ..exact },
    ] {
        assert!(matches!(
            Targets::parse(&raw, limits, 100000),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }
    let event = |kind| format!("{kind}:r128:{}", "1".repeat(32));
    let command = json!({"schema_version":1,"command_id":event("command"),"workspace":event("workspace"),"operation":"run_workflow",
        "arguments":{"construction_id":event("command"),"construction_request_digest":format!("sha256:{}","a".repeat(64)),"targets":raw},
        "profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":event("incarnation")});
    let before = command.clone();
    let command_bytes = identity::canonical(&command, p.limits).unwrap().len();
    p.limits.bytes = command_bytes;
    workflow::validate_request(&command, &p).unwrap();
    p.limits.bytes -= 1;
    assert_eq!(
        workflow::validate_request(&command, &p),
        Err(Error("RESOURCE_LIMIT"))
    );
    p.limits.bytes = command_bytes;
    // This fixed request has fifteen JSON value nodes and four nesting edges
    // from the outer object to a target's string value (keys are not nodes).
    p.limits.nodes = 15;
    p.limits.depth = 4;
    workflow::validate_request(&command, &p).unwrap();
    p.limits.nodes = 14;
    assert_eq!(
        workflow::validate_request(&command, &p),
        Err(Error("RESOURCE_LIMIT"))
    );
    p.limits.nodes = 15;
    p.limits.depth = 3;
    assert_eq!(
        workflow::validate_request(&command, &p),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(command, before);
}
fn profile() -> profile::OperationalProfile {
    profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}
fn graph() -> Value {
    json!({"payload":{"tasks":[
        {"path":"a","outputs":[{"name":"left"},{"name":"right"}]},
        {"path":"b","outputs":[{"name":"result"}]},
        {"path":"c","outputs":[]}, {"path":"unused","outputs":[{"name":"result"}]}],
        "edges":[{"from_task":"a","to_task":"b","kind":"DATA"}, {"from_task":"c","to_task":"b","kind":"CONTROL"}]}})
}
#[test]
fn selection_includes_data_control_ancestors_without_selecting_unrelated_work() {
    let p = profile();
    let definition = graph();
    let targets = json!([{"task_path":"b","output_name":"result"}]);
    let before = (definition.clone(), targets.clone());
    let selected =
        workflow_selection::resolve(&definition, Some(&targets), p.limits, 100000, &mut |_| {
            Ok(())
        })
        .unwrap();
    assert_eq!(selected, BTreeSet::from(["a", "b", "c"]));
    assert_eq!(
        workflow_selection::resolve(&definition, None, p.limits, 100000, &mut |_| Ok(())).unwrap(),
        BTreeSet::from(["a", "b", "c", "unused"])
    );
    assert_eq!((definition, targets), before);
}

#[test]
fn explicit_port_goals_distinguish_absence_from_present_null_and_task_selection() {
    let p = profile();
    let port = json!([{"task_path":"a","output_name":"left"}]);
    let whole = json!([{"task_path":"a","output_name":null}]);
    let completed = json!({"a":{"outputs":{"left":{"presence":"ABSENT"}}}});
    let mut tasks = completed.as_object().unwrap().clone();
    assert!(
        !workflow_selection::requested_outputs_present(
            Some(&port),
            &tasks,
            p.limits,
            100000,
            &mut |_| Ok(())
        )
        .unwrap()
    );
    assert!(
        workflow_selection::requested_outputs_present(
            Some(&whole),
            &tasks,
            p.limits,
            100000,
            &mut |_| Ok(())
        )
        .unwrap()
    );
    tasks.get_mut("a").unwrap()["outputs"]["left"] = json!({"presence":"PRESENT","value":null});
    assert!(
        workflow_selection::requested_outputs_present(
            Some(&port),
            &tasks,
            p.limits,
            100000,
            &mut |_| Ok(())
        )
        .unwrap()
    );
}

#[test]
fn requested_goals_reject_missing_null_and_unknown_presence_without_mutation() {
    let p = profile();
    let targets = json!([{"task_path":"a","output_name":"left"}]);
    for task in [
        Value::Null,
        json!({}),
        json!({"outputs":null}),
        json!({"outputs":{}}),
        json!({"outputs":{"left":null}}),
        json!({"outputs":{"left":{}}}),
        json!({"outputs":{"left":{"presence":null}}}),
        json!({"outputs":{"left":{"presence":"UNKNOWN"}}}),
    ] {
        let tasks = serde_json::Map::from_iter([("a".into(), task)]);
        let before = (targets.clone(), tasks.clone());
        assert_eq!(
            workflow_selection::requested_outputs_present(
                Some(&targets),
                &tasks,
                p.limits,
                100000,
                &mut |_| Ok(())
            ),
            Err(Error("INVALID_RECORD"))
        );
        assert_eq!((targets.clone(), tasks), before);
    }
}

#[test]
fn unmet_goal_does_not_mask_later_malformed_requested_presence() {
    let p = profile();
    let targets = json!([
        {"task_path":"a","output_name":"left"},
        {"task_path":"b","output_name":"result"}
    ]);
    for first in [
        None,
        Some(json!({"outputs":{"left":{"presence":"ABSENT"}}})),
    ] {
        let mut tasks =
            serde_json::Map::from_iter([("b".into(), json!({"outputs":{"result":{}}}))]);
        if let Some(task) = first {
            tasks.insert("a".into(), task);
        }
        assert_eq!(
            workflow_selection::requested_outputs_present(
                Some(&targets),
                &tasks,
                p.limits,
                100000,
                &mut |_| Ok(())
            ),
            Err(Error("INVALID_RECORD"))
        );
    }
}

#[test]
fn requested_presence_admission_preserves_limits_and_checks_all_goals() {
    let p = profile();
    let targets = json!([
        {"task_path":"a","output_name":"left"},
        {"task_path":"b","output_name":"result"}
    ]);
    for first in [None, Some("ABSENT"), Some("PRESENT")] {
        for second in [None, Some("ABSENT"), Some("PRESENT")] {
            let mut tasks = serde_json::Map::new();
            for (path, port, presence) in [("a", "left", first), ("b", "result", second)] {
                if let Some(presence) = presence {
                    tasks.insert(
                        path.into(),
                        json!({"outputs":{port:{"presence":presence,"value":null}}}),
                    );
                }
            }
            let before = (targets.clone(), tasks.clone());
            let mut spent = 0;
            let expected = first == Some("PRESENT") && second == Some("PRESENT");
            assert_eq!(
                workflow_selection::requested_outputs_present(
                    Some(&targets),
                    &tasks,
                    p.limits,
                    100000,
                    &mut |n| {
                        spent += n;
                        Ok(())
                    }
                ),
                Ok(expected)
            );
            assert_eq!(
                workflow_selection::requested_outputs_present(
                    Some(&targets),
                    &tasks,
                    p.limits,
                    spent,
                    &mut |_| Ok(())
                ),
                Ok(expected)
            );
            assert_eq!(
                workflow_selection::requested_outputs_present(
                    Some(&targets),
                    &tasks,
                    p.limits,
                    spent - 1,
                    &mut |_| Ok(())
                ),
                Err(Error("RESOURCE_LIMIT"))
            );
            for allowance in [0, spent - 1, spent] {
                let mut remaining = allowance;
                assert_eq!(
                    workflow_selection::requested_outputs_present(
                        Some(&targets),
                        &tasks,
                        p.limits,
                        100000,
                        &mut |n| {
                            remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                            Ok(())
                        }
                    ),
                    if allowance == spent {
                        Ok(expected)
                    } else {
                        Err(Error("RESOURCE_LIMIT"))
                    }
                );
            }
            assert_eq!(
                workflow_selection::requested_outputs_present(
                    Some(&targets),
                    &tasks,
                    p.limits,
                    100000,
                    &mut |_| Err(Error("ARTIFACT_DEADLINE"))
                ),
                Err(Error("ARTIFACT_DEADLINE"))
            );
            assert_eq!((targets.clone(), tasks), before);
        }
    }
}

#[test]
fn malformed_late_targets_unknown_ports_and_work_exhaustion_do_not_mutate_candidates() {
    let p = profile();
    let definition = graph();
    for raw in [
        Value::Null,
        json!([]),
        json!(1),
        json!([{"task_path":"a"}]),
        json!([{"task_path":"a","output_name":"left"},{"task_path":"b","output_name":false}]),
        json!([{"task_path":"a","output_name":"left"},{"task_path":"a","output_name":"left"}]),
        json!([{"task_path":"b","output_name":null},{"task_path":"a","output_name":null}]),
        json!([{"task_path":"a//bad","output_name":null}]),
    ] {
        let before = raw.clone();
        assert!(Targets::parse(&raw, p.limits, 100000).is_err());
        assert_eq!(raw, before);
    }
    for raw in [
        json!([{"task_path":"missing","output_name":null}]),
        json!([{"task_path":"c","output_name":"absent"}]),
    ] {
        assert_eq!(
            workflow_selection::resolve(&definition, Some(&raw), p.limits, 100000, &mut |_| Ok(())),
            Err(Error("WORKFLOW_TARGET_NOT_FOUND"))
        );
    }
    let raw = json!([{"task_path":"b","output_name":"result"}]);
    let mut spent = 0;
    let expected =
        workflow_selection::resolve(&definition, Some(&raw), p.limits, 100000, &mut |n| {
            spent += n;
            Ok(())
        })
        .unwrap();
    assert_eq!(
        workflow_selection::resolve(&definition, Some(&raw), p.limits, spent, &mut |_| Ok(()))
            .unwrap(),
        expected
    );
    assert_eq!(
        workflow_selection::resolve(
            &definition,
            Some(&raw),
            p.limits,
            spent - 1,
            &mut |_| Ok(())
        ),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        workflow_selection::resolve(&definition, Some(&raw), p.limits, 100000, &mut |_| Err(
            Error("ARTIFACT_DEADLINE")
        )),
        Err(Error("ARTIFACT_DEADLINE"))
    );
}

#[test]
fn sparse_closure_equals_independent_repeated_full_edge_scan() {
    let p = profile();
    for seed in 0usize..64 {
        let tasks = (0..8)
            .map(|n| json!({"path":format!("t{n}"),"outputs":[{"name":"result"}]}))
            .collect::<Vec<_>>();
        let mut pairs = Vec::new();
        for a in 0..8 {
            for b in a + 1..8 {
                if (a * 17 + b * 7 + seed) % 5 < 2 {
                    pairs.push((a, b));
                }
            }
        }
        let edges=pairs.iter().map(|(a,b)|json!({"from_task":format!("t{a}"),"to_task":format!("t{b}"),"kind":if (a+b)%2==0 {"DATA"} else {"CONTROL"}})).collect::<Vec<_>>();
        let def = json!({"payload":{"tasks":tasks,"edges":edges}});
        let roots = (0..8)
            .filter(|n| *n == seed % 8 || (n + seed) % 3 == 0)
            .collect::<BTreeSet<_>>();
        let raw = Value::Array(
            roots
                .iter()
                .map(|root| json!({"task_path":format!("t{root}"),"output_name":"result"}))
                .collect(),
        );
        let mut oracle = roots;
        loop {
            let before = oracle.clone();
            for &(a, b) in &pairs {
                if oracle.contains(&b) {
                    oracle.insert(a);
                }
            }
            if oracle == before {
                break;
            }
        }
        let actual =
            workflow_selection::resolve(&def, Some(&raw), p.limits, 100000, &mut |_| Ok(()))
                .unwrap();
        assert_eq!(
            actual
                .into_iter()
                .map(str::to_owned)
                .collect::<BTreeSet<_>>(),
            oracle.into_iter().map(|n| format!("t{n}")).collect()
        );
    }
}
