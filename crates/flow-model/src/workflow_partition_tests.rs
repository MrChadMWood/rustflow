//! Common-planner assignment controls; no new public invocation form is admitted.
use super::*;
use crate::partition::PartitionSelection;

fn id(domain: &str) -> String {
    format!("{domain}:sha256:{}", "1".repeat(64))
}
fn event(domain: &str) -> String {
    format!("{domain}:r128:{}", "2".repeat(32))
}
fn selection(index: usize) -> Value {
    json!({"space_revision_id":id("partition_space"),"member_index":index})
}

fn fixture() -> (OperationalProfile, Value, Value) {
    let profile = crate::profile::parse(
        include_bytes!("../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    let task = |path: &str, bindings: Value, outputs: Value| {
        json!({
        "path":path,"implementation":{"kind":"python","module":"tasks","qualname":format!("{path}.__wrapped__"),
            "source_identity":id("fingerprint"),"environment_id":id("environment")},
        "bindings":bindings,"outputs":outputs,"control_rule":"all_success",
        "effect_contract":{"kind":"OPAQUE","adapter_id":null,"scope_id":null,"dedup_contract_id":null},
        "dependency_contract":{"mode":"OPAQUE_NONCACHEABLE","code_ids":[id("fingerprint")],
            "environment_id":id("environment"),"context_fields":[],"scope_observation_ids":[]},
        "configuration":{"tag":"map","entries":{}},"execution_policy_id":id("policy"),
        "resources":{"workers":"1","cpu_units":"1","memory_bytes":"1024","staging_bytes":"0","log_bytes":"0","external":{}},
        "mapping_id":null,"partition_policy_id":null,"branch_contract_id":null,"continuation_contract_id":null,"required_validator_ids":[]})
    };
    let port = |name| json!({"name":name,"optional":false,"codec":"json","codec_version":"1","schema_id":null,"managed":true});
    let payload = json!({"dag_id":"partitioned","tasks":[
        task("hour_a",json!({}),json!([port("result"),port("side")])),
        task("hour_b",json!({}),json!([port("result")])),
        task("day_total",json!({"first":{"kind":"output","task_path":"hour_a","output_name":"result"},
            "second":{"kind":"output","task_path":"hour_b","output_name":"result"}}),json!([port("result")])),
        task("after",json!({}),json!([]))],
        "edges":[{"from_task":"hour_a","to_task":"day_total","kind":"DATA","output_name":"result","input_name":"first"},
            {"from_task":"hour_b","to_task":"day_total","kind":"DATA","output_name":"result","input_name":"second"},
            {"from_task":"day_total","to_task":"after","kind":"CONTROL","output_name":null,"input_name":null}],
        "component_lock_ids":[],"construction_observation_ids":[],"parameters":{"tag":"map","entries":{}},
        "schedule_id":null,"partition_policy_ids":[],"required_outputs":[],"operational_policy_id":id("policy")});
    let definition = json!({"schema_version":1,"record_type":"definition",
        "record_id":identity::content_id("definition",&payload,profile.limits).unwrap(),"payload":payload});
    validate_definition(&definition, &profile).unwrap();
    let outcome = json!({"definition":definition,"source_map":{"record_id":id("source_map")},"bindings":{"environment_id":id("environment")}});
    let command = json!({"schema_version":1,"command_id":event("command"),"workspace":event("workspace"),"operation":"run_workflow",
        "arguments":{"construction_id":event("command"),"construction_request_digest":format!("sha256:{}","a".repeat(64)),"partition":selection(9)},
        "profile_id":profile.profile_id,"trust_grants":[],"expected_incarnation":event("incarnation")});
    (profile, command, outcome)
}

#[test]
fn retained_assignment_syntax_rechecks_definition_and_exact_request_wire() {
    let (p, mut command, outcome) = fixture();
    let raw = json!({"hour_a":selection(1),"hour_b":selection(2)});
    let parsed =
        partitions::TaskPartitionAssignments::parse_unbound(&raw, p.limits, &mut |_| Ok(()))
            .unwrap();
    let tasks = outcome["definition"]["payload"]["tasks"]
        .as_array()
        .unwrap();
    partitions::TaskPartitionAssignments::parse(&raw, tasks, p.limits, &mut |_| Ok(())).unwrap();
    let mut missing = tasks.clone();
    missing.retain(|task| task["path"] != "hour_b");
    assert!(matches!(
        partitions::TaskPartitionAssignments::parse(&raw, &missing, p.limits, &mut |_| Ok(())),
        Err(Error("UNKNOWN_TASK_PARTITION_PATH"))
    ));
    command["arguments"]["task_partitions"] = raw.clone();
    assert_eq!(
        plan(&p, &command, &outcome, Some(&parsed), &mut |_| Ok(())).unwrap(),
        plan(&p, &command, &outcome, None, &mut |_| Ok(())).unwrap()
    );
    let before = command.clone();
    for mutation in [
        json!(null),
        json!({"extra":selection(1)}),
        json!({"hour_a":selection(1),"hour_b":selection(3)}),
        json!({"hour_a":selection(1),"hour_b":{"space_revision_id":id("partition_space"),"member_index":2,"time_axis_binding_id":null}}),
    ] {
        let mut candidate = command.clone();
        candidate["arguments"]["task_partitions"] = mutation;
        assert!(plan(&p, &candidate, &outcome, Some(&parsed), &mut |_| Ok(())).is_err());
    }
    let mut callbacks = 0;
    parsed
        .validate_wire(&raw, &mut |_| {
            callbacks += 1;
            Ok(())
        })
        .unwrap();
    for refuse in 1..=callbacks {
        let mut called = 0;
        assert_eq!(
            parsed.validate_wire(&raw, &mut |_| {
                called += 1;
                if called == refuse {
                    Err(Error("ARTIFACT_DEADLINE"))
                } else {
                    Ok(())
                }
            }),
            Err(Error("ARTIFACT_DEADLINE"))
        );
    }
    assert_eq!(command, before);
}

#[test]
fn predecessor_definition_admission_validates_the_complete_portable_batch() {
    let (profile, _, outcome) = fixture();
    let mut definition = outcome["definition"].clone();
    validate_definition(&definition, &profile).unwrap();
    let groups = json!({"state":{
        "axis_binding_id":id("partition_time_axis"),"mapping_relation_id":id("partition_mapping"),
        "grain":"DAY","start_local_seconds":"0","end_local_seconds":"86400","lag_grains":"1",
        "state_tasks":["hour_a","hour_b"],"state_output_name":"result","predecessor_input_name":"previous"
    }});
    let tasks = definition["payload"]["tasks"].as_array().unwrap();
    super::predecessors::PredecessorGroups::parse(&groups, tasks, profile.limits, &mut |_| Ok(()))
        .unwrap();
    definition["payload"]["partition_predecessors"] = groups;
    definition["record_id"] =
        json!(identity::content_id("definition", &definition["payload"], profile.limits).unwrap());
    validate_definition(&definition, &profile).unwrap();
    for invalid in [Value::Null, json!({}), json!({"state":null})] {
        let mut candidate = definition.clone();
        candidate["payload"]["partition_predecessors"] = invalid;
        candidate["record_id"] = json!(
            identity::content_id("definition", &candidate["payload"], profile.limits).unwrap()
        );
        assert!(validate_definition(&candidate, &profile).is_err());
    }
}

#[test]
fn required_window_definition_validates_named_mapped_groups_and_omission() {
    let (profile, _, mut outcome) = fixture();
    for name in ["first", "second"] {
        outcome["definition"]["payload"]["tasks"][2]["bindings"][name]["mapping_relation_id"] =
            json!(id("partition_mapping"));
    }
    outcome["definition"]["record_id"] = json!(
        identity::content_id(
            "definition",
            &outcome["definition"]["payload"],
            profile.limits
        )
        .unwrap()
    );
    validate_definition(&outcome["definition"], &profile).unwrap();
    let omitted = outcome["definition"].clone();
    outcome["definition"]["payload"]["tasks"][2]["input_windows"] = json!({
        "hours":{"input_names":["first","second"],"window":{
            "axis_binding_id":id("partition_time_axis"),"grain":"DAY",
            "anchor_local_seconds":"0","preceding_grains":"0"}}});
    outcome["definition"]["record_id"] = json!(
        identity::content_id(
            "definition",
            &outcome["definition"]["payload"],
            profile.limits
        )
        .unwrap()
    );
    validate_definition(&outcome["definition"], &profile).unwrap();
    let valid = outcome["definition"].clone();
    outcome["definition"]["payload"]["tasks"][2]["input_windows"]["hours"]["input_names"] =
        json!(["missing"]);
    outcome["definition"]["record_id"] = json!(
        identity::content_id(
            "definition",
            &outcome["definition"]["payload"],
            profile.limits
        )
        .unwrap()
    );
    assert_eq!(
        validate_definition(&outcome["definition"], &profile),
        Err(Error("UNKNOWN_INPUT_WINDOW_BINDING"))
    );
    outcome["definition"] = valid;
    outcome["definition"]["payload"]["tasks"][2]
        .as_object_mut()
        .unwrap()
        .remove("input_windows");
    outcome["definition"]["record_id"] = json!(
        identity::content_id(
            "definition",
            &outcome["definition"]["payload"],
            profile.limits
        )
        .unwrap()
    );
    assert_eq!(outcome["definition"], omitted);
    validate_definition(&outcome["definition"], &profile).unwrap();
}

fn plan(
    profile: &OperationalProfile,
    command: &Value,
    outcome: &Value,
    assignments: Option<&partitions::TaskPartitionAssignments>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Value, Error> {
    records_with_assignments_and_resolution(
        command,
        outcome,
        &event("acceptance"),
        &event("run"),
        "1",
        profile,
        charge,
        assignments,
        &mut |_, _| Ok(UnitResolution::execute()),
    )
}

#[test]
fn record_selection_handoff_keeps_partitioned_paths_bytes_and_shared_work() {
    let (p, command, outcome) = fixture();
    for targets in [
        None,
        Some(json!([{"task_path":"day_total","output_name":null}])),
    ] {
        let mut command = command.clone();
        if let Some(targets) = targets {
            command["arguments"]["targets"] = targets;
        }
        let before = (command.clone(), outcome.clone());
        let mut original_work = Vec::new();
        let original = plan(&p, &command, &outcome, None, &mut |n| {
            original_work.push(n);
            Ok(())
        })
        .unwrap();
        let mut handoff_work = Vec::new();
        let (records, paths) = records_and_selection_with_assignments(
            &command,
            &outcome,
            &event("acceptance"),
            &event("run"),
            "1",
            &p,
            &mut |n| {
                handoff_work.push(n);
                Ok(())
            },
            None,
            &mut |_, _| Ok(UnitResolution::execute()),
        )
        .unwrap();
        assert_eq!(records, original);
        assert_eq!(
            paths,
            selected_paths(&command, &outcome["definition"], &p).unwrap()
        );
        assert_eq!(handoff_work, original_work);
        let mut remaining = handoff_work.iter().sum::<usize>() - 1;
        assert_eq!(
            records_and_selection_with_assignments(
                &command,
                &outcome,
                &event("acceptance"),
                &event("run"),
                "1",
                &p,
                &mut |n| {
                    remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                    Ok(())
                },
                None,
                &mut |_, _| Ok(UnitResolution::execute()),
            ),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!((command, outcome.clone()), before);
    }
}

#[test]
fn common_plan_keeps_producer_coordinates_siblings_task_only_units_and_legacy_bytes() {
    let (p, command, outcome) = fixture();
    let tasks = outcome["definition"]["payload"]["tasks"]
        .as_array()
        .unwrap();
    let raw = json!({"hour_a":selection(1),"hour_b":selection(2),"day_total":selection(3)});
    let assignments =
        partitions::TaskPartitionAssignments::parse(&raw, tasks, p.limits, &mut |_| Ok(()))
            .unwrap();
    let mut invocation = command.clone();
    invocation["arguments"]["task_partitions"] = raw.clone();
    let planned = plan(&p, &command, &outcome, Some(&assignments), &mut |_| Ok(())).unwrap();
    let units = planned["plan"]["payload"]["units"].as_array().unwrap();
    assert_eq!(units.len(), 5);
    let key = |index| {
        PartitionSelection::parse(&selection(index), p.limits)
            .unwrap()
            .unit_key()
    };
    for unit in units {
        let path = unit["unit"]["task_path"].as_str().unwrap();
        let expected = match path {
            "hour_a" => 1,
            "hour_b" => 2,
            "day_total" => 3,
            "after" => 9,
            _ => panic!("unexpected path"),
        };
        assert_eq!(unit["unit"]["partition_key"], key(expected));
        let child_partition = partitions::effective_partition(
            &invocation["arguments"],
            tasks,
            path,
            p.limits,
            &mut |_| Ok(()),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            PartitionSelection::parse(&child_partition, p.limits)
                .unwrap()
                .unit_key(),
            unit["unit"]["partition_key"],
        );
        for dependency in unit["dependency_units"].as_array().unwrap() {
            let producer = dependency["task_path"].as_str().unwrap();
            let expected = match producer {
                "hour_a" => 1,
                "hour_b" => 2,
                "day_total" => 3,
                _ => panic!("unexpected producer"),
            };
            assert_eq!(dependency["partition_key"], key(expected));
        }
    }
    assert_eq!(
        units
            .iter()
            .filter(|u| u["unit"]["task_path"] == "hour_a")
            .count(),
        2
    );
    assert!(
        units
            .iter()
            .find(|u| u["unit"]["task_path"] == "after")
            .unwrap()["unit"]["output_name"]
            .is_null()
    );
    assert_eq!(
        plan(&p, &command, &outcome, None, &mut |_| Ok(())).unwrap(),
        records(
            &command,
            &outcome,
            &event("acceptance"),
            &event("run"),
            "1",
            &p
        )
        .unwrap()
    );
    let mut request = command.clone();
    request["arguments"]["task_partitions"] = raw;
    validate_request(&request, &p).unwrap();
    let public_plan = plan(&p, &request, &outcome, None, &mut |_| Ok(())).unwrap();
    assert_eq!(
        public_plan["plan"]["payload"]["units"],
        planned["plan"]["payload"]["units"]
    );
}

#[test]
fn assigned_common_plan_inherits_every_callback_without_mutating_candidates() {
    let (p, command, outcome) = fixture();
    let before = (command.clone(), outcome.clone());
    let assignments = partitions::TaskPartitionAssignments::parse(
        &json!({"hour_a":selection(1)}),
        outcome["definition"]["payload"]["tasks"]
            .as_array()
            .unwrap(),
        p.limits,
        &mut |_| Ok(()),
    )
    .unwrap();
    let mut calls = 0;
    let expected = plan(&p, &command, &outcome, Some(&assignments), &mut |_| {
        calls += 1;
        Ok(())
    })
    .unwrap();
    for denied in 0..calls {
        let mut visit = 0;
        assert_eq!(
            plan(&p, &command, &outcome, Some(&assignments), &mut |_| {
                let refuse = visit == denied;
                visit += 1;
                if refuse {
                    Err(Error("RESOURCE_LIMIT"))
                } else {
                    Ok(())
                }
            }),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
    assert_eq!(
        plan(&p, &command, &outcome, Some(&assignments), &mut |_| Ok(())).unwrap(),
        expected
    );
    assert_eq!((command, outcome), before);
}

#[test]
fn shared_long_prefix_assignment_keys_admit_insertion_and_lookup_before_comparison() {
    let (p, command, mut outcome) = fixture();
    let names = ["hour_a", "hour_b", "day_total", "after"];
    let renamed: BTreeMap<_, _> = names
        .iter()
        .map(|name| (*name, format!("shared_{}_{name}", "x".repeat(96))))
        .collect();
    let payload = &mut outcome["definition"]["payload"];
    for task in payload["tasks"].as_array_mut().unwrap() {
        let old = task["path"].as_str().unwrap();
        task["path"] = json!(renamed[old]);
        for binding in task["bindings"].as_object_mut().unwrap().values_mut() {
            if let Some(old) = binding["task_path"].as_str() {
                binding["task_path"] = json!(renamed[old]);
            }
        }
    }
    for edge in payload["edges"].as_array_mut().unwrap() {
        for field in ["from_task", "to_task"] {
            edge[field] = json!(renamed[edge[field].as_str().unwrap()]);
        }
    }
    outcome["definition"]["record_id"] = json!(
        identity::content_id("definition", &outcome["definition"]["payload"], p.limits).unwrap()
    );
    validate_definition(&outcome["definition"], &p).unwrap();
    let raw: serde_json::Map<String, Value> = renamed
        .values()
        .enumerate()
        .map(|(index, path)| (path.clone(), selection(index)))
        .collect();
    let raw = Value::Object(raw);
    let assignments = partitions::TaskPartitionAssignments::parse(
        &raw,
        outcome["definition"]["payload"]["tasks"]
            .as_array()
            .unwrap(),
        p.limits,
        &mut |_| Ok(()),
    )
    .unwrap();
    let before = (command.clone(), outcome.clone());
    let mut calls = 0;
    let expected = plan(&p, &command, &outcome, Some(&assignments), &mut |_| {
        calls += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        expected["plan"]["payload"]["units"]
            .as_array()
            .unwrap()
            .len(),
        5
    );
    for denied in 0..calls {
        let mut visit = 0;
        assert_eq!(
            plan(&p, &command, &outcome, Some(&assignments), &mut |_| {
                let refuse = visit == denied;
                visit += 1;
                if refuse {
                    Err(Error("RESOURCE_LIMIT"))
                } else {
                    Ok(())
                }
            }),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
    assert_eq!(
        plan(&p, &command, &outcome, Some(&assignments), &mut |_| Ok(())).unwrap(),
        expected
    );
    assert_eq!((command, outcome), before);
}

#[test]
fn mapped_output_shape_is_admitted_only_on_the_exact_named_output_binding() {
    let (p, _, mut outcome) = fixture();
    outcome["definition"]["payload"]["tasks"][2]["bindings"]["first"]["mapping_relation_id"] =
        json!(id("partition_mapping"));
    outcome["definition"]["record_id"] = json!(
        identity::content_id("definition", &outcome["definition"]["payload"], p.limits).unwrap()
    );
    validate_definition(&outcome["definition"], &p).unwrap();
    outcome["definition"]["payload"]["tasks"][2]["bindings"]["first"]["mapping_relation_id"] =
        Value::Null;
    outcome["definition"]["record_id"] = json!(
        identity::content_id("definition", &outcome["definition"]["payload"], p.limits).unwrap()
    );
    assert!(validate_definition(&outcome["definition"], &p).is_err());
}
