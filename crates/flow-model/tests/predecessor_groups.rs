use flow_model::{Error, Limits, workflow::predecessors::PredecessorGroups};
use serde_json::{Value, json};

fn fixture() -> (Value, Vec<Value>, Limits) {
    let limits = Limits {
        bytes: 16384,
        nodes: 4096,
        depth: 32,
        integer_digits: 64,
    };
    let relation = format!("partition_mapping:sha256:{}", "a".repeat(64));
    let groups = json!({"balance":{
        "axis_binding_id":format!("partition_time_axis:sha256:{}", "b".repeat(64)),
        "mapping_relation_id":relation,"grain":"DAY","start_local_seconds":"0",
        "end_local_seconds":"172800","lag_grains":"1","state_tasks":["last","seed"],
        "state_output_name":"result","predecessor_input_name":"previous"
    }});
    let tasks = vec![
        json!({"path":"seed","outputs":[{"name":"result"}],"bindings":{}}),
        json!({"path":"last","outputs":[{"name":"result"}],"bindings":{
            "previous":{"kind":"output","task_path":"seed","output_name":"result","mapping_relation_id":relation}
        }}),
    ];
    (groups, tasks, limits)
}

#[test]
fn admitted_association_preserves_meaning_errors_and_bounded_work() {
    let (raw, tasks, limits) = fixture();
    let document = json!({"tasks":tasks,"partition_predecessors":raw});
    let bytes = flow_model::identity::canonical(&document, limits).unwrap();
    let mut too_short = limits;
    too_short.bytes = bytes.len() - 1;
    assert_eq!(
        flow_model::identity::canonical(&document, too_short).err(),
        Some(Error("RESOURCE_LIMIT"))
    );
    let standalone = PredecessorGroups::parse(&raw, &tasks, limits, &mut |_| Ok(())).unwrap();
    let mut work = 0usize;
    let admitted = PredecessorGroups::parse_admitted(&raw, &tasks, limits, &mut |n| {
        work += n;
        Ok(())
    })
    .unwrap();
    assert_eq!(standalone.groups().len(), admitted.groups().len());
    for ((left_label, left), (right_label, right)) in standalone.groups().zip(admitted.groups()) {
        assert_eq!(left_label, right_label);
        assert_eq!(left.axis_binding_id(), right.axis_binding_id());
        assert_eq!(left.mapping_relation_id(), right.mapping_relation_id());
        assert_eq!(left.grain(), right.grain());
        assert_eq!(left.start(), right.start());
        assert_eq!(left.end(), right.end());
        assert_eq!(left.lag_grains(), right.lag_grains());
        assert_eq!(
            left.state_tasks().collect::<Vec<_>>(),
            right.state_tasks().collect::<Vec<_>>()
        );
        assert_eq!(left.state_output_name(), right.state_output_name());
        assert_eq!(
            left.predecessor_input_name(),
            right.predecessor_input_name()
        );
        for (left, right) in left.states().zip(right.states()) {
            assert_eq!(left.path(), right.path());
            assert_eq!(
                left.predecessor_input().map(|input| (
                    input.producer_task_path(),
                    input.output_name(),
                    input.mapping_relation_id()
                )),
                right.predecessor_input().map(|input| (
                    input.producer_task_path(),
                    input.output_name(),
                    input.mapping_relation_id()
                ))
            );
        }
    }
    for allowance in [0, work - 1, work] {
        let mut remaining = allowance;
        let result = PredecessorGroups::parse_admitted(&raw, &tasks, limits, &mut |n| {
            remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        assert_eq!(result.is_ok(), allowance == work);
        if allowance == work {
            assert_eq!(remaining, 0);
        } else {
            assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
        }
    }
    for candidate in [
        json!(null),
        json!({"balance":false}),
        {
            let mut candidate = raw.clone();
            candidate["balance"]["state_output_name"] = "unknown".into();
            candidate
        },
        {
            let mut candidate = raw.clone();
            candidate["zz_late"] = raw["balance"].clone();
            candidate["zz_late"]["unexpected"] = true.into();
            candidate
        },
    ] {
        let before = candidate.clone();
        flow_model::identity::canonical(
            &json!({"tasks":tasks,"partition_predecessors":candidate}),
            limits,
        )
        .unwrap();
        let expected = PredecessorGroups::parse(&candidate, &tasks, limits, &mut |_| Ok(())).err();
        assert!(expected.is_some());
        assert_eq!(
            PredecessorGroups::parse_admitted(&candidate, &tasks, limits, &mut |_| Ok(())).err(),
            expected
        );
        assert_eq!(candidate, before);
    }
}

#[test]
fn syntax_only_validation_does_not_claim_task_or_port_association() {
    let (mut raw, tasks, limits) = fixture();
    raw["balance"]["state_output_name"] = json!("not_a_real_port");
    let before = raw.clone();
    PredecessorGroups::validate_syntax(&raw, limits, &mut |_| Ok(())).unwrap();
    assert!(matches!(
        PredecessorGroups::parse(&raw, &tasks, limits, &mut |_| Ok(())),
        Err(Error("UNKNOWN_PREDECESSOR_OUTPUT"))
    ));
    assert_eq!(raw, before);
    for (field, value) in [
        ("lag_grains", json!("0")),
        ("state_tasks", json!(["seed", "last"])),
        ("end_local_seconds", json!("01")),
        ("extra", json!(true)),
    ] {
        let mut candidate = raw.clone();
        candidate["zz_late"] = raw["balance"].clone();
        candidate["zz_late"][field] = value;
        let before = candidate.clone();
        assert!(PredecessorGroups::validate_syntax(&candidate, limits, &mut |_| Ok(())).is_err());
        assert_eq!(candidate, before);
    }
}

#[test]
fn syntax_only_validation_retains_wire_limits_and_callback_cancellation() {
    let (raw, _, limits) = fixture();
    let before = raw.clone();
    let mut work = 0usize;
    let mut callbacks = 0;
    PredecessorGroups::validate_syntax(&raw, limits, &mut |n| {
        work += n;
        callbacks += 1;
        Ok(())
    })
    .unwrap();
    for allowance in [0, work - 1, work] {
        let mut remaining = allowance;
        let result = PredecessorGroups::validate_syntax(&raw, limits, &mut |n| {
            remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        if allowance == work {
            result.unwrap();
            assert_eq!(remaining, 0);
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
    }
    for stop in 1..=callbacks {
        let mut count = 0;
        assert_eq!(
            PredecessorGroups::validate_syntax(&raw, limits, &mut |_| {
                count += 1;
                if count == stop {
                    Err(Error("ARTIFACT_DEADLINE"))
                } else {
                    Ok(())
                }
            }),
            Err(Error("ARTIFACT_DEADLINE"))
        );
    }
    let mut short = limits;
    short.bytes = serde_json::to_vec(&raw).unwrap().len() - 1;
    assert_eq!(
        PredecessorGroups::validate_syntax(&raw, short, &mut |_| Ok(())),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(raw, before);
}

#[test]
fn admitted_document_syntax_keeps_field_checks_without_typed_or_wire_retention() {
    let (raw, _, limits) = fixture();
    let mut complete = 0;
    PredecessorGroups::validate_syntax(&raw, limits, &mut |n| {
        complete += n;
        Ok(())
    })
    .unwrap();
    let mut admitted = 0;
    PredecessorGroups::validate_admitted_syntax(&raw, limits, &mut |n| {
        admitted += n;
        Ok(())
    })
    .unwrap();
    assert!(admitted < complete);
    for allowance in [0, admitted - 1, admitted] {
        let mut remaining = allowance;
        let result = PredecessorGroups::validate_admitted_syntax(&raw, limits, &mut |n| {
            remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        assert_eq!(
            result,
            if allowance == admitted {
                Ok(())
            } else {
                Err(Error("RESOURCE_LIMIT"))
            }
        );
    }
    let mut invalid = raw.clone();
    invalid["balance"]["lag_grains"] = json!("0");
    assert_eq!(
        PredecessorGroups::validate_admitted_syntax(&invalid, limits, &mut |_| Ok(())),
        Err(Error("INVALID_PREDECESSOR_RANGE"))
    );
}

#[test]
fn groups_borrow_complete_candidates_and_allow_independently_checked_overlap() {
    let (mut raw, tasks, limits) = fixture();
    raw["overlap"] = raw["balance"].clone();
    raw["é label"] = raw["balance"].clone();
    let before = raw.clone();
    let tasks_before = tasks.clone();
    let parsed = PredecessorGroups::parse(&raw, &tasks, limits, &mut |_| Ok(())).unwrap();
    assert_eq!(parsed.groups().len(), 3);
    let (label, group) = parsed.groups().next().unwrap();
    assert_eq!(label, "balance");
    assert_eq!(group.state_tasks().collect::<Vec<_>>(), ["last", "seed"]);
    assert_eq!(
        (group.start(), group.end(), group.lag_grains()),
        (0, 172800, 1)
    );
    assert_eq!(
        group.grain(),
        flow_model::partition::window::LocalGrain::Day
    );
    assert_eq!(
        group.axis_binding_id().as_ptr(),
        raw["balance"]["axis_binding_id"].as_str().unwrap().as_ptr()
    );
    assert_eq!(group.state_output_name(), "result");
    assert_eq!(group.predecessor_input_name(), "previous");
    let last = group.states().find(|state| state.path() == "last").unwrap();
    let input = last.predecessor_input().unwrap();
    assert_eq!(
        input.producer_task_path().as_ptr(),
        tasks[1]["bindings"]["previous"]["task_path"]
            .as_str()
            .unwrap()
            .as_ptr()
    );
    assert!(
        group
            .states()
            .find(|state| state.path() == "seed")
            .unwrap()
            .predecessor_input()
            .is_none()
    );
    assert_eq!(raw, before);
    assert_eq!(tasks, tasks_before);
}

#[test]
fn malformed_late_groups_fields_names_ranges_and_ids_never_expose_a_prefix() {
    let (raw, tasks, limits) = fixture();
    let mut bad = vec![
        Value::Null,
        json!(4),
        json!([]),
        json!({}),
        json!({"balance":null}),
    ];
    for field in raw["balance"].as_object().unwrap().keys() {
        let mut missing = raw.clone();
        missing["balance"].as_object_mut().unwrap().remove(field);
        bad.push(missing);
        let mut primitive = raw.clone();
        primitive["balance"][field] = json!(7);
        bad.push(primitive);
        let mut null = raw.clone();
        null["balance"][field] = Value::Null;
        bad.push(null);
    }
    for (field, value) in [
        ("extra", json!(true)),
        ("state_tasks", json!([])),
        ("state_tasks", json!(["seed", "last"])),
        ("state_tasks", json!(["seed", "seed"])),
        ("state_tasks", json!(["last", "seed/"])),
        ("state_tasks", json!(["last", "unknown"])),
        ("state_output_name", json!("absent")),
        ("axis_binding_id", json!("partition_time_axis:sha256:wrong")),
        ("mapping_relation_id", json!("partition_space:sha256:wrong")),
        ("grain", json!("WEEK")),
        ("lag_grains", json!("0")),
        ("lag_grains", json!("-1")),
        ("lag_grains", json!("01")),
        ("start_local_seconds", json!("-0")),
        ("start_local_seconds", json!("+0")),
        ("start_local_seconds", json!("1")),
        ("end_local_seconds", json!("0")),
        ("end_local_seconds", json!("172801")),
        ("end_local_seconds", json!("999999999999999999999999")),
    ] {
        let mut item = raw.clone();
        item["balance"][field] = value;
        bad.push(item);
    }
    for mut item in bad {
        // Preserve a valid first group before malformed late declarations.
        if item.is_object() && item.get("balance").is_some() {
            item["z_late"] = item["balance"].clone();
            item["balance"] = raw["balance"].clone();
        }
        let before = item.clone();
        assert!(
            PredecessorGroups::parse(&item, &tasks, limits, &mut |_| Ok(())).is_err(),
            "{item}"
        );
        assert_eq!(item, before);
    }
    assert_eq!(
        PredecessorGroups::parse(&raw, &tasks, limits, &mut |_| Ok(()))
            .unwrap()
            .groups()
            .len(),
        1
    );
}

#[test]
fn task_ports_and_mapped_inputs_are_independently_validated_without_mutation() {
    let (raw, tasks, limits) = fixture();
    let mut cases = Vec::new();
    let mut duplicate = tasks.clone();
    duplicate.push(tasks[0].clone());
    cases.push(duplicate);
    for value in [
        Value::Null,
        json!({"name":"result"}),
        json!([]),
        json!([7]),
        json!([{"name":"result"},{"name":"result"}]),
    ] {
        let mut item = tasks.clone();
        item[0]["outputs"] = value;
        cases.push(item);
    }
    for value in [
        Value::Null,
        json!(5),
        json!({"kind":"literal","value":{"tag":"int","decimal":"1"}}),
        json!({"kind":"output","task_path":"outsider","output_name":"result","mapping_relation_id":raw["balance"]["mapping_relation_id"]}),
        json!({"kind":"output","task_path":"seed","output_name":"side","mapping_relation_id":raw["balance"]["mapping_relation_id"]}),
        json!({"kind":"output","task_path":"seed","output_name":"result","mapping_relation_id":format!("partition_mapping:sha256:{}", "c".repeat(64))}),
    ] {
        let mut item = tasks.clone();
        item[1]["bindings"]["previous"] = value;
        cases.push(item);
    }
    let mut primitive = tasks.clone();
    primitive[0] = json!(3);
    cases.push(primitive);
    let mut no_bindings = tasks.clone();
    no_bindings[0].as_object_mut().unwrap().remove("bindings");
    cases.push(no_bindings);
    for item in cases {
        let before = item.clone();
        assert!(
            PredecessorGroups::parse(&raw, &item, limits, &mut |_| Ok(())).is_err(),
            "{item:?}"
        );
        assert_eq!(item, before);
    }
}

#[test]
fn full_wire_shape_and_numerical_limits_are_exact_and_aggregate_across_groups() {
    let (raw, tasks, mut limits) = fixture();
    limits.bytes = serde_json::to_vec(&raw).unwrap().len();
    limits.nodes = 13;
    limits.depth = 3;
    limits.integer_digits = 6;
    PredecessorGroups::parse(&raw, &tasks, limits, &mut |_| Ok(())).unwrap();
    for field in ["bytes", "nodes", "depth", "digits"] {
        let mut short = limits;
        match field {
            "bytes" => short.bytes -= 1,
            "nodes" => short.nodes -= 1,
            "depth" => short.depth -= 1,
            _ => short.integer_digits -= 1,
        }
        assert!(matches!(
            PredecessorGroups::parse(&raw, &tasks, short, &mut |_| Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }
    let mut two = raw.clone();
    two["second"] = raw["balance"].clone();
    limits.bytes = serde_json::to_vec(&two).unwrap().len();
    assert!(matches!(
        PredecessorGroups::parse(&two, &tasks, limits, &mut |_| Ok(())),
        Err(Error("RESOURCE_LIMIT"))
    ));
    limits.nodes = 25;
    PredecessorGroups::parse(&two, &tasks, limits, &mut |_| Ok(())).unwrap();
}

#[test]
fn complete_parser_obeys_exact_short_zero_fresh_and_every_callback_failure() {
    let (raw, tasks, limits) = fixture();
    let before = raw.clone();
    let tasks_before = tasks.clone();
    let mut work = 0usize;
    let mut callbacks = 0;
    PredecessorGroups::parse(&raw, &tasks, limits, &mut |n| {
        work += n;
        callbacks += 1;
        Ok(())
    })
    .unwrap();
    for allowance in [0, work - 1, work] {
        let mut remaining = allowance;
        let result = PredecessorGroups::parse(&raw, &tasks, limits, &mut |n| {
            remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        if allowance < work {
            assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
        } else {
            assert_eq!(result.unwrap().groups().len(), 1);
            assert_eq!(remaining, 0);
        }
    }
    for failed in 0..callbacks {
        let mut call = 0;
        assert!(matches!(
            PredecessorGroups::parse(&raw, &tasks, limits, &mut |_| {
                let refuse = call == failed;
                call += 1;
                if refuse {
                    Err(Error("CANCELED"))
                } else {
                    Ok(())
                }
            }),
            Err(Error("CANCELED"))
        ));
    }
    PredecessorGroups::parse(&raw, &tasks, limits, &mut |_| Ok(())).unwrap();
    assert_eq!(raw, before);
    assert_eq!(tasks, tasks_before);
    println!("portable_predecessor_group_parse_work={work} callbacks={callbacks}");
}

#[test]
fn typed_state_retention_is_bounded_even_when_the_wire_candidate_fits() {
    let (mut raw, _, limits) = fixture();
    let mut names: Vec<_> = (0..30).map(|index| format!("s{index}")).collect();
    names.sort();
    let tasks: Vec<_> = names
        .iter()
        .map(|name| json!({"path":name,"outputs":[{"name":"result"}],"bindings":{}}))
        .collect();
    raw["balance"]["state_tasks"] = json!(names);
    let wire_bytes = serde_json::to_vec(&raw).unwrap().len();
    let short = Limits {
        bytes: wire_bytes,
        ..limits
    };
    assert!(matches!(
        PredecessorGroups::parse(&raw, &tasks, short, &mut |_| Ok(())),
        Err(Error("RESOURCE_LIMIT"))
    ));
    let parsed = PredecessorGroups::parse(&raw, &tasks, limits, &mut |_| Ok(())).unwrap();
    let group = parsed.groups().next().unwrap().1;
    assert_eq!(group.states().len(), 30);
    assert!(
        group
            .states()
            .all(|state| state.predecessor_input().is_none())
    );
}
