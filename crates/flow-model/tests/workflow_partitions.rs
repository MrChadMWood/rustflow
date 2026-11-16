use flow_model::{
    Error, Limits,
    partition::PartitionSelection,
    workflow::{
        self,
        partitions::{TaskPartitionAssignments, TaskPartitionWire},
    },
};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 16384,
        nodes: 4096,
        depth: 32,
        integer_digits: 64,
    }
}
fn selection(index: usize) -> Value {
    json!({"space_revision_id":format!("partition_space:sha256:{}", "a".repeat(64)), "member_index":index})
}
fn tasks() -> Vec<Value> {
    vec![
        json!({"path":"hour_a"}),
        json!({"path":"hour_b"}),
        json!({"path":"day_total"}),
    ]
}

#[test]
fn assignment_lookup_matches_linear_oracle_and_meters_every_comparison() {
    let global = PartitionSelection::parse(&selection(99), limits()).unwrap();
    for count in 1..=33 {
        let mut raw = json!({});
        let mut paths = Vec::new();
        for index in 0..count {
            let path = format!("group/task_{:03}", index * 2);
            let mut selected = selection(index);
            if index % 2 == 0 {
                selected["time_axis_binding_id"] =
                    format!("partition_time_axis:sha256:{}", "b".repeat(64)).into();
            }
            raw[&path] = selected;
            paths.push(json!({"path":path}));
        }
        let before = raw.clone();
        let assignments =
            TaskPartitionAssignments::parse(&raw, &paths, limits(), &mut |_| Ok(())).unwrap();
        for index in 0..=count * 2 {
            let path = if index == count * 2 {
                "aa_before".to_owned()
            } else {
                format!("group/task_{index:03}")
            };
            for default in [None, Some(&global)] {
                let expected = assignments
                    .assigned()
                    .find(|(key, _)| *key == path)
                    .map(|(_, value)| value)
                    .or(default);
                let mut costs = Vec::new();
                let actual = assignments
                    .effective(&path, default, &mut |n| {
                        costs.push(n);
                        Ok(())
                    })
                    .unwrap();
                assert!(match (actual, expected) {
                    (Some(actual), Some(expected)) => std::ptr::eq(actual, expected),
                    (None, None) => true,
                    _ => false,
                });
                assert!(!costs.is_empty());
                let expected_costs: Vec<_> = assignments
                    .assigned()
                    .take(
                        expected
                            .filter(|value| !std::ptr::eq(*value, &global))
                            .map(|value| value.member_index() + 1)
                            .unwrap_or(count),
                    )
                    .map(|(candidate, _)| candidate.len() + path.len() + 1)
                    .collect();
                assert_eq!(costs, expected_costs);
                let total = costs.iter().sum::<usize>();
                for allowance in [0, total - 1, total] {
                    let mut remaining = allowance;
                    let result = assignments.effective(&path, default, &mut |n| {
                        remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                        Ok(())
                    });
                    if allowance == total {
                        assert_eq!(result.unwrap(), expected);
                    } else {
                        assert_eq!(result.err(), Some(Error("RESOURCE_LIMIT")));
                    }
                }
                for denied in 0..costs.len() {
                    let mut called = 0;
                    assert_eq!(
                        assignments
                            .effective(&path, default, &mut |_| {
                                let refuse = called == denied;
                                called += 1;
                                if refuse {
                                    Err(Error("ARTIFACT_DEADLINE"))
                                } else {
                                    Ok(())
                                }
                            })
                            .err(),
                        Some(Error("ARTIFACT_DEADLINE"))
                    );
                    assert_eq!(called, denied + 1);
                }
            }
        }
        assert_eq!(raw, before);
    }
}

#[test]
fn assignment_lookup_precharges_actual_unequal_key_lengths() {
    let raw = json!({"a":selection(0),"middle/longer_task":selection(1),"z":selection(2)});
    let tasks = vec![
        json!({"path":"a"}),
        json!({"path":"middle/longer_task"}),
        json!({"path":"z"}),
    ];
    let assignments =
        TaskPartitionAssignments::parse(&raw, &tasks, limits(), &mut |_| Ok(())).unwrap();
    for (path, expected) in [
        ("a", vec![3]),
        ("middle/longer_task", vec![20, 37]),
        ("z", vec![3, 20, 3]),
        ("zz", vec![4, 21, 4]),
    ] {
        let mut actual = Vec::new();
        assignments
            .effective(path, None, &mut |n| {
                actual.push(n);
                Ok(())
            })
            .unwrap();
        assert_eq!(actual, expected);
    }
}

#[test]
fn streamed_assignment_admission_hashes_exact_bytes_once_and_preserves_all_bounds() {
    let mut timed = selection(2);
    timed["time_axis_binding_id"] = json!(format!("partition_time_axis:sha256:{}", "b".repeat(64)));
    let raw = json!({"hour_a":selection(1),"hour_b":timed});
    let before = raw.clone();
    let bytes = serde_json::to_vec(&raw).unwrap();
    let mut costs = Vec::new();
    let run = |charge: &mut dyn FnMut(usize) -> Result<(), Error>| {
        let wire = TaskPartitionWire::admit(&raw, limits(), &mut |n| charge(n))?;
        assert_eq!(wire.encoded_bytes(), bytes.len());
        assert_eq!(wire.digest(), flow_model::identity::blob_digest(&bytes));
        wire.validate_paths(&tasks(), &mut |n| charge(n))?;
        wire.parse(&mut |n| charge(n))
    };
    let streamed = run(&mut |n| {
        costs.push(n);
        Ok(())
    })
    .unwrap();
    let mut legacy_work = 0;
    let legacy = TaskPartitionAssignments::parse(&raw, &tasks(), limits(), &mut |n| {
        legacy_work += n;
        Ok(())
    })
    .unwrap();
    assert_eq!(
        legacy_work,
        costs.iter().sum::<usize>(),
        "cold admission does not serialize twice"
    );
    for ((path, actual), (expected_path, expected)) in streamed.assigned().zip(legacy.assigned()) {
        assert_eq!((path, actual), (expected_path, expected));
        assert_eq!(
            *actual,
            PartitionSelection::parse(&raw[path], limits()).unwrap()
        );
    }
    for budget in [0, legacy_work - 1, legacy_work] {
        let mut remaining = budget;
        let result = run(&mut |n| {
            remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        assert_eq!(result.is_ok(), budget == legacy_work);
        assert_eq!(raw, before);
    }
    for denied in 0..costs.len() {
        let mut count = 0;
        assert!(matches!(
            run(&mut |_| {
                let refuse = count == denied;
                count += 1;
                if refuse {
                    Err(Error("ARTIFACT_DEADLINE"))
                } else {
                    Ok(())
                }
            }),
            Err(Error("ARTIFACT_DEADLINE"))
        ));
    }
    let wire = TaskPartitionWire::admit(&raw, limits(), &mut |_| Ok(())).unwrap();
    assert_eq!(
        wire.validate_paths(&[json!({"path":"hour_a"})], &mut |_| Ok(())),
        Err(Error("UNKNOWN_TASK_PARTITION_PATH"))
    );
    for short in [
        Limits {
            bytes: bytes.len() - 1,
            ..limits()
        },
        Limits {
            nodes: 1,
            ..limits()
        },
        Limits {
            depth: 1,
            ..limits()
        },
    ] {
        assert!(matches!(
            TaskPartitionWire::admit(&raw, short, &mut |_| Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }
    let mut changed = raw.clone();
    changed["hour_b"]["member_index"] = json!(3);
    assert_ne!(
        TaskPartitionWire::admit(&changed, limits(), &mut |_| Ok(()))
            .unwrap()
            .digest(),
        wire.digest()
    );
    for malformed in [
        Value::Null,
        json!({}),
        json!({"hour_a":selection(1),"hour_b":null}),
        json!({"hour_a":selection(1),"hour_b":{"space_revision_id":selection(2)["space_revision_id"],"member_index":2,"time_axis_binding_id":null}}),
    ] {
        let copy = malformed.clone();
        assert!(TaskPartitionWire::admit(&malformed, limits(), &mut |_| Ok(())).is_err());
        assert_eq!(malformed, copy);
    }
}

#[test]
fn admitted_selection_decoding_keeps_numerical_and_identifier_checks() {
    for digits in [1, 2, 64] {
        for index in [0u64, 9, 10, 99, 100, (1u64 << 53) - 1, 1u64 << 53, u64::MAX] {
            for time in [
                None,
                Some(format!("partition_time_axis:sha256:{}", "b".repeat(64))),
                Some("partition_time_axis:sha256:invalid".into()),
            ] {
                let mut selected = selection(0);
                selected["member_index"] = index.into();
                if let Some(time) = time {
                    selected["time_axis_binding_id"] = time.into();
                }
                let raw = json!({"hour_a":selected});
                let before = raw.clone();
                let mut bounded = limits();
                bounded.integer_digits = digits;
                let expected = PartitionSelection::parse(&selected, bounded);
                // Whole-map wire admission precedes decoding; integer precision
                // and endpoint syntax must still be checked by that decoder.
                let wire = TaskPartitionWire::admit(&raw, bounded, &mut |_| Ok(())).unwrap();
                let actual = wire.parse(&mut |_| Ok(()));
                let validation =
                    TaskPartitionAssignments::validate_unbound(&raw, bounded, &mut |_| Ok(()));
                match expected {
                    Ok(expected) => {
                        assert_eq!(
                            actual.unwrap().assigned().next().unwrap(),
                            ("hour_a", &expected)
                        );
                        assert_eq!(validation, Ok(()));
                    }
                    Err(error) => {
                        assert_eq!(actual.err(), Some(error));
                        assert_eq!(validation, Err(error));
                    }
                }
                assert_eq!(raw, before);
            }
        }
    }
}

#[test]
fn mapped_binding_admitted_decode_preserves_meaning_and_errors() {
    use flow_model::workflow::partitions::MappedDataInput;
    let raw = json!({"kind":"output","task_path":"producer","output_name":"result","mapping_relation_id":format!("partition_mapping:sha256:{}", "a".repeat(64))});
    let document = json!({"payload":{"tasks":[{"path":"consumer","bindings":{"input":raw}}]}});
    let bytes = flow_model::identity::canonical(&document, limits()).unwrap();
    let mut short = limits();
    short.bytes = bytes.len() - 1;
    assert_eq!(
        flow_model::identity::canonical(&document, short).err(),
        Some(Error("RESOURCE_LIMIT"))
    );
    let expected = MappedDataInput::parse(&raw, limits(), &mut |_| Ok(())).unwrap();
    let mut work = 0;
    let actual = MappedDataInput::parse_admitted(&raw, limits(), &mut |n| {
        work += n;
        Ok(())
    })
    .unwrap();
    assert_eq!(actual.producer_task_path(), expected.producer_task_path());
    assert_eq!(actual.output_name(), expected.output_name());
    assert_eq!(actual.mapping_relation_id(), expected.mapping_relation_id());
    for allowance in [0, work - 1, work] {
        let mut remaining = allowance;
        let result = MappedDataInput::parse_admitted(&raw, limits(), &mut |n| {
            remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        assert_eq!(result.is_ok(), allowance == work);
    }
    for candidate in [
        json!(null),
        json!({"kind":"output"}),
        {
            let mut bad = raw.clone();
            bad["kind"] = "literal".into();
            bad
        },
        {
            let mut bad = raw.clone();
            bad["mapping_relation_id"] = "partition_mapping:sha256:invalid".into();
            bad
        },
        {
            let mut bad = raw.clone();
            bad["extra"] = true.into();
            bad
        },
    ] {
        let before = candidate.clone();
        flow_model::identity::canonical(&json!({"binding":candidate}), limits()).unwrap();
        let expected = MappedDataInput::parse(&candidate, limits(), &mut |_| Ok(())).err();
        assert!(expected.is_some());
        assert_eq!(
            MappedDataInput::parse_admitted(&candidate, limits(), &mut |_| Ok(())).err(),
            expected
        );
        assert_eq!(candidate, before);
    }
}

#[test]
fn admitted_retention_handles_short_time_paths_and_sorted_common_prefixes() {
    let mut raw = serde_json::Map::new();
    let mut paths = vec!["a".to_owned()];
    paths.extend((0..13).map(|index| format!("shared/prefix/task_{index}")));
    for (index, path) in paths.iter().rev().enumerate() {
        let mut selected = selection(index);
        selected["time_axis_binding_id"] =
            format!("partition_time_axis:sha256:{}", "b".repeat(64)).into();
        raw.insert(path.clone(), selected);
    }
    let raw = Value::Object(raw);
    let wire = TaskPartitionWire::admit(&raw, limits(), &mut |_| Ok(())).unwrap();
    let parsed = wire.parse(&mut |_| Ok(())).unwrap();
    paths.sort();
    assert_eq!(
        parsed.assigned().map(|(path, _)| path).collect::<Vec<_>>(),
        paths.iter().map(String::as_str).collect::<Vec<_>>()
    );
    for (path, actual) in parsed.assigned() {
        assert_eq!(
            *actual,
            PartitionSelection::parse(&raw[path], limits()).unwrap()
        );
    }
    let mut work = 0;
    wire.parse(&mut |n| {
        work += n;
        Ok(())
    })
    .unwrap();
    for allowance in [0, work - 1, work] {
        let mut remaining = allowance;
        let result = wire.parse(&mut |n| {
            remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        assert_eq!(result.is_ok(), allowance == work);
    }
}

#[test]
fn unbound_validation_retains_complete_grammar_without_constructing_a_discarded_map() {
    let mut timed = selection(1);
    timed["time_axis_binding_id"] = json!(format!("partition_time_axis:sha256:{}", "b".repeat(64)));
    let raw = json!({"hour_a": selection(0), "hour_b": timed});
    let before = raw.clone();
    let mut charges = Vec::new();
    TaskPartitionAssignments::validate_unbound(&raw, limits(), &mut |n| {
        charges.push(n);
        Ok(())
    })
    .unwrap();
    let work = charges.iter().sum::<usize>();
    for budget in [work, work - 1, 0] {
        let mut remaining = budget;
        let result = TaskPartitionAssignments::validate_unbound(&raw, limits(), &mut |n| {
            remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        assert_eq!(result.is_ok(), budget == work);
        if budget < work {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(raw, before);
    }
    for rejected in 0..charges.len() {
        let mut index = 0;
        assert_eq!(
            TaskPartitionAssignments::validate_unbound(&raw, limits(), &mut |_| {
                let refuse = index == rejected;
                index += 1;
                if refuse {
                    Err(Error("CONTROL_REFUSAL"))
                } else {
                    Ok(())
                }
            }),
            Err(Error("CONTROL_REFUSAL"))
        );
    }
    let mut null_time = raw.clone();
    null_time["hour_b"]["time_axis_binding_id"] = Value::Null;
    for invalid in [
        null_time,
        Value::Null,
        json!({}),
        json!({"hour_a":selection(0),"hour_b":null}),
        json!({"hour_a":selection(0),"hour_b":{"space_revision_id":"bad","member_index":1}}),
        json!({"hour_a":selection(0),"hour_b":{"space_revision_id":selection(0)["space_revision_id"],"member_index":-1}}),
        json!({"hour_a":selection(0),"bad//path":selection(1)}),
    ] {
        let before = invalid.clone();
        let parsed =
            TaskPartitionAssignments::parse_unbound(&invalid, limits(), &mut |_| Ok(())).err();
        assert_eq!(
            TaskPartitionAssignments::validate_unbound(&invalid, limits(), &mut |_| Ok(())).err(),
            parsed
        );
        assert!(parsed.is_some());
        assert_eq!(invalid, before);
    }
}

#[test]
fn assignments_override_only_named_tasks_and_preserve_exact_time_pin_and_unit_keys() {
    let mut timed = selection(2);
    let time_id = format!("partition_time_axis:sha256:{}", "b".repeat(64));
    timed["time_axis_binding_id"] = json!(time_id);
    let input = json!({"hour_a":selection(1), "hour_b":timed});
    let assignments =
        TaskPartitionAssignments::parse(&input, &tasks(), limits(), &mut |_| Ok(())).unwrap();
    let global = PartitionSelection::parse(&selection(3), limits()).unwrap();
    for (path, index, time) in [
        ("hour_a", 1, None),
        ("hour_b", 2, Some(time_id.as_str())),
        ("day_total", 3, None),
    ] {
        let effective = assignments
            .effective(path, Some(&global), &mut |_| Ok(()))
            .unwrap()
            .unwrap();
        assert_eq!(effective.member_index(), index);
        assert_eq!(effective.time_axis_binding_id(), time);
        let raw = if path == "day_total" {
            selection(3)
        } else {
            input[path].clone()
        };
        assert_eq!(
            effective.unit_key(),
            PartitionSelection::parse(&raw, limits())
                .unwrap()
                .unit_key()
        );
    }
    assert!(
        assignments
            .effective("day_total", None, &mut |_| Ok(()))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        assignments
            .assigned()
            .map(|(path, _)| path)
            .collect::<Vec<_>>(),
        vec!["hour_a", "hour_b"]
    );
}

#[test]
fn whole_batch_bounds_and_every_callback_precede_public_candidate_release() {
    let input = json!({"hour_a":selection(1), "hour_b":selection(2)});
    let before = input.clone();
    let bytes = serde_json::to_vec(&input).unwrap().len();
    let exact = Limits {
        bytes,
        nodes: 7,
        depth: 2,
        ..limits()
    };
    let mut costs = Vec::new();
    let assignments = TaskPartitionAssignments::parse(&input, &tasks(), exact, &mut |n| {
        costs.push(n);
        Ok(())
    })
    .unwrap();
    for short in [
        Limits {
            bytes: bytes - 1,
            ..exact
        },
        Limits { nodes: 6, ..exact },
        Limits { depth: 1, ..exact },
    ] {
        assert!(matches!(
            TaskPartitionAssignments::parse(&input, &tasks(), short, &mut |_| Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }
    for denied in 0..costs.len() {
        let mut visit = 0;
        assert!(matches!(
            TaskPartitionAssignments::parse(&input, &tasks(), exact, &mut |_| {
                let refuse = visit == denied;
                visit += 1;
                if refuse {
                    Err(Error("TEST_ADMISSION_REFUSED"))
                } else {
                    Ok(())
                }
            }),
            Err(Error("TEST_ADMISSION_REFUSED"))
        ));
    }
    let mut remaining: usize = costs.iter().sum();
    TaskPartitionAssignments::parse(&input, &tasks(), exact, &mut |n| {
        remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    })
    .unwrap();
    assert_eq!(remaining, 0);
    assert!(matches!(
        assignments.effective("hour_b", None, &mut |_| Err(Error("RESOURCE_LIMIT"))),
        Err(Error("RESOURCE_LIMIT"))
    ));
    assert_eq!(input, before);
}

#[test]
fn malformed_late_assignment_cannot_modify_input_or_an_existing_candidate() {
    let valid = json!({"hour_a":selection(1)});
    let candidate =
        TaskPartitionAssignments::parse(&valid, &tasks(), limits(), &mut |_| Ok(())).unwrap();
    for late in [
        Value::Null,
        json!({}),
        json!({"space_revision_id":selection(2)["space_revision_id"],"member_index":-1}),
        json!({"space_revision_id":selection(2)["space_revision_id"],"member_index":2,"time_axis_binding_id":null}),
        json!({"space_revision_id":"not-an-id","member_index":2}),
        json!({"space_revision_id":selection(2)["space_revision_id"],"member_index":9007199254740992u64}),
    ] {
        let input = json!({"hour_a":selection(1),"hour_b":late});
        let before = input.clone();
        assert!(
            TaskPartitionAssignments::parse(&input, &tasks(), limits(), &mut |_| Ok(())).is_err()
        );
        assert_eq!(input, before);
        assert_eq!(
            candidate
                .effective("hour_a", None, &mut |_| Ok(()))
                .unwrap()
                .unwrap()
                .member_index(),
            1
        );
    }
    for input in [
        Value::Null,
        json!(0),
        json!([]),
        json!({}),
        json!({"unknown":selection(0)}),
    ] {
        assert!(
            TaskPartitionAssignments::parse(&input, &tasks(), limits(), &mut |_| Ok(())).is_err()
        );
    }
    // All declared assignments are checked, irrespective of later target selection.
    assert!(matches!(
        TaskPartitionAssignments::parse(
            &json!({"day_total":selection(0),"unknown":selection(1)}),
            &tasks(),
            limits(),
            &mut |_| Ok(())
        ),
        Err(Error("UNKNOWN_TASK_PARTITION_PATH"))
    ));
}

#[test]
fn workflow_request_admits_the_optional_map_but_never_null_or_empty_forms() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    let event = |kind| format!("{kind}:r128:{}", "1".repeat(32));
    let mut command = json!({"schema_version":1,"command_id":event("command"),"workspace":event("workspace"),"operation":"run_workflow",
        "arguments":{"construction_id":event("command"),"construction_request_digest":format!("sha256:{}", "a".repeat(64))},
        "profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":event("incarnation")});
    workflow::validate_request(&command, &p).unwrap();
    command["arguments"]["task_partitions"] = json!({"hour_a":selection(0)});
    workflow::validate_request(&command, &p).unwrap();
    for invalid in [Value::Null, json!({})] {
        command["arguments"]["task_partitions"] = invalid;
        assert!(workflow::validate_request(&command, &p).is_err());
    }
}

#[test]
fn mapped_input_declaration_has_exact_whole_shape_and_preserves_callback_errors() {
    use flow_model::workflow::partitions::MappedDataInput;
    let input = json!({"kind":"output","task_path":"hours/first","output_name":"result",
        "mapping_relation_id":format!("partition_mapping:sha256:{}", "b".repeat(64))});
    let exact = Limits {
        bytes: serde_json::to_vec(&input).unwrap().len(),
        nodes: 5,
        depth: 1,
        ..limits()
    };
    let before = input.clone();
    let mut calls = 0;
    let parsed = MappedDataInput::parse(&input, exact, &mut |_| {
        calls += 1;
        Ok(())
    })
    .unwrap();
    assert_eq!(parsed.producer_task_path(), "hours/first");
    assert_eq!(parsed.output_name(), "result");
    assert_eq!(
        parsed.mapping_relation_id(),
        input["mapping_relation_id"].as_str().unwrap()
    );
    for short in [
        Limits {
            bytes: exact.bytes - 1,
            ..exact
        },
        Limits { nodes: 4, ..exact },
    ] {
        assert!(matches!(
            MappedDataInput::parse(&input, short, &mut |_| Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        ));
    }
    // Zero depth is itself an invalid Limits profile, rather than a valid
    // profile whose document happens to exhaust its structural allowance.
    assert!(MappedDataInput::parse(&input, Limits { depth: 0, ..exact }, &mut |_| Ok(())).is_err());
    for denied in 0..calls {
        let mut visit = 0;
        assert!(matches!(
            MappedDataInput::parse(&input, exact, &mut |_| {
                let refuse = visit == denied;
                visit += 1;
                if refuse {
                    Err(Error("TEST_ADMISSION_REFUSED"))
                } else {
                    Ok(())
                }
            }),
            Err(Error("TEST_ADMISSION_REFUSED"))
        ));
    }
    for field in ["kind", "task_path", "output_name", "mapping_relation_id"] {
        let mut missing = input.clone();
        missing.as_object_mut().unwrap().remove(field);
        assert!(MappedDataInput::parse(&missing, limits(), &mut |_| Ok(())).is_err());
        missing[field] = Value::Null;
        assert!(MappedDataInput::parse(&missing, limits(), &mut |_| Ok(())).is_err());
    }
    for (field, bad) in [
        ("kind", json!("literal")),
        ("task_path", json!("hours//first")),
        ("output_name", json!("")),
        ("mapping_relation_id", json!("latest")),
    ] {
        let mut invalid = input.clone();
        invalid[field] = bad;
        assert!(MappedDataInput::parse(&invalid, limits(), &mut |_| Ok(())).is_err());
    }
    let mut extra = input.clone();
    extra["result_id"] = json!("not-a-declaration-field");
    assert!(MappedDataInput::parse(&extra, limits(), &mut |_| Ok(())).is_err());
    assert_eq!(input, before);
}
