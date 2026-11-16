//! Exact registered pair proofs only, not a physical mapped workflow witness.
use super::*;
use std::{path::PathBuf, time::Instant};

#[test]
fn mapped_pair_proofs_keep_direction_membership_time_pins_and_original_cut() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap()
        .join(format!("mapped-pair-{}", event_id("command").unwrap()));
    let event = |n| format!("command:r128:{n:032x}");
    initialize(&path, &event(1), &p).unwrap();
    let mut store = Store::open(&path, &p).unwrap();
    let owner = store.stamp();
    let mut number = 2;
    let mut register = |kind, payload: Value| {
        let record = flow_model::asset::AssetPayload::parse(kind, &payload, p.limits)
            .unwrap()
            .record(p.limits)
            .unwrap();
        store
            .register_asset_record(&owner, &event(number), &record)
            .unwrap();
        number += 1;
        record["record_id"].as_str().unwrap().to_owned()
    };
    let source = register(
        "partition_space",
        object!({"axes":["hour"],"members":[
        {"hour":{"tag":"int","decimal":"0"}},{"hour":{"tag":"int","decimal":"1"}}]}),
    );
    let target = register(
        "partition_space",
        object!({"axes":["day"],"members":[{"day":{"tag":"int","decimal":"0"}}]}),
    );
    let mut raw = b"TZif\0".to_vec();
    raw.extend_from_slice(&[0; 15]);
    for count in [0u32, 0, 0, 0, 1, 2] {
        raw.extend_from_slice(&count.to_be_bytes());
    }
    raw.extend_from_slice(&0i32.to_be_bytes());
    raw.extend_from_slice(&[0, 0]);
    raw.extend_from_slice(b"X\0");
    let hex: String = raw.iter().map(|byte| format!("{byte:02x}")).collect();
    let source_time = register(
        "partition_time_axis",
        object!({"space_revision_id":source,"axis":"hour","tzif_hex":hex,"start_utc":"0","end_utc":"86400"}),
    );
    let target_time = register(
        "partition_time_axis",
        object!({"space_revision_id":target,"axis":"day","tzif_hex":hex,"start_utc":"0","end_utc":"86400"}),
    );
    let mapping = register(
        "partition_mapping",
        object!({"source_space_revision_id":source,"target_space_revision_id":target,"pairs":[[0,0],[1,0]]}),
    );
    let excluded = register(
        "partition_mapping",
        object!({"source_space_revision_id":source,"target_space_revision_id":target,"pairs":[[0,0]]}),
    );
    let reversed = register(
        "partition_mapping",
        object!({"source_space_revision_id":target,"target_space_revision_id":source,"pairs":[[0,0]]}),
    );
    let identity = register(
        "partition_mapping",
        object!({"source_space_revision_id":source,"target_space_revision_id":source,"pairs":[[1,1]]}),
    );
    let identity_excluded = register(
        "partition_mapping",
        object!({"source_space_revision_id":source,"target_space_revision_id":source,"pairs":[[0,0]]}),
    );
    let alternate_source_time = register(
        "partition_time_axis",
        object!({"space_revision_id":source,"axis":"hour","tzif_hex":hex,"start_utc":"0","end_utc":"7200"}),
    );
    let singleton = register(
        "partition_space",
        object!({"axes":["hour"],"members":[{"hour":{"tag":"int","decimal":"0"}}]}),
    );
    let singleton_time = register(
        "partition_time_axis",
        object!({"space_revision_id":singleton,"axis":"hour","tzif_hex":hex,"start_utc":"0","end_utc":"86400"}),
    );
    let singleton_identity = register(
        "partition_mapping",
        object!({"source_space_revision_id":singleton,"target_space_revision_id":singleton,"pairs":[[0,0]]}),
    );
    drop(store);
    let producer = PartitionSelection::parse(
        &object!({"space_revision_id":source,"member_index":1,"time_axis_binding_id":source_time}),
        p.limits,
    )
    .unwrap();
    let consumer = PartitionSelection::parse(
        &object!({"space_revision_id":target,"member_index":0,"time_axis_binding_id":target_time}),
        p.limits,
    )
    .unwrap();
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let before = state(&snapshot.connection).unwrap();
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
    let initial = read_operation::remaining_work(&snapshot.connection);
    validate_mapped_pair(
        &snapshot.connection,
        &p,
        &owner,
        snapshot.cut,
        &mapping,
        &producer,
        &consumer,
    )
    .unwrap();
    let cost = initial - read_operation::remaining_work(&snapshot.connection);
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    let birth: i64 = snapshot
        .connection
        .query_row(
            "SELECT created_sequence FROM records WHERE record_id=?",
            [&mapping],
            |row| row.get(0),
        )
        .unwrap();
    drop(snapshot);
    for allowed in [cost, cost - 1, 0] {
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
        read_operation::step(&snapshot.connection, initial - allowed).unwrap();
        let result = validate_mapped_pair(
            &snapshot.connection,
            &p,
            &owner,
            snapshot.cut,
            &mapping,
            &producer,
            &consumer,
        );
        if allowed == cost {
            assert_eq!(result, Ok(()));
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(
            operation.finish(&snapshot.connection, Ok(())).is_ok(),
            allowed == cost
        );
        assert_eq!(state(&snapshot.connection).unwrap(), before);
    }
    for (relation, error) in [
        (&excluded, "PARTITION_MAPPING_PAIR_EXCLUDED"),
        (&reversed, "PARTITION_SPACE_REVISION_MISMATCH"),
    ] {
        let snapshot = Snapshot::open(&path, &p).unwrap();
        assert_eq!(
            validate_mapped_pair(
                &snapshot.connection,
                &p,
                &owner,
                snapshot.cut,
                relation,
                &producer,
                &consumer
            ),
            Err(Error(error))
        );
        assert_eq!(state(&snapshot.connection).unwrap(), before);
    }
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
    validate_mapped_pair(
        &snapshot.connection,
        &p,
        &owner,
        snapshot.cut,
        &mapping,
        &producer,
        &consumer,
    )
    .unwrap();
    assert_eq!(
        validate_mapped_pair(
            &snapshot.connection,
            &p,
            &owner,
            birth - 1,
            &mapping,
            &producer,
            &consumer
        ),
        Err(Error("CONTEXT_NOT_AT_CUT"))
    );
    let _ = operation.finish(&snapshot.connection, Ok(()));
    drop(snapshot);
    let substituted = PartitionSelection::parse(
        &object!({"space_revision_id":source,"member_index":1,"time_axis_binding_id":target_time}),
        p.limits,
    )
    .unwrap();
    let snapshot = Snapshot::open(&path, &p).unwrap();
    assert_eq!(
        validate_mapped_pair(
            &snapshot.connection,
            &p,
            &owner,
            snapshot.cut,
            &mapping,
            &substituted,
            &consumer
        ),
        Err(Error("TIME_AXIS_SELECTION_MISMATCH"))
    );
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    drop(snapshot);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    validate_mapped_pair(
        &snapshot.connection,
        &p,
        &owner,
        snapshot.cut,
        &mapping,
        &producer,
        &consumer,
    )
    .unwrap();
    drop(snapshot);
    // No explicit overrides: both endpoints inherit one global coordinate.
    // Equality must not bypass an explicitly declared relation or its TIME proof.
    let request = object!({"arguments":{"partition":{
        "space_revision_id":source,"member_index":1,"time_axis_binding_id":source_time}}});
    let definition = |relation: &str| {
        object!({"payload":{"tasks":[{"path":"hour_a"},{"path":"day_total","bindings":{
            "first":{"kind":"output","task_path":"hour_a","output_name":"result","mapping_relation_id":relation}}}]}})
    };
    // Bound the enclosing traversal, not just validate_mapped_pair. Include
    // both inherited defaults and explicit lookup/copy work in the same proof.
    for explicit in [false, true] {
        let mut candidate = request.clone();
        if explicit {
            candidate["arguments"]["task_partitions"] = object!({
                "hour_a":request["arguments"]["partition"],
                "day_total":request["arguments"]["partition"]});
        }
        let declaration = definition(&identity);
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
        let initial = read_operation::remaining_work(&snapshot.connection);
        assert_eq!(
            task_assignments(
                &snapshot.connection,
                &p,
                &owner,
                snapshot.cut,
                &candidate,
                &declaration,
            )
            .unwrap()
            .is_some(),
            explicit,
        );
        let cost = initial - read_operation::remaining_work(&snapshot.connection);
        operation.finish(&snapshot.connection, Ok(())).unwrap();
        if explicit {
            let operation =
                read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
            let first = task_assignments(
                &snapshot.connection,
                &p,
                &owner,
                snapshot.cut,
                &candidate,
                &declaration,
            )
            .unwrap()
            .unwrap();
            let mut other_definition = declaration.clone();
            other_definition["payload"]["tasks"]
                .as_array_mut()
                .unwrap()
                .retain(|task| task["path"] != "day_total");
            assert!(matches!(
                task_assignments(
                    &snapshot.connection,
                    &p,
                    &owner,
                    snapshot.cut,
                    &candidate,
                    &other_definition
                ),
                Err(Error("UNKNOWN_TASK_PARTITION_PATH"))
            ));
            let second = task_assignments(
                &snapshot.connection,
                &p,
                &owner,
                snapshot.cut,
                &candidate,
                &declaration,
            )
            .unwrap()
            .unwrap();
            assert_eq!(first.assigned().count(), second.assigned().count());
            assert!(Arc::ptr_eq(&first, &second));
            let mut tighter = flow_model::profile::parse(
                include_bytes!("../../../../profiles/candidates/prepared-python-linux.json"),
                true,
            )
            .unwrap();
            tighter.limits.integer_digits = 1;
            let wire = flow_model::workflow::partitions::TaskPartitionWire::admit(
                &candidate["arguments"]["task_partitions"],
                tighter.limits,
                &mut |n| read_operation::step(&snapshot.connection, n),
            )
            .unwrap();
            let separate = assignment_syntax(&snapshot.connection, &tighter, &wire).unwrap();
            assert!(!Arc::ptr_eq(&first, &separate));
            operation.finish(&snapshot.connection, Ok(())).unwrap();
            assert_eq!(state(&snapshot.connection).unwrap(), before);
        }
        drop(snapshot);
        for allowed in [cost, cost - 1, 0, cost] {
            let snapshot = Snapshot::open(&path, &p).unwrap();
            let operation =
                read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
            read_operation::step(&snapshot.connection, initial - allowed).unwrap();
            let result = task_assignments(
                &snapshot.connection,
                &p,
                &owner,
                snapshot.cut,
                &candidate,
                &declaration,
            );
            if allowed == cost {
                assert_eq!(result.unwrap().is_some(), explicit);
            } else {
                assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
            }
            assert_eq!(
                operation.finish(&snapshot.connection, Ok(())).is_ok(),
                allowed == cost
            );
            assert_eq!(state(&snapshot.connection).unwrap(), before);
        }
        eprintln!(
            "mapped_assignments_complete_work={cost} explicit={explicit} exact_one_short_zero_fresh=true"
        );
    }
    for (relation, expected) in [
        (&identity, Ok(())),
        (
            &identity_excluded,
            Err(Error("PARTITION_MAPPING_PAIR_EXCLUDED")),
        ),
        (&mapping, Err(Error("PARTITION_SPACE_REVISION_MISMATCH"))),
        (&identity, Ok(())),
    ] {
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let result = task_assignments(
            &snapshot.connection,
            &p,
            &owner,
            snapshot.cut,
            &request,
            &definition(relation),
        );
        assert_eq!(
            result.map(|assignments| assert!(assignments.is_none())),
            expected
        );
        assert_eq!(state(&snapshot.connection).unwrap(), before);
    }
    // Workflow reconstruction can borrow the selection it already parsed. Its
    // later-cut resolution must NOT establish the declaration's original cut.
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let binding_birth: i64 = snapshot
        .connection
        .query_row(
            "SELECT created_sequence FROM records WHERE record_id=?1",
            [&source_time],
            |row| row.get(0),
        )
        .unwrap();
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
    let partition = resolve(&snapshot.connection, &p, &owner, snapshot.cut, &request)
        .unwrap()
        .unwrap();
    assert!(
        task_assignments_with_partition(
            &snapshot.connection,
            &p,
            &owner,
            snapshot.cut,
            &request,
            &definition(&identity),
            Some(&partition)
        )
        .unwrap()
        .is_none()
    );
    assert!(matches!(
        task_assignments_with_partition(
            &snapshot.connection,
            &p,
            &owner,
            binding_birth - 1,
            &request,
            &definition(&identity),
            Some(&partition)
        ),
        Err(Error("PARTITION_REFERENCE_UNAVAILABLE_AT_CUT"))
    ));
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    drop(snapshot);
    let mut invalid = request.clone();
    invalid["arguments"]["partition"]["time_axis_binding_id"] = object!(target_time);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    assert!(matches!(
        task_assignments(
            &snapshot.connection,
            &p,
            &owner,
            snapshot.cut,
            &invalid,
            &definition(&identity),
        ),
        Err(Error("TIME_AXIS_SELECTION_MISMATCH"))
    ));
    drop(snapshot);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    assert!(matches!(
        task_assignments(
            &snapshot.connection,
            &p,
            &owner,
            snapshot.cut,
            &object!({"arguments":{}}),
            &definition(&identity),
        ),
        Err(Error("PARTITION_MAPPING_REQUIRES_SELECTION"))
    ));
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    drop(snapshot);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let birth: i64 = snapshot
        .connection
        .query_row(
            "SELECT created_sequence FROM records WHERE record_id=?",
            [&identity],
            |row| row.get(0),
        )
        .unwrap();
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
    task_assignments(
        &snapshot.connection,
        &p,
        &owner,
        snapshot.cut,
        &request,
        &definition(&identity),
    )
    .unwrap();
    assert!(matches!(
        task_assignments(
            &snapshot.connection,
            &p,
            &owner,
            birth - 1,
            &request,
            &definition(&identity),
        ),
        Err(Error("PARTITION_REFERENCE_UNAVAILABLE_AT_CUT"))
    ));
    let _ = operation.finish(&snapshot.connection, Ok(()));
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    drop(snapshot);
    eprintln!(
        "mapped_pair_complete_work={cost} exact_one_short_zero_fresh=true direction_cut_time_pin_refusals=true no_execution_authority=true"
    );
    // Closed-admission declaration join: all pairs remain valid independently.
    // The named groups must additionally cover the complete registered window.
    let window = object!({"axis_binding_id":source_time,"grain":"HOUR",
        "anchor_local_seconds":"0","preceding_grains":"0"});
    let declarations = object!({"payload":{"tasks":[{"path":"hour_a"},{"path":"hour_b"},
        {"path":"day_total","bindings":{
            "first":{"kind":"output","task_path":"hour_a","output_name":"result","mapping_relation_id":mapping},
            "second":{"kind":"output","task_path":"hour_b","output_name":"result","mapping_relation_id":mapping},
            "side":{"kind":"output","task_path":"hour_a","output_name":"side","mapping_relation_id":mapping}},
         "input_windows":{
            "hours":{"input_names":["first","second","side"],"window":window},
            "overlap":{"input_names":["first","second"],"window":window}}}]}});
    let invocation = object!({"arguments":{"partition":{
        "space_revision_id":target,"member_index":0,"time_axis_binding_id":target_time},
        "task_partitions":{
            "hour_a":{"space_revision_id":source,"member_index":0,"time_axis_binding_id":source_time},
            "hour_b":{"space_revision_id":source,"member_index":1,"time_axis_binding_id":source_time}}}});
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
    let initial = read_operation::remaining_work(&snapshot.connection);
    task_assignments(
        &snapshot.connection,
        &p,
        &owner,
        snapshot.cut,
        &invocation,
        &declarations,
    )
    .unwrap();
    let window_cost = initial - read_operation::remaining_work(&snapshot.connection);
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    let alternate_birth: i64 = snapshot
        .connection
        .query_row(
            "SELECT created_sequence FROM records WHERE record_id=?",
            [&alternate_source_time],
            |r| r.get(0),
        )
        .unwrap();
    drop(snapshot);
    for allowed in [window_cost, window_cost - 1, 0, window_cost] {
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
        read_operation::step(&snapshot.connection, initial - allowed).unwrap();
        let result = task_assignments(
            &snapshot.connection,
            &p,
            &owner,
            snapshot.cut,
            &invocation,
            &declarations,
        );
        if allowed == window_cost {
            assert!(result.is_ok());
        } else {
            assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
        }
        assert_eq!(
            operation.finish(&snapshot.connection, Ok(())).is_ok(),
            allowed == window_cost
        );
        assert_eq!(state(&snapshot.connection).unwrap(), before);
    }
    for scenario in [
        "missing",
        "duplicate",
        "absolute",
        "space",
        "time",
        "missing-pin",
        "never-registered",
        "unselected",
        "late",
        "prebirth",
        "old-cut",
        "valid",
    ] {
        let mut command = invocation.clone();
        let mut definition = declarations.clone();
        let group = &mut definition["payload"]["tasks"][2]["input_windows"]["hours"];
        let expected = match scenario {
            "missing" => {
                group["input_names"] = object!(["first"]);
                Some("INPUT_WINDOW_MEMBER_SET_MISMATCH")
            }
            "duplicate" => {
                command["arguments"]["task_partitions"]["hour_b"]["member_index"] = object!(0);
                Some("INPUT_WINDOW_MEMBER_SET_MISMATCH")
            }
            "absolute" => {
                group["window"]["anchor_local_seconds"] = object!("3600");
                Some("INPUT_WINDOW_MEMBER_SET_MISMATCH")
            }
            "space" => {
                group["window"]["axis_binding_id"] = object!(target_time);
                Some("INPUT_WINDOW_SPACE_MISMATCH")
            }
            "time" | "prebirth" => {
                group["window"]["axis_binding_id"] = object!(alternate_source_time);
                Some(if scenario == "prebirth" {
                    "PARTITION_REFERENCE_UNAVAILABLE_AT_CUT"
                } else {
                    "INPUT_WINDOW_TIME_MISMATCH"
                })
            }
            "missing-pin" => {
                command["arguments"]["task_partitions"]["hour_a"]
                    .as_object_mut()
                    .unwrap()
                    .remove("time_axis_binding_id");
                Some("INPUT_WINDOW_TIME_MISMATCH")
            }
            "never-registered" => {
                group["window"]["axis_binding_id"] =
                    object!(format!("partition_time_axis:sha256:{}", "f".repeat(64)));
                Some("PARTITION_REFERENCE_UNAVAILABLE_AT_CUT")
            }
            "unselected" => {
                command["arguments"]["targets"] =
                    object!([{"task_path":"hour_a","output_name":null}]);
                flow_model::workflow_selection::Targets::parse(
                    &command["arguments"]["targets"],
                    p.limits,
                    1000,
                )
                .unwrap();
                group["input_names"] = object!(["missing"]);
                Some("UNKNOWN_INPUT_WINDOW_BINDING")
            }
            "late" => {
                definition["payload"]["tasks"][2]["input_windows"]["zz_late"] = object!(true);
                Some("INVALID_INPUT_WINDOW")
            }
            _ => None,
        };
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let cut = if matches!(scenario, "prebirth" | "old-cut") {
            alternate_birth - 1
        } else {
            snapshot.cut
        };
        let result = task_assignments(&snapshot.connection, &p, &owner, cut, &command, &definition);
        match expected {
            Some(error) => assert!(
                matches!(result, Err(actual) if actual == Error(error)),
                "{scenario}"
            ),
            None => assert!(result.is_ok()),
        }
        assert_eq!(state(&snapshot.connection).unwrap(), before);
    }
    eprintln!(
        "required_window_declarations_complete_work={window_cost} exact_one_short_zero_fresh=true overlapping_groups=true repeated_coordinate=true original_cut=true no_execution_authority=true"
    );
    let inherited = object!({"arguments":{"partition":{"space_revision_id":singleton,
        "member_index":0,"time_axis_binding_id":singleton_time}}});
    let inherited_definition = object!({"payload":{"tasks":[{"path":"hour_a"},
        {"path":"day_total","bindings":{"first":{"kind":"output","task_path":"hour_a",
            "output_name":"result","mapping_relation_id":singleton_identity}},
         "input_windows":{"hours":{"input_names":["first"],"window":{
            "axis_binding_id":singleton_time,"grain":"HOUR","anchor_local_seconds":"0","preceding_grains":"0"}}}}]}});
    let snapshot = Snapshot::open(&path, &p).unwrap();
    assert!(
        task_assignments(
            &snapshot.connection,
            &p,
            &owner,
            snapshot.cut,
            &inherited,
            &inherited_definition
        )
        .unwrap()
        .is_none()
    );
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    drop(snapshot);
    // Lost retained query evidence is corruption, unlike a never-registered root.
    // Writer opening itself advances ownership. Prove that setup transition and
    // compare the corruption/rollback campaign against its own unchanged header.
    let store = Store::open(&path, &p).unwrap();
    let current_owner = store.stamp();
    let mutation_before = state(&store.connection).unwrap();
    let mut expected_open = before.clone();
    for field in ["generation", "last_sequence"] {
        let previous: u64 = before[field].as_str().unwrap().parse().unwrap();
        expected_open[field] = object!((previous + 1).to_string());
    }
    assert_eq!(mutation_before, expected_open);
    let cut = mutation_before["last_sequence"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let mut lost_root = declarations.clone();
    lost_root["payload"]["tasks"][2]["input_windows"]["hours"]["window"]["axis_binding_id"] =
        object!(alternate_source_time);
    assert!(matches!(
        task_assignments(
            &store.connection,
            &p,
            &current_owner,
            cut,
            &invocation,
            &lost_root
        ),
        Err(Error("INPUT_WINDOW_TIME_MISMATCH"))
    ));
    store
        .connection
        .execute_batch("SAVEPOINT lost_window_root")
        .unwrap();
    store
        .connection
        .execute(
            "DELETE FROM records WHERE record_id=?",
            [&alternate_source_time],
        )
        .unwrap();
    assert!(matches!(
        task_assignments(
            &store.connection,
            &p,
            &current_owner,
            cut,
            &invocation,
            &lost_root
        ),
        Err(Error("CORRUPT_STORE"))
    ));
    store
        .connection
        .execute_batch("ROLLBACK TO lost_window_root; RELEASE lost_window_root")
        .unwrap();
    task_assignments(
        &store.connection,
        &p,
        &current_owner,
        cut,
        &invocation,
        &declarations,
    )
    .unwrap();
    assert_eq!(state(&store.connection).unwrap(), mutation_before);
    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}
