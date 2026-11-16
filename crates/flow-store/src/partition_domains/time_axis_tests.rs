//! Genuine new-format registry and complete inherited reader budget controls.
use super::*;

#[test]
fn future_calendar_pin_cannot_lend_current_registration_to_an_original_cut() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    let path = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap()
        .join(format!("future-calendar-{}", event_id("command").unwrap()));
    let event = |n| format!("command:r128:{n:032x}");
    initialize(&path, &event(1), &p).unwrap();
    let mut store = Store::open(&path, &p).unwrap();
    let owner = store.stamp();
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/partitions/posix-calendar-libc-v2.json"
    ))
    .unwrap();
    let case = &fixture["cases"][2];
    let instant = case["intervals"][3]["start_utc"].as_i64().unwrap() + 86400;
    let space = flow_model::asset::AssetPayload::parse("partition_space", &object!({"axes":["hour"],"members":[{"hour":{"tag":"int","decimal":instant.to_string()}}]}), p.limits).unwrap().record(p.limits).unwrap();
    store
        .register_asset_record(&owner, &event(2), &space)
        .unwrap();
    let binding = flow_model::asset::AssetPayload::parse("partition_time_axis", &object!({
        "space_revision_id":space["record_id"],"axis":"hour","tzif_hex":case["tzif_hex"],
        "start_utc":case["start_utc"].as_i64().unwrap().to_string(),"end_utc":case["end_utc"].as_i64().unwrap().to_string()}), p.limits).unwrap().record(p.limits).unwrap();
    let receipt = store
        .register_asset_record(&owner, &event(3), &binding)
        .unwrap();
    let birth: i64 = receipt["committed_sequence"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let day_space = flow_model::asset::AssetPayload::parse(
        "partition_space",
        &object!({"axes":["day"],"members":[{"day":{"tag":"int","decimal":instant.to_string()}}]}),
        p.limits,
    )
    .unwrap()
    .record(p.limits)
    .unwrap();
    store
        .register_asset_record(&owner, &event(4), &day_space)
        .unwrap();
    let mut day_payload = binding["payload"].clone();
    day_payload["space_revision_id"] = day_space["record_id"].clone();
    day_payload["axis"] = object!("day");
    let day_binding =
        flow_model::asset::AssetPayload::parse("partition_time_axis", &day_payload, p.limits)
            .unwrap()
            .record(p.limits)
            .unwrap();
    store
        .register_asset_record(&owner, &event(5), &day_binding)
        .unwrap();
    day_payload["end_utc"] = object!((case["end_utc"].as_i64().unwrap() - 1).to_string());
    let shorter =
        flow_model::asset::AssetPayload::parse("partition_time_axis", &day_payload, p.limits)
            .unwrap()
            .record(p.limits)
            .unwrap();
    store
        .register_asset_record(&owner, &event(6), &shorter)
        .unwrap();
    day_payload["end_utc"] = binding["payload"]["end_utc"].clone();
    let other_source = case["tzif_hex"]
        .as_str()
        .unwrap()
        .replacen("45535435", "58585835", 1);
    assert_ne!(other_source, case["tzif_hex"].as_str().unwrap());
    day_payload["tzif_hex"] = object!(other_source);
    let renamed =
        flow_model::asset::AssetPayload::parse("partition_time_axis", &day_payload, p.limits)
            .unwrap()
            .record(p.limits)
            .unwrap();
    store
        .register_asset_record(&owner, &event(7), &renamed)
        .unwrap();
    drop(store);
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let before = state(&snapshot.connection).unwrap();
    let selection = object!({"space_revision_id":space["record_id"],"member_index":0,"time_axis_binding_id":binding["record_id"]});
    let command =
        object!({"arguments":{"partition":selection,"task_partitions":{"future":selection}}});
    let definition = object!({"payload":{"tasks":[{"path":"future"}]}});
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &p, snapshot.opened_at).unwrap();
    let partition = resolve(&snapshot.connection, &p, &owner, snapshot.cut, &command)
        .unwrap()
        .unwrap();
    assert_eq!(
        partition.time_axis().unwrap().binding_id(),
        binding["record_id"].as_str().unwrap()
    );
    let day_command = object!({"arguments":{"partition":{"space_revision_id":day_space["record_id"],"member_index":0,"time_axis_binding_id":day_binding["record_id"]}}});
    let day = resolve(&snapshot.connection, &p, &owner, snapshot.cut, &day_command)
        .unwrap()
        .unwrap();
    assert_ne!(
        day.time_axis().unwrap().binding_id(),
        partition.time_axis().unwrap().binding_id()
    );
    let hour_space = PinnedSpace::from_record(&space, p.limits).unwrap();
    let day_space = PinnedSpace::from_record(&day_space, p.limits).unwrap();
    let hour_view = invocation_time_pin_view(
        &snapshot.connection,
        &p,
        &owner,
        snapshot.cut,
        binding["record_id"].as_str().unwrap(),
        &hour_space,
        false,
    )
    .unwrap();
    let day_view = invocation_time_pin_view(
        &snapshot.connection,
        &p,
        &owner,
        snapshot.cut,
        day_binding["record_id"].as_str().unwrap(),
        &day_space,
        false,
    )
    .unwrap();
    assert!(Arc::ptr_eq(
        &hour_view.calendar().unwrap(),
        &day_view.calendar().unwrap()
    ));
    let shorter_view = invocation_time_pin_view(
        &snapshot.connection,
        &p,
        &owner,
        snapshot.cut,
        shorter["record_id"].as_str().unwrap(),
        &day_space,
        false,
    )
    .unwrap();
    assert!(!Arc::ptr_eq(
        &day_view.calendar().unwrap(),
        &shorter_view.calendar().unwrap()
    ));
    let renamed_view = invocation_time_pin_view(
        &snapshot.connection,
        &p,
        &owner,
        snapshot.cut,
        renamed["record_id"].as_str().unwrap(),
        &day_space,
        false,
    )
    .unwrap();
    assert!(!Arc::ptr_eq(
        &day_view.calendar().unwrap(),
        &renamed_view.calendar().unwrap()
    ));
    assert_ne!(
        day_view.calendar().unwrap().source_digest(),
        renamed_view.calendar().unwrap().source_digest()
    );
    assert!(matches!(
        invocation_time_pin_view(
            &snapshot.connection,
            &p,
            &owner,
            snapshot.cut,
            day_binding["record_id"].as_str().unwrap(),
            &hour_space,
            false
        ),
        Err(Error("TIME_AXIS_SELECTION_MISMATCH"))
    ));
    assert!(matches!(
        task_assignments_with_partition(
            &snapshot.connection,
            &p,
            &owner,
            birth - 1,
            &command,
            &definition,
            Some(&partition)
        ),
        Err(Error("PARTITION_REFERENCE_UNAVAILABLE_AT_CUT"))
    ));
    assert!(
        task_assignments_with_partition(
            &snapshot.connection,
            &p,
            &owner,
            snapshot.cut,
            &command,
            &definition,
            Some(&partition)
        )
        .unwrap()
        .is_some()
    );
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    drop(snapshot);
    std::fs::remove_dir_all(path).unwrap();
}
use std::time::Instant;

#[test]
fn time_axis_full_operation_is_bounded_and_keeps_cut_proofs() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    let parent = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../target")
        .canonicalize()
        .unwrap();
    let path = parent.join(format!("time-axis-{}", event_id("command").unwrap()));
    let event = |n: usize| format!("command:r128:{n:032x}");
    initialize(&path, &event(1), &p).unwrap();
    // A multi-KiB, 200-transition v2 calendar exercises real hex, allocation,
    // proof and reconstruction costs rather than only a tiny DST table.
    let mut raw = Vec::new();
    for width in [4, 8] {
        raw.extend_from_slice(b"TZif2");
        raw.extend_from_slice(&[0; 15]);
        for n in [0u32, 0, 0, 200, 2, 8] {
            raw.extend_from_slice(&n.to_be_bytes());
        }
        for index in 0..200i64 {
            let at = index * 86400;
            if width == 4 {
                raw.extend_from_slice(&(at as i32).to_be_bytes());
            } else {
                raw.extend_from_slice(&at.to_be_bytes());
            }
        }
        for index in 0..200 {
            raw.push((index % 2) as u8);
        }
        for (offset, kind, index) in [(0i32, 0, 0), (3600, 1, 4)] {
            raw.extend_from_slice(&offset.to_be_bytes());
            raw.extend_from_slice(&[kind, index]);
        }
        raw.extend_from_slice(b"STD\0DST\0");
    }
    raw.extend_from_slice(b"\n\n");
    assert!(raw.len() > 2048);
    let hex = raw
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let (binding, composed) = {
        let mut store = Store::open(&path, &p).unwrap();
        let owner = store.stamp();
        let space = flow_model::asset::AssetPayload::parse("partition_space", &object!({"axes":["hour"],
            "members":[{"hour":{"tag":"int","decimal":"172400"}},{"hour":{"tag":"int","decimal":"176000"}}]}),p.limits).unwrap().record(p.limits).unwrap();
        store
            .register_asset_record(&owner, &event(2), &space)
            .unwrap();
        let binding = flow_model::asset::AssetPayload::parse("partition_time_axis", &object!({
            "space_revision_id":space["record_id"],"axis":"hour","tzif_hex":hex,"start_utc":"0","end_utc":"17193600"}),p.limits).unwrap().record(p.limits).unwrap();
        store
            .register_asset_record(&owner, &event(3), &binding)
            .unwrap();
        let composed_space = flow_model::asset::AssetPayload::parse(
            "partition_space",
            &object!({
            "axes":["hour","tenant"],"members":[
                {"hour":{"tag":"int","decimal":"169000"},"tenant":{"tag":"text","value":"a"}},
                {"hour":{"tag":"int","decimal":"172400"},"tenant":{"tag":"text","value":"a"}},
                {"hour":{"tag":"int","decimal":"172400"},"tenant":{"tag":"text","value":"b"}},
                {"hour":{"tag":"int","decimal":"176000"},"tenant":{"tag":"text","value":"a"}},
                {"hour":{"tag":"int","decimal":"180000"},"tenant":{"tag":"text","value":"a"}}]}),
            p.limits,
        )
        .unwrap()
        .record(p.limits)
        .unwrap();
        store
            .register_asset_record(&owner, &event(4), &composed_space)
            .unwrap();
        let composed_binding = flow_model::asset::AssetPayload::parse(
            "partition_time_axis",
            &object!({
            "space_revision_id":composed_space["record_id"],"axis":"hour","tzif_hex":hex,
            "start_utc":"0","end_utc":"17193600"}),
            p.limits,
        )
        .unwrap()
        .record(p.limits)
        .unwrap();
        store
            .register_asset_record(&owner, &event(5), &composed_binding)
            .unwrap();
        let mapping = flow_model::asset::AssetPayload::parse("partition_mapping", &object!({
            "source_space_revision_id":composed_space["record_id"],"target_space_revision_id":composed_space["record_id"],
            "pairs":[[0,0],[1,0],[2,0],[3,0],[4,0]]}), p.limits).unwrap().record(p.limits).unwrap();
        let receipt = store
            .register_asset_record(&owner, &event(6), &mapping)
            .unwrap();
        let cut = receipt["committed_sequence"]
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        let late = flow_model::asset::AssetPayload::parse(
            "partition_time_axis",
            &object!({
            "space_revision_id":composed_space["record_id"],"axis":"hour","tzif_hex":hex,
            "start_utc":"0","end_utc":"8640000"}),
            p.limits,
        )
        .unwrap()
        .record(p.limits)
        .unwrap();
        store
            .register_asset_record(&owner, &event(7), &late)
            .unwrap();
        (
            binding["record_id"].as_str().unwrap().to_owned(),
            ComposedWindowFixture {
                owner,
                cut,
                space: composed_space["record_id"].as_str().unwrap().into(),
                binding: composed_binding["record_id"].as_str().unwrap().into(),
                mapping: mapping["record_id"].as_str().unwrap().into(),
                late_binding: late["record_id"].as_str().unwrap().into(),
            },
        )
    };
    {
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let input = object!({"axis_binding_id":binding,"local_seconds":"176000"});
        let expected = snapshot.resolve_time_axis(&input).unwrap();
        assert_eq!(expected["resolution"], "AMBIGUOUS");
        assert_eq!(expected["candidates"].as_array().unwrap().len(), 2);
        let before = state(&snapshot.connection).unwrap();
        let records = || {
            snapshot
                .connection
                .prepare("SELECT record_id,canonical_body FROM records ORDER BY record_id")
                .unwrap()
                .query_map([], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
                })
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        let original = records();
        let record = assets::registered_view(
            &snapshot.connection,
            &p,
            &OwnerStamp {
                incarnation: snapshot.summary().unwrap()["incarnation"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
                generation: snapshot.summary().unwrap()["generation"]
                    .as_str()
                    .unwrap()
                    .parse()
                    .unwrap(),
            },
            snapshot.cut,
            &binding,
        )
        .unwrap();
        let owner = OwnerStamp {
            incarnation: snapshot.summary().unwrap()["incarnation"]
                .as_str()
                .unwrap()
                .to_owned(),
            generation: snapshot.summary().unwrap()["generation"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap(),
        };
        let invocation = object!({"arguments":{"partition":{"space_revision_id":record["payload"]["space_revision_id"],
            "member_index":0,"time_axis_binding_id":binding}}});
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
        let mut invocation_costs = Vec::new();
        let mut invocation_pins = Vec::new();
        for _ in 0..3 {
            let before = read_operation::remaining_work(&snapshot.connection);
            let result = resolve(&snapshot.connection, &p, &owner, snapshot.cut, &invocation)
                .unwrap()
                .unwrap();
            assert_eq!(result.time_axis().unwrap().binding_id(), binding);
            invocation_costs.push(before - read_operation::remaining_work(&snapshot.connection));
            invocation_pins.push(result.time_axis().unwrap().clone());
        }
        assert!(invocation_costs[1] < invocation_costs[0]);
        assert_eq!(invocation_pins[0], invocation_pins[1]);
        assert_eq!(invocation_pins[0], invocation_pins[2]);
        operation.finish(&snapshot.connection, Ok(())).unwrap();
        let birth: i64 = snapshot
            .connection
            .query_row(
                "SELECT created_sequence FROM records WHERE record_id=?",
                [&binding],
                |r| r.get(0),
            )
            .unwrap();
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
        resolve(&snapshot.connection, &p, &owner, snapshot.cut, &invocation).unwrap();
        assert_eq!(
            resolve(&snapshot.connection, &p, &owner, birth - 1, &invocation).err(),
            Some(Error("CONTEXT_NOT_AT_CUT"))
        );
        let wrong = OwnerStamp {
            incarnation: "incarnation:r128:ffffffffffffffffffffffffffffffff".into(),
            generation: owner.generation,
        };
        assert!(resolve(&snapshot.connection, &p, &wrong, snapshot.cut, &invocation).is_err());
        resolve(&snapshot.connection, &p, &owner, snapshot.cut, &invocation).unwrap();
        operation.finish(&snapshot.connection, Ok(())).unwrap();
        eprintln!(
            "time_invocation_resolution_work={invocation_costs:?} fresh_owner_cut_birth_checks=true"
        );
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
        let initial = read_operation::remaining_work(&snapshot.connection);
        snapshot.resolve_time_axis(&input).unwrap();
        let cost = initial - read_operation::remaining_work(&snapshot.connection);
        operation.finish(&snapshot.connection, Ok(())).unwrap();
        for allowed in [cost, cost - 1, 0] {
            let operation =
                read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
            read_operation::step(&snapshot.connection, initial - allowed).unwrap();
            let actual = snapshot.resolve_time_axis(&input);
            if allowed == cost {
                assert_eq!(actual, Ok(expected.clone()));
            } else {
                assert_eq!(actual, Err(Error("RESOURCE_LIMIT")));
            }
            assert_eq!(
                operation.finish(&snapshot.connection, Ok(())).is_ok(),
                allowed == cost
            );
            assert_eq!(state(&snapshot.connection).unwrap(), before);
            assert_eq!(records(), original);
        }
        assert_eq!(snapshot.resolve_time_axis(&input).unwrap(), expected);
        // A warm proven root cannot validate a birth later than the selected cut.
        let birth: i64 = snapshot
            .connection
            .query_row(
                "SELECT created_sequence FROM records WHERE record_id=?",
                [&binding],
                |r| r.get(0),
            )
            .unwrap();
        let owner = OwnerStamp {
            incarnation: snapshot.summary().unwrap()["incarnation"]
                .as_str()
                .unwrap()
                .to_owned(),
            generation: snapshot.summary().unwrap()["generation"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap(),
        };
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
        assets::registered_view(&snapshot.connection, &p, &owner, snapshot.cut, &binding).unwrap();
        assert_eq!(
            assets::registered_view(&snapshot.connection, &p, &owner, birth - 1, &binding).err(),
            Some(Error("CONTEXT_NOT_AT_CUT"))
        );
        operation.finish(&snapshot.connection, Ok(())).unwrap();
        eprintln!(
            "time_axis_complete_work={cost} exact_one_short_zero=true fresh_scope=true future_birth_refused=true header_records_unchanged=true"
        );
    }
    let window = object!({"axis_binding_id":binding,"grain":"DAY",
        "anchor_local_seconds":"176000","preceding_grains":"1"});
    let expected = Snapshot::open(&path, &p)
        .unwrap()
        .partition_time_window(&window)
        .unwrap();
    assert_eq!(expected["subset"]["member_indices"], object!([0, 1]));
    assert_eq!(expected["calendar_selection"], "HAS_UTC_INTERVALS");
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let before = state(&snapshot.connection).unwrap();
    let records = |snapshot: &Snapshot<'_>| {
        snapshot
            .connection
            .prepare("SELECT record_id,canonical_body FROM records ORDER BY record_id")
            .unwrap()
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    let original = records(&snapshot);
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
    let initial = read_operation::remaining_work(&snapshot.connection);
    assert_eq!(snapshot.partition_time_window(&window).unwrap(), expected);
    let cost = initial - read_operation::remaining_work(&snapshot.connection);
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    drop(snapshot);
    for allowed in [cost, cost - 1, 0] {
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
        read_operation::step(&snapshot.connection, initial - allowed).unwrap();
        let actual = snapshot.partition_time_window(&window);
        if allowed == cost {
            assert_eq!(actual, Ok(expected.clone()));
        } else {
            assert_eq!(actual, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(
            operation.finish(&snapshot.connection, Ok(())).is_ok(),
            allowed == cost
        );
        assert_eq!(state(&snapshot.connection).unwrap(), before);
        assert_eq!(records(&snapshot), original);
    }
    let snapshot = Snapshot::open(&path, &p).unwrap();
    assert_eq!(snapshot.partition_time_window(&window).unwrap(), expected);
    let birth: i64 = snapshot
        .connection
        .query_row(
            "SELECT created_sequence FROM records WHERE record_id=?",
            [&binding],
            |row| row.get(0),
        )
        .unwrap();
    drop(snapshot);
    let mut old = Snapshot::open(&path, &p).unwrap();
    old.cut = birth - 1;
    assert_eq!(
        old.partition_time_window(&window),
        Err(Error("CONTEXT_NOT_AT_CUT"))
    );
    drop(old);
    let size = canonical(&expected, &p).unwrap().len();
    for cap in [size, size - 1] {
        let mut reader = flow_model::profile::parse(
            include_bytes!("../../../../profiles/candidates/prepared-python-linux.json"),
            true,
        )
        .unwrap();
        reader.query_bytes = cap;
        let snapshot = Snapshot::open(&path, &reader).unwrap();
        let actual = snapshot.partition_time_window(&window);
        if cap == size {
            assert_eq!(actual, Ok(expected.clone()));
        } else {
            assert_eq!(actual, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(state(&snapshot.connection).unwrap(), before);
        assert_eq!(records(&snapshot), original);
    }
    eprintln!(
        "time_window_complete_work={cost} exact_one_short_zero_fresh=true future_birth_refused=true header_records_unchanged=true native_reply_predicate=true"
    );
    // Preparatory proof only; public workflow admission remains closed. The
    // caller owns Definition validation. These names exercise real registered
    // membership/TIME proofs, not a physical cross-partition workflow claim.
    let tasks = object!({"payload":{"tasks":[{"path":"hour_a"},{"path":"hour_b"}]}});
    let snapshot = Snapshot::open(&path, &p).unwrap();
    let binding_record = snapshot.asset_record(&binding).unwrap();
    let space_id = binding_record["record"]["payload"]["space_revision_id"]
        .as_str()
        .unwrap();
    let request = object!({"arguments":{"task_partitions":{
        "hour_a":{"space_revision_id":space_id,"member_index":0,"time_axis_binding_id":binding},
        "hour_b":{"space_revision_id":space_id,"member_index":1,"time_axis_binding_id":binding}}}});
    let header = snapshot.summary().unwrap();
    let owner = OwnerStamp {
        incarnation: header["incarnation"].as_str().unwrap().into(),
        generation: header["generation"].as_str().unwrap().parse().unwrap(),
    };
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
    let initial = read_operation::remaining_work(&snapshot.connection);
    let assigned = task_assignments(
        &snapshot.connection,
        &p,
        &owner,
        snapshot.cut,
        &request,
        &tasks,
    )
    .unwrap()
    .unwrap();
    let assignment_cost = initial - read_operation::remaining_work(&snapshot.connection);
    assert_eq!(assigned.assigned().count(), 2);
    assert_eq!(
        assigned
            .effective("hour_b", None, &mut |_| Ok(()))
            .unwrap()
            .unwrap()
            .time_axis_binding_id(),
        Some(binding.as_str())
    );
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    drop(snapshot);
    for allowed in [assignment_cost, assignment_cost - 1, 0] {
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
        read_operation::step(&snapshot.connection, initial - allowed).unwrap();
        let result = task_assignments(
            &snapshot.connection,
            &p,
            &owner,
            snapshot.cut,
            &request,
            &tasks,
        );
        if allowed == assignment_cost {
            assert!(result.unwrap().is_some());
        } else {
            assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
        }
        assert_eq!(
            operation.finish(&snapshot.connection, Ok(())).is_ok(),
            allowed == assignment_cost
        );
        assert_eq!(state(&snapshot.connection).unwrap(), before);
        assert_eq!(records(&snapshot), original);
    }
    for wrong_owner in [false, true] {
        let snapshot = Snapshot::open(&path, &p).unwrap();
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
        task_assignments(
            &snapshot.connection,
            &p,
            &owner,
            snapshot.cut,
            &request,
            &tasks,
        )
        .unwrap();
        let invalid_owner = OwnerStamp {
            incarnation: "incarnation:r128:ffffffffffffffffffffffffffffffff".into(),
            generation: owner.generation,
        };
        let result = task_assignments(
            &snapshot.connection,
            &p,
            if wrong_owner { &invalid_owner } else { &owner },
            if wrong_owner { snapshot.cut } else { birth - 1 },
            &request,
            &tasks,
        );
        if wrong_owner {
            assert!(result.is_err());
            assert!(!matches!(result, Err(Error("RESOURCE_LIMIT"))));
        } else {
            assert!(matches!(
                result,
                Err(Error("PARTITION_REFERENCE_UNAVAILABLE_AT_CUT"))
            ));
        }
        let _ = operation.finish(&snapshot.connection, Ok(()));
        assert_eq!(state(&snapshot.connection).unwrap(), before);
        assert_eq!(records(&snapshot), original);
    }
    let snapshot = Snapshot::open(&path, &p).unwrap();
    assert!(
        task_assignments(
            &snapshot.connection,
            &p,
            &owner,
            snapshot.cut,
            &request,
            &tasks
        )
        .unwrap()
        .is_some()
    );
    for (late_field, value, error) in [
        ("member_index", object!(2), "PARTITION_NOT_IN_SPACE"),
        (
            "time_axis_binding_id",
            object!(format!("partition_time_axis:sha256:{}", "f".repeat(64))),
            "PARTITION_REFERENCE_UNAVAILABLE_AT_CUT",
        ),
    ] {
        let mut invalid = request.clone();
        invalid["arguments"]["task_partitions"]["hour_b"][late_field] = value;
        let snapshot = Snapshot::open(&path, &p).unwrap();
        assert!(
            matches!(task_assignments(&snapshot.connection, &p, &owner, snapshot.cut, &invalid, &tasks),
            Err(Error(code)) if code == error)
        );
        assert_eq!(state(&snapshot.connection).unwrap(), before);
        assert_eq!(records(&snapshot), original);
    }
    drop(snapshot);
    eprintln!(
        "task_partition_assignments_complete_work={assignment_cost} exact_one_short_zero_fresh=true warm_owner_cut_refusals=true header_records_unchanged=true no_execution_authority=true"
    );
    composed_required_windows(&path, &p, &composed);
    std::fs::remove_dir_all(path).unwrap();
}

struct ComposedWindowFixture {
    owner: OwnerStamp,
    cut: i64,
    space: String,
    binding: String,
    mapping: String,
    late_binding: String,
}

fn composed_required_windows(
    path: &std::path::Path,
    p: &OperationalProfile,
    fixture: &ComposedWindowFixture,
) {
    let left = object!({"axis_binding_id":fixture.binding,"grain":"HOUR",
        "anchor_local_seconds":"176000","preceding_grains":"1"});
    let right = object!({"axis_binding_id":fixture.binding,"grain":"HOUR",
        "anchor_local_seconds":"180000","preceding_grains":"2"});
    // Neither local window contains the other. Their three common members
    // include both fold branches and two tenant-distinct copies of one instant.
    let mut previews = Vec::new();
    for (query, indices) in [
        (&left, object!([0, 1, 2, 3])),
        (&right, object!([1, 2, 3, 4])),
    ] {
        let mut snapshot = Snapshot::open(path, p).unwrap();
        snapshot.cut = fixture.cut;
        let preview = snapshot.partition_time_window(query).unwrap();
        assert_eq!(preview["subset"]["member_indices"], indices);
        previews.push((query.clone(), preview));
    }
    let mut assignments = serde_json::Map::new();
    let mut bindings = serde_json::Map::new();
    let mut tasks = Vec::new();
    for index in 0..5 {
        let name = format!("hour_{index}");
        assignments.insert(
            name.clone(),
            object!({"space_revision_id":fixture.space,
            "member_index":index,"time_axis_binding_id":fixture.binding}),
        );
        bindings.insert(
            name.clone(),
            object!({"kind":"output","task_path":name,
            "output_name":"result","mapping_relation_id":fixture.mapping}),
        );
        tasks.push(object!({"path":name}));
    }
    tasks.push(
        object!({"path":"rollup","bindings":bindings,"input_windows":{
        "left":{"input_names":["hour_0","hour_1","hour_2","hour_3"],"window":left},
        "right":{"input_names":["hour_1","hour_2","hour_3","hour_4"],"window":right}}}),
    );
    let definition = object!({"payload":{"tasks":tasks}});
    let command = object!({"arguments":{"partition":{"space_revision_id":fixture.space,
        "member_index":0,"time_axis_binding_id":fixture.binding},"task_partitions":assignments}});
    // This caller retains ONE outer operation across declaration proof and both
    // actual public preview responses. There is no fresh budget per window.
    let trace_first = std::cell::Cell::new(true);
    let run = |snapshot: &Snapshot<'_>, reader: &OperationalProfile| -> Result<(), Error> {
        let trace = trace_first.replace(false);
        task_assignments(
            &snapshot.connection,
            reader,
            &fixture.owner,
            fixture.cut,
            &command,
            &definition,
        )?;
        if trace {
            eprintln!(
                "composed_required_windows_after_declarations_remaining={}",
                read_operation::remaining_work(&snapshot.connection)
            );
        }
        for (query, expected) in &previews {
            assert_eq!(&snapshot.partition_time_window(query)?, expected);
            if trace {
                eprintln!(
                    "composed_required_windows_after_preview_remaining={}",
                    read_operation::remaining_work(&snapshot.connection)
                );
            }
        }
        Ok(())
    };
    let records = |snapshot: &Snapshot<'_>| {
        snapshot
            .connection
            .prepare("SELECT record_id,canonical_body FROM records ORDER BY record_id")
            .unwrap()
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    let mut snapshot = Snapshot::open(path, p).unwrap();
    snapshot.cut = fixture.cut;
    let before = state(&snapshot.connection).unwrap();
    let bodies = records(&snapshot);
    let changes = snapshot.connection.total_changes();
    let operation =
        read_operation::Operation::begin(&snapshot.connection, p, snapshot.opened_at).unwrap();
    let initial = read_operation::remaining_work(&snapshot.connection);
    let result = run(&snapshot, p);
    let cost = initial - read_operation::remaining_work(&snapshot.connection);
    eprintln!(
        "composed_required_windows_initial_work={cost} allowance={initial} outcome={:?} windows=2 distinct_sets=true shared_producers=3 members=5 transitions=200 owner_generation={} cut={}",
        result.as_ref().err(),
        fixture.owner.generation,
        fixture.cut
    );
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    assert_eq!(records(&snapshot), bodies);
    assert_eq!(snapshot.connection.total_changes(), changes);
    result.unwrap();
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    drop(snapshot);
    for allowed in [cost, cost - 1, 0, cost] {
        let mut snapshot = Snapshot::open(path, p).unwrap();
        snapshot.cut = fixture.cut;
        let operation =
            read_operation::Operation::begin(&snapshot.connection, p, snapshot.opened_at).unwrap();
        read_operation::step(&snapshot.connection, initial - allowed).unwrap();
        let result = run(&snapshot, p);
        if allowed == cost {
            assert!(result.is_ok());
        } else {
            assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
        }
        assert_eq!(
            operation.finish(&snapshot.connection, Ok(())).is_ok(),
            allowed == cost
        );
        assert_eq!(state(&snapshot.connection).unwrap(), before);
        assert_eq!(records(&snapshot), bodies);
    }
    // All other declarations were born by the pinned cut. Only this query root
    // was registered later; a current reader must not lend it old-cut authority.
    let mut future = definition.clone();
    future["payload"]["tasks"][5]["input_windows"]["left"]["window"]["axis_binding_id"] =
        object!(fixture.late_binding);
    let snapshot = Snapshot::open(path, p).unwrap();
    assert!(matches!(
        task_assignments(
            &snapshot.connection,
            p,
            &fixture.owner,
            fixture.cut,
            &command,
            &future
        ),
        Err(Error("PARTITION_REFERENCE_UNAVAILABLE_AT_CUT"))
    ));
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    drop(snapshot);
    for (label, omitted) in [("tenant", "hour_2"), ("fold", "hour_3")] {
        let mut invalid = definition.clone();
        let names = invalid["payload"]["tasks"][5]["input_windows"]["left"]["input_names"]
            .as_array_mut()
            .unwrap();
        names.retain(|name| name != omitted);
        let snapshot = Snapshot::open(path, p).unwrap();
        assert!(
            matches!(
                task_assignments(
                    &snapshot.connection,
                    p,
                    &fixture.owner,
                    fixture.cut,
                    &command,
                    &invalid
                ),
                Err(Error("INPUT_WINDOW_MEMBER_SET_MISMATCH"))
            ),
            "{label}"
        );
        assert_eq!(state(&snapshot.connection).unwrap(), before);
    }
    let mut substituted = definition.clone();
    substituted["payload"]["tasks"][5]["input_windows"]["right"]["input_names"] =
        substituted["payload"]["tasks"][5]["input_windows"]["left"]["input_names"].clone();
    let snapshot = Snapshot::open(path, p).unwrap();
    assert!(matches!(
        task_assignments(
            &snapshot.connection,
            p,
            &fixture.owner,
            fixture.cut,
            &command,
            &substituted
        ),
        Err(Error("INPUT_WINDOW_MEMBER_SET_MISMATCH"))
    ));
    drop(snapshot);
    // Query reply caps do not shrink the structural limits of retained records.
    let reply_bytes = previews
        .iter()
        .map(|(_, reply)| canonical(reply, p).unwrap().len())
        .max()
        .unwrap();
    for (label, rows, bytes, succeeds) in [
        ("default", p.query_rows, p.query_bytes, true),
        ("zero-cache-rows", 0, p.query_bytes, false),
        ("exact-reply-bytes", p.query_rows, reply_bytes, true),
        ("short-reply-bytes", p.query_rows, reply_bytes - 1, false),
    ] {
        let mut reader = flow_model::profile::parse(
            include_bytes!("../../../../profiles/candidates/prepared-python-linux.json"),
            true,
        )
        .unwrap();
        reader.query_rows = rows;
        reader.query_bytes = bytes;
        let mut snapshot = Snapshot::open(path, &reader).unwrap();
        snapshot.cut = fixture.cut;
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &reader, snapshot.opened_at)
                .unwrap();
        let result = run(&snapshot, &reader);
        if succeeds {
            assert!(result.is_ok(), "{label}: {:?}", result.as_ref().err());
        } else {
            assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))), "{label}");
        }
        assert_eq!(
            operation.finish(&snapshot.connection, result).is_ok(),
            succeeds
        );
        assert_eq!(state(&snapshot.connection).unwrap(), before);
        assert_eq!(records(&snapshot), bodies);
    }
    let mut snapshot = Snapshot::open(path, p).unwrap();
    snapshot.cut = fixture.cut;
    let operation =
        read_operation::Operation::begin(&snapshot.connection, p, snapshot.opened_at).unwrap();
    run(&snapshot, p).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(
        p.limit("reader_lifetime_ms").unwrap() as u64,
    ));
    assert!(matches!(run(&snapshot, p), Err(Error("ARTIFACT_DEADLINE"))));
    assert_eq!(
        operation.finish(&snapshot.connection, Ok(())),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    drop(snapshot);
    let mut snapshot = Snapshot::open(path, p).unwrap();
    snapshot.cut = fixture.cut;
    let operation =
        read_operation::Operation::begin(&snapshot.connection, p, snapshot.opened_at).unwrap();
    run(&snapshot, p).unwrap();
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    drop(snapshot);
    // Isolate reuse of compiled content across otherwise-valid proof contexts.
    // Writer setup advances ownership once; no clock/budget is reset inside the
    // following operation, including the controlled corruption and retry.
    let store = Store::open(path, p).unwrap();
    let owner = store.stamp();
    let mutation_before = state(&store.connection).unwrap();
    let mut expected_open = before.clone();
    for field in ["generation", "last_sequence"] {
        let previous: u64 = before[field].as_str().unwrap().parse().unwrap();
        expected_open[field] = object!((previous + 1).to_string());
    }
    assert_eq!(mutation_before, expected_open);
    let third_cut: i64 = mutation_before["last_sequence"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(third_cut > fixture.cut + 1);
    let operation =
        read_operation::Operation::begin(&store.connection, p, store.owner_started).unwrap();
    let space = pinned_space(&store.connection, p, &owner, fixture.cut, &fixture.space).unwrap();
    let first = invocation_time_pin_view(
        &store.connection,
        p,
        &owner,
        fixture.cut,
        &fixture.binding,
        &space,
        true,
    )
    .unwrap();
    let second = invocation_time_pin_view(
        &store.connection,
        p,
        &owner,
        fixture.cut + 1,
        &fixture.binding,
        &space,
        true,
    )
    .unwrap();
    assert!(std::sync::Arc::ptr_eq(
        &first.calendar().unwrap(),
        &second.calendar().unwrap()
    ));
    store
        .connection
        .execute_batch("SAVEPOINT corrupt_window_registration")
        .unwrap();
    store
        .connection
        .execute(
            "UPDATE facts SET body_digest=?1 WHERE kind='ASSET_RECORD_REGISTERED' AND entity_id=?2",
            params![format!("sha256:{}", "f".repeat(64)), fixture.binding],
        )
        .unwrap();
    assert!(matches!(
        invocation_time_pin_view(
            &store.connection,
            p,
            &owner,
            third_cut,
            &fixture.binding,
            &space,
            true
        ),
        Err(Error("CORRUPT_STORE"))
    ));
    store
        .connection
        .execute_batch(
            "ROLLBACK TO corrupt_window_registration; RELEASE corrupt_window_registration",
        )
        .unwrap();
    let retry = invocation_time_pin_view(
        &store.connection,
        p,
        &owner,
        third_cut,
        &fixture.binding,
        &space,
        true,
    )
    .unwrap();
    assert!(std::sync::Arc::ptr_eq(
        &first.calendar().unwrap(),
        &retry.calendar().unwrap()
    ));
    operation.finish(&store.connection, Ok(())).unwrap();
    assert_eq!(state(&store.connection).unwrap(), mutation_before);
    eprintln!(
        "composed_required_windows_complete_work={cost} exact_one_short_zero_fresh=true cache_rows_zero_refused=true actual_reply_bytes_exact={reply_bytes} reply_bytes_one_short_refused=true warmed_real_deadline=true no_writes=true"
    );
}
