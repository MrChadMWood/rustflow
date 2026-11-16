//! Closed-admission whole-Definition predecessor joins against genuine roots.
use super::predecessor_tests::{Fixture, fixture, fixture_with_tzif, profile};
use super::*;

struct Declaration {
    roots: Fixture,
    cut: i64,
    empty_birth: i64,
    extra: String,
    empty: String,
    command: Value,
    definition: Value,
    pairs: Vec<(usize, usize)>,
    seeds: Vec<usize>,
}

fn declaration(p: &OperationalProfile) -> Declaration {
    declaration_for_roots(p, fixture(p))
}

fn declaration_for_roots(p: &OperationalProfile, mut roots: Fixture) -> Declaration {
    let mut store = Store::open(&roots.path, p).unwrap();
    roots.owner = store.stamp();
    let mut pairs = Vec::new();
    let mut seeds = Vec::new();
    for (to, member) in roots.members.iter().enumerate() {
        let day = member["day"]["decimal"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap();
        if day == 10 * 86400 {
            seeds.push(to);
            continue;
        }
        let previous = (day - 86400).to_string();
        let from = roots
            .members
            .iter()
            .position(|candidate| {
                candidate["day"]["decimal"].as_str() == Some(previous.as_str())
                    && candidate["tenant"] == member["tenant"]
            })
            .unwrap();
        pairs.push((from, to));
    }
    pairs.sort_unstable();
    let mut extra_pairs = pairs.clone();
    extra_pairs.push((seeds[0], seeds[0]));
    extra_pairs.sort_unstable();
    let mut mappings = Vec::new();
    let mut empty_birth = 0;
    for (index, pairs) in [pairs.clone(), extra_pairs, Vec::new()]
        .into_iter()
        .enumerate()
    {
        let mapping = flow_model::asset::AssetPayload::parse("partition_mapping", &object!({
            "source_space_revision_id":roots.space,"target_space_revision_id":roots.space,"pairs":pairs
        }), p.limits).unwrap().record(p.limits).unwrap();
        let receipt = store
            .register_asset_record(
                &roots.owner,
                &format!("command:r128:{:032x}", 4 + index),
                &mapping,
            )
            .unwrap();
        if index == 2 {
            empty_birth = receipt["committed_sequence"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap();
        }
        mappings.push(mapping["record_id"].as_str().unwrap().to_owned());
    }
    // Retain two genuine cuts for warm derivation/receipt isolation controls.
    let marker = flow_model::asset::AssetPayload::parse(
        "asset_key",
        &object!({"namespace":"predecessor","path":["later_cut"]}),
        p.limits,
    )
    .unwrap()
    .record(p.limits)
    .unwrap();
    store
        .register_asset_record(&roots.owner, &format!("command:r128:{:032x}", 7), &marker)
        .unwrap();
    let cut = state(&store.connection).unwrap()["last_sequence"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    drop(store);
    let selection = |index| object!({"space_revision_id":roots.space,"member_index":index,"time_axis_binding_id":roots.binding});
    let mut assignments = serde_json::Map::new();
    let mut tasks = Vec::new();
    let mut names = Vec::new();
    for index in 0..roots.members.len() {
        let path = format!("state_{index}");
        assignments.insert(path.clone(), selection(index));
        let mut bindings = object!({});
        if let Some((from, _)) = pairs.iter().find(|(_, to)| *to == index) {
            bindings["previous"] = object!({"kind":"output","task_path":format!("state_{from}"),"output_name":"result","mapping_relation_id":mappings[0]});
        }
        tasks.push(object!({"path":path,"outputs":[{"name":"result"}],"bindings":bindings}));
        names.push(path);
    }
    let command = object!({"arguments":{"partition":selection(seeds[0]),"task_partitions":assignments,
        "targets":[{"task_path":format!("state_{}", seeds[0])}]}});
    let definition = object!({"payload":{"tasks":tasks,"partition_predecessors":{"balance":{
        "axis_binding_id":roots.binding,"mapping_relation_id":mappings[0],"grain":"DAY",
        "start_local_seconds":(10 * 86400).to_string(),"end_local_seconds":(13 * 86400).to_string(),"lag_grains":"1",
        "state_tasks":names,"state_output_name":"result","predecessor_input_name":"previous"
    }}}});
    Declaration {
        roots,
        cut,
        empty_birth,
        extra: mappings[1].clone(),
        empty: mappings[2].clone(),
        command,
        definition,
        pairs,
        seeds,
    }
}

#[test]
fn native_predecessor_whole_definition_join_is_exactly_bounded_and_read_only() {
    let p = profile();
    let fixture = declaration(&p);
    let snapshot = Snapshot::open(&fixture.roots.path, &p).unwrap();
    let before = state(&snapshot.connection).unwrap();
    let changes = snapshot.connection.total_changes();
    let run = || {
        task_assignments(
            &snapshot.connection,
            &p,
            &fixture.roots.owner,
            fixture.cut,
            &fixture.command,
            &fixture.definition,
        )
    };
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &p, snapshot.opened_at).unwrap();
    let initial = read_operation::remaining_work(&snapshot.connection);
    assert_eq!(run().unwrap().unwrap().assigned().count(), 6);
    let work = initial - read_operation::remaining_work(&snapshot.connection);
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    for allowance in [0, work - 1, work] {
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, snapshot.opened_at).unwrap();
        read_operation::step(
            &snapshot.connection,
            read_operation::remaining_work(&snapshot.connection) - allowance,
        )
        .unwrap();
        let result = run();
        if allowance == work {
            assert_eq!(result.unwrap().unwrap().assigned().count(), 6);
            assert_eq!(read_operation::remaining_work(&snapshot.connection), 0);
            operation.finish(&snapshot.connection, Ok(())).unwrap();
        } else {
            assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
            assert_eq!(
                operation.finish(&snapshot.connection, Ok(())),
                Err(Error("RESOURCE_LIMIT"))
            );
        }
    }
    assert_eq!(run().unwrap().unwrap().assigned().count(), 6);
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    assert_eq!(snapshot.connection.total_changes(), changes);
    println!(
        "native_predecessor_declaration_complete_work={work} all_six_states_unselected_groups=true exact_short_zero_fresh=true zero_writes=true"
    );
    drop(snapshot);
    std::fs::remove_dir_all(fixture.roots.path).unwrap();
}

#[test]
fn native_predecessor_local_proofs_keep_explicit_overrides_and_inherited_global_distinct() {
    let p = profile();
    let fixture = declaration(&p);
    let snapshot = Snapshot::open(&fixture.roots.path, &p).unwrap();
    let before = state(&snapshot.connection).unwrap();
    let writes = snapshot.connection.total_changes();
    let inherited = format!("state_{}", fixture.seeds[0]);
    for mode in ["unused-global", "inherited-proven", "inherited-invalid"] {
        let mut command = fixture.command.clone();
        if mode != "unused-global" {
            command["arguments"]["task_partitions"]
                .as_object_mut()
                .unwrap()
                .remove(&inherited);
        }
        if mode != "inherited-proven" {
            command["arguments"]["partition"]["space_revision_id"] =
                format!("partition_space:sha256:{}", "f".repeat(64)).into();
        }
        let result = task_assignments(
            &snapshot.connection,
            &p,
            &fixture.roots.owner,
            fixture.cut,
            &command,
            &fixture.definition,
        );
        if mode == "inherited-invalid" {
            assert_eq!(
                result.err(),
                Some(Error("PARTITION_REFERENCE_UNAVAILABLE_AT_CUT"))
            );
        } else {
            assert_eq!(
                result.unwrap().unwrap().assigned().count(),
                if mode == "unused-global" { 6 } else { 5 }
            );
        }
        assert_eq!(state(&snapshot.connection).unwrap(), before);
        assert_eq!(snapshot.connection.total_changes(), writes);
    }
    drop(snapshot);
    std::fs::remove_dir_all(fixture.roots.path).unwrap();
}

#[test]
fn native_predecessor_global_need_scan_keeps_outside_assignments() {
    let p = profile();
    let fixture = declaration(&p);
    let snapshot = Snapshot::open(&fixture.roots.path, &p).unwrap();
    let before = state(&snapshot.connection).unwrap();
    let writes = snapshot.connection.total_changes();
    for seeds_only in [false, true] {
        let (mut command, mut definition) = if seeds_only {
            seed_only(&fixture)
        } else {
            (fixture.command.clone(), fixture.definition.clone())
        };
        let selected = fixture.command["arguments"]["task_partitions"]
            [format!("state_{}", fixture.seeds[0])]
        .clone();
        for path in ["aa_outside", "zz_outside"] {
            definition["payload"]["tasks"]
                .as_array_mut()
                .unwrap()
                .push(object!({"path":path,"outputs":[{"name":"result"}],"bindings":{}}));
            command["arguments"]["task_partitions"][path] = selected.clone();
        }
        if !seeds_only {
            // Every state is explicit: an unused unregistered global reference
            // remains irrelevant even with assignments outside the group.
            command["arguments"]["partition"]["space_revision_id"] =
                format!("partition_space:sha256:{}", "f".repeat(64)).into();
        }
        let assignments = task_assignments(
            &snapshot.connection,
            &p,
            &fixture.roots.owner,
            fixture.cut,
            &command,
            &definition,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            assignments.assigned().count(),
            if seeds_only { 3 } else { 8 }
        );
        assert_eq!(state(&snapshot.connection).unwrap(), before);
        assert_eq!(snapshot.connection.total_changes(), writes);
    }
    drop(snapshot);
    std::fs::remove_dir_all(fixture.roots.path).unwrap();
}

#[test]
fn native_predecessor_global_need_scan_handles_middle_last_and_absent_defaults() {
    let p = profile();
    let fixture = declaration(&p);
    let snapshot = Snapshot::open(&fixture.roots.path, &p).unwrap();
    let before = state(&snapshot.connection).unwrap();
    let writes = snapshot.connection.total_changes();
    for (missing, omit_global) in [
        (Some(2), false),
        (Some(5), false),
        (None, true),
        (Some(2), true),
        (Some(5), true),
    ] {
        let mut definition = fixture.definition.clone();
        let group = &mut definition["payload"]["partition_predecessors"]["balance"];
        group["lag_grains"] = "3".into();
        group["mapping_relation_id"] = fixture.empty.clone().into();
        for task in definition["payload"]["tasks"].as_array_mut().unwrap() {
            task["bindings"] = object!({});
        }
        // A lag covering the whole three-day range makes every one of the
        // original six states a seed, so no mapped input proves global first.
        let mut command = fixture.command.clone();
        if let Some(index) = missing {
            let path = format!("state_{index}");
            let selection = command["arguments"]["task_partitions"]
                .as_object_mut()
                .unwrap()
                .remove(&path)
                .unwrap();
            command["arguments"]["partition"] = selection;
        }
        if omit_global {
            command["arguments"]
                .as_object_mut()
                .unwrap()
                .remove("partition");
        }
        let result = task_assignments(
            &snapshot.connection,
            &p,
            &fixture.roots.owner,
            fixture.cut,
            &command,
            &definition,
        );
        if missing.is_some() && omit_global {
            assert_eq!(
                result.err(),
                Some(Error("PARTITION_MAPPING_REQUIRES_SELECTION"))
            );
        } else {
            assert_eq!(
                result.unwrap().unwrap().assigned().count(),
                if missing.is_some() { 5 } else { 6 }
            );
        }
        assert_eq!(state(&snapshot.connection).unwrap(), before);
        assert_eq!(snapshot.connection.total_changes(), writes);
    }
    drop(snapshot);
    std::fs::remove_dir_all(fixture.roots.path).unwrap();
}

#[test]
fn native_predecessor_exact_relation_coverage_and_unselected_binding_gates_are_independent() {
    let p = profile();
    let fixture = declaration(&p);
    let snapshot = Snapshot::open(&fixture.roots.path, &p).unwrap();
    let before = state(&snapshot.connection).unwrap();
    for (kind, error) in [
        ("extra-relation", "PREDECESSOR_RELATION_MISMATCH"),
        ("missing-state", "PREDECESSOR_STATE_SET_MISMATCH"),
        ("duplicate-state", "DUPLICATE_PREDECESSOR_STATE"),
        ("missing-input", "MISSING_PREDECESSOR_INPUT"),
        ("late-group", "INVALID_TIME_WINDOW_GRAIN"),
    ] {
        let mut command = fixture.command.clone();
        let mut definition = fixture.definition.clone();
        match kind {
            "extra-relation" => {
                definition["payload"]["partition_predecessors"]["balance"]["mapping_relation_id"] =
                    object!(fixture.extra);
                for task in definition["payload"]["tasks"].as_array_mut().unwrap() {
                    if let Some(input) = task["bindings"].get_mut("previous") {
                        input["mapping_relation_id"] = object!(fixture.extra);
                    }
                }
            }
            "missing-state" => {
                definition["payload"]["partition_predecessors"]["balance"]["state_tasks"]
                    .as_array_mut()
                    .unwrap()
                    .remove(0);
            }
            "duplicate-state" => {
                for index in (1..6).step_by(2) {
                    command["arguments"]["task_partitions"][format!("state_{index}")] =
                        command["arguments"]["task_partitions"][format!("state_{}", index - 1)]
                            .clone();
                }
            }
            "missing-input" => {
                definition["payload"]["tasks"][0]["bindings"]
                    .as_object_mut()
                    .unwrap()
                    .remove("previous");
            }
            _ => {
                definition["payload"]["partition_predecessors"]["z_unselected"] =
                    definition["payload"]["partition_predecessors"]["balance"].clone();
                definition["payload"]["partition_predecessors"]["z_unselected"]["grain"] =
                    object!("WEEK");
            }
        }
        let result = task_assignments(
            &snapshot.connection,
            &p,
            &fixture.roots.owner,
            fixture.cut,
            &command,
            &definition,
        );
        assert!(
            matches!(result, Err(Error(code)) if code == error),
            "{kind}: {:?}",
            result.as_ref().err()
        );
        assert_eq!(state(&snapshot.connection).unwrap(), before);
    }
    task_assignments(
        &snapshot.connection,
        &p,
        &fixture.roots.owner,
        fixture.cut,
        &fixture.command,
        &fixture.definition,
    )
    .unwrap();
    drop(snapshot);
    std::fs::remove_dir_all(fixture.roots.path).unwrap();
}

fn seed_only(fixture: &Declaration) -> (Value, Value) {
    let mut definition = fixture.definition.clone();
    let mut command = fixture.command.clone();
    let tasks = definition["payload"]["tasks"].as_array_mut().unwrap();
    tasks.retain(|task| task["bindings"].as_object().unwrap().is_empty());
    let names: Vec<_> = tasks
        .iter()
        .map(|task| task["path"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(names.len(), 2);
    let group = &mut definition["payload"]["partition_predecessors"]["balance"];
    group["state_tasks"] = object!(names);
    group["end_local_seconds"] = object!((11 * 86400).to_string());
    group["mapping_relation_id"] = object!(fixture.empty);
    command["arguments"]["task_partitions"]
        .as_object_mut()
        .unwrap()
        .retain(|name, _| name == &names[1]);
    command["arguments"]["partition"] =
        fixture.command["arguments"]["task_partitions"][&names[0]].clone();
    (command, definition)
}

#[test]
fn native_predecessor_seed_only_global_selection_cannot_borrow_a_later_relation_birth() {
    let p = profile();
    let fixture = declaration(&p);
    let snapshot = Snapshot::open(&fixture.roots.path, &p).unwrap();
    let before = state(&snapshot.connection).unwrap();
    let (command, definition) = seed_only(&fixture);
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &p, snapshot.opened_at).unwrap();
    task_assignments(
        &snapshot.connection,
        &p,
        &fixture.roots.owner,
        fixture.cut,
        &command,
        &definition,
    )
    .unwrap();
    let later = resolve(
        &snapshot.connection,
        &p,
        &fixture.roots.owner,
        fixture.cut,
        &command,
    )
    .unwrap()
    .unwrap();
    assert!(matches!(
        task_assignments_with_partition(
            &snapshot.connection,
            &p,
            &fixture.roots.owner,
            fixture.empty_birth - 1,
            &command,
            &definition,
            Some(&later)
        ),
        Err(Error("PARTITION_REFERENCE_UNAVAILABLE_AT_CUT"))
    ));
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    let mut missing_seed = definition.clone();
    missing_seed["payload"]["partition_predecessors"]["balance"]["state_tasks"]
        .as_array_mut()
        .unwrap()
        .pop();
    assert!(matches!(
        task_assignments(
            &snapshot.connection,
            &p,
            &fixture.roots.owner,
            fixture.cut,
            &command,
            &missing_seed
        ),
        Err(Error("PREDECESSOR_STATE_SET_MISMATCH"))
    ));
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    drop(snapshot);
    std::fs::remove_dir_all(fixture.roots.path).unwrap();
}

#[test]
fn native_predecessor_seed_only_relation_receipt_is_rechecked_at_a_genuine_new_cut() {
    let p = profile();
    let fixture = declaration(&p);
    assert!(fixture.cut > fixture.empty_birth);
    let (command, definition) = seed_only(&fixture);
    let c = Connection::open(fixture.roots.path.join("metadata.sqlite")).unwrap();
    let before = state(&c).unwrap();
    let operation = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
    task_assignments(
        &c,
        &p,
        &fixture.roots.owner,
        fixture.empty_birth,
        &command,
        &definition,
    )
    .unwrap();
    c.execute_batch("SAVEPOINT predecessor_relation_receipt")
        .unwrap();
    let changed = c.execute("UPDATE intents SET receipt_digest=?1 WHERE committed_sequence=?2 AND operation='register_asset_record'",
        params![format!("sha256:{}", "f".repeat(64)), fixture.empty_birth]).unwrap();
    assert_eq!(changed, 1);
    assert!(matches!(
        task_assignments(
            &c,
            &p,
            &fixture.roots.owner,
            fixture.cut,
            &command,
            &definition
        ),
        Err(Error("CORRUPT_STORE"))
    ));
    c.execute_batch(
        "ROLLBACK TO predecessor_relation_receipt; RELEASE predecessor_relation_receipt",
    )
    .unwrap();
    task_assignments(
        &c,
        &p,
        &fixture.roots.owner,
        fixture.cut,
        &command,
        &definition,
    )
    .unwrap();
    operation.finish(&c, Ok(())).unwrap();
    assert_eq!(state(&c).unwrap(), before);
    drop(c);
    std::fs::remove_dir_all(fixture.roots.path).unwrap();
}

#[test]
fn native_predecessor_composed_multitransition_future_calendar_and_two_cut_preview() {
    let p = profile();
    // Controlled history, not an ambient timezone file. All 200 explicit
    // transitions remain inside the compilation horizon. The footer supplies
    // January 1970 states after that history, without replacing its offsets.
    let mut raw = Vec::new();
    for width in [4, 8] {
        raw.extend_from_slice(b"TZif2");
        raw.extend_from_slice(&[0; 15]);
        for count in [0u32, 0, 0, 200, 2, 8] {
            raw.extend_from_slice(&count.to_be_bytes());
        }
        for index in 0..200i64 {
            let at = (index - 200) * 86400 + 43200;
            if width == 4 {
                raw.extend_from_slice(&(at as i32).to_be_bytes());
            } else {
                raw.extend_from_slice(&at.to_be_bytes());
            }
        }
        for index in 0..200 {
            raw.push(((index + 1) % 2) as u8);
        }
        for (offset, daylight, abbreviation) in [(0i32, 0, 0), (3600, 1, 4)] {
            raw.extend_from_slice(&offset.to_be_bytes());
            raw.extend_from_slice(&[daylight, abbreviation]);
        }
        raw.extend_from_slice(b"STD\0DST\0");
    }
    raw.extend_from_slice(b"\nSTD0DST,M3.2.0,M11.1.0\n");
    assert!(raw.len() > 2048);
    let start = -200 * 86400 + 43200;
    let end = 14 * 86400;
    let fixture = declaration_for_roots(&p, fixture_with_tzif(&p, &raw, start, end));
    eprintln!(
        "predecessor_composed_workspace={}",
        fixture.roots.path.display()
    );
    assert!(fixture.cut > fixture.empty_birth);
    let snapshot = Snapshot::open(&fixture.roots.path, &p).unwrap();
    let before = state(&snapshot.connection).unwrap();
    let changes = snapshot.connection.total_changes();
    let calendar_id = identity::content_id(
        "contract",
        &object!({
            "kind":"PINNED_TZIF_CALENDAR_V2","source_digest":identity::blob_digest(&raw),
            "start_utc":start.to_string(),"end_utc":end.to_string(),
            "future_rules":"POSIX_TZIF_V2_V3_FINITE","leap_seconds":"REFUSED"
        }),
        p.limits,
    )
    .unwrap();
    let run = |snapshot: &Snapshot<'_>, reader: &OperationalProfile| -> Result<Value, Error> {
        let assigned = task_assignments(
            &snapshot.connection,
            reader,
            &fixture.roots.owner,
            fixture.empty_birth,
            &fixture.command,
            &fixture.definition,
        )?
        .ok_or(Error("CORRUPT_STORE"))?;
        assert_eq!(assigned.assigned().count(), 6);
        let preview = snapshot.partition_predecessors(
            &fixture.roots.binding,
            flow_core::partition::predecessor::PredecessorRange::new(
                flow_model::partition::window::LocalGrain::Day,
                10 * 86400,
                13 * 86400,
                1,
            )?,
        )?;
        assert_eq!(preview["relation"]["pairs"], object!(fixture.pairs));
        assert_eq!(
            preview["seed_requirements"]["member_indices"],
            object!(fixture.seeds)
        );
        assert_eq!(preview["calendar_contract_id"], calendar_id);
        assert_eq!(preview["read_cut"], fixture.cut.to_string());
        Ok(preview)
    };
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &p, snapshot.opened_at).unwrap();
    let initial = read_operation::remaining_work(&snapshot.connection);
    let preview = run(&snapshot, &p).unwrap();
    let work = initial - read_operation::remaining_work(&snapshot.connection);
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    for allowance in [0, work - 1, work] {
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, snapshot.opened_at).unwrap();
        read_operation::step(
            &snapshot.connection,
            read_operation::remaining_work(&snapshot.connection) - allowance,
        )
        .unwrap();
        let result = run(&snapshot, &p);
        if allowance == work {
            result.unwrap();
            assert_eq!(read_operation::remaining_work(&snapshot.connection), 0);
            operation.finish(&snapshot.connection, Ok(())).unwrap();
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(
                operation.finish(&snapshot.connection, Ok(())),
                Err(Error("RESOURCE_LIMIT"))
            );
        }
    }
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &p, snapshot.opened_at).unwrap();
    assert_eq!(run(&snapshot, &p).unwrap(), preview);
    operation.finish(&snapshot.connection, Ok(())).unwrap();
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    assert_eq!(snapshot.connection.total_changes(), changes);
    let reply_bytes = canonical(&preview, &p).unwrap().len();
    assert!(raw.len() * 2 > reply_bytes);
    drop(snapshot);
    for (bytes, success) in [(reply_bytes, true), (reply_bytes - 1, false), (0, false)] {
        let mut reader = profile();
        reader.query_bytes = bytes;
        let snapshot = Snapshot::open(&fixture.roots.path, &reader).unwrap();
        let before = state(&snapshot.connection).unwrap();
        let changes = snapshot.connection.total_changes();
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &reader, snapshot.opened_at)
                .unwrap();
        let result = run(&snapshot, &reader);
        if success {
            assert_eq!(result.as_ref().unwrap(), &preview);
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            assert!(
                read_operation::remaining_work(&snapshot.connection) > 0,
                "reply gate, not work exhaustion"
            );
        }
        assert_eq!(
            operation
                .finish(&snapshot.connection, result.map(|_| ()))
                .is_ok(),
            success
        );
        assert_eq!(state(&snapshot.connection).unwrap(), before);
        assert_eq!(snapshot.connection.total_changes(), changes);
    }
    println!(
        "native_predecessor_composed_200_transition_work={work} reply_bytes={reply_bytes} original_declaration_and_current_preview=true exact_short_zero_fresh=true independent_reply_caps=true zero_writes=true"
    );
    std::fs::remove_dir_all(fixture.roots.path).unwrap();
}
