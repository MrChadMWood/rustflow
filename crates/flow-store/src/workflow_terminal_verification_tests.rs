//! Direct native fences and public reconstruction over a real reused workflow.
use super::*;
use crate::test_scratch::Scratch;
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Instant};

fn fixture() -> (Scratch, OperationalProfile, PathBuf, Value) {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let input = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/store/workflow-members-one-reuse-meter-v3");
    let manifest: Value =
        serde_json::from_slice(&fs::read(input.join("manifest.json")).unwrap()).unwrap();
    let scratch = Scratch::new("reused-terminal");
    let path = scratch.path().join("workspace");
    fs::create_dir(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    for (name, metadata) in manifest["files"].as_object().unwrap() {
        assert!(!name.contains('/') && !name.contains(".."));
        let bytes = fs::read(input.join(name)).unwrap();
        assert_eq!(
            identity::blob_digest(&bytes),
            format!("sha256:{}", metadata["sha256"].as_str().unwrap())
        );
        assert_eq!(bytes.len() as u64, metadata["size_bytes"].as_u64().unwrap());
        fs::write(path.join(name), bytes).unwrap();
        fs::set_permissions(path.join(name), fs::Permissions::from_mode(0o600)).unwrap();
    }
    (scratch, p, path, manifest)
}

fn query(reader: &Snapshot<'_>, id: &str, native: bool) -> Result<(), Error> {
    if native {
        ensure_free(&reader.connection, reader.profile)
    } else {
        reader.workflow_outcome(id).map(|outcome| {
            assert!(outcome.is_some());
        })
    }
}

#[derive(Default)]
struct ReusedTransfer {
    hydrated_fields: [usize; 3],
    hydrated_task: Option<usize>,
    before: Option<usize>,
    moved: Option<usize>,
}

thread_local! {
    static REUSED_TRANSFER: std::cell::RefCell<Option<ReusedTransfer>> = const { std::cell::RefCell::new(None) };
}

pub(super) fn observe_reused_hydration(
    value: &WorkflowInitialView,
    stored: json::FieldRead<'_>,
    views: &BTreeMap<String, read_operation::ReadValue>,
    shared: [json::FieldRead<'_>; 3],
    hydrated: &[Value; 3],
) {
    if value["reuse"]["action"] != "REUSE" {
        return;
    }
    REUSED_TRANSFER.with_borrow_mut(|probe| {
        if let Some(probe) = probe {
            let json::FieldRead::Canonical(raw) = stored else {
                panic!("expected live raw terminal fact");
            };
            let backing = raw.bytes().as_ptr_range();
            let proof = [
                &value["command"],
                &value["records"]["run"],
                &value["records"]["plan"],
            ];
            assert!(value.proof.raw_owners_for_test() > 1);
            for (i, name) in ["command_id", "record_id", "record_id"]
                .into_iter()
                .enumerate()
            {
                let json::FieldRead::Canonical(slice) = shared[i] else {
                    panic!("expected borrowed field backed by the facts row");
                };
                assert!(backing.contains(&slice.bytes().as_ptr()));
                assert!(shared[i].equals_value(&hydrated[i]).unwrap());
                assert_eq!(*proof[i], hydrated[i]);
                let parsed = hydrated[i][name].as_str().unwrap().as_ptr();
                assert!(!backing.contains(&parsed));
                assert_ne!(parsed, proof[i][name].as_str().unwrap().as_ptr());
                probe.hydrated_fields[i] = parsed as usize;
            }
            let receipt = views.first_key_value().expect("reused tasks").1;
            assert_eq!(receipt["resolution"], "REUSED");
            probe.hydrated_task = Some(reused_task_address(receipt));
        }
    });
}

fn reused_task_address(receipt: &Value) -> usize {
    receipt["resolution_command_id"].as_str().unwrap().as_ptr() as usize
}

pub(super) fn before_reused_transfer(c: &Connection, receipt: &read_operation::ReadValue) {
    REUSED_TRANSFER.with_borrow_mut(|probe| {
        if let Some(probe) = probe
            && probe.before.is_none()
        {
            assert_eq!(probe.hydrated_task, Some(reused_task_address(receipt)));
            assert_eq!(
                receipt.raw_owners_for_test(),
                1,
                "reused tasks are not memoized"
            );
            probe.before = Some(read_operation::remaining_work(c));
        }
    });
}

pub(super) fn after_reused_transfer(c: &Connection, owned: &Value) {
    REUSED_TRANSFER.with_borrow_mut(|probe| {
        if let Some(probe) = probe
            && probe.moved.is_none()
        {
            assert_eq!(probe.hydrated_task, Some(reused_task_address(owned)));
            probe.moved = Some(read_operation::remaining_work(c));
        }
    });
}

// Independent pre-read traversal oracle. Pure shape/work DATA, not native
// Definition, construction or workflow acceptance.
fn original_logical_bounds(
    raw: &Value,
    member: Option<(&str, &Value)>,
    bytes: usize,
    limits: flow_model::Limits,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<read_operation::LogicalShape, Error> {
    fn visit(
        value: &Value,
        depth: usize,
        left: &mut usize,
        max_depth: usize,
        deepest: &mut usize,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error> {
        charge(1)?;
        if depth > max_depth || *left == 0 {
            return Err(Error("RESOURCE_LIMIT"));
        }
        *left -= 1;
        *deepest = (*deepest).max(depth);
        match value {
            Value::Object(map) => {
                if map.len() > *left {
                    return Err(Error("RESOURCE_LIMIT"));
                }
                for value in map.values() {
                    visit(value, depth + 1, left, max_depth, deepest, charge)?;
                }
            }
            Value::Array(items) => {
                for value in items {
                    visit(value, depth + 1, left, max_depth, deepest, charge)?;
                }
            }
            _ => (),
        }
        Ok(())
    }
    limits.validate()?;
    charge(1)?;
    if bytes > limits.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let map = raw.as_object().ok_or(Error("CORRUPT_STORE"))?;
    let mut left = limits.nodes.checked_sub(1).ok_or(Error("RESOURCE_LIMIT"))?;
    let mut deepest = 0;
    if map.len() > left {
        return Err(Error("RESOURCE_LIMIT"));
    }
    for (name, value) in map {
        charge(name.len() + 1)?;
        visit(
            match member {
                Some((key, value)) if name == key => value,
                _ => value,
            },
            1,
            &mut left,
            limits.depth,
            &mut deepest,
            charge,
        )?;
    }
    Ok(read_operation::LogicalShape {
        nodes: limits.nodes - left,
        depth: deepest,
    })
}

#[test]
fn logical_read_keeps_original_shape_charge_trace_and_rust_key_order() {
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let replacement = object!({"owned":[{}, {"deep":[null,true]}]});
    for candidate in [
        Value::Null,
        object!([]),
        object!({}),
        object!({"construction":null,"a":[0,{},[true]],"\u{e000}":{"late":[{},{}]},"😀":[]}),
    ] {
        let bytes = canonical(&candidate, &p).unwrap();
        let raw = json::FieldRead::canonical(&bytes, p.limits).unwrap();
        for key in [None, Some("construction"), Some("missing")] {
            let member = key.map(|key| (key, &replacement));
            let mut composed = candidate.clone();
            if let (Some((name, value)), Some(map)) = (member, composed.as_object_mut())
                && let Some(slot) = map.get_mut(name)
            {
                *slot = value.clone();
            }
            let logical_bytes = canonical(&composed, &p).unwrap().len();
            for limits in [
                p.limits,
                flow_model::Limits {
                    bytes: logical_bytes - 1,
                    ..p.limits
                },
                flow_model::Limits {
                    nodes: 1,
                    ..p.limits
                },
                flow_model::Limits {
                    nodes: 8,
                    ..p.limits
                },
                flow_model::Limits {
                    depth: 1,
                    ..p.limits
                },
                flow_model::Limits {
                    depth: 3,
                    ..p.limits
                },
            ] {
                let run = |mode, allowance| {
                    let mut left: usize = allowance;
                    let mut trace = Vec::new();
                    let mut charge = |n| {
                        trace.push(n);
                        left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                        Ok(())
                    };
                    let result = match mode {
                        0 => original_logical_bounds(
                            &candidate,
                            member,
                            logical_bytes,
                            limits,
                            &mut charge,
                        ),
                        1 => logical_bounds(&candidate, member, logical_bytes, limits, &mut charge),
                        _ => logical_bounds_read(
                            raw,
                            member.map(|(name, value)| (name, json::FieldRead::Value(value))),
                            logical_bytes,
                            limits,
                            &mut charge,
                        ),
                    };
                    (result, trace, left)
                };
                let cost = run(0, usize::MAX).1.iter().sum::<usize>();
                for allowance in [0, 1, cost.saturating_sub(1), cost, usize::MAX] {
                    let original = run(0, allowance);
                    assert_eq!(run(1, allowance), original);
                    assert_eq!(run(2, allowance), original);
                }
            }
        }
    }
}

fn original_record_bytes(
    c: &Connection,
    record: &Value,
    payload_bytes: usize,
    p: &OperationalProfile,
) -> Result<usize, Error> {
    exact_fields(
        record.as_object().ok_or(Error("CORRUPT_STORE"))?,
        &["schema_version", "record_type", "record_id", "payload"],
    )
    .map_err(|_| Error("CORRUPT_STORE"))?;
    let kind = record["record_type"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let id = record["record_id"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    if record["schema_version"] != 1 {
        return Err(Error("CORRUPT_STORE"));
    }
    read_operation::step(
        c,
        kind.len()
            .checked_add(id.len())
            .and_then(|n| n.checked_mul(2))
            .and_then(|n| n.checked_add(64))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let envelope = object!({"schema_version":1,"record_type":kind,"record_id":id,"payload":null});
    canonical(&envelope, p)?
        .len()
        .checked_sub(4)
        .and_then(|n| n.checked_add(payload_bytes))
        .ok_or(Error("RESOURCE_LIMIT"))
}

#[test]
fn record_read_keeps_original_envelope_errors_and_shared_work() {
    // This helper measures envelope DATA only. Payload validation, native rows
    // and producer authority remain separate; none is invented by these cases.
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let c = Connection::open_in_memory().unwrap();
    let base = object!({"schema_version":1,"record_type":"run","record_id":"id",
        "payload":{"unselected":[{},{}]}});
    let mut cases = vec![base.clone(), Value::Null, object!([])];
    for field in ["schema_version", "record_type", "record_id", "payload"] {
        let mut candidate = base.clone();
        candidate.as_object_mut().unwrap().remove(field);
        cases.push(candidate);
        let mut candidate = base.clone();
        candidate[field] = object!({"nested":[{},{}]});
        cases.push(candidate);
    }
    let mut extra = base;
    extra["extra"] = Value::Null;
    cases.push(extra);
    for candidate in cases {
        let bytes = canonical(&candidate, &p).unwrap();
        let raw = json::FieldRead::canonical(&bytes, p.limits).unwrap();
        for limit in [p.limits.bytes, 1] {
            let mut current = p.clone();
            current.limits.bytes = limit;
            for allowance in [0, 1, 1000] {
                let run = |mode| {
                    let operation =
                        read_operation::Operation::begin(&c, &current, Instant::now()).unwrap();
                    let remaining = read_operation::remaining_work(&c);
                    read_operation::step(&c, remaining - allowance).unwrap();
                    let result = match mode {
                        0 => original_record_bytes(&c, &candidate, 7, &current),
                        1 => record_encoded_bytes(&c, &candidate, 7, &current),
                        _ => record_encoded_bytes_read(&c, raw, 7, &current),
                    };
                    let left = read_operation::remaining_work(&c);
                    (operation.finish(&c, result), left)
                };
                let original = run(0);
                assert_eq!(run(1), original);
                assert_eq!(run(2), original);
            }
        }
    }
    assert_eq!(c.total_changes(), 0);
}

#[test]
fn workflow_attachment_arithmetic_refuses_overflow_at_the_original_gate() {
    // Deliberately invalid private metadata, never a synthetic native proof.
    let unbounded = read_operation::ReadValue::with_size_bound(Value::Null, usize::MAX);
    assert_eq!(
        read_operation::ReadValue::workflow_member_bytes(&unbounded),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        read_operation::ReadValue::with_workflow(Value::Null, 0, unbounded, 0, [0; 3]).err(),
        Some(Error("RESOURCE_LIMIT"))
    );
}

#[test]
fn reconstructed_record_selection_keeps_count_and_identifier_errors() {
    let (_scratch, p, path, _) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let workflow: String = c
        .query_row("SELECT command_id FROM workflows LIMIT 1", [], |r| r.get(0))
        .unwrap();
    let initial = initial(c, &p, &workflow).unwrap().unwrap();
    let command = &initial["command"];
    let definition = &initial["construction"]["definition"];
    let (_, selected) = workflow::records_and_selection_with_assignments(
        command,
        &initial["construction"],
        initial["baseline"].as_str().unwrap(),
        initial["records"]["run"]["record_id"].as_str().unwrap(),
        initial["owner_generation"].as_str().unwrap(),
        &p,
        &mut |_| Ok(()),
        None,
        &mut |_, _| Ok(workflow::UnitResolution::execute()),
    )
    .unwrap();
    assert_eq!(
        selected,
        workflow::selected_paths(command, definition, &p).unwrap()
    );
    let commands = &initial["task_commands"];
    let compare = |candidate: &Value| {
        let original = validate_commands(c, &p, command, candidate, definition, &workflow);
        let reused = candidate
            .as_object()
            .ok_or(Error("INVALID_WORKFLOW_SCOPE"))
            .and_then(|commands| validate_selected_commands(commands, &selected, &workflow));
        assert_eq!(original, reused);
        assert_eq!(
            validate_selected_commands_read(
                json::FieldRead::Value(candidate),
                &selected,
                &workflow
            ),
            reused
        );
        let bytes = canonical(candidate, &p).unwrap();
        let raw = json::FieldRead::canonical(&bytes, p.limits).unwrap();
        assert_eq!(
            validate_selected_commands_read(raw, &selected, &workflow),
            reused
        );
        reused
    };
    compare(commands).unwrap();
    assert_eq!(compare(&Value::Null), Err(Error("INVALID_WORKFLOW_SCOPE")));
    let names: Vec<_> = commands.as_object().unwrap().keys().cloned().collect();
    assert!(!names.is_empty());
    let mut missing = commands.clone();
    missing.as_object_mut().unwrap().remove(&names[0]);
    assert_eq!(compare(&missing), Err(Error("INVALID_WORKFLOW_SCOPE")));
    let mut extra = commands.clone();
    extra["not_selected"] = event_id("command").unwrap().into();
    assert_eq!(compare(&extra), Err(Error("INVALID_WORKFLOW_SCOPE")));
    let mut wrong_path = missing;
    wrong_path["not_selected"] = commands[&names[0]].clone();
    assert_eq!(compare(&wrong_path), Err(Error("INVALID_WORKFLOW_SCOPE")));
    let mut parent = commands.clone();
    parent[&names[0]] = workflow.clone().into();
    assert_eq!(compare(&parent), Err(Error("INVALID_WORKFLOW_SCOPE")));
    let mut invalid = commands.clone();
    invalid[&names[0]] = "not-an-intent".into();
    assert!(compare(&invalid).is_err());
    if names.len() > 1 {
        let mut duplicate = commands.clone();
        duplicate[&names[1]] = commands[&names[0]].clone();
        assert_eq!(compare(&duplicate), Err(Error("INVALID_WORKFLOW_SCOPE")));
    }
}

#[test]
fn selected_command_validation_rejects_duplicate_identifiers() {
    let parent = "command:r128:11111111111111111111111111111111";
    let commands = object!({
        "a": "command:r128:22222222222222222222222222222222",
        "b": "command:r128:33333333333333333333333333333333"
    });
    let selected = BTreeSet::from(["a", "b"]);
    validate_selected_commands(commands.as_object().unwrap(), &selected, parent).unwrap();
    let mut duplicate = commands.clone();
    duplicate["b"] = commands["a"].clone();
    assert_eq!(
        validate_selected_commands(duplicate.as_object().unwrap(), &selected, parent),
        Err(Error("INVALID_WORKFLOW_SCOPE"))
    );
    assert_eq!(
        validate_selected_commands(&serde_json::Map::new(), &selected, parent),
        Err(Error("INVALID_WORKFLOW_SCOPE"))
    );
}

#[test]
fn selected_command_errors_follow_count_then_selected_path_order() {
    let parent = "command:r128:11111111111111111111111111111111";
    let selected = BTreeSet::from(["a", "b"]);
    let p = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    for (candidate, expected) in [
        (object!({"a":"bad"}), "INVALID_WORKFLOW_SCOPE"),
        (object!({"a":"bad","extra":null}), "INVALID_INTENT"),
        (object!({"b":"bad","extra":null}), "INVALID_WORKFLOW_SCOPE"),
        (object!({"a":parent,"b":"bad"}), "INVALID_WORKFLOW_SCOPE"),
        (object!({"a":null,"b":"bad"}), "INVALID_WORKFLOW_SCOPE"),
    ] {
        let encoded = canonical(&candidate, &p).unwrap();
        let raw = json::FieldRead::canonical(&encoded, p.limits).unwrap();
        assert_eq!(
            validate_selected_commands(candidate.as_object().unwrap(), &selected, parent),
            Err(Error(expected))
        );
        assert_eq!(
            validate_selected_commands_read(raw, &selected, parent),
            Err(Error(expected))
        );
    }
}

// These controls use fresh private copies of a real generation-writer history.
// The runner supplies the original profile unchanged; no positive SQL fixture
// or production capability initializer is manufactured here.
fn generation_fixture() -> (Scratch, OperationalProfile, PathBuf) {
    let input = PathBuf::from(std::env::var("INDEPENDENT_NATIVE2_FIXTURE").unwrap());
    let p = flow_model::profile::parse(
        &fs::read(std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let scratch = Scratch::new("generation-capacity-controls");
    let parent = scratch.path();
    let path = parent.join(event_id("command").unwrap());
    fs::create_dir(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    // Complete raw copy before any SQLite open, including native sidecars.
    for entry in fs::read_dir(input).unwrap() {
        let entry = entry.unwrap();
        assert!(entry.file_type().unwrap().is_file());
        let bytes = fs::read(entry.path()).unwrap();
        fs::write(path.join(entry.file_name()), bytes).unwrap();
        fs::set_permissions(
            path.join(entry.file_name()),
            fs::Permissions::from_mode(0o600),
        )
        .unwrap();
    }
    (scratch, p, path)
}

#[test]
#[ignore = "requires a private genuine generation-writer fixture and profile"]
fn different_selected_keys_use_full_foreign_plan_with_shared_construction() {
    let (_scratch, p, path) = generation_fixture();
    let mut store = Store::open(&path, &p).unwrap();
    let raw: Vec<u8> = store.connection.query_row(
        "SELECT canonical_body FROM facts WHERE kind='WORKFLOW_INTENDED' ORDER BY sequence LIMIT 1",
        [], |r| r.get(0),
    ).unwrap();
    let original: Value = serde_json::from_slice(&raw).unwrap();
    let workflow = original["command"]["command_id"].as_str().unwrap();
    let mut command = original["command"].clone();
    command["command_id"] = event_id("command").unwrap().into();
    command["arguments"]["targets"] = object!([{"task_path":"rows","output_name":null}]);
    let commands = object!({"rows":event_id("command").unwrap()});
    // An actual native intention, not SQL-manufactured positive history. The
    // ordinary-only selection has the same construction but no template cohort.
    let intended = store
        .begin_workflow(&command, &event_id("run").unwrap(), &commands)
        .unwrap();
    let operation = read_operation::Operation::begin_at_root(
        &store.connection,
        &p,
        &store.root,
        Instant::now(),
    )
    .unwrap();
    let source = initial(
        &store.connection,
        &p,
        command["command_id"].as_str().unwrap(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(source["task_commands"].as_object().unwrap().len(), 1);
    assert!(source.get("declared_expansions").is_none());
    let profile = source
        .generation_profile_owner(&store.connection)
        .unwrap()
        .unwrap();
    let writes = store.connection.total_changes();
    let ordinary = initial(&store.connection, &profile, workflow)
        .unwrap()
        .unwrap();
    take_native_construction_probes();
    let foreign =
        initial_with_native_construction(&store.connection, &profile, workflow, Some(&source))
            .unwrap()
            .unwrap();
    assert_eq!(foreign, ordinary);
    assert_eq!(take_native_construction_probes(), (1, 1, 1));
    assert!(std::ptr::eq(
        source.get("construction").unwrap(),
        foreign.get("construction").unwrap()
    ));
    assert_eq!(foreign["task_commands"].as_object().unwrap().len(), 5);
    assert_eq!(
        foreign["declared_expansions"]["cohorts"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        store.connection.total_changes(),
        writes,
        "both readers are passive"
    );
    operation.finish(&store.connection, Ok(())).unwrap();
    // Retain the actual positive producer bytes, including on success.
    // Close the writer before copying; this is not a SQL-reconstructed history.
    drop(store);
    let archive = Scratch::new("plan-fallback-selection-controls").retain();
    let history = archive.join("native-history");
    fs::create_dir(&history).unwrap();
    fs::set_permissions(&history, fs::Permissions::from_mode(0o700)).unwrap();
    for entry in fs::read_dir(&path).unwrap() {
        let entry = entry.unwrap();
        assert!(entry.file_type().unwrap().is_file());
        fs::copy(entry.path(), history.join(entry.file_name())).unwrap();
    }
    fs::copy(
        std::env::var("INDEPENDENT_NATIVE2_PROFILE").unwrap(),
        archive.join("profile.json"),
    )
    .unwrap();
    fs::write(
        archive.join("control.json"),
        serde_json::to_vec_pretty(&object!({
            "scope":"NATIVE_SELECTION_FALLBACK_CONTROL_NOT_QUALIFICATION",
            "source_initial":intended,"foreign_workflow":workflow,
            "source_selected_count":1,"foreign_selected_count":5,"foreign_cohort_count":2,
            "readers_passive":true,"construction_owner_shared":true
        }))
        .unwrap(),
    )
    .unwrap();
    eprintln!("SELECTION_FALLBACK_EVIDENCE={}", archive.display());
}

#[test]
#[ignore = "requires a private genuine generation-writer fixture and profile"]
fn transactional_construction_handoff_reuses_only_same_snapshot_and_identity() {
    for mode in [
        "same-snapshot",
        "autocommit",
        "changed-sql",
        "wrong-id",
        "exhausted",
    ] {
        let (_scratch, p, path) = generation_fixture();
        let reader = Snapshot::open(&path, &p).unwrap();
        let connection = Connection::open(path.join("metadata.sqlite")).unwrap();
        let c = &connection;
        let workflow: String = c
            .query_row(
                "SELECT command_id FROM workflows ORDER BY intended_sequence LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let construction_id: String = c
            .query_row(
                "SELECT intent_id FROM constructions ORDER BY last_sequence LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let original_digest: String = c
            .query_row(
                "SELECT body_digest FROM constructions WHERE intent_id=?1",
                [&construction_id],
                |r| r.get(0),
            )
            .unwrap();
        let operation =
            read_operation::Operation::begin_at_root(c, &p, &reader._root, Instant::now()).unwrap();
        if mode != "autocommit" {
            c.execute_batch("BEGIN IMMEDIATE").unwrap();
        }
        let changes = c.total_changes();
        let native = constructions::read(c, &p, &construction_id)
            .unwrap()
            .unwrap();
        let offered = if mode == "wrong-id" {
            let mut wrong = (*native).clone();
            wrong["intent_id"] = "command:r128:ffffffffffffffffffffffffffffffff".into();
            read_operation::ReadValue::with_size_bound(wrong, native.encoded_bytes().unwrap())
        } else {
            native.clone()
        };
        if mode == "changed-sql" {
            c.execute(
                "UPDATE constructions SET body_digest=?2 WHERE intent_id=?1",
                params![construction_id, format!("sha256:{}", "f".repeat(64))],
            )
            .unwrap();
        }
        if mode == "exhausted" {
            assert_eq!(
                read_operation::step(c, p.limit("parser_work").unwrap()),
                Err(Error("RESOURCE_LIMIT"))
            );
        }
        let result = expansion_publication::load_workflow_context_with_construction(
            c,
            &p,
            &reader._root,
            &workflow,
            &offered,
            changes,
            None,
        );
        match mode {
            "changed-sql" => assert_eq!(result.err().unwrap().0, "CORRUPT_STORE"),
            "exhausted" => assert_eq!(result.err().unwrap().0, "RESOURCE_LIMIT"),
            _ => {
                let (initial, guard) = result.unwrap();
                assert_eq!(initial["construction"], *native);
                assert_eq!(
                    std::ptr::eq(&initial["construction"], &*native),
                    mode == "same-snapshot",
                    "handoff mode {mode}"
                );
                drop(guard);
            }
        }
        if mode != "autocommit" {
            c.execute_batch("ROLLBACK").unwrap();
        }
        let finished = operation.finish(c, Ok(()));
        if mode == "exhausted" {
            assert_eq!(finished, Err(Error("RESOURCE_LIMIT")));
        } else {
            finished.unwrap();
        }
        assert_eq!(
            c.query_row(
                "SELECT body_digest FROM constructions WHERE intent_id=?1",
                [&construction_id],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            original_digest
        );
    }
}

#[test]
#[ignore = "requires a private genuine generation-writer fixture and profile"]
fn composed_generation_capacity_guards_share_work_and_restore_context() {
    let (_scratch, p, path) = generation_fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let operation =
        read_operation::Operation::begin_at_root(c, &p, &reader._root, Instant::now()).unwrap();
    ensure_free_and_admissions(c, &p).unwrap();
    assert!(read_operation::cohort_context(c).unwrap().is_none());
    assert_eq!(
        read_operation::step(c, p.limit("parser_work").unwrap())
            .unwrap_err()
            .0,
        "RESOURCE_LIMIT"
    );
    assert_eq!(
        ensure_free_and_admissions(c, &p).unwrap_err().0,
        "RESOURCE_LIMIT"
    );
    assert_eq!(operation.finish(c, Ok(())).unwrap_err().0, "RESOURCE_LIMIT");
    let fresh =
        read_operation::Operation::begin_at_root(c, &p, &reader._root, Instant::now()).unwrap();
    ensure_free_and_admissions(c, &p).unwrap();
    assert!(read_operation::cohort_context(c).unwrap().is_none());
    fresh.finish(c, Ok(())).unwrap();
}

#[test]
#[ignore = "requires a private genuine generation-writer fixture and profile"]
fn generation_progress_from_verified_initial_keeps_fresh_tasks_and_owner_checks() {
    for mode in ["positive", "stale-owner", "damaged-task"] {
        let (_scratch, p, path) = generation_fixture();
        let reader = Snapshot::open(&path, &p).unwrap();
        let connection = Connection::open(path.join("metadata.sqlite")).unwrap();
        let c = &connection;
        let workflow: String = c
            .query_row(
                "SELECT command_id FROM workflows ORDER BY intended_sequence DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let operation =
            read_operation::Operation::begin_at_root(c, &p, &reader._root, Instant::now()).unwrap();
        let (initial, _guard) =
            expansion_publication::load_workflow_context(c, &p, &reader._root, &workflow).unwrap();
        let context = read_operation::cohort_context(c).unwrap().unwrap();
        let profile = context.profile_owner(c).unwrap();
        let mut owner = stamp(c).unwrap();
        match mode {
            "stale-owner" => owner.generation += 1,
            "damaged-task" => {
                let latest: String = c.query_row("SELECT command_id FROM task_completions ORDER BY committed_sequence DESC LIMIT 1", [], |r| r.get(0)).unwrap();
                c.execute(
                    "UPDATE task_completions SET body_digest=?1 WHERE command_id=?2",
                    params![format!("sha256:{}", "f".repeat(64)), latest],
                )
                .unwrap();
            }
            _ => {}
        }
        let result = progress_from_initial(c, &profile, &owner, initial.clone(), true);
        match mode {
            "positive" => {
                let progress = result.unwrap();
                assert_eq!(progress.initial(), &initial);
                assert_eq!(progress.tasks().len(), 5);
                assert!(!progress.has_unresolved_tasks());
                assert!(
                    progress
                        .tasks()
                        .all(|(_, task)| task["completion_committed"] == true
                            || task["kind"] == expansion_families::KIND)
                );
            }
            "stale-owner" => assert_eq!(result.err().unwrap().0, "STALE_OWNER"),
            "damaged-task" => assert_eq!(result.err().unwrap().0, "CORRUPT_STORE"),
            _ => unreachable!(),
        }
        operation.finish(c, Ok(())).unwrap();
    }
}

#[test]
#[ignore = "requires a private genuine generation-writer fixture and profile"]
fn terminal_capacity_receipts_are_positive_exact_and_current_only() {
    let reused = {
        let (_scratch, profile, path, _) = fixture();
        let reader = Snapshot::open(&path, &profile).unwrap();
        let c = &reader.connection;
        let operation =
            read_operation::Operation::begin_at_root(c, &profile, &reader._root, Instant::now())
                .unwrap();
        let workflow: String = c
            .query_row(
                "SELECT command_id FROM workflows ORDER BY intended_sequence DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let initial = initial(c, &profile, &workflow).unwrap().unwrap();
        let reused = task_views(c, &profile, &initial)
            .unwrap()
            .into_values()
            .find(|receipt| receipt["resolution"] == "REUSED")
            .unwrap();
        operation.finish(c, Ok(())).unwrap();
        reused
    };
    for mode in [
        "positive",
        "missing",
        "stale",
        "stale-damaged",
        "malformed-latest",
        "mixed-reused",
        "unknown",
        "wrong-profile",
    ] {
        let (_scratch, p, path) = generation_fixture();
        let reader = Snapshot::open(&path, &p).unwrap();
        let connection = Connection::open(path.join("metadata.sqlite")).unwrap();
        let c = &connection;
        let workflow: String = c
            .query_row(
                "SELECT command_id FROM workflows ORDER BY intended_sequence DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let (sequence, latest): (i64, String) = c.query_row(
            "SELECT sequence,entity_id FROM facts WHERE kind='TASK_ADMITTED' ORDER BY sequence DESC LIMIT 1",
            [], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        let operation =
            read_operation::Operation::begin_at_root(c, &p, &reader._root, Instant::now()).unwrap();
        let result = with_terminal_history(c, &p, &workflow, |profile, verified| {
            let mut verified = verified.unwrap();
            match mode {
                "positive" => assert!(verified.contains_completion(c, profile, &latest)?),
                "missing" => {
                    let count = verified.tasks.len();
                    verified
                        .tasks
                        .retain(|_, receipt| receipt["command_id"] != latest);
                    assert_eq!(verified.tasks.len() + 1, count);
                    // Missing positive evidence is not an absence proof: the
                    // unchanged full reader must still authenticate the head.
                    runtime_admissions::ensure_free_with_verified(c, profile, Some(verified))?;
                }
                "stale" => {
                    c.execute(
                        "UPDATE workspace_header SET last_sequence=last_sequence WHERE singleton=1",
                        [],
                    )
                    .unwrap();
                    assert!(!verified.contains_completion(c, profile, &latest)?);
                }
                "stale-damaged" => {
                    c.execute(
                        "UPDATE task_completions SET body_digest=?1 WHERE command_id=?2",
                        params![format!("sha256:{}", "f".repeat(64)), latest],
                    )
                    .unwrap();
                    assert_eq!(
                        runtime_admissions::ensure_free_with_verified(c, profile, Some(verified))
                            .unwrap_err()
                            .0,
                        "CORRUPT_STORE"
                    );
                }
                "malformed-latest" => {
                    c.execute(
                        "UPDATE facts SET entity_id='bad' WHERE sequence=?1",
                        [sequence],
                    )
                    .unwrap();
                    let before = read_operation::remaining_work(c);
                    assert_eq!(
                        runtime_admissions::ensure_free(c, profile).unwrap_err().0,
                        "INVALID_INTENT"
                    );
                    let prefix = before - read_operation::remaining_work(c);
                    let remaining = read_operation::remaining_work(c);
                    read_operation::step(c, remaining.checked_sub(prefix + 1).unwrap())?;
                    // Enough for the identical SQL prefix, but not even the
                    // first proof lookup. ID validation must retain priority.
                    assert_eq!(
                        runtime_admissions::ensure_free_with_verified(c, profile, Some(verified))
                            .unwrap_err()
                            .0,
                        "INVALID_INTENT"
                    );
                }
                "mixed-reused" => {
                    assert!(reused.get("command_id").is_none());
                    // Negative carrier fixture: authentic nonphysical data from
                    // a different native history must be skipped, not accepted
                    // as authority or allowed to mask the exact physical task.
                    verified.tasks.insert("!reused".into(), reused.clone());
                    assert!(verified.contains_completion(c, profile, &latest)?);
                }
                "unknown" => {
                    assert!(!verified.contains_completion(
                        c,
                        profile,
                        &format!("command:r128:{}", "f".repeat(32))
                    )?);
                }
                "wrong-profile" => {
                    let mut offered = profile.clone();
                    offered.query_bytes -= 1;
                    assert_eq!(
                        verified
                            .contains_completion(c, &offered, &latest)
                            .unwrap_err()
                            .0,
                        "PROFILE_CONFLICT"
                    );
                }
                _ => unreachable!(),
            }
            Ok(())
        });
        assert!(result.unwrap().is_some(), "{mode}");
        assert!(
            read_operation::cohort_context(c).unwrap().is_none(),
            "{mode}"
        );
        operation.finish(c, Ok(())).unwrap();
    }
}

#[test]
#[ignore = "requires a private genuine generation-writer fixture and profile"]
fn composed_generation_terminal_error_precedes_next_consumer() {
    let (_scratch, p, path) = generation_fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let connection = Connection::open(path.join("metadata.sqlite")).unwrap();
    let c = &connection;
    let (id, seq, bytes): (String, i64, Vec<u8>) = c.query_row(
        "SELECT entity_id,sequence,canonical_body FROM facts WHERE kind='WORKFLOW_COMPLETED' ORDER BY sequence DESC LIMIT 1",
        [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?))).unwrap();
    let mut body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["execution"], "SUCCEEDED");
    body["execution"] = "FAILED".into();
    let damaged = canonical(&body, &p).unwrap();
    c.execute(
        "UPDATE facts SET canonical_body=?1,body_digest=?2 WHERE sequence=?3",
        params![&damaged, identity::blob_digest(&damaged), seq],
    )
    .unwrap();
    let operation =
        read_operation::Operation::begin_at_root(c, &p, &reader._root, Instant::now()).unwrap();
    let consumed = std::cell::Cell::new(false);
    let result = with_terminal_history(c, &p, &id, |_, _| {
        consumed.set(true);
        Err::<(), _>(Error("RESOURCE_BUSY"))
    });
    assert_eq!(result.unwrap_err().0, "CORRUPT_STORE");
    assert!(!consumed.get());
    assert!(read_operation::cohort_context(c).unwrap().is_none());
    operation.finish(c, Ok(())).unwrap();
}

#[test]
#[ignore = "requires a private genuine generation-writer fixture and profile"]
fn contextual_generation_initial_keeps_definition_and_sql_freshness() {
    let (_scratch, p, path) = generation_fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let connection = Connection::open(path.join("metadata.sqlite")).unwrap();
    let c = &connection;
    let bytes: Vec<u8> = c
        .query_row(
            "SELECT body FROM runtime_admissions ORDER BY committed_sequence DESC LIMIT 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let admission: Value = serde_json::from_slice(&bytes).unwrap();
    let workflow = admission["command"]["arguments"]["workflow_id"]
        .as_str()
        .unwrap();
    let operation =
        read_operation::Operation::begin_at_root(c, &p, &reader._root, Instant::now()).unwrap();
    let (initial, guard) =
        expansion_publication::load_workflow_context(c, &p, &reader._root, workflow).unwrap();
    assert!(guard.is_some());
    assert!(initial.current_generation_initial(c, &p).unwrap());
    let context = read_operation::cohort_context(c).unwrap().unwrap();
    let owner = context.profile_owner(c).unwrap();
    let initial_owner = initial.generation_profile_owner(c).unwrap().unwrap();
    assert!(std::sync::Arc::ptr_eq(&owner, &initial_owner));
    assert!(read_operation::same_profile(&initial_owner, &p));
    verify_task_scope(c, &owner, &admission["command"], &admission["context"]).unwrap();
    let mut offered = admission["context"].clone();
    offered["definition_id"] = format!("definition:sha256:{}", "f".repeat(64)).into();
    assert_eq!(
        verify_task_scope(c, &owner, &admission["command"], &offered)
            .unwrap_err()
            .0,
        "WORKFLOW_SCOPE_MISMATCH"
    );
    c.execute_batch("SAVEPOINT capacity_context; UPDATE workspace_header SET last_sequence=last_sequence WHERE singleton=1; ROLLBACK TO capacity_context; RELEASE capacity_context;").unwrap();
    assert!(!context.is_current(c).unwrap());
    assert!(!initial.current_generation_initial(c, &p).unwrap());
    assert!(context.profile_owner(c).is_err());
    assert_eq!(
        initial.generation_profile_owner(c).unwrap_err().0,
        "CORRUPT_STORE"
    );
    // A rollback of a no-op can legitimately reload identical native evidence.
    // Damage that evidence next: the stale scope must not hide its bad digest.
    c.execute(
        "UPDATE facts SET body_digest=?1 WHERE kind='WORKFLOW_INTENDED' AND entity_id=?2",
        params![format!("sha256:{}", "f".repeat(64)), workflow],
    )
    .unwrap();
    assert!(verify_task_scope(c, &owner, &admission["command"], &admission["context"]).is_err());
    drop(guard);
    assert!(read_operation::cohort_context(c).unwrap().is_none());
    operation.finish(c, Ok(())).unwrap();
    let next =
        read_operation::Operation::begin_at_root(c, &p, &reader._root, Instant::now()).unwrap();
    assert!(!initial.current_generation_initial(c, &p).unwrap());
    assert_eq!(
        initial.generation_profile_owner(c).unwrap_err().0,
        "INVALID_READ_OPERATION"
    );
    next.finish(c, Ok(())).unwrap();
}

#[test]
#[ignore = "requires a private genuine generation-writer fixture and profile"]
fn optional_static_initial_keeps_foreign_admission_and_stale_fallback() {
    for mode in [
        "current",
        "rolled-back-write",
        "damaged-construction",
        "exhausted",
    ] {
        let (_scratch, p, path) = generation_fixture();
        let reader = Snapshot::open(&path, &p).unwrap();
        let connection = Connection::open(path.join("metadata.sqlite")).unwrap();
        let c = &connection;
        let mut command = None;
        let bodies: Vec<Vec<u8>> = c
            .prepare("SELECT body FROM runtime_admissions ORDER BY committed_sequence")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        for bytes in bodies {
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            let id = body["command_id"].as_str().unwrap();
            if expansion_children::command_reserved(c, id).unwrap() {
                command = Some(body);
                break;
            }
        }
        let command = command.expect("control must reach a mapped generation admission");
        let workflow = command["command"]["arguments"]["workflow_id"]
            .as_str()
            .unwrap();
        let operation =
            read_operation::Operation::begin_at_root(c, &p, &reader._root, Instant::now()).unwrap();
        let initial = initial(c, &p, workflow).unwrap().unwrap();
        let owner = initial.generation_profile_owner(c).unwrap().unwrap();
        assert!(initial.current_generation_initial(c, &owner).unwrap());
        assert!(read_operation::cohort_context(c).unwrap().is_none());
        match mode {
            "rolled-back-write" => {
                c.execute_batch("SAVEPOINT optional_initial; UPDATE workspace_header SET last_sequence=last_sequence WHERE singleton=1; ROLLBACK TO optional_initial; RELEASE optional_initial;").unwrap();
                assert!(!initial.current_generation_initial(c, &owner).unwrap());
            }
            "damaged-construction" => {
                c.execute(
                    "UPDATE constructions SET body_digest=?2 WHERE intent_id=?1",
                    params![
                        initial["construction"]["intent_id"].as_str(),
                        format!("sha256:{}", "f".repeat(64))
                    ],
                )
                .unwrap();
            }
            "exhausted" => {
                assert_eq!(
                    read_operation::step(c, p.limit("parser_work").unwrap()),
                    Err(Error("RESOURCE_LIMIT"))
                );
            }
            _ => {}
        }
        let result = runtime_admissions::load_with_initial_hint(
            c,
            &owner,
            command["command_id"].as_str().unwrap(),
            None,
            &initial,
        );
        let fallback_refused = mode == "rolled-back-write" && result.is_err();
        match mode {
            "damaged-construction" => assert_eq!(result.unwrap_err().0, "CORRUPT_STORE"),
            "exhausted" => assert_eq!(result.unwrap_err().0, "RESOURCE_LIMIT"),
            // A stale hint must fall back without renewing the meter. Its actual
            // full read may succeed after optimizations; if it refuses, outer
            // finish below must establish the latched resource reason.
            "rolled-back-write" if fallback_refused => {}
            _ => assert_eq!(
                *result
                    .unwrap_or_else(|error| panic!(
                        "mode {mode}: {error:?}, remaining {}",
                        read_operation::remaining_work(c)
                    ))
                    .unwrap(),
                command
            ),
        }
        let limited = mode == "exhausted" || fallback_refused;
        if !limited {
            assert!(read_operation::cohort_context(c).unwrap().is_none());
        }
        let finished = operation.finish(c, Ok(()));
        if limited {
            assert_eq!(finished, Err(Error("RESOURCE_LIMIT")));
        } else {
            finished.unwrap();
        }
    }
}

#[test]
fn historical_task_views_match_authenticated_physical_and_reuse_receipt_filter() {
    let (_scratch, p, path, _) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let workflows: Vec<String> = c
        .prepare("SELECT command_id FROM workflows ORDER BY intended_sequence")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(workflows.len() >= 2);
    for workflow in workflows {
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let initial = initial(c, &p, &workflow).unwrap().unwrap();
        assert!(initial.generation_profile_owner(c).unwrap().is_none());
        let all = task_views(c, &p, &initial).unwrap();
        let expected: BTreeMap<String, Value> = all
            .into_iter()
            .map(|(path, receipt)| (path, (*receipt).clone()))
            .collect();
        operation.finish(c, Ok(())).unwrap();
        let mut cuts = vec![1, publication::cut(c).unwrap()];
        for receipt in expected.values() {
            let sequence = receipt["committed_sequence"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap();
            cuts.extend([sequence - 1, sequence]);
        }
        cuts.sort();
        cuts.dedup();
        for cut in cuts {
            let operation =
                read_operation::Operation::begin_at_root(c, &p, &reader._root, Instant::now())
                    .unwrap();
            let actual = task_views_before(c, &p, &initial, cut).unwrap();
            let actual: BTreeMap<String, Value> = actual
                .into_iter()
                .map(|(path, receipt)| (path, (*receipt).clone()))
                .collect();
            let filtered: BTreeMap<String, Value> = expected
                .iter()
                .filter(|(_, receipt)| {
                    receipt["committed_sequence"]
                        .as_str()
                        .unwrap()
                        .parse::<i64>()
                        .unwrap()
                        <= cut
                })
                .map(|(path, receipt)| (path.clone(), receipt.clone()))
                .collect();
            assert_eq!(actual, filtered, "workflow {workflow} cut {cut}");
            if initial["reuse"]["action"] != "REUSE" {
                let history = ValidatedHistory::load_at(c, &p, &initial, cut).unwrap();
                for id in initial["task_commands"].as_object().unwrap().values() {
                    let id = id.as_str().unwrap();
                    let borrowed = history.completion_ref(c, &p, id).unwrap();
                    let owned = history.completion(c, &p, id).unwrap();
                    match (borrowed, owned) {
                        (Some(borrowed), Some(owned)) => {
                            assert!(std::ptr::eq(borrowed, &*owned));
                            let native = task_completions::read(c, &p, id).unwrap().unwrap();
                            assert_eq!(*owned, *native);
                        }
                        (None, None) => {}
                        _ => panic!("known absence differs between borrowed and owned history"),
                    }
                }
                assert_eq!(
                    history.completion_ref(c, &p, "unknown").unwrap_err().0,
                    "CORRUPT_STORE"
                );
                let mut wrong = p.clone();
                wrong.query_rows += 1;
                assert_eq!(
                    history.check(c, &wrong, &workflow),
                    Err(Error("PROFILE_CONFLICT"))
                );
                if cut != publication::cut(c).unwrap() {
                    assert_eq!(
                        history.check_current(c, &p, &workflow),
                        Err(Error("CORRUPT_STORE"))
                    );
                }
            }
            operation.finish(c, Ok(())).unwrap();
        }
        assert_eq!(
            task_views_before(c, &p, &initial, 0).err(),
            Some(Error("CORRUPT_STORE"))
        );
    }
    assert_eq!(c.total_changes(), 0);
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn historical_plain_completion_borrow_and_handoff_refuse_same_cut_sql_changes() {
    let (_scratch, p, path, _) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = Connection::open(path.join("metadata.sqlite")).unwrap();
    let workflow: String = c
        .query_row(
            "SELECT command_id FROM workflows ORDER BY intended_sequence LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let operation =
        read_operation::Operation::begin_at_root(&c, &p, &reader._root, Instant::now()).unwrap();
    let initial = initial(&c, &p, &workflow).unwrap().unwrap();
    let history = ValidatedHistory::load(&c, &p, &initial).unwrap();
    let id = initial["task_commands"]
        .as_object()
        .unwrap()
        .values()
        .filter_map(Value::as_str)
        .find(|id| history.completion_ref(&c, &p, id).unwrap().is_some())
        .expect("fixture must reach positive completion data");
    assert!(history.completion(&c, &p, id).unwrap().is_some());
    let cut = publication::cut(&c).unwrap();
    c.execute_batch(
        "SAVEPOINT plain_history; UPDATE facts SET entity_id=entity_id WHERE sequence=1; ROLLBACK TO plain_history; RELEASE plain_history;",
    )
    .unwrap();
    assert_eq!(publication::cut(&c).unwrap(), cut);
    assert_eq!(
        history.completion_ref(&c, &p, id).unwrap_err().0,
        "CORRUPT_STORE"
    );
    assert_eq!(
        history.completion(&c, &p, id).unwrap_err().0,
        "CORRUPT_STORE"
    );
    operation.finish(&c, Ok(())).unwrap();
    drop(c);
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn historical_completion_metadata_never_turns_orphans_or_shifted_facts_into_absence() {
    let (_scratch, p, path, _) = fixture();
    let c = Connection::open(path.join("metadata.sqlite")).unwrap();
    let (id,sequence): (String,i64) = c.query_row(
        "SELECT command_id,committed_sequence FROM task_completions ORDER BY committed_sequence LIMIT 1",[],
        |row|Ok((row.get(0)?,row.get(1)?))).unwrap();
    let check = |cut| {
        let operation = read_operation::Operation::begin(&c, &p, Instant::now()).unwrap();
        let result = completion_sequences(&c, &p, &id, cut);
        operation.finish(&c, result)
    };
    assert_eq!(check(sequence - 1), Ok((None, None)));
    assert_eq!(check(sequence), Ok((Some(sequence), None)));
    for sql in [
        "UPDATE task_completions SET committed_sequence=committed_sequence+1 WHERE command_id=?1",
        "DELETE FROM task_completions WHERE command_id=?1",
        "DELETE FROM facts WHERE entity_id=?1 AND kind='TASK_COMPLETED'",
    ] {
        c.execute_batch("PRAGMA foreign_keys=OFF; SAVEPOINT historical_damage")
            .unwrap();
        assert_eq!(c.execute(sql, [&id]).unwrap(), 1);
        assert_eq!(check(sequence - 1), Err(Error("CORRUPT_STORE")));
        assert_eq!(check(sequence), Err(Error("CORRUPT_STORE")));
        c.execute_batch("ROLLBACK TO historical_damage; RELEASE historical_damage")
            .unwrap();
        assert_eq!(check(sequence), Ok((Some(sequence), None)));
    }
    drop(c);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn historical_task_collection_keeps_exact_short_and_zero_inherited_work() {
    let (_scratch, p, path, _) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let workflow: String = c
        .query_row(
            "SELECT command_id FROM workflows ORDER BY intended_sequence LIMIT 1",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let initial = initial(c, &p, &workflow).unwrap().unwrap();
    operation.finish(c, Ok(())).unwrap();
    let cut = publication::cut(c).unwrap();
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let before = read_operation::remaining_work(c);
    let expected = task_views_before(c, &p, &initial, cut).unwrap().len();
    let cost = before - read_operation::remaining_work(c);
    operation.finish(c, Ok(())).unwrap();
    assert!(cost > 0);
    for allowance in [0, cost - 1, cost] {
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let remaining = read_operation::remaining_work(c);
        read_operation::step(c, remaining - allowance).unwrap();
        let result = task_views_before(c, &p, &initial, cut).map(|views| views.len());
        let result = operation.finish(c, result);
        if allowance == cost {
            assert_eq!(result, Ok(expected));
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
    }
    assert_eq!(c.total_changes(), 0);
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn borrowed_task_reference_comparison_keeps_all_layout_fields_and_inherited_work() {
    // Layout/copy equivalence only. Genuine native receipt authority remains
    // covered by the populated workflow controls below, not these small values.
    let (_scratch, p, path, _) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let digest = format!("sha256:{}", "a".repeat(64));
    let command = format!("command:r128:{}", "a".repeat(32));
    let compare = |receipt: &Value, supplied: &Value| {
        let bytes = canonical(supplied, &p).unwrap();
        let raw = json::FieldRead::canonical(&bytes, p.limits).unwrap();
        let expected = task_reference(receipt, &mut |_| Ok(())).unwrap();
        let original = Ok(expected == *supplied);
        assert_eq!(task_reference_matches(c, receipt, supplied), original);
        let actual = task_reference_matches_view(c, receipt, raw);
        assert_eq!(actual, original);
        actual
    };
    for receipt in [
        object!({"command_id":command,"request_digest":digest,"committed_sequence":"7"}),
        object!({"kind":expansion_families::KIND,"command_id":command,"seal_id":command,"request_digest":digest,"committed_sequence":"7"}),
        object!({"resolution":"REUSED","resolution_command_id":command,"origin_workflow_id":command,
            "origin_command_id":command,"origin_completion_sequence":"5","reuse_decision_sequence":"6","committed_sequence":"7"}),
    ] {
        let expected = task_reference(&receipt, &mut |_| Ok(())).unwrap();
        assert_eq!(compare(&receipt, &expected), Ok(true));
        let original = expected.as_object().unwrap();
        for name in original.keys() {
            for missing in [false, true] {
                let mut supplied = expected.clone();
                if missing {
                    supplied.as_object_mut().unwrap().remove(name);
                } else {
                    supplied[name] = if name == "format" {
                        object!("1")
                    } else {
                        Value::Null
                    };
                }
                assert_eq!(compare(&receipt, &supplied), Ok(false), "{name}");
            }
        }
        let mut extra = expected.clone();
        extra["extra"] = Value::Null;
        assert_eq!(compare(&receipt, &extra), Ok(false));
        for wrong in [Value::Null, object!([]), object!(true)] {
            assert_eq!(compare(&receipt, &wrong), Ok(false));
        }
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let before = read_operation::remaining_work(c);
        read_operation::step(c, before).unwrap();
        let result = task_reference_matches(c, &receipt, &expected);
        assert_eq!(operation.finish(c, result), Err(Error("RESOURCE_LIMIT")));
    }
    assert_eq!(c.total_changes(), 0);
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn terminal_fact_callback_keeps_original_phase_latches_and_pending_callers() {
    let (_scratch, p, path, manifest) = fixture();
    let id = manifest["workflow_id"].as_str().unwrap();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let value = initial(c, &p, id).unwrap().unwrap();
    let sequence: i64 = c
        .query_row(
            "SELECT terminal_sequence FROM workflows WHERE command_id=?1",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        require_pending(c, &p, &value),
        Err(Error("WORKFLOW_SCOPE_MISMATCH"))
    );
    assert_eq!(verified_terminal_sequence(c, &p, id), Ok(Some(sequence)));
    assert_eq!(
        reader.workflow_outcome(id).unwrap(),
        Some(manifest["expected"].clone())
    );
    for phase in 1..=3 {
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        read_operation::expire_after_native_phase(c, phase);
        let called = std::cell::Cell::new(false);
        let result = with_terminal_fact(c, &p, id, |_, _| {
            called.set(true);
            Ok(())
        });
        assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")), "phase={phase}");
        assert!(!called.get());
        assert_eq!(operation.finish(c, result), Err(Error("ARTIFACT_DEADLINE")));
        assert_eq!(c.total_changes(), 0);
    }
    drop(reader);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn reused_terminal_native_fence_keeps_exact_work_and_public_response_bounds() {
    let (_scratch, p, path, manifest) = fixture();
    let id = manifest["workflow_id"].as_str().unwrap();
    let reader = Snapshot::open(&path, &p).unwrap();
    assert_eq!(
        reader.workflow_outcome(id).unwrap().as_ref(),
        Some(&manifest["expected"])
    );
    drop(reader);
    let mut costs = Vec::new();
    for native in [true, false] {
        let reader = Snapshot::open(&path, &p).unwrap();
        let before = state(&reader.connection).unwrap();
        let operation =
            read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
        let start = read_operation::remaining_work(&reader.connection);
        query(&reader, id, native).unwrap();
        let cost = start - read_operation::remaining_work(&reader.connection);
        operation.finish(&reader.connection, Ok(())).unwrap();
        costs.push(cost);
        for allowed in [cost + 1, cost, cost - 1, 0] {
            let reader = Snapshot::open(&path, &p).unwrap();
            let operation =
                read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
            read_operation::step(&reader.connection, start - allowed).unwrap();
            let result = query(&reader, id, native);
            let result = operation.finish(&reader.connection, result);
            assert_eq!(
                result,
                if allowed >= cost {
                    Ok(())
                } else {
                    Err(Error("RESOURCE_LIMIT"))
                }
            );
            assert_eq!(state(&reader.connection).unwrap(), before);
            assert_eq!(reader.connection.total_changes(), 0);
        }
    }
    assert!(
        costs[0] < costs[1],
        "native proof must avoid only actual report assembly"
    );
    let bytes = canonical(&manifest["expected"], &p).unwrap().len();
    for cap in [bytes + 1, bytes, bytes - 1] {
        let mut bounded = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        bounded.query_bytes = cap;
        let reader = Snapshot::open(&path, &bounded).unwrap();
        assert_eq!(ensure_free(&reader.connection, &bounded), Ok(()));
        let result = reader.workflow_outcome(id);
        assert_eq!(
            result,
            if cap >= bytes {
                Ok(Some(manifest["expected"].clone()))
            } else {
                Err(Error("RESOURCE_LIMIT"))
            }
        );
        assert_eq!(reader.connection.total_changes(), 0);
    }
    eprintln!(
        "reused_terminal_native_work={} public_work={} public_bytes={bytes} exact_short_zero_and_reply_boundary=true",
        costs[0], costs[1]
    );
}

#[test]
fn reused_terminal_fact_admission_shares_inherited_memory_before_fetch() {
    let (_scratch, p, path, manifest) = fixture();
    let id = manifest["workflow_id"].as_str().unwrap();
    let mut prefix = None;
    for adjustment in [None, Some(-1), Some(0), Some(1)] {
        let reader = Snapshot::open(&path, &p).unwrap();
        let c = &reader.connection;
        let before = state(c).unwrap();
        let (seq, len): (i64, i64) = c.query_row(
            "SELECT sequence,length(canonical_body) FROM facts WHERE entity_id=?1 AND kind='WORKFLOW_COMPLETED'",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        let envelope = usize::try_from(len).unwrap() * 128 + 4096;
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let held_initial = initial(c, &p, id).unwrap().unwrap();
        let mut budget = read_operation::observation_budget(c, &p).unwrap();
        let available = read_operation::observation_memory_remaining(c);
        let target = adjustment.map(|delta| envelope.checked_add_signed(delta).unwrap());
        let start = target.map_or(available, |target| prefix.unwrap() + target);
        budget.memory(available - start).unwrap();
        file_outputs::take_fact_fetch_count();
        file_outputs::observe_fact_admission(seq);
        let result = reader.workflow_outcome(id);
        let (remaining, earlier_fetches) = file_outputs::take_fact_admission()
            .before_fetch
            .expect("public caller reached the terminal fact envelope");
        let fetches = file_outputs::take_fact_fetch_count();
        if let Some(target) = target {
            assert_eq!(remaining, target);
            if target < envelope {
                assert_eq!(fetches, earlier_fetches, "no body fetch on refusal");
            } else {
                assert!(fetches > earlier_fetches, "fact envelope admits the fetch");
            }
        } else {
            prefix = Some(start - remaining);
            assert!(
                fetches > earlier_fetches,
                "joined control reaches body fetch"
            );
        }
        // The joined observation/native path can refuse further native loading.
        // This test reaches the selected allocation gate, not a successful joined
        // reconstruction. The ordinary public reconstruction is checked separately.
        assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        assert_eq!(operation.finish(c, Ok(())), Err(Error("RESOURCE_LIMIT")));
        assert_eq!(held_initial["command"]["command_id"], id);
        assert_eq!(state(c).unwrap(), before);
        assert_eq!(c.total_changes(), 0);
    }
}

#[test]
fn reused_terminal_hydration_and_owned_transfer_share_inherited_work() {
    let (_scratch, p, path, manifest) = fixture();
    let id = manifest["workflow_id"].as_str().unwrap();
    let (task, expected_task) = manifest["expected"]["tasks"]
        .as_object()
        .unwrap()
        .iter()
        .next()
        .unwrap();
    let mut prefix = None;
    for transfer_allowance in [None, Some(0), Some(1), Some(2)] {
        let reader = Snapshot::open(&path, &p).unwrap();
        let c = &reader.connection;
        let before = state(c).unwrap();
        let operation =
            read_operation::Operation::begin_at_root(c, &p, &reader._root, Instant::now()).unwrap();
        let held = initial(c, &p, id).unwrap().unwrap();
        let origin = workflow_reuse::origin_proof(
            c,
            &p,
            held["reuse"]["origin_workflow_id"].as_str().unwrap(),
            reader.cut,
        )
        .unwrap();
        let start = read_operation::remaining_work(c);
        if let Some(allowance) = transfer_allowance {
            // Spend the original allowance before entry; don't intervene at the
            // observed debit or renew work in the nested reader.
            read_operation::step(c, start - (prefix.unwrap() + allowance)).unwrap();
        }
        REUSED_TRANSFER.replace(Some(ReusedTransfer::default()));
        let result = reader.workflow_outcome(id);
        let probe = REUSED_TRANSFER.take().unwrap();
        let at_transfer = probe
            .before
            .expect("verified hydration reached task ownership debit");
        if let Some(allowance) = transfer_allowance {
            assert_eq!(at_transfer, allowance);
            assert_eq!(probe.moved, allowance.checked_sub(1));
            // Exact/above admit the ownership move, but not the whole reply.
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(operation.finish(c, Ok(())), Err(Error("RESOURCE_LIMIT")));
        } else {
            prefix = Some(start - at_transfer);
            assert_eq!(probe.moved, Some(at_transfer - 1));
            let response = operation.finish(c, result).unwrap().unwrap();
            assert_eq!(response, manifest["expected"]);
            assert_eq!(
                probe.hydrated_fields,
                [
                    &response["command"]["command_id"],
                    &response["run"]["record_id"],
                    &response["plan"]["record_id"],
                ]
                .map(|field| field.as_str().unwrap().as_ptr() as usize)
            );
            assert_eq!(
                probe.hydrated_task,
                Some(reused_task_address(&response["tasks"][task]))
            );
        }
        assert_eq!(held["command"]["command_id"], id);
        assert_eq!(origin["tasks"][task]["outputs"], expected_task["outputs"]);
        assert_eq!(state(c).unwrap(), before);
        assert_eq!(c.total_changes(), 0);
    }
    eprintln!(
        "reused_terminal_transfer_prefix_work={} debit=1 exact_and_above_move=true below_move=false",
        prefix.unwrap()
    );
}

#[test]
fn original_terminal_shared_completion_copy_keeps_inherited_admission() {
    use read_operation::completion_copy_witness;

    let (_scratch, p, path, manifest) = fixture();
    let id = manifest["expected"]["reuse"]["origin_workflow_id"]
        .as_str()
        .unwrap();
    let mut prefix = None;
    for short in [None, Some(1), Some(0)] {
        let reader = Snapshot::open(&path, &p).unwrap();
        let c = &reader.connection;
        let before = state(c).unwrap();
        let operation =
            read_operation::Operation::begin_at_root(c, &p, &reader._root, Instant::now()).unwrap();
        let held_initial = initial(c, &p, id).unwrap().unwrap();
        // Only a surviving reader (not the memo alone) forces the shared copy.
        let held: Vec<_> = held_initial["task_commands"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(path, id)| {
                (
                    path,
                    task_completions::read(c, &p, id.as_str().unwrap())
                        .unwrap()
                        .unwrap(),
                )
            })
            .collect();
        let (task, receipt) = &held[0];
        let bytes = receipt.encoded_bytes().unwrap();
        assert_eq!(canonical(receipt, &p).unwrap().len(), bytes);
        let start = read_operation::remaining_work(c);
        if let Some(short) = short {
            read_operation::step(c, start - (prefix.unwrap() + bytes - short)).unwrap();
        }
        completion_copy_witness::watch(receipt);
        let result = reader.workflow_outcome(id);
        let observed = completion_copy_witness::take();
        let debit = observed.before.expect("actual public completion copy");
        if short == Some(1) {
            assert!(observed.after.is_none());
            let (work, native_bytes, _, _, _) = read_operation::observation_composition_usage(c);
            assert_eq!(work, debit.work);
            assert_eq!(native_bytes, debit.native_bytes);
        } else {
            let after = observed.after.expect("exact debit admits copy");
            assert_eq!(after.work, debit.work - bytes);
            assert_eq!(after.native_bytes, debit.native_bytes + bytes * 128);
        }
        if let Some(short) = short {
            assert_eq!(debit.work, bytes - short);
            // Exact admits the copy, not the remaining work for the reply.
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(operation.finish(c, Ok(())), Err(Error("RESOURCE_LIMIT")));
        } else {
            prefix = Some(start - debit.work);
            let mut reply = operation.finish(c, result).unwrap().unwrap();
            assert_eq!(reply["execution"], "SUCCEEDED");
            let owned = &mut reply["tasks"][task.as_str()];
            assert_eq!(*owned, **receipt);
            assert_ne!(
                owned["command_id"].as_str().unwrap().as_ptr(),
                receipt["command_id"].as_str().unwrap().as_ptr()
            );
            owned["outputs"] = Value::Null;
        }
        assert_eq!(
            receipt["outputs"],
            manifest["expected"]["tasks"][task.as_str()]["outputs"]
        );
        assert_eq!(state(c).unwrap(), before);
        assert_eq!(c.total_changes(), 0);
        assert_eq!(held_initial["command"]["command_id"], id);
        eprintln!(
            "original terminal copy prefix={:?} wire_bytes={bytes} short={short:?}",
            prefix
        );
    }
}

#[test]
fn reused_terminal_rederives_all_references_and_header_cold_and_warm() {
    let (_scratch, p, path, manifest) = fixture();
    let id = manifest["workflow_id"].as_str().unwrap();
    let connection = Connection::open(path.join("metadata.sqlite")).unwrap();
    let (sequence, bytes): (i64, Vec<u8>) = connection.query_row(
        "SELECT sequence,canonical_body FROM facts WHERE entity_id=?1 AND kind='WORKFLOW_COMPLETED'", [id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    drop(connection);
    let original: Value = serde_json::from_slice(&bytes).unwrap();
    let mut changes = Vec::new();
    for field in [
        "format",
        "resolution_command_id",
        "origin_workflow_id",
        "origin_command_id",
        "origin_completion_sequence",
        "reuse_decision_sequence",
        "committed_sequence",
        "kind",
    ] {
        let mut changed = original.clone();
        changed["tasks"]["consumer"][field] = "substituted".into();
        changes.push(changed);
    }
    let mut changed = original.clone();
    changed["tasks"]["consumer"]["unexpected"] = true.into();
    changes.push(changed);
    let mut changed = original.clone();
    changed["tasks"].as_object_mut().unwrap().remove("consumer");
    changes.push(changed);
    let mut changed = original.clone();
    changed["tasks"]["unexpected"] = changed["tasks"]["consumer"].clone();
    changes.push(changed);
    for field in ["command", "run", "plan"] {
        let mut changed = original.clone();
        changed[field]["unexpected"] = true.into();
        changes.push(changed);
    }
    for field in ["execution", "shutdown", "unexpected_header"] {
        let mut changed = original.clone();
        changed[field] = "substituted".into();
        changes.push(changed);
    }
    for field in [
        "tasks",
        "command",
        "run",
        "plan",
        "execution",
        "unexpected_header",
    ] {
        let mut changed = original.clone();
        changed[field] = Value::Null;
        changes.push(changed);
        let mut changed = original.clone();
        if changed.as_object_mut().unwrap().remove(field).is_some() {
            changes.push(changed);
        } else {
            // Removing an already absent extra field leaves the valid baseline,
            // not a malformed candidate. Keep the real missing-field negatives.
            assert_eq!(changed, original);
        }
    }
    // Canonical, within the unchanged helper limits, but not native header DATA.
    // This negative exercises the actual late selector, not a new giant positive.
    let mut changed = original.clone();
    changed["unexpected_header"] = object!({"unselected":[{"nested":{}},{"nested":[]}]});
    changes.push(changed);
    let late_case = changes.len() - 1;
    let reply_bytes = canonical(&manifest["expected"], &p).unwrap().len();
    let mut short_reply = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    short_reply.query_bytes = reply_bytes - 1;
    for (case, changed) in changes.into_iter().enumerate() {
        for warm in [false, true] {
            for native in [false, true] {
                // The valid public answer refuses at this cap in the size
                // matrix above. Corruption at the reached header must win.
                let p = if case == late_case && !native {
                    &short_reply
                } else {
                    &p
                };
                let mut reader = Snapshot::open(&path, p).unwrap();
                // Test-only writable connection for deliberate fact corruption;
                // production snapshot opening/settings are never weakened.
                reader.connection = Connection::open(path.join("metadata.sqlite")).unwrap();
                let before = state(&reader.connection).unwrap();
                let operation =
                    read_operation::Operation::begin(&reader.connection, p, Instant::now())
                        .unwrap();
                if warm {
                    initial(&reader.connection, p, id).unwrap().unwrap();
                }
                reader
                    .connection
                    .execute_batch("SAVEPOINT terminal_damage")
                    .unwrap();
                let changed_bytes = canonical(&changed, p).unwrap();
                reader
                    .connection
                    .execute(
                        "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                        params![
                            sequence,
                            changed_bytes,
                            identity::blob_digest(&changed_bytes)
                        ],
                    )
                    .unwrap();
                // Admit the altered canonical fact successfully: these probes
                // reach semantic reference/header checks, not digest refusal.
                assert_eq!(
                    file_outputs::read_fact(
                        &reader.connection,
                        p,
                        sequence,
                        "WORKFLOW_COMPLETED",
                        id
                    )
                    .unwrap(),
                    changed
                );
                let writes = reader.connection.total_changes();
                let result = query(&reader, id, native);
                assert_eq!(
                    operation.finish(&reader.connection, result),
                    Err(Error("CORRUPT_STORE")),
                    "case={case} warm={warm} native={native}"
                );
                assert_eq!(reader.connection.total_changes(), writes);
                if case == late_case && !warm {
                    // Re-enter cold scopes over the same fact. Measure work to
                    // semantic refusal, then check the exact and one-short
                    // inherited allowances without changing the profile.
                    let operation =
                        read_operation::Operation::begin(&reader.connection, p, Instant::now())
                            .unwrap();
                    let available = read_operation::remaining_work(&reader.connection);
                    let result = query(&reader, id, native);
                    let cost = available - read_operation::remaining_work(&reader.connection);
                    assert_eq!(
                        operation.finish(&reader.connection, result),
                        Err(Error("CORRUPT_STORE"))
                    );
                    assert!(cost > 1 && cost < available);
                    for (allowance, expected) in [
                        (cost, Error("CORRUPT_STORE")),
                        (cost - 1, Error("RESOURCE_LIMIT")),
                    ] {
                        let operation =
                            read_operation::Operation::begin(&reader.connection, p, Instant::now())
                                .unwrap();
                        let available = read_operation::remaining_work(&reader.connection);
                        read_operation::step(&reader.connection, available - allowance).unwrap();
                        let result = query(&reader, id, native);
                        assert_eq!(
                            operation.finish(&reader.connection, result),
                            Err(expected),
                            "late-header case native={native} allowance={allowance} cost={cost}"
                        );
                        assert_eq!(reader.connection.total_changes(), writes);
                    }
                }
                if case == late_case {
                    // The malformed fact is admitted above. With no inherited
                    // work left the same caller must refuse at the resource
                    // gate, without classifying its invalid terminal header.
                    let operation =
                        read_operation::Operation::begin(&reader.connection, p, Instant::now())
                            .unwrap();
                    let remaining = read_operation::remaining_work(&reader.connection);
                    read_operation::step(&reader.connection, remaining).unwrap();
                    let result = query(&reader, id, native);
                    assert_eq!(
                        operation.finish(&reader.connection, result),
                        Err(Error("RESOURCE_LIMIT")),
                        "exhausted late-header case warm={warm} native={native}"
                    );
                    assert_eq!(reader.connection.total_changes(), writes);
                }
                reader
                    .connection
                    .execute_batch("ROLLBACK TO terminal_damage; RELEASE terminal_damage")
                    .unwrap();
                assert_eq!(state(&reader.connection).unwrap(), before);
                let restored: Vec<u8> = reader
                    .connection
                    .query_row(
                        "SELECT canonical_body FROM facts WHERE sequence=?1",
                        [sequence],
                        |r| r.get(0),
                    )
                    .unwrap();
                assert_eq!(restored, bytes);
            }
        }
    }
    assert_eq!(
        Snapshot::open(&path, &p)
            .unwrap()
            .workflow_outcome(id)
            .unwrap(),
        Some(manifest["expected"].clone())
    );
}

#[test]
fn reused_terminal_native_fence_rechecks_current_activity_after_warm_initial() {
    let (_scratch, p, path, manifest) = fixture();
    let id = manifest["workflow_id"].as_str().unwrap();
    let current = manifest["expected"]["tasks"]["consumer"]["resolution_command_id"]
        .as_str()
        .unwrap();
    for table in ["runtime_admissions", "task_completions"] {
        for native in [false, true] {
            let mut reader = Snapshot::open(&path, &p).unwrap();
            reader.connection = Connection::open(path.join("metadata.sqlite")).unwrap();
            let before = state(&reader.connection).unwrap();
            let operation =
                read_operation::Operation::begin(&reader.connection, &p, Instant::now()).unwrap();
            initial(&reader.connection, &p, id).unwrap().unwrap();
            // Defer FK checks only inside this rolled-back fault injection so
            // the native fresh-activity guard, not SQLite, rejects the row.
            reader
                .connection
                .execute_batch("SAVEPOINT current_activity; PRAGMA defer_foreign_keys=ON;")
                .unwrap();
            assert_eq!(reader.connection.execute(&format!("UPDATE {table} SET command_id=?1 WHERE command_id=(SELECT command_id FROM {table} ORDER BY command_id LIMIT 1)"), [current]).unwrap(), 1);
            let writes = reader.connection.total_changes();
            let result = query(&reader, id, native);
            assert_eq!(
                operation.finish(&reader.connection, result),
                Err(Error("CORRUPT_STORE"))
            );
            assert_eq!(reader.connection.total_changes(), writes);
            reader
                .connection
                .execute_batch("ROLLBACK TO current_activity; RELEASE current_activity")
                .unwrap();
            assert_eq!(state(&reader.connection).unwrap(), before);
        }
    }
}

#[test]
fn reused_terminal_native_and_public_paths_keep_warm_deadline() {
    let (_scratch, p, path, manifest) = fixture();
    let id = manifest["workflow_id"].as_str().unwrap();
    for native in [false, true] {
        let reader = Snapshot::open(&path, &p).unwrap();
        let before = state(&reader.connection).unwrap();
        let operation =
            read_operation::Operation::begin(&reader.connection, &p, reader.opened_at).unwrap();
        initial(&reader.connection, &p, id).unwrap().unwrap();
        let expiry = reader
            .opened_at
            .checked_add(std::time::Duration::from_millis(
                p.limit("reader_lifetime_ms").unwrap() as u64,
            ))
            .unwrap();
        crate::deadline_clock::elapse(
            expiry.saturating_duration_since(Instant::now()) + std::time::Duration::from_millis(1),
        );
        let result = query(&reader, id, native);
        assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")));
        assert_eq!(
            operation.finish(&reader.connection, result),
            Err(Error("ARTIFACT_DEADLINE"))
        );
        assert_eq!(reader.connection.total_changes(), 0);
        assert_eq!(state(&reader.connection).unwrap(), before);
    }
    assert_eq!(
        Snapshot::open(&path, &p)
            .unwrap()
            .workflow_outcome(id)
            .unwrap(),
        Some(manifest["expected"].clone())
    );
}
