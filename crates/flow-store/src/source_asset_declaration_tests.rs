//! Genuine immutable native construction fixture, read-only metering controls.
use super::*;
use crate::test_scratch::Scratch;
use std::{fs, os::unix::fs::PermissionsExt, path::PathBuf, time::Instant};

/// The committed source-meter workspace is bound to the shipped profile
/// identity, so it cannot use a re-identified `test_profiles` fixture profile.
/// Reader lifetimes and the owner deadline are wall-clock bounds from an
/// operation or owner start; in a loaded debug test process opening this
/// fixture alone can exceed the 1024 ms reader lifetime, and one test can
/// exceed the 10 s owner deadline (see `test_profiles`). The reader lifetime
/// is raised in this profile value only. Raising the owner deadline in place
/// makes opening the committed fixture refuse (`CORRUPT_STORE`), so it stays
/// shipped and each test owner's start is instead moved past any host stall. Deadline oracles here expire
/// an operation through the native test clock control, or measure the shipped
/// owner bound from an observed start.
fn fixture_profile() -> OperationalProfile {
    let mut profile = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    profile.payload["limits"]["reader_lifetime_ms"] =
        crate::test_profiles::FIXTURE_READER_LIFETIME_MS.into();
    profile
}

/// An owner of the committed fixture whose shipped deadline no host stall
/// reaches: its start is moved by the fixture invocation deadline.
fn open_owner<'a>(root: &std::path::Path, profile: &'a OperationalProfile) -> Store<'a> {
    let mut store = Store::open(root, profile).unwrap();
    let headroom = crate::test_profiles::FIXTURE_INVOCATION_DEADLINE_MS
        .parse()
        .unwrap();
    store.owner_started += std::time::Duration::from_millis(headroom);
    store
}

fn source_meter_fixture() -> (Scratch, OperationalProfile, PathBuf, Value) {
    let profile = fixture_profile();
    let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/store/workflow-members-one-source-meter-v2")
        .canonicalize()
        .unwrap();
    let manifest: Value =
        serde_json::from_slice(&fs::read(fixture.join("manifest.json")).unwrap()).unwrap();
    let scratch = Scratch::new("source-meter");
    let root = scratch.path().join("workspace");
    fs::create_dir(&root).unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    for (name, entry) in manifest["files"].as_object().unwrap() {
        assert!(!name.contains('/') && !name.contains(".."));
        let bytes = fs::read(fixture.join(name)).unwrap();
        assert_eq!(
            identity::blob_digest(&bytes),
            format!("sha256:{}", entry["sha256"].as_str().unwrap())
        );
        fs::write(root.join(name), bytes).unwrap();
        fs::set_permissions(root.join(name), fs::Permissions::from_mode(0o600)).unwrap();
    }
    (scratch, profile, root, manifest)
}

#[test]
fn real_source_proposal_inherits_cached_construction_work_and_fresh_scope() {
    let (_scratch, profile, root, manifest) = source_meter_fixture();
    let request = &manifest["request"];
    let source = request["source_command_id"].as_str().unwrap();
    let intent = "command:r128:0000000000000000000000000000d701";
    let snapshot = Snapshot::open(&root, &profile).unwrap();
    let before = state(&snapshot.connection).unwrap();
    drop(snapshot);
    for mode in ["proposal", "replay", "inspection"] {
        let inspection = mode == "inspection";
        let intent = if mode == "replay" {
            manifest["replay_intent"].as_str().unwrap()
        } else {
            intent
        };
        let read = |snapshot: &Snapshot<'_>| {
            if inspection {
                snapshot.source_asset_graph(source).map(|_| ())
            } else {
                snapshot
                    .source_asset_declaration_proposal(intent, request)
                    .map(|_| ())
            }
        };
        let snapshot = Snapshot::open(&root, &profile).unwrap();
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &profile, Instant::now())
                .unwrap();
        source_commands::declaration_construction(
            &snapshot.connection,
            &profile,
            source,
            snapshot.cut,
        )
        .unwrap();
        let initial = read_operation::remaining_work(&snapshot.connection);
        read(&snapshot).unwrap();
        let cost = initial - read_operation::remaining_work(&snapshot.connection);
        operation.finish(&snapshot.connection, Ok(())).unwrap();
        assert!(cost > 0 && cost < profile.limit("parser_work").unwrap());
        drop(snapshot);
        for remaining in [cost, cost - 1, 0] {
            let snapshot = Snapshot::open(&root, &profile).unwrap();
            let operation =
                read_operation::Operation::begin(&snapshot.connection, &profile, Instant::now())
                    .unwrap();
            source_commands::declaration_construction(
                &snapshot.connection,
                &profile,
                source,
                snapshot.cut,
            )
            .unwrap();
            let available = read_operation::remaining_work(&snapshot.connection);
            read_operation::step(&snapshot.connection, available - remaining).unwrap();
            let result = read(&snapshot);
            if remaining == cost {
                assert!(result.is_ok());
            } else {
                assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
            }
            let finished = operation.finish(&snapshot.connection, result);
            assert_eq!(finished.is_ok(), remaining == cost);
            assert_eq!(state(&snapshot.connection).unwrap(), before);
        }
        let snapshot = Snapshot::open(&root, &profile).unwrap();
        assert!(read(&snapshot).is_ok());
        eprintln!(
            "view_declaration_mode={mode} cached_work={cost} exact_one_short_zero=true fresh_scope=true state_header_unchanged=true shared_diamond=true"
        );
    }
    let snapshot = Snapshot::open(&root, &profile).unwrap();
    let expected = snapshot.source_outcome(source).unwrap().unwrap();
    let native_operation =
        read_operation::Operation::begin(&snapshot.connection, &profile, Instant::now()).unwrap();
    {
        let view = source_commands::execution_view(
            &native_operation,
            &snapshot.connection,
            &profile,
            source,
        )
        .unwrap()
        .unwrap();
        assert_eq!(view.command(), &expected["command"]);
        assert_eq!(view.workflow(), &expected["workflow"]);
        assert_eq!(
            view.construction()["definition"]["record_id"],
            expected["definition_ref"]["definition_id"]
        );
        assert_eq!(
            view.authorize_construction_at_cut(&snapshot.connection, snapshot.cut),
            Ok(())
        );
        assert_eq!(
            view.authorize_construction_at_cut(&snapshot.connection, 0),
            Err(Error("CONTEXT_NOT_AT_CUT"))
        );
        let terminal = expected["committed_sequence"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap();
        assert_eq!(
            view.authorize_construction_at_cut(&snapshot.connection, terminal - 1),
            Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"))
        );
        assert_eq!(
            view.authorize_construction_at_cut(&snapshot.connection, snapshot.cut),
            Ok(())
        );
        let available = read_operation::remaining_work(&snapshot.connection);
        read_operation::step(&snapshot.connection, available).unwrap();
        assert_eq!(
            view.authorize_construction_at_cut(&snapshot.connection, snapshot.cut),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
    assert_eq!(
        native_operation.finish(&snapshot.connection, Ok(())),
        Err(Error("RESOURCE_LIMIT"))
    );
    let measure =
        read_operation::Operation::begin(&snapshot.connection, &profile, Instant::now()).unwrap();
    let expected_bounds =
        read_operation::admit_logical_bounds(&snapshot.connection, &expected).unwrap();
    measure.finish(&snapshot.connection, Ok(())).unwrap();
    let operation =
        read_operation::Operation::begin(&snapshot.connection, &profile, Instant::now()).unwrap();
    let cold = source_commands::outcome_shared(&snapshot.connection, &profile, source)
        .unwrap()
        .unwrap();
    assert_eq!(&*cold, &expected);
    assert_eq!(
        (cold.encoded_bytes().unwrap(), cold.logical_shape().unwrap()),
        expected_bounds
    );
    let before_warm = read_operation::remaining_work(&snapshot.connection);
    let warm = source_commands::outcome_shared(&snapshot.connection, &profile, source)
        .unwrap()
        .unwrap();
    assert!(std::ptr::eq(&*cold, &*warm));
    let warm_cost = before_warm - read_operation::remaining_work(&snapshot.connection);
    assert!(warm_cost > 0 && warm_cost < profile.limit("parser_work").unwrap());
    let available = read_operation::remaining_work(&snapshot.connection);
    read_operation::step(&snapshot.connection, available).unwrap();
    assert_eq!(
        source_commands::outcome_shared(&snapshot.connection, &profile, source),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        operation.finish(&snapshot.connection, Ok(())),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(state(&snapshot.connection).unwrap(), before);
    drop(snapshot);
    execution_view_authority_controls(&root, &profile, source);
    fs::remove_dir_all(root).unwrap();
}

fn execution_view_authority_controls(
    root: &std::path::Path,
    profile: &OperationalProfile,
    source: &str,
) {
    let mut store = open_owner(root, profile);
    let c = &store.connection;
    let before = state(c).unwrap();
    let head: String = c.query_row("SELECT entity_id FROM facts WHERE kind='SOURCE_COMMAND_INTENDED' ORDER BY sequence DESC LIMIT 1", [], |row| row.get(0)).unwrap();
    assert_eq!(head, source, "guard controls must target the latest SOURCE");
    source_commands::ensure_free(c, profile).unwrap();
    let sequence: i64 = c
        .query_row(
            "SELECT terminal_sequence FROM source_commands WHERE command_id=?1",
            [source],
            |row| row.get(0),
        )
        .unwrap();
    let original: Vec<u8> = c
        .query_row(
            "SELECT canonical_body FROM facts WHERE sequence=?1",
            [sequence],
            |row| row.get(0),
        )
        .unwrap();
    for mode in ["index", "duplicate", "reference", "extra"] {
        c.execute_batch("SAVEPOINT execution_view_corruption")
            .unwrap();
        match mode {
            "index" => {
                c.execute(
                    "UPDATE source_commands SET terminal_sequence=NULL WHERE command_id=?1",
                    [source],
                )
                .unwrap();
            }
            "duplicate" => {
                c.execute("INSERT INTO facts SELECT (SELECT max(sequence)+1 FROM facts),incarnation,owner_generation,entity_id,kind,canonical_body,body_digest,causal_sequence,wall_utc FROM facts WHERE sequence=?1", [sequence]).unwrap();
            }
            _ => {
                let mut body: Value = serde_json::from_slice(&original).unwrap();
                if mode == "reference" {
                    body["definition_ref"]["definition_id"] =
                        format!("definition:sha256:{}", "0".repeat(64)).into();
                } else {
                    body["unexpected"] = true.into();
                }
                let bytes = canonical(&body, profile).unwrap();
                c.execute(
                    "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                    params![sequence, bytes, identity::blob_digest(&bytes)],
                )
                .unwrap();
            }
        }
        let writes = c.total_changes();
        let operation = read_operation::Operation::begin(c, profile, Instant::now()).unwrap();
        let result = source_commands::execution_view(&operation, c, profile, source).map(|_| ());
        assert_eq!(result, Err(Error("CORRUPT_STORE")), "mode={mode}");
        assert_eq!(operation.finish(c, result), Err(Error("CORRUPT_STORE")));
        assert_eq!(
            c.total_changes(),
            writes,
            "refusal wrote SQL in mode={mode}"
        );
        let expected = if mode == "index" {
            Error("SOURCE_RECOVERY_REQUIRED")
        } else {
            Error("CORRUPT_STORE")
        };
        assert_eq!(source_commands::ensure_free(c, profile), Err(expected));
        assert_eq!(
            c.total_changes(),
            writes,
            "guard refusal wrote SQL in mode={mode}"
        );
        c.execute_batch("ROLLBACK TO execution_view_corruption; RELEASE execution_view_corruption")
            .unwrap();
        assert_eq!(state(c).unwrap(), before);
        let operation = read_operation::Operation::begin(c, profile, Instant::now()).unwrap();
        {
            let view = source_commands::execution_view(&operation, c, profile, source)
                .unwrap()
                .unwrap();
            view.authorize_construction_at_cut(c, publication::cut(c).unwrap())
                .unwrap();
        }
        operation.finish(c, Ok(())).unwrap();
        source_commands::ensure_free(c, profile).unwrap();
    }
    let operation = read_operation::Operation::begin(c, profile, Instant::now()).unwrap();
    {
        let view = source_commands::execution_view(&operation, c, profile, source)
            .unwrap()
            .unwrap();
        let construction = view.construction()["intent_id"].as_str().unwrap();
        let other: String = c
            .query_row(
                "SELECT command_id FROM source_commands WHERE command_id!=?1 LIMIT 1",
                [source],
                |row| row.get(0),
            )
            .unwrap();
        c.execute_batch("SAVEPOINT execution_view_link").unwrap();
        c.execute(
            "DELETE FROM source_construction_links WHERE source_command_id=?1",
            [&other],
        )
        .unwrap();
        c.execute(
            "UPDATE source_construction_links SET source_command_id=?2 WHERE construction_id=?1",
            params![construction, other],
        )
        .unwrap();
        let writes = c.total_changes();
        assert_eq!(
            view.authorize_construction_at_cut(c, publication::cut(c).unwrap()),
            Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"))
        );
        assert_eq!(c.total_changes(), writes);
        c.execute_batch("ROLLBACK TO execution_view_link; RELEASE execution_view_link")
            .unwrap();
        view.authorize_construction_at_cut(c, publication::cut(c).unwrap())
            .unwrap();
    }
    operation.finish(c, Ok(())).unwrap();
    assert_eq!(state(c).unwrap(), before);
    let cut = publication::cut(c).unwrap();
    let outer = read_operation::Operation::begin(c, profile, Instant::now()).unwrap();
    let nested = read_operation::Operation::begin(c, profile, Instant::now()).unwrap();
    let view = source_commands::execution_view(&nested, c, profile, source)
        .unwrap()
        .unwrap();
    outer.finish(c, Ok(())).unwrap();
    assert_eq!(
        view.authorize_construction_at_cut(c, cut),
        Err(Error("RESOURCE_LIMIT"))
    );
    let replacement = read_operation::Operation::begin(c, profile, Instant::now()).unwrap();
    let remaining = read_operation::remaining_work(c);
    assert_eq!(
        view.authorize_construction_at_cut(c, cut),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(read_operation::remaining_work(c), remaining);
    drop(view);
    drop(nested);
    replacement.check(c).unwrap();
    replacement.finish(c, Ok(())).unwrap();

    let operation = read_operation::Operation::begin(c, profile, Instant::now()).unwrap();
    {
        let view = source_commands::execution_view(&operation, c, profile, source)
            .unwrap()
            .unwrap();
        read_operation::commit_handoff(c).unwrap();
        assert_eq!(
            view.authorize_construction_at_cut(c, cut),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
    operation.finish(c, Ok(())).unwrap();

    let expiring = fixture_profile();
    assert_eq!(expiring.profile_id, profile.profile_id);
    let operation = read_operation::Operation::begin(c, &expiring, Instant::now()).unwrap();
    {
        let view = source_commands::execution_view(&operation, c, &expiring, source)
            .unwrap()
            .unwrap();
        // Reach the operation deadline on its own clock, not by host scheduling.
        read_operation::advance_clock_to_deadline_for_test(c);
        assert_eq!(
            view.authorize_construction_at_cut(c, cut),
            Err(Error("ARTIFACT_DEADLINE"))
        );
    }
    assert_eq!(operation.finish(c, Ok(())), Err(Error("ARTIFACT_DEADLINE")));
    assert_eq!(state(c).unwrap(), before);
    pending_source_fence_control(&mut store, profile, source);
}

#[test]
fn native_construction_container_bound_precedes_admitted_group_verification() {
    let (_scratch, profile, root, _) = source_meter_fixture();
    let store = open_owner(&root, &profile);
    let c = &store.connection;
    let (id, length): (String, i64) = c.query_row("SELECT intent_id,length(body) FROM constructions WHERE state='COMMITTED' ORDER BY last_sequence DESC LIMIT 1", [], |row| Ok((row.get(0)?, row.get(1)?))).unwrap();
    let length = usize::try_from(length).unwrap();
    let before = source_write_image(c);
    let writes = c.total_changes();
    let operation = read_operation::Operation::begin(c, &profile, Instant::now()).unwrap();
    let construction = constructions::read(c, &profile, &id).unwrap().unwrap();
    assert_eq!(canonical(&construction, &profile).unwrap().len(), length);
    assert!(construction["definition"].is_object());
    drop(construction);
    operation.finish(c, Ok(())).unwrap();
    let mut bounded = fixture_profile();
    bounded.limits.bytes = length - 1;
    // A fresh operation has no proof warmed under the larger containing bound.
    // Exercise the same native constructor used by every admitted group caller,
    // not a standalone model canonicalization or a projection-size refusal.
    let operation = read_operation::Operation::begin(c, &bounded, Instant::now()).unwrap();
    let result = constructions::read(c, &bounded, &id).map(|_| ());
    assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
    assert_eq!(operation.finish(c, result), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(c.total_changes(), writes);
    assert_eq!(source_write_image(c), before);
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn workflow_history_guard_verifies_native_terminal_without_presentation() {
    let (_scratch, profile, root, _) = source_meter_fixture();
    let store = open_owner(&root, &profile);
    let c = &store.connection;
    let (id, sequence): (String, i64) = c.query_row(
        "SELECT command_id,terminal_sequence FROM workflows ORDER BY intended_sequence DESC LIMIT 1",
        [], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    let original: Vec<u8> = c
        .query_row(
            "SELECT canonical_body FROM facts WHERE sequence=?1",
            [sequence],
            |row| row.get(0),
        )
        .unwrap();
    let before = source_write_image(c);
    let check = || {
        let operation = read_operation::Operation::begin(c, &profile, Instant::now()).unwrap();
        let result = workflows::ensure_free(c, &profile);
        operation.finish(c, result)
    };
    assert_eq!(check(), Ok(()));
    let operation = read_operation::Operation::begin(c, &profile, Instant::now()).unwrap();
    let budget = read_operation::remaining_work(c);
    workflows::ensure_free(c, &profile).unwrap();
    let required = budget - read_operation::remaining_work(c);
    operation.finish(c, Ok(())).unwrap();
    assert!(required > 0 && required < budget);
    for available in [required, required - 1] {
        let operation = read_operation::Operation::begin(c, &profile, Instant::now()).unwrap();
        read_operation::step(c, budget - available).unwrap();
        let writes = c.total_changes();
        let expected = if available == required {
            Ok(())
        } else {
            Err(Error("RESOURCE_LIMIT"))
        };
        let result = workflows::ensure_free(c, &profile);
        assert_eq!(result, expected);
        assert_eq!(operation.finish(c, result), expected);
        assert_eq!(c.total_changes(), writes);
        assert_eq!(source_write_image(c), before);
    }
    // Public reconstruction is still complete and separately bounded.
    let operation = read_operation::Operation::begin(c, &profile, Instant::now()).unwrap();
    let outcome = workflows::outcome(c, &profile, &id).unwrap().unwrap();
    assert!(
        outcome["tasks"]
            .as_object()
            .unwrap()
            .values()
            .all(|task| task.get("outputs").is_some())
    );
    assert!(
        outcome.get("command").is_some()
            && outcome.get("run").is_some()
            && outcome.get("plan").is_some()
    );
    operation.finish(c, Ok(())).unwrap();
    for mode in [
        "index",
        "wrong-index",
        "duplicate",
        "reference",
        "command",
        "run",
        "plan",
        "meaning",
        "extra",
    ] {
        c.execute_batch("SAVEPOINT workflow_history_corruption")
            .unwrap();
        match mode {
            "index" => {
                c.execute(
                    "UPDATE workflows SET terminal_sequence=NULL WHERE command_id=?1",
                    [&id],
                )
                .unwrap();
            }
            "wrong-index" => {
                c.execute(
                    "UPDATE workflows SET terminal_sequence=intended_sequence WHERE command_id=?1",
                    [&id],
                )
                .unwrap();
            }
            "duplicate" => {
                // Deliberate local-fixture corruption; restore the physical
                // uniqueness guard with the surrounding savepoint rollback.
                c.execute_batch("DROP INDEX workflow_completion_fact")
                    .unwrap();
                c.execute("INSERT INTO facts SELECT (SELECT max(sequence)+1 FROM facts),incarnation,owner_generation,entity_id,kind,canonical_body,body_digest,causal_sequence,wall_utc FROM facts WHERE sequence=?1", [sequence]).unwrap();
            }
            _ => {
                let mut body: Value = serde_json::from_slice(&original).unwrap();
                match mode {
                    "reference" => {
                        body["tasks"]
                            .as_object_mut()
                            .unwrap()
                            .values_mut()
                            .next()
                            .unwrap()["request_digest"] =
                            format!("sha256:{}", "0".repeat(64)).into();
                    }
                    "command" | "run" | "plan" => {
                        body[mode]["unexpected"] = true.into();
                    }
                    "meaning" => {
                        body["execution"] = "UNKNOWN".into();
                    }
                    _ => {
                        body["unexpected"] = true.into();
                    }
                }
                let bytes = canonical(&body, &profile).unwrap();
                c.execute(
                    "UPDATE facts SET canonical_body=?2,body_digest=?3 WHERE sequence=?1",
                    params![sequence, bytes, identity::blob_digest(&bytes)],
                )
                .unwrap();
            }
        }
        let writes = c.total_changes();
        let expected = if mode == "index" {
            Error("WORKFLOW_RECOVERY_REQUIRED")
        } else {
            Error("CORRUPT_STORE")
        };
        assert_eq!(check(), Err(expected), "mode={mode}");
        assert_eq!(
            c.total_changes(),
            writes,
            "guard must not write mode={mode}"
        );
        c.execute_batch(
            "ROLLBACK TO workflow_history_corruption; RELEASE workflow_history_corruption",
        )
        .unwrap();
        assert_eq!(source_write_image(c), before);
        assert_eq!(check(), Ok(()));
    }
    let operation = read_operation::Operation::begin(c, &profile, Instant::now()).unwrap();
    let budget = read_operation::remaining_work(c);
    read_operation::step(c, budget).unwrap();
    let writes = c.total_changes();
    let result = workflows::ensure_free(c, &profile);
    assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
    assert_eq!(operation.finish(c, result), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(c.total_changes(), writes);
    assert_eq!(source_write_image(c), before);
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

fn source_begin_inputs(
    store: &Store<'_>,
    profile: &OperationalProfile,
    source: &str,
) -> (Value, Value, String, String) {
    let operation =
        read_operation::Operation::begin(&store.connection, profile, Instant::now()).unwrap();
    let start = source_commands::initial(&store.connection, profile, source)
        .unwrap()
        .unwrap();
    let mut command = start["command"].clone();
    command["command_id"] = event_id("command").unwrap().into();
    let children = Value::Object(
        start["children"]
            .as_object()
            .unwrap()
            .keys()
            .map(|role| (role.clone(), Value::String(event_id("command").unwrap())))
            .collect(),
    );
    let source_id = start["source_id"].as_str().unwrap().to_owned();
    let environment = start["environment_id"].as_str().unwrap().to_owned();
    drop(start);
    operation.finish(&store.connection, Ok(())).unwrap();
    (command, children, source_id, environment)
}

fn pending_source_fence_control(store: &mut Store<'_>, profile: &OperationalProfile, source: &str) {
    let (command, children, source_id, environment) = source_begin_inputs(store, profile, source);
    // This is a real, valid pending native intent, with no worker launched.
    store
        .begin_source_command(&command, &children, &source_id, &environment)
        .unwrap();
    let before = state(&store.connection).unwrap();
    let writes = store.connection.total_changes();
    assert_eq!(
        source_commands::ensure_free(&store.connection, profile),
        Err(Error("SOURCE_RECOVERY_REQUIRED"))
    );
    let (command, children, source_id, environment) = source_begin_inputs(store, profile, source);
    assert_eq!(
        store.begin_source_command(&command, &children, &source_id, &environment),
        Err(Error("SOURCE_RECOVERY_REQUIRED"))
    );
    assert_eq!(state(&store.connection).unwrap(), before);
    assert_eq!(store.connection.total_changes(), writes);
}

fn source_write_image(c: &Connection) -> String {
    use rusqlite::types::ValueRef;
    let mut bytes = Vec::new();
    for (table, order) in [
        ("facts", "sequence"),
        ("intents", "intent_id"),
        (
            "read_projection_versions",
            "projection_name,projection_version,entity_key,valid_from",
        ),
        ("workspace_header", "singleton"),
        ("source_commands", "command_id"),
        ("source_construction_links", "construction_id"),
    ] {
        bytes.extend_from_slice(table.as_bytes());
        bytes.push(0);
        let mut query = c
            .prepare(&format!("SELECT * FROM {table} ORDER BY {order}"))
            .unwrap();
        let columns = query.column_count();
        let mut rows = query.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            for column in 0..columns {
                match row.get_ref(column).unwrap() {
                    ValueRef::Null => bytes.push(0),
                    ValueRef::Integer(value) => {
                        bytes.push(1);
                        bytes.extend_from_slice(&value.to_be_bytes());
                    }
                    ValueRef::Real(value) => {
                        bytes.push(2);
                        bytes.extend_from_slice(&value.to_bits().to_be_bytes());
                    }
                    ValueRef::Text(value) | ValueRef::Blob(value) => {
                        bytes.push(
                            if matches!(row.get_ref(column).unwrap(), ValueRef::Text(_)) {
                                3
                            } else {
                                4
                            },
                        );
                        bytes.extend_from_slice(&(value.len() as u64).to_be_bytes());
                        bytes.extend_from_slice(value);
                    }
                }
            }
            bytes.push(255);
        }
    }
    identity::blob_digest(&bytes)
}

#[test]
fn historical_metadata_and_new_write_documents_keep_distinct_bounds() {
    let profile = crate::test_profiles::fixture_profile(include_bytes!(
        "../../../profiles/candidates/prepared-python-linux.json"
    ));
    let scratch = Scratch::new("metadata-write-boundary");
    let root = scratch.path().join("workspace");
    initialize(&root, &event_id("command").unwrap(), &profile).unwrap();
    let mut store = Store::open(&root, &profile).unwrap();
    let record = flow_model::asset::AssetPayload::parse(
        "asset_key",
        &object!({"namespace":"quota","path":["historical"]}),
        profile.limits,
    )
    .unwrap()
    .record(profile.limits)
    .unwrap();
    let intent = event_id("command").unwrap();
    let owner = store.stamp();
    let receipt = store
        .register_asset_record(&owner, &intent, &record)
        .unwrap();
    let birth = receipt["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let (kind, entity, raw): (String, String, Vec<u8>) = store
        .connection
        .query_row(
            "SELECT kind,entity_id,canonical_body FROM facts WHERE sequence=?1",
            [birth],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    let fact_body: Value = serde_json::from_slice(&raw).unwrap();
    let before = source_write_image(&store.connection);
    let records = |c: &Connection| {
        c.prepare("SELECT record_id,canonical_body FROM records ORDER BY record_id")
            .unwrap()
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    let original_records = records(&store.connection);
    let mut bounded = profile.clone();
    bounded.payload["limits"]["transaction_batch_bytes"] = "1".into();
    let operation =
        read_operation::Operation::begin(&store.connection, &bounded, Instant::now()).unwrap();
    let writes = store.connection.total_changes();
    assert_eq!(
        *context_records::read(
            &store.connection,
            &bounded,
            &owner,
            birth,
            record["record_id"].as_str().unwrap(),
            context_records::Kind::Asset("asset_key")
        )
        .unwrap(),
        record
    );
    assert_eq!(
        file_outputs::read_fact(&store.connection, &bounded, birth, &kind, &entity).unwrap(),
        fact_body
    );
    // Equal immutable content is authenticated history, not another record write.
    assert!(
        !insert_record(
            &store.connection,
            record["record_id"].as_str().unwrap(),
            "asset_key",
            &record["payload"],
            birth + 1,
            &bounded
        )
        .unwrap()
    );
    let request = context_request_digest(
        "register_asset_record",
        record["record_id"].as_str().unwrap(),
        &bounded,
    )
    .unwrap();
    assert_eq!(
        lookup_registration_receipt(
            &store.connection,
            &intent,
            Ok(request),
            "register_asset_record",
            birth,
            &bounded
        )
        .unwrap(),
        receipt
    );
    operation.finish(&store.connection, Ok(())).unwrap();
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(source_write_image(&store.connection), before);
    assert_eq!(records(&store.connection), original_records);

    let next_record = flow_model::asset::AssetPayload::parse(
        "asset_key",
        &object!({"namespace":"quota","path":["new"]}),
        profile.limits,
    )
    .unwrap()
    .record(profile.limits)
    .unwrap();
    let next_intent = event_id("command").unwrap();
    for boundary in ["record", "fact", "projection", "receipt"] {
        let writes = store.connection.total_changes();
        let result = match boundary {
            "record" => insert_record(&store.connection, next_record["record_id"].as_str().unwrap(), "asset_key", &next_record["payload"], birth + 1, &bounded).map(|_| ()),
            "fact" => fact(&store.connection, birth + 1, &owner, &next_intent, "ASSET_RECORD_REGISTERED", &fact_body, &bounded),
            "projection" => projection(&store.connection, &intent, birth + 1, &fact_body, &bounded),
            _ => prepare_receipt(&store.connection, Intent { id: &next_intent, operation: "register_asset_record", request_digest: "sha256:0000000000000000000000000000000000000000000000000000000000000000" }, &owner.incarnation, birth + 1, &receipt, &bounded).map(drop),
        };
        assert_eq!(result, Err(Error("RESOURCE_LIMIT")), "boundary={boundary}");
        assert_eq!(
            store.connection.total_changes(),
            writes,
            "boundary={boundary}"
        );
        assert_eq!(source_write_image(&store.connection), before);
        assert_eq!(records(&store.connection), original_records);
    }
    let payload_bytes = canonical(&next_record["payload"], &profile).unwrap();
    for (metadata, batch, succeeds) in [
        (profile.limits.bytes, payload_bytes.len(), true),
        (profile.limits.bytes, payload_bytes.len() - 1, false),
        (
            payload_bytes.len(),
            profile.limit("transaction_batch_bytes").unwrap(),
            true,
        ),
        (
            payload_bytes.len() - 1,
            profile.limit("transaction_batch_bytes").unwrap(),
            false,
        ),
    ] {
        bounded.limits.bytes = metadata;
        bounded.payload["limits"]["transaction_batch_bytes"] = batch.to_string().into();
        store
            .connection
            .execute_batch("SAVEPOINT quota_new_record")
            .unwrap();
        let writes = store.connection.total_changes();
        let result = insert_record(
            &store.connection,
            next_record["record_id"].as_str().unwrap(),
            "asset_key",
            &next_record["payload"],
            birth + 1,
            &bounded,
        );
        if succeeds {
            assert_eq!(result, Ok(true));
            let stored: Vec<u8> = store
                .connection
                .query_row(
                    "SELECT canonical_body FROM records WHERE record_id=?1",
                    [next_record["record_id"].as_str().unwrap()],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(stored, payload_bytes);
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(store.connection.total_changes(), writes);
        }
        store
            .connection
            .execute_batch("ROLLBACK TO quota_new_record; RELEASE quota_new_record")
            .unwrap();
        assert_eq!(source_write_image(&store.connection), before);
        assert_eq!(records(&store.connection), original_records);
    }
    bounded.payload["limits"]["transaction_batch_bytes"] = "1".into();
    // A cold actual fact read honors its metadata bound even when its write
    // quota is only one byte. This does not claim full context admission at it.
    for maximum in [raw.len(), raw.len() - 1] {
        bounded.limits.bytes = maximum;
        let operation =
            read_operation::Operation::begin(&store.connection, &bounded, Instant::now()).unwrap();
        let result = file_outputs::read_fact(&store.connection, &bounded, birth, &kind, &entity);
        if maximum == raw.len() {
            assert_eq!(result, Ok(fact_body.clone()));
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        let expected_finish = if maximum == raw.len() {
            Ok(())
        } else {
            Err(Error("RESOURCE_LIMIT"))
        };
        assert_eq!(
            operation.finish(&store.connection, result.map(|_| ())),
            expected_finish
        );
        assert_eq!(source_write_image(&store.connection), before);
        assert_eq!(records(&store.connection), original_records);
    }
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn construction_authorization_scalar_proof_keeps_cut_link_and_operation_checks() {
    let (_scratch, profile, root, manifest) = source_meter_fixture();
    let source = manifest["request"]["source_command_id"].as_str().unwrap();
    let mut store = open_owner(&root, &profile);
    let (construction, birth): (String, i64) = store.connection.query_row(
        "SELECT construction_id,intended_sequence FROM source_construction_links WHERE source_command_id=?1",
        [source], |row| Ok((row.get(0)?, row.get(1)?))).unwrap();
    let terminal: i64 = store
        .connection
        .query_row(
            "SELECT terminal_sequence FROM source_commands WHERE command_id=?1",
            [source],
            |row| row.get(0),
        )
        .unwrap();
    let cut = publication::cut(&store.connection).unwrap();
    let before = source_write_image(&store.connection);
    let writes = store.connection.total_changes();
    let operation =
        read_operation::Operation::begin(&store.connection, &profile, Instant::now()).unwrap();
    for _ in 0..2 {
        assert_eq!(
            source_commands::authorized_construction(
                &store.connection,
                &profile,
                &construction,
                cut
            ),
            Ok(())
        );
        assert_eq!(
            source_commands::authorized_construction(
                &store.connection,
                &profile,
                &construction,
                terminal - 1
            ),
            Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"))
        );
        assert_eq!(
            source_commands::authorized_construction(
                &store.connection,
                &profile,
                &construction,
                birth - 1
            ),
            Err(Error("CONTEXT_NOT_AT_CUT"))
        );
        assert_eq!(
            source_commands::authorized_construction(
                &store.connection,
                &profile,
                &event_id("command").unwrap(),
                cut
            ),
            Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"))
        );
    }
    assert_eq!(store.connection.total_changes(), writes);
    store
        .connection
        .execute_batch("SAVEPOINT authorization_link_damage")
        .unwrap();
    store.connection.execute("UPDATE source_construction_links SET intended_sequence=intended_sequence+1 WHERE construction_id=?1", [&construction]).unwrap();
    let writes = store.connection.total_changes();
    assert_eq!(
        source_commands::authorized_construction(&store.connection, &profile, &construction, cut),
        Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"))
    );
    assert_eq!(store.connection.total_changes(), writes);
    store
        .connection
        .execute_batch("ROLLBACK TO authorization_link_damage; RELEASE authorization_link_damage")
        .unwrap();
    assert_eq!(
        source_commands::authorized_construction(&store.connection, &profile, &construction, cut),
        Ok(())
    );
    let remaining = read_operation::remaining_work(&store.connection);
    read_operation::step(&store.connection, remaining).unwrap();
    let writes = store.connection.total_changes();
    assert_eq!(
        source_commands::authorized_construction(&store.connection, &profile, &construction, cut),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        operation.finish(&store.connection, Ok(())),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(source_write_image(&store.connection), before);
    // A fresh standalone call owns a new finite operation and authenticates the
    // terminal again; a prior scalar memo cannot hide fresh terminal corruption.
    store
        .connection
        .execute_batch("SAVEPOINT authorization_terminal_damage")
        .unwrap();
    store
        .connection
        .execute(
            "UPDATE facts SET body_digest=?2 WHERE sequence=?1",
            params![terminal, format!("sha256:{}", "0".repeat(64))],
        )
        .unwrap();
    let writes = store.connection.total_changes();
    assert_eq!(
        source_commands::authorized_construction(&store.connection, &profile, &construction, cut),
        Err(Error("CORRUPT_STORE"))
    );
    assert_eq!(store.connection.total_changes(), writes);
    store
        .connection
        .execute_batch(
            "ROLLBACK TO authorization_terminal_damage; RELEASE authorization_terminal_damage",
        )
        .unwrap();
    assert_eq!(
        source_commands::authorized_construction(&store.connection, &profile, &construction, cut),
        Ok(())
    );
    assert_eq!(source_write_image(&store.connection), before);

    let expiring = fixture_profile();
    let operation =
        read_operation::Operation::begin(&store.connection, &expiring, Instant::now()).unwrap();
    assert_eq!(
        source_commands::authorized_construction(&store.connection, &profile, &construction, cut),
        Ok(())
    );
    // The warmed scalar proof must still observe the outer operation deadline.
    read_operation::advance_clock_to_deadline_for_test(&store.connection);
    assert_eq!(
        source_commands::authorized_construction(&store.connection, &profile, &construction, cut),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(
        operation.finish(&store.connection, Ok(())),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(source_write_image(&store.connection), before);
    let (command, children, source_id, environment) = source_begin_inputs(&store, &profile, source);
    store
        .begin_source_command(&command, &children, &source_id, &environment)
        .unwrap();
    let before_pending = source_write_image(&store.connection);
    let writes = store.connection.total_changes();
    let operation =
        read_operation::Operation::begin(&store.connection, &profile, Instant::now()).unwrap();
    for _ in 0..2 {
        assert_eq!(
            source_commands::authorized_construction(
                &store.connection,
                &profile,
                children["construction"].as_str().unwrap(),
                publication::cut(&store.connection).unwrap()
            ),
            Err(Error("SOURCE_COMMAND_INCOMPLETE"))
        );
    }
    operation.finish(&store.connection, Ok(())).unwrap();
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(source_write_image(&store.connection), before_pending);
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn source_finish_historical_owner_refusal_preserves_passive_replay_and_sql_state() {
    let (_scratch, profile, root, manifest) = source_meter_fixture();
    let source = manifest["request"]["source_command_id"].as_str().unwrap();
    // Establish the expected complete public result through an independent
    // passive reader, not another call to the writer's finalization entry point.
    let snapshot = Snapshot::open(&root, &profile).unwrap();
    let expected = snapshot.source_outcome(source).unwrap().unwrap();
    let command = expected["command"].clone();
    assert_eq!(
        snapshot.replay_source_command(&command).unwrap(),
        Some(expected.clone())
    );
    drop(snapshot);
    let mut store = open_owner(&root, &profile);
    let source_generation: String = store.connection.query_row(
        "SELECT json_extract(CAST(receipt_body AS TEXT),'$.owner_generation') FROM intents WHERE intent_id=?1",
        [source], |row| row.get(0),
    ).unwrap();
    assert!(source_generation.parse::<i64>().unwrap() < store.stamp.generation);
    assert_eq!(stamp(&store.connection).unwrap(), store.stamp);
    let original_owner_start = store.owner_started;
    let before = source_write_image(&store.connection);
    let writes = store.connection.total_changes();
    let operation =
        read_operation::Operation::begin(&store.connection, &profile, Instant::now()).unwrap();
    let budget = read_operation::remaining_work(&store.connection);
    assert_eq!(
        store.finish_source_command(source),
        Err(Error("STALE_OWNER"))
    );
    let required = budget - read_operation::remaining_work(&store.connection);
    operation.finish(&store.connection, Ok(())).unwrap();
    assert!(required > 0 && required < budget);
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(source_write_image(&store.connection), before);
    for available in [required, required - 1, 0] {
        // Each operation is cold: no proof warmed by the measuring call survives.
        let operation =
            read_operation::Operation::begin(&store.connection, &profile, Instant::now()).unwrap();
        let budget = read_operation::remaining_work(&store.connection);
        read_operation::step(&store.connection, budget - available).unwrap();
        let result = store.finish_source_command(source);
        if available == required {
            assert_eq!(result, Err(Error("STALE_OWNER")));
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        let finished = operation.finish(&store.connection, result);
        assert_eq!(
            finished,
            Err(Error(if available == required {
                "STALE_OWNER"
            } else {
                "RESOURCE_LIMIT"
            }))
        );
        if available != required {
            assert_eq!(finished, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(store.connection.total_changes(), writes);
        assert_eq!(source_write_image(&store.connection), before);
    }
    let mut expiring = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    expiring.payload["limits"]["reader_lifetime_ms"] = "200".into();
    let operation =
        read_operation::Operation::begin(&store.connection, &expiring, Instant::now()).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(250));
    let result = store.finish_source_command(source);
    assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")));
    assert_eq!(
        operation.finish(&store.connection, result),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(source_write_image(&store.connection), before);
    let stamp = store.stamp.clone();
    store.stamp.generation += 1;
    assert_eq!(
        store.finish_source_command(source),
        Err(Error("STALE_OWNER"))
    );
    store.stamp = stamp;
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(source_write_image(&store.connection), before);
    assert_eq!(
        store.finish_source_command(&event_id("command").unwrap()),
        Err(Error("SOURCE_COMMAND_NOT_FOUND"))
    );
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(source_write_image(&store.connection), before);
    assert_eq!(
        store.finish_source_command(source),
        Err(Error("STALE_OWNER"))
    );
    assert_eq!(store.connection.total_changes(), writes);
    assert_eq!(source_write_image(&store.connection), before);
    assert_eq!(store.owner_started, original_owner_start);
    drop(store);
    let snapshot = Snapshot::open(&root, &profile).unwrap();
    assert_eq!(
        snapshot.replay_source_command(&command).unwrap(),
        Some(expected)
    );
    assert_eq!(source_write_image(&snapshot.connection), before);
    drop(snapshot);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn source_begin_preflights_before_handoff_and_rolls_back_actual_write_failures() {
    let (_scratch, profile, root, manifest) = source_meter_fixture();
    let source = manifest["request"]["source_command_id"].as_str().unwrap();
    let mut store = open_owner(&root, &profile);
    let (command, children, source_id, environment) = source_begin_inputs(&store, &profile, source);
    let before = source_write_image(&store.connection);
    source_commands::arm_begin_preparation_probe();
    assert_eq!(
        store.begin_source_command(&command, &children, &source_id, &environment),
        Err(Error("SOURCE_BEGIN_PREPARATION_PROBE"))
    );
    let remaining = source_commands::take_begin_preparation_remaining().unwrap();
    let required = profile.limit("parser_work").unwrap() - remaining;
    assert!(required > 0 && remaining > 0);
    assert_eq!(source_write_image(&store.connection), before);
    for available in [required - 1, 0] {
        let operation =
            read_operation::Operation::begin(&store.connection, &profile, Instant::now()).unwrap();
        let budget = read_operation::remaining_work(&store.connection);
        read_operation::step(&store.connection, budget - available).unwrap();
        let result = store.begin_source_command(&command, &children, &source_id, &environment);
        assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        assert_eq!(
            operation.finish(&store.connection, result),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(source_write_image(&store.connection), before);
    }
    let expiring = fixture_profile();
    let operation =
        read_operation::Operation::begin(&store.connection, &expiring, Instant::now()).unwrap();
    // The reader expires exactly at the prepared boundary, after every
    // preflight debit, independent of how long preparation took.
    source_commands::expire_reader_at_begin_preparation();
    let result = store.begin_source_command(&command, &children, &source_id, &environment);
    assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")));
    assert_eq!(
        operation.finish(&store.connection, result),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert!(
        source_commands::take_begin_preparation_remaining().is_some(),
        "deadline control must reach the prepared boundary"
    );
    assert_eq!(source_write_image(&store.connection), before);
    let mut collision = command.clone();
    collision["command_id"] = store
        .connection
        .query_row("SELECT command_id FROM workflow_tasks LIMIT 1", [], |row| {
            row.get::<_, String>(0)
        })
        .unwrap()
        .into();
    assert_eq!(
        store.begin_source_command(&collision, &children, &source_id, &environment),
        Err(Error("INTENT_COLLISION"))
    );
    assert_eq!(source_write_image(&store.connection), before);
    let mut child_collision = children.clone();
    child_collision["workflow"] = collision["command_id"].clone();
    assert_eq!(
        store.begin_source_command(&command, &child_collision, &source_id, &environment),
        Err(Error("INTENT_COLLISION"))
    );
    assert_eq!(source_write_image(&store.connection), before);
    for (field, domain) in [
        ("workspace", "workspace"),
        ("expected_incarnation", "incarnation"),
    ] {
        let mut wrong = command.clone();
        wrong[field] = event_id(domain).unwrap().into();
        assert_eq!(
            store.begin_source_command(&wrong, &children, &source_id, &environment),
            Err(Error("STALE_OWNER"))
        );
        assert_eq!(source_write_image(&store.connection), before);
    }
    let original_stamp = store.stamp.clone();
    store.stamp.generation += 1;
    assert_eq!(
        store.begin_source_command(&command, &children, &source_id, &environment),
        Err(Error("STALE_OWNER"))
    );
    store.stamp = original_stamp;
    assert_eq!(source_write_image(&store.connection), before);
    for table in ["intents", "source_commands", "source_construction_links"] {
        store.connection.execute_batch(&format!("CREATE TEMP TRIGGER source_begin_fail BEFORE INSERT ON {table} BEGIN SELECT RAISE(ABORT,'source begin write failure'); END")).unwrap();
        assert_eq!(
            store.begin_source_command(&command, &children, &source_id, &environment),
            Err(Error("STORAGE_IO")),
            "table={table}"
        );
        store
            .connection
            .execute_batch("DROP TRIGGER source_begin_fail")
            .unwrap();
        assert_eq!(
            source_write_image(&store.connection),
            before,
            "table={table}"
        );
    }
    let operation =
        read_operation::Operation::begin(&store.connection, &profile, Instant::now()).unwrap();
    let budget = read_operation::remaining_work(&store.connection);
    read_operation::step(&store.connection, budget - required).unwrap();
    let result = store.begin_source_command(&command, &children, &source_id, &environment);
    assert_eq!(result, Ok(()));
    assert_eq!(read_operation::remaining_work(&store.connection), 0);
    assert_eq!(
        operation.check(&store.connection),
        Err(Error("RESOURCE_LIMIT"))
    );
    operation.finish(&store.connection, result).unwrap();
    let id = command["command_id"].as_str().unwrap();
    let persisted: Vec<u8> = store
        .connection
        .query_row(
            "SELECT receipt_body FROM intents WHERE intent_id=?1",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    let fact: Vec<u8> = store.connection.query_row("SELECT canonical_body FROM facts WHERE kind='SOURCE_COMMAND_INTENDED' AND entity_id=?1", [id], |row| row.get(0)).unwrap();
    let projection: Vec<u8> = store
        .connection
        .query_row(
            "SELECT body FROM read_projection_versions WHERE entity_key=?1 AND valid_to IS NULL",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(persisted, fact);
    assert_eq!(projection, fact);
    let body: Value = serde_json::from_slice(&fact).unwrap();
    assert_eq!(body["command"], command);
    let workspace: Vec<u8> = store.connection.query_row("SELECT body FROM read_projection_versions WHERE entity_key='workspace' AND valid_to IS NULL", [], |row| row.get(0)).unwrap();
    let required_bytes = 3 * fact.len() + workspace.len();
    assert!(required_bytes <= profile.limit("transaction_batch_bytes").unwrap());
    let sequence = body["committed_sequence"]
        .as_str()
        .unwrap()
        .parse::<i64>()
        .unwrap();
    let before_quota = source_write_image(&store.connection);
    for (bytes, events, expected) in [
        (required_bytes, 1, Ok(())),
        (required_bytes - 1, 1, Err(Error("RESOURCE_LIMIT"))),
        (required_bytes, 0, Err(Error("RESOURCE_LIMIT"))),
    ] {
        let mut bounded = fixture_profile();
        bounded.payload["limits"]["transaction_batch_bytes"] = bytes.to_string().into();
        bounded.payload["limits"]["transaction_batch_events"] = events.to_string().into();
        // Isolate the actual append quota gate; this is not a warmed-proof or
        // end-to-end claim under smaller historical-read admission limits.
        assert_eq!(
            source_commands::append_preflight_for_test(
                &store.connection,
                &bounded,
                &body,
                sequence
            ),
            expected
        );
        assert_eq!(source_write_image(&store.connection), before_quota);
    }
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn source_begin_checks_original_owner_deadline_after_preparation() {
    let (_scratch, profile, root, manifest) = source_meter_fixture();
    let source = manifest["request"]["source_command_id"].as_str().unwrap();
    let mut store = open_owner(&root, &profile);
    let (command, children, source_id, environment) = source_begin_inputs(&store, &profile, source);
    let before = source_write_image(&store.connection);
    // Measure the owner bound from the end of fixture setup, which a loaded
    // host can stretch arbitrarily; the owner still starts before the reader.
    store.owner_started = Instant::now();
    let original_start = store.owner_started;
    // Separate owner and reader start times without changing the owner
    // deadline. The reader starts well after the owner, so a begin that
    // measured the owner bound from the reader start would not refuse here.
    // The fixture reader lifetime outlives the owner deadline, so the refusal
    // below can only come from the original owner bound. The 2 s lead keeps
    // the opening owner check before the deadline on a loaded host; the
    // prepared boundary itself always waits past it.
    // This fixture never retries after owner expiry.
    let owner_deadline = original_start
        + std::time::Duration::from_millis(profile.limit("invocation_deadline_ms").unwrap() as u64);
    let reader_lifetime =
        std::time::Duration::from_millis(profile.limit("reader_lifetime_ms").unwrap() as u64);
    let reader_start = owner_deadline
        .checked_sub(std::time::Duration::from_secs(2))
        .unwrap();
    assert!(reader_start + reader_lifetime > owner_deadline + std::time::Duration::from_secs(60));
    std::thread::sleep(reader_start.saturating_duration_since(Instant::now()));
    let operation =
        read_operation::Operation::begin(&store.connection, &profile, Instant::now()).unwrap();
    let delay = owner_deadline.saturating_duration_since(Instant::now())
        + std::time::Duration::from_millis(50);
    source_commands::delay_begin_preparation(delay);
    let result = store.begin_source_command(&command, &children, &source_id, &environment);
    assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")));
    assert!(source_commands::take_begin_preparation_remaining().is_some());
    assert_eq!(store.owner_started, original_start);
    assert_eq!(
        operation.check(&store.connection),
        Ok(()),
        "reader must still be valid at owner refusal"
    );
    assert_eq!(
        operation.finish(&store.connection, result),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(source_write_image(&store.connection), before);
    drop(store);
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn public_view_request_envelope_is_admitted_before_registry_work() {
    let profile = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    let scratch = Scratch::new("view-envelope");
    let root = scratch.path().join("workspace");
    initialize(
        &root,
        "command:r128:0000000000000000000000000000d710",
        &profile,
    )
    .unwrap();
    // Escaped opaque text exercises encoded-envelope size independently of its
    // decoded string size; expressions remain uninterpreted metadata.
    let input = json!({"key":{"namespace":"demo","path":["x".repeat(500)]},"scope":{"name":["local"],"account_scope":"local","resource_scope":"local"},"input_binding_ids":[],"expression":"\0".repeat(200)});
    let size = identity::canonical(&input, profile.limits).unwrap().len();
    let mut exact = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    exact.limits.bytes = size;
    let mut short = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/prepared-python-linux.json"),
        true,
    )
    .unwrap();
    short.limits.bytes = size - 1;
    let before;
    {
        let mut snapshot = Snapshot::open(&root, &profile).unwrap();
        before = state(&snapshot.connection).unwrap();
        snapshot.profile = &exact;
        assert!(
            snapshot
                .view_asset_proposal("command:r128:0000000000000000000000000000d711", &input)
                .is_ok()
        );
    }
    {
        let mut snapshot = Snapshot::open(&root, &profile).unwrap();
        snapshot.profile = &short;
        // Every request field individually fits; only the complete envelope is over.
        for field in input.as_object().unwrap().values() {
            assert!(identity::canonical(field, short.limits).is_ok());
        }
        assert!(matches!(
            snapshot.view_asset_proposal("command:r128:0000000000000000000000000000d711", &input),
            Err(Error("RESOURCE_LIMIT"))
        ));
        assert_eq!(state(&snapshot.connection).unwrap(), before);
    }
    fs::remove_dir_all(root).unwrap();
}
