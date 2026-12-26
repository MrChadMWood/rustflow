//! Genuine store contracts/permissions/completions with controller-synthetic
//! process and SDK observations. Not evidence of actual Python worker execution.
use super::*;
use crate::test_scratch::Scratch;
use flow_model::{
    capture_policy,
    environment::Selection,
    execution_policy,
    source::CapturedSource,
    worker::{self, Binding, Sender},
};
use std::{fs, time::Instant};

fn event(kind: &str, n: usize) -> String {
    format!("{kind}:r128:{n:032x}")
}
fn record(kind: &str, payload: Value, p: &OperationalProfile) -> Value {
    object!({"schema_version":1,"record_type":kind,"record_id":identity::content_id(kind,&payload,p.limits).unwrap(),"payload":payload})
}
fn asset_record(
    store: &mut Store<'_>,
    owner: &OwnerStamp,
    n: usize,
    kind: &str,
    payload: Value,
) -> String {
    let record = flow_model::asset::AssetPayload::parse(kind, &payload, store.profile.limits)
        .unwrap()
        .record(store.profile.limits)
        .unwrap();
    store
        .register_asset_record(owner, &event("command", n), &record)
        .unwrap();
    record["record_id"].as_str().unwrap().to_owned()
}
pub(super) fn completion(binding: &Binding, value: Value, p: &OperationalProfile) -> Value {
    object!({"major":1,"minor":0,"type":"COMPLETION_PROPOSED","channel_id":binding.channel_id,"incarnation":binding.incarnation,
        "owner_generation":binding.owner_generation.to_string(),"run_id":binding.run_id,"attempt_id":binding.attempt_id,
        "segment_id":binding.segment_id,"task_path":binding.task_path,"message_id":worker::message_id(&binding.channel_id,Sender::Worker,1,p.limits).unwrap(),"sequence":"1",
        "payload":{"tag":"map","entries":{"outcome":{"tag":"text","value":"SUCCEEDED"},
            "output_slots":{"tag":"list","items":[{"tag":"map","entries":{"output_name":{"tag":"text","value":"result"},
                "presence":{"tag":"text","value":"PRESENT"},"codec":{"tag":"text","value":"json"},"codec_version":{"tag":"text","value":"1"},"schema_id":{"tag":"null"},"value":value}}]},
            "effect_intent_ids":{"tag":"list","items":[]},"diagnostic_id":{"tag":"null"}}}})
}

fn admission_projection_controls(store: &Store<'_>, id: &str, terminal: bool) {
    let before = state(&store.connection).unwrap();
    let sequence: i64 = store
        .connection
        .query_row(
            "SELECT committed_sequence FROM runtime_admissions WHERE command_id=?1",
            [id],
            |row| row.get(0),
        )
        .unwrap();
    for damage in [
        "premature_end",
        "missing",
        "joint_end",
        "overlap",
        "independent_overlap",
        "shared_record",
        "substituted_scope",
    ] {
        let mut admission: Value = serde_json::from_slice(
            &store
                .connection
                .query_row(
                    "SELECT body FROM runtime_admissions WHERE command_id=?1",
                    [id],
                    |row| row.get::<_, Vec<u8>>(0),
                )
                .unwrap(),
        )
        .unwrap();
        let operation = if damage == "substituted_scope" {
            let operation =
                read_operation::Operation::begin(&store.connection, store.profile, Instant::now())
                    .unwrap();
            workflows::initial(
                &store.connection,
                store.profile,
                admission["command"]["arguments"]["workflow_id"]
                    .as_str()
                    .unwrap(),
            )
            .unwrap()
            .unwrap();
            Some(operation)
        } else {
            None
        };
        store
            .connection
            .execute_batch("SAVEPOINT admission_projection_control")
            .unwrap();
        match damage {
            "shared_record" => {
                store
                    .connection
                    .execute(
                        "UPDATE records SET body_digest=?2 WHERE record_id=?1",
                        params![
                            admission["context"]["workflow_scope"]["plan"]["record_id"].as_str(),
                            format!("sha256:{}", "0".repeat(64))
                        ],
                    )
                    .unwrap();
            }
            "substituted_scope" => {
                admission["context"]["workflow_scope"]["plan"]["payload"]["units"][0]["reason_code"] =
                    "SUBSTITUTED".into();
                let bytes = canonical(&admission, store.profile).unwrap();
                store
                    .connection
                    .execute(
                        "UPDATE runtime_admissions SET body=?2,body_digest=?3 WHERE command_id=?1",
                        params![id, bytes, identity::blob_digest(&bytes)],
                    )
                    .unwrap();
            }
            "independent_overlap" => {
                store.connection.execute(
                    "INSERT INTO read_projection_versions SELECT projection_name,projection_version,entity_key,valid_from-1,valid_from+1,tombstone,body,body_digest FROM read_projection_versions WHERE entity_key=?1 AND valid_from=?2",
                    params![id, sequence]).unwrap();
            }
            "missing" => {
                store.connection.execute(
                "DELETE FROM read_projection_versions WHERE entity_key=?1 AND valid_from=?2",
                params![id, sequence]).unwrap();
            }
            "joint_end" if terminal => {
                store.connection.execute(
                    "UPDATE runtime_admissions SET terminal_sequence=committed_sequence+1 WHERE command_id=?1", [id]).unwrap();
                store.connection.execute(
                    "UPDATE read_projection_versions SET valid_to=?2+1 WHERE entity_key=?1 AND valid_from=?2",
                    params![id, sequence]).unwrap();
            }
            "overlap" if terminal => {
                store.connection.execute(
                "UPDATE read_projection_versions SET valid_to=(SELECT terminal_sequence+1 FROM runtime_admissions WHERE command_id=?1) WHERE entity_key=?1 AND valid_from=?2",
                params![id, sequence]).unwrap();
            }
            _ => {
                store.connection.execute(
                "UPDATE read_projection_versions SET valid_to=?2+1 WHERE entity_key=?1 AND valid_from=?2",
                params![id, sequence]).unwrap();
            }
        }
        assert!(
            matches!(
                runtime_admissions::load(&store.connection, store.profile, id),
                Err(Error("CORRUPT_STORE"))
            ),
            "{damage} terminal={terminal}"
        );
        store
            .connection
            .execute_batch(
                "ROLLBACK TO admission_projection_control; RELEASE admission_projection_control",
            )
            .unwrap();
        if let Some(operation) = operation {
            operation.finish(&store.connection, Ok(())).unwrap();
        }
        assert_eq!(state(&store.connection).unwrap(), before);
        assert!(
            runtime_admissions::load(&store.connection, store.profile, id)
                .unwrap()
                .is_some()
        );
    }
}

// Portable syntax only; these IDs do not claim registration or group admission.
fn seed_only_predecessor_groups() -> Value {
    object!({"state":{
        "axis_binding_id":format!("partition_time_axis:sha256:{}", "a".repeat(64)),
        "mapping_relation_id":format!("partition_mapping:sha256:{}", "b".repeat(64)),
        "grain":"DAY","start_local_seconds":"0","end_local_seconds":"86400","lag_grains":"1",
        "state_tasks":["down"],"state_output_name":"result","predecessor_input_name":"previous"
    }})
}

fn input_verification_controls(
    store: &Store<'_>,
    command: &Value,
    definition: &Value,
    expected: &Value,
) {
    let p = store.profile;
    let task = flow_model::task_context::select_task(
        definition,
        command["arguments"]["task_path"].as_str().unwrap(),
        p.limits,
    )
    .unwrap();
    let cut = state(&store.connection).unwrap()["last_sequence"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let check = |proof: &Value| {
        data_inputs::verify_materialized(
            &store.connection,
            p,
            command,
            definition,
            task,
            cut,
            None,
            proof,
        )
    };
    let observed_source = object!({
        "producer_command_id":expected["x"]["producer_command_id"],
        "task_path":expected["x"]["producer_task_path"],
        "output_name":expected["x"]["producer_output_name"],
        "result_id":expected["x"]["result_id"]
    });
    let inspect = |proof: &Value, source: Option<&Value>| {
        data_inputs::inspect_provenance(
            &store.connection,
            p,
            command,
            definition,
            task,
            cut,
            proof,
            source,
        )
    };
    let operation = read_operation::Operation::begin(&store.connection, p, Instant::now()).unwrap();
    let start = read_operation::remaining_work(&store.connection);
    let verified = check(expected).unwrap();
    let cost = start - read_operation::remaining_work(&store.connection);
    operation.finish(&store.connection, Ok(())).unwrap();
    let operation = read_operation::Operation::begin(&store.connection, p, Instant::now()).unwrap();
    let owned =
        data_inputs::materialize(&store.connection, p, command, definition, task, cut, None)
            .unwrap();
    operation.finish(&store.connection, Ok(())).unwrap();
    assert_eq!(owned.provenance, *expected);
    assert_eq!(owned.bindings, verified.bindings);
    assert_eq!(owned.runtime_context, verified.runtime_context);
    let before = state(&store.connection).unwrap();
    let writes = store.connection.total_changes();
    for source in [None, Some(&observed_source)] {
        let operation =
            read_operation::Operation::begin(&store.connection, p, Instant::now()).unwrap();
        let initial = read_operation::remaining_work(&store.connection);
        let result = inspect(expected, source).unwrap();
        let cost = initial - read_operation::remaining_work(&store.connection);
        if source.is_none() {
            assert_eq!(result, object!({}));
        } else {
            let matching = expected
                .as_object()
                .unwrap()
                .iter()
                .filter(|(_, proof)| {
                    proof["producer_command_id"] == observed_source["producer_command_id"]
                        && proof["producer_task_path"] == observed_source["task_path"]
                        && proof["producer_output_name"] == observed_source["output_name"]
                        && proof["result_id"] == observed_source["result_id"]
                })
                .map(|(name, proof)| (name.clone(), proof.clone()))
                .collect::<serde_json::Map<_, _>>();
            assert_eq!(result, Value::Object(matching));
        }
        operation.finish(&store.connection, Ok(())).unwrap();
        for allowance in [0, cost - 1, cost] {
            let operation =
                read_operation::Operation::begin(&store.connection, p, Instant::now()).unwrap();
            read_operation::step(&store.connection, initial - allowance).unwrap();
            let checked = operation.finish(&store.connection, inspect(expected, source));
            if allowance == cost {
                assert_eq!(checked.unwrap(), result);
            } else {
                assert_eq!(checked, Err(Error("RESOURCE_LIMIT")));
            }
        }
    }
    for allowed in [cost, cost - 1, 0] {
        let operation =
            read_operation::Operation::begin(&store.connection, p, Instant::now()).unwrap();
        read_operation::step(&store.connection, start - allowed).unwrap();
        let result = operation.finish(&store.connection, check(expected));
        if allowed == cost {
            assert!(result.is_ok());
        } else {
            assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
        }
        assert_eq!(state(&store.connection).unwrap(), before);
        assert_eq!(store.connection.total_changes(), writes);
    }
    let mut damages = vec![Value::Null, object!({})];
    let mut missing_binding = expected.clone();
    missing_binding.as_object_mut().unwrap().remove("y");
    damages.push(missing_binding);
    for invalid in [Value::Null, Value::Bool(false), object!([])] {
        let mut malformed_binding = expected.clone();
        malformed_binding["y"] = invalid;
        damages.push(malformed_binding);
    }
    let mut extra = expected.clone();
    extra["extra"] = expected["x"].clone();
    damages.push(extra);
    for field in expected["y"].as_object().unwrap().keys() {
        let mut missing = expected.clone();
        missing["y"].as_object_mut().unwrap().remove(field);
        damages.push(missing);
        let mut null = expected.clone();
        null["y"][field] = Value::Null;
        damages.push(null);
        if expected["x"]
            .get(field)
            .is_some_and(|value| Some(value) != expected["y"].get(field))
        {
            let mut crossed = expected.clone();
            crossed["y"][field] = expected["x"][field].clone();
            damages.push(crossed);
        }
    }
    for field in [
        "mapping_relation_id",
        "producer_partition_selection",
        "consumer_partition_selection",
        "codec",
        "blob_digest",
        "byte_count",
        "unexpected",
    ] {
        let mut extra = expected.clone();
        extra["y"][field] = Value::Null;
        damages.push(extra);
    }
    for (field, value) in [
        ("producer_output_name", Value::String("other".into())),
        (
            "result_id",
            Value::String(format!("result:sha256:{}", "f".repeat(64))),
        ),
        (
            "mapping_relation_id",
            Value::String(format!("partition_mapping:sha256:{}", "f".repeat(64))),
        ),
        (
            "producer_partition_selection",
            expected["y"]["consumer_partition_selection"].clone(),
        ),
        (
            "consumer_partition_selection",
            expected["y"]["producer_partition_selection"].clone(),
        ),
        (
            "blob_digest",
            Value::String(format!("sha256:{}", "f".repeat(64))),
        ),
        ("byte_count", Value::String("999".into())),
    ] {
        if expected["y"].get(field).is_some() {
            let mut substituted = expected.clone();
            substituted["y"][field] = value;
            damages.push(substituted);
        }
    }
    for proof in damages {
        let unchanged = proof.clone();
        let operation =
            read_operation::Operation::begin(&store.connection, p, Instant::now()).unwrap();
        assert!(matches!(
            operation.finish(&store.connection, check(&proof)),
            Err(Error("PERMIT_BINDING_MISMATCH"))
        ));
        assert_eq!(proof, unchanged);
        assert_eq!(state(&store.connection).unwrap(), before);
        assert_eq!(store.connection.total_changes(), writes);
        for source in [None, Some(&observed_source)] {
            let operation =
                read_operation::Operation::begin(&store.connection, p, Instant::now()).unwrap();
            assert_eq!(
                operation.finish(&store.connection, inspect(&proof, source)),
                Err(Error("PERMIT_BINDING_MISMATCH"))
            );
            assert_eq!(proof, unchanged);
            assert_eq!(state(&store.connection).unwrap(), before);
            assert_eq!(store.connection.total_changes(), writes);
        }
    }
    let operation = read_operation::Operation::begin(&store.connection, p, Instant::now()).unwrap();
    assert!(operation.finish(&store.connection, check(expected)).is_ok());
}

fn mapped_substitution_controls(
    store: &Store<'_>,
    command: &Value,
    definition: &Value,
    expected: &Value,
    alternate_relation: &str,
) {
    let p = store.profile;
    let task = flow_model::task_context::select_task(definition, "down", p.limits).unwrap();
    let workflow_id = command["arguments"]["workflow_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let cut = state(&store.connection).unwrap()["last_sequence"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let before = state(&store.connection).unwrap();
    let writes = store.connection.total_changes();
    let operation = read_operation::Operation::begin(&store.connection, p, Instant::now()).unwrap();
    let first = task_completions::read(&store.connection, p, &event("command", 10))
        .unwrap()
        .unwrap();
    let second = task_completions::read(&store.connection, p, &event("command", 15))
        .unwrap()
        .unwrap();
    assert_ne!(first["command_id"], second["command_id"]);
    assert_ne!(
        first["command"]["arguments"]["partition"],
        second["command"]["arguments"]["partition"]
    );
    assert_eq!(
        first["outputs"]["result"]["result"],
        second["outputs"]["other"]["result"]
    );
    assert_eq!(
        first["outputs"]["other"]["result"],
        first["outputs"]["result"]["result"]
    );
    operation.finish(&store.connection, Ok(())).unwrap();
    let mut cases = Vec::new();
    let candidate = || (command.clone(), definition.clone(), task.clone());

    let (command, mut definition, task) = candidate();
    definition["record_id"] = format!("definition:sha256:{}", "f".repeat(64)).into();
    cases.push((
        "Definition identity",
        command,
        definition,
        task,
        "INPUT_RESULT_SCOPE_MISMATCH",
    ));

    let (command, definition, mut task) = candidate();
    task["bindings"]["x"]["mapping_relation_id"] = alternate_relation.into();
    cases.push((
        "registered relation with the same allowed pair",
        command,
        definition,
        task,
        "INPUT_RESULT_SCOPE_MISMATCH",
    ));

    let (mut command, definition, mut task) = candidate();
    task["bindings"]["x"]["task_path"] = "unused".into();
    command["arguments"]["input_results"]["x"] = command["arguments"]["input_results"]["y"].clone();
    cases.push((
        "another committed equal-Result producer and matching candidate binding",
        command,
        definition,
        task,
        "INPUT_RESULT_SCOPE_MISMATCH",
    ));

    let (mut command, definition, task) = candidate();
    command["arguments"]["input_results"]["x"] = command["arguments"]["input_results"]["y"].clone();
    cases.push((
        "equal Result cannot replace the bound producer",
        command,
        definition,
        task,
        "INPUT_RESULT_SCOPE_MISMATCH",
    ));

    let (mut command, definition, mut task) = candidate();
    task["bindings"]["x"]["output_name"] = "other".into();
    command["arguments"]["input_results"]["x"]["output_name"] = "other".into();
    cases.push((
        "existing equal-Result sibling port with matching candidate binding",
        command,
        definition,
        task,
        "INPUT_RESULT_SCOPE_MISMATCH",
    ));

    let (mut command, definition, task) = candidate();
    command["arguments"]["input_results"]["x"]["output_name"] = "other".into();
    cases.push((
        "actual supplied output name",
        command,
        definition,
        task,
        "INPUT_RESULT_SCOPE_MISMATCH",
    ));

    let (mut command, definition, task) = candidate();
    command["command_id"] = event("command", 21).into();
    cases.push((
        "actual consumer command",
        command,
        definition,
        task,
        "INPUT_RESULT_SCOPE_MISMATCH",
    ));

    let (mut command, definition, task) = candidate();
    command["arguments"]["partition"] = expected["x"]["producer_partition_selection"].clone();
    cases.push((
        "consumer endpoint assignment",
        command,
        definition,
        task,
        "PARTITION_INPUT_SCOPE_MISMATCH",
    ));

    let (command, definition, mut task) = candidate();
    task["bindings"]["x"]
        .as_object_mut()
        .unwrap()
        .remove("mapping_relation_id");
    cases.push((
        "mapping omission retains legacy equality",
        command,
        definition,
        task,
        "PARTITION_INPUT_SCOPE_MISMATCH",
    ));

    let (mut command, definition, task) = candidate();
    command["arguments"]
        .as_object_mut()
        .unwrap()
        .remove("workflow_id");
    cases.push((
        "mapping cannot escape invocation authority",
        command,
        definition,
        task,
        "PARTITION_MAPPING_REQUIRES_WORKFLOW",
    ));

    for (label, command, definition, task, error) in cases {
        let unchanged = (command.clone(), definition.clone(), task.clone());
        for verify in [false, true] {
            let operation =
                read_operation::Operation::begin(&store.connection, p, Instant::now()).unwrap();
            // A warm complete invocation proof must not authorize a changed
            // Definition, named binding, supplied output or actual command.
            let invocation = workflows::initial(&store.connection, p, &workflow_id)
                .unwrap()
                .unwrap();
            assert_eq!(invocation["task_commands"]["down"], event("command", 20));
            let result = if verify {
                data_inputs::verify_materialized(
                    &store.connection,
                    p,
                    &command,
                    &definition,
                    &task,
                    cut,
                    None,
                    expected,
                )
                .map(|_| ())
            } else {
                data_inputs::materialize(
                    &store.connection,
                    p,
                    &command,
                    &definition,
                    &task,
                    cut,
                    None,
                )
                .map(|_| ())
            };
            assert_eq!(
                operation.finish(&store.connection, result),
                Err(Error(error)),
                "{label}, verified={verify}"
            );
            assert_eq!(
                (&command, &definition, &task),
                (&unchanged.0, &unchanged.1, &unchanged.2)
            );
            assert_eq!(state(&store.connection).unwrap(), before);
            assert_eq!(store.connection.total_changes(), writes);
        }
    }
}

fn mapped_permit_preparation_controls(store: &Store<'_>, admitted: &AdmittedTask) {
    let p = store.profile;
    let prepare = || store.task_execution_permit(admitted)?.prepare_inputs();
    let before = state(&store.connection).unwrap();
    let writes = store.connection.total_changes();
    let operation = read_operation::Operation::begin(&store.connection, p, Instant::now()).unwrap();
    let start = read_operation::remaining_work(&store.connection);
    let frame = prepare().unwrap();
    let cost = start - read_operation::remaining_work(&store.connection);
    operation.finish(&store.connection, Ok(())).unwrap();
    assert_eq!(
        frame["input_bindings"],
        admitted.receipt()["context"]["input_bindings"]
    );
    assert_eq!(
        frame["input_bindings"]["entries"]["x"],
        frame["input_bindings"]["entries"]["y"]
    );
    for allowed in [cost, cost - 1, 0] {
        let operation =
            read_operation::Operation::begin(&store.connection, p, Instant::now()).unwrap();
        read_operation::step(&store.connection, start - allowed).unwrap();
        let result = operation.finish(&store.connection, prepare());
        if allowed == cost {
            assert_eq!(result.unwrap(), frame);
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(state(&store.connection).unwrap(), before);
        assert_eq!(store.connection.total_changes(), writes);
    }
    let operation = read_operation::Operation::begin(&store.connection, p, Instant::now()).unwrap();
    assert_eq!(
        operation.finish(&store.connection, prepare()).unwrap(),
        frame
    );
    assert_eq!(state(&store.connection).unwrap(), before);
    assert_eq!(store.connection.total_changes(), writes);
    eprintln!(
        "mapped_complete_permit_preparation_work={cost} limit={start} actual_producers=2 exact_named_ports=true original_invocation_proof=true"
    );
}

#[test]
fn genuine_dependency_reader_preserves_cut_and_inherited_budget_without_returning_values() {
    genuine_fixture(false, 1200);
}

#[test]
fn genuine_eligible_reuse_preparation_preserves_budget_and_original_execution() {
    genuine_fixture(true, 120);
}

fn mapped_passive_operation_controls(
    path: &std::path::Path,
    p: &OperationalProfile,
    materialization: &str,
    source_id: &str,
    expected_source: &Value,
    diagnostic_budget: Option<usize>,
) {
    let mut profile_document = p.payload.clone();
    profile_document["profile_id"] = p.profile_id.clone().into();
    let profile_bytes = serde_json::to_vec(&profile_document).unwrap();
    let profile = || flow_model::profile::parse(&profile_bytes, true).unwrap();
    let reader = Snapshot::open(path, p).unwrap();
    let before = state(&reader.connection).unwrap();
    let expected_dependencies = reader
        .materialization_dependencies(materialization)
        .unwrap();
    let prepare = || reader.source_outcome(source_id);
    let operation =
        read_operation::Operation::begin(&reader.connection, p, Instant::now()).unwrap();
    let start = read_operation::remaining_work(&reader.connection);
    assert_eq!(prepare().unwrap().as_ref(), Some(expected_source));
    let work = start - read_operation::remaining_work(&reader.connection);
    operation.finish(&reader.connection, Ok(())).unwrap();
    for allowed in [work, work - 1, 0] {
        let operation =
            read_operation::Operation::begin(&reader.connection, p, Instant::now()).unwrap();
        read_operation::step(&reader.connection, start - allowed).unwrap();
        let result = operation.finish(&reader.connection, prepare());
        if allowed == work {
            assert_eq!(result.unwrap().as_ref(), Some(expected_source));
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(state(&reader.connection).unwrap(), before);
        assert_eq!(reader.connection.total_changes(), 0);
    }
    assert_eq!(prepare().unwrap().as_ref(), Some(expected_source));
    assert_eq!(state(&reader.connection).unwrap(), before);
    assert_eq!(reader.connection.total_changes(), 0);
    let source_command = &expected_source["command"];
    let operation =
        read_operation::Operation::begin(&reader.connection, p, Instant::now()).unwrap();
    let initial = read_operation::remaining_work(&reader.connection);
    assert_eq!(
        reader
            .replay_source_command(source_command)
            .unwrap()
            .as_ref(),
        Some(expected_source)
    );
    let replay_work = initial - read_operation::remaining_work(&reader.connection);
    operation.finish(&reader.connection, Ok(())).unwrap();
    for allowed in [0, replay_work - 1, replay_work] {
        let operation =
            read_operation::Operation::begin(&reader.connection, p, Instant::now()).unwrap();
        read_operation::step(&reader.connection, initial - allowed).unwrap();
        let result = operation.finish(
            &reader.connection,
            reader.replay_source_command(source_command),
        );
        if allowed == replay_work {
            assert_eq!(result.unwrap().as_ref(), Some(expected_source));
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(state(&reader.connection).unwrap(), before);
        assert_eq!(reader.connection.total_changes(), 0);
    }
    for (field, changed) in [
        ("interpreter", object!("/missing/python")),
        ("secret_grants", object!([])),
        ("driver_resources", object!([])),
        ("result_reporting", object!("TRUSTED_PYTHON_V1")),
    ] {
        let mut collision = source_command.clone();
        if collision["arguments"].get(field) == Some(&changed) {
            collision["arguments"]
                .as_object_mut()
                .unwrap()
                .remove(field);
        } else {
            collision["arguments"][field] = changed;
        }
        assert_eq!(
            reader.replay_source_command(&collision),
            Err(Error("INTENT_COLLISION"))
        );
        assert_eq!(state(&reader.connection).unwrap(), before);
        assert_eq!(reader.connection.total_changes(), 0);
    }
    drop(reader);

    let reply_bytes = canonical(expected_source, p).unwrap().len();
    for allowed in [reply_bytes, reply_bytes - 1, 0] {
        let mut bounded = profile();
        bounded.query_bytes = allowed;
        let reader = Snapshot::open(path, &bounded).unwrap();
        let result = reader.source_outcome(source_id);
        if allowed == reply_bytes {
            assert_eq!(result.unwrap().as_ref(), Some(expected_source));
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(state(&reader.connection).unwrap(), before);
        assert_eq!(reader.connection.total_changes(), 0);
        let result = reader.replay_source_command(source_command);
        if allowed == reply_bytes {
            assert_eq!(result.unwrap().as_ref(), Some(expected_source));
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(state(&reader.connection).unwrap(), before);
        assert_eq!(reader.connection.total_changes(), 0);
    }

    // query_rows bounds reference-closure traversal as well as response rows
    // and operation-cache retention. Measure this complete cold public query,
    // not an invented quota equal to the number of DATA arguments alone.
    let inspect_rows = |rows| {
        let mut bounded = profile();
        bounded.query_rows = rows;
        let reader = Snapshot::open(path, &bounded).unwrap();
        let result = reader.materialization_dependencies(materialization);
        assert_eq!(state(&reader.connection).unwrap(), before);
        assert_eq!(reader.connection.total_changes(), 0);
        result
    };
    assert_eq!(inspect_rows(0), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(inspect_rows(p.query_rows).unwrap(), expected_dependencies);
    let (mut low, mut high) = (0, p.query_rows);
    while high - low > 1 {
        let middle = low + (high - low) / 2;
        match inspect_rows(middle) {
            Ok(value) => {
                assert_eq!(value, expected_dependencies);
                high = middle;
            }
            Err(Error("RESOURCE_LIMIT")) => low = middle,
            Err(error) => panic!("unexpected row-bound result: {error:?}"),
        }
    }
    // An observed adjacent boundary, not a monotonicity or globally minimal
    // quota claim: retention/eviction work also varies with this allowance.
    let passing_rows = high;
    assert!(passing_rows >= expected_dependencies["inputs"].as_object().unwrap().len());
    assert_eq!(inspect_rows(passing_rows).unwrap(), expected_dependencies);
    assert_eq!(inspect_rows(passing_rows - 1), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(inspect_rows(p.query_rows).unwrap(), expected_dependencies);

    // Keep document depth unchanged. These guards represent an inherited
    // operation stack, so the real mapped query must respect its remaining
    // completion-proof depth even when every stored JSON document is valid.
    let inspect_depth = |inherited| {
        let reader = Snapshot::open(path, p).unwrap();
        let operation =
            read_operation::Operation::begin(&reader.connection, p, Instant::now()).unwrap();
        let guards = (0..inherited)
            .map(|n| {
                read_operation::completion_frame(
                    &reader.connection,
                    &format!("inherited-proof:{n}"),
                )
            })
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let result = reader.materialization_dependencies(materialization);
        drop(guards);
        let result = operation.finish(&reader.connection, result);
        assert_eq!(state(&reader.connection).unwrap(), before);
        assert_eq!(reader.connection.total_changes(), 0);
        result
    };
    assert_eq!(inspect_depth(0).unwrap(), expected_dependencies);
    assert_eq!(inspect_depth(p.limits.depth), Err(Error("RESOURCE_LIMIT")));
    let (mut low, mut high) = (0, p.limits.depth);
    while high - low > 1 {
        let middle = low + (high - low) / 2;
        match inspect_depth(middle) {
            Ok(value) => {
                assert_eq!(value, expected_dependencies);
                low = middle;
            }
            Err(Error("RESOURCE_LIMIT")) => high = middle,
            Err(error) => panic!("unexpected inherited-depth result: {error:?}"),
        }
    }
    let inherited_frames = low;
    assert_eq!(
        inspect_depth(inherited_frames).unwrap(),
        expected_dependencies
    );
    assert_eq!(
        inspect_depth(inherited_frames + 1),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(inspect_depth(0).unwrap(), expected_dependencies);

    // An elapsed deadline, after warming the complete proof in the same
    // operation, must refuse cached data without refreshing reader/operation.
    let reader = Snapshot::open(path, p).unwrap();
    let operation = match diagnostic_budget {
        Some(budget) => diagnostic_operation(&reader.connection, p, budget, reader.opened_at),
        None => read_operation::Operation::begin(&reader.connection, p, reader.opened_at).unwrap(),
    };
    let started = Instant::now();
    let start = read_operation::remaining_work(&reader.connection);
    assert_eq!(
        reader
            .replay_source_command(source_command)
            .unwrap()
            .as_ref(),
        Some(expected_source)
    );
    let after_replay = read_operation::remaining_work(&reader.connection);
    let retained_after_replay =
        diagnostic_budget.map(|_| read_operation::retained_cache(&reader.connection));
    assert_eq!(
        reader
            .materialization_dependencies(materialization)
            .unwrap(),
        expected_dependencies
    );
    if let Some(budget) = diagnostic_budget {
        eprintln!(
            "combined_mapped_replay_measurement {}",
            serde_json::json!({
                "scope":"EXPLORATORY_INJECTED_WORK_NOT_QUALIFICATION",
                "injected_budget":budget,"replay_work":start-after_replay,
                "additional_dependency_work":after_replay-read_operation::remaining_work(&reader.connection),
                "total_work":start-read_operation::remaining_work(&reader.connection),
                "document_nodes":p.limits.nodes,"wall_ns":started.elapsed().as_nanos().to_string(),
                "retained_after_replay":retained_after_replay,
                "retained_after_dependencies":read_operation::retained_cache(&reader.connection),
                "cache_row_cap":p.query_rows,
                "workspace":path,
            })
        );
    }
    // Reach this operation's opening-anchored deadline deterministically rather
    // than sleeping a loaded host past it: only the allowance clock sample moves.
    read_operation::advance_clock_to_deadline_for_test(&reader.connection);
    assert_eq!(
        reader.materialization_dependencies(materialization),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(
        reader.source_outcome(source_id),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(
        reader.replay_source_command(source_command),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(
        operation.finish(&reader.connection, Ok(())),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(state(&reader.connection).unwrap(), before);
    assert_eq!(reader.connection.total_changes(), 0);
    drop(reader);
    for (sql, entity) in [
        (
            "UPDATE intents SET receipt_digest=?1 WHERE intent_id=?2",
            source_id,
        ),
        (
            "UPDATE facts SET body_digest=?1 WHERE entity_id=?2 AND kind='SOURCE_COMMAND_COMPLETED'",
            source_id,
        ),
        (
            "UPDATE task_completions SET body_digest=?1 WHERE command_id=?2",
            expected_source["workflow"]["tasks"]["down"]["command_id"]
                .as_str()
                .unwrap(),
        ),
    ] {
        // Each tamper trial has its own opening-anchored lifetime. Keep the
        // refusal, rollback, and accepted replay on that *same* reader and
        // connection so neither the historical cut nor a latched error can
        // be hidden by reopening between the assertions.
        let mut probe = Snapshot::open(path, p).unwrap();
        probe.connection = Connection::open(path.join("metadata.sqlite")).unwrap();
        probe
            .connection
            .execute_batch("SAVEPOINT readonly_source_replay")
            .unwrap();
        let changed = probe
            .connection
            .execute(sql, params![format!("sha256:{}", "f".repeat(64)), entity])
            .unwrap();
        assert_eq!(changed, 1);
        let changes = probe.connection.total_changes();
        assert_eq!(
            probe.replay_source_command(source_command),
            Err(Error("CORRUPT_STORE"))
        );
        assert_eq!(probe.connection.total_changes(), changes);
        probe
            .connection
            .execute_batch("ROLLBACK TO readonly_source_replay; RELEASE readonly_source_replay")
            .unwrap();
        assert_eq!(
            probe
                .replay_source_command(source_command)
                .expect("exact mapped replay after corruption rollback")
                .as_ref(),
            Some(expected_source)
        );
        assert_eq!(state(&probe.connection).unwrap(), before);
        assert_eq!(probe.connection.total_changes(), changes);
    }
    let reader = Snapshot::open(path, p).unwrap();
    assert_eq!(
        reader
            .materialization_dependencies(materialization)
            .unwrap(),
        expected_dependencies
    );
    assert_eq!(
        reader.source_outcome(source_id).unwrap().as_ref(),
        Some(expected_source)
    );
    assert_eq!(state(&reader.connection).unwrap(), before);
    assert_eq!(reader.connection.total_changes(), 0);
    assert_eq!(
        reader
            .replay_source_command(source_command)
            .unwrap()
            .as_ref(),
        Some(expected_source)
    );
    eprintln!(
        "mapped_passive_source_work={work} source_reply_bytes={reply_bytes} query_rows_adjacent_pass={passing_rows} inherited_completion_frames_adjacent_pass={inherited_frames} document_depth={} reader_lifetime_ms={} deadline=CLOCK_ADVANCED fresh_retry=true",
        p.limits.depth,
        p.limit("reader_lifetime_ms").unwrap()
    );
}

// Public native-output selection must derive its own Result from the genuine
// completion. The materialization response is only this test's parity oracle.
fn native_output_impact_controls(snapshot: &Snapshot<'_>, command: &str, impact: &Value) {
    let c = &snapshot.connection;
    let p = snapshot.profile;
    let before = cancellation_controls::image(c);
    let writes = c.total_changes();
    let mut expected = impact.clone();
    expected
        .as_object_mut()
        .unwrap()
        .remove("materialization_id");
    expected["source_kind"] = "NATIVE_TASK_OUTPUT".into();
    assert_eq!(expected["producer_command_id"], command);
    assert_eq!(
        snapshot
            .native_output_impact(command, "result", None)
            .unwrap(),
        expected
    );
    for (source, output, error) in [
        ("not-a-command", "result", "INVALID_COMMAND_ID"),
        (command, "missing_output", "ASSET_OUTPUT_NOT_PRESENT"),
        (command, "", "INVALID_IDENTIFIER"),
        (command, "result/child", "INVALID_IDENTIFIER"),
        (command, "e\u{301}", "NONCANONICAL_ASSET_IDENTIFIER"),
    ] {
        assert_eq!(
            snapshot.native_output_impact(source, output, None),
            Err(Error(error))
        );
    }
    assert_eq!(
        snapshot.native_output_impact(&event("command", 99998), "result", None),
        Err(Error("TASK_COMPLETION_NOT_FOUND"))
    );
    let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
    let initial = read_operation::remaining_work(c);
    assert_eq!(
        snapshot
            .native_output_impact(command, "result", None)
            .unwrap(),
        expected
    );
    let cost = initial - read_operation::remaining_work(c);
    operation.finish(c, Ok(())).unwrap();
    assert!(cost > 0);
    for allowed in [cost, cost - 1, 0] {
        let operation = read_operation::Operation::begin(c, p, Instant::now()).unwrap();
        let available = read_operation::remaining_work(c);
        read_operation::step(c, available.checked_sub(allowed).unwrap()).unwrap();
        let response = snapshot.native_output_impact(command, "result", None);
        if allowed == cost {
            assert_eq!(read_operation::remaining_work(c), 0);
            assert_eq!(operation.finish(c, response).unwrap(), expected);
        } else {
            assert_eq!(response, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(
                snapshot.native_output_impact(command, "result", None),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(operation.finish(c, Ok(())), Err(Error("RESOURCE_LIMIT")));
        }
    }
    assert_eq!(
        snapshot
            .materialization_impact(impact["materialization_id"].as_str().unwrap(), None,)
            .unwrap(),
        *impact
    );
    assert_eq!(cancellation_controls::image(c), before);
    assert_eq!(c.total_changes(), writes);
}

fn genuine_fixture(pure: bool, value_len: usize) {
    genuine_fixture_inner(pure, value_len, None, false, None, false, true);
}

#[path = "populated_completion_scope_tests.rs"]
mod populated_completion_scope_tests;

#[test]
fn populated_store_completion_preserves_exact_short_and_inherited_deadline() {
    genuine_fixture_inner(false, 120, None, false, None, true, false);
}

#[test]
fn genuine_mapped_inputs_bind_exact_definition_ports_commands_and_provenance() {
    genuine_fixture_inner(false, 120, None, true, None, false, true);
}

#[test]
fn genuine_file_completion_late_sql_abort_retains_unreferenced_blob_and_reservation() {
    genuine_fixture_inner(false, 64, Some(true), false, None, false, false);
    genuine_fixture_inner(false, 64, Some(false), false, None, false, false);
}

#[test]
#[ignore = "explicit injected work budget for complete rejection diagnosis, not qualification"]
fn diagnose_complete_builder_rejection_after_reused_history() {
    genuine_fixture_inner(true, 120, None, false, Some(200_000), false, false);
}

#[test]
#[ignore = "explicit injected work budget for combined mapped diagnosis, not qualification"]
fn diagnose_complete_mapped_replay_and_dependency_operation() {
    genuine_fixture_inner(false, 120, None, true, Some(200_000), false, false);
}

#[test]
#[ignore = "injected outer work for impact cardinality oracles, not candidate/profile qualification"]
fn diagnose_impact_cardinality_after_cold_asset_admission() {
    genuine_fixture_inner(false, 1200, None, false, Some(200_000), false, false);
}

fn diagnostic_operation(
    connection: &Connection,
    original: &OperationalProfile,
    budget: usize,
    started: Instant,
) -> read_operation::Operation {
    let mut meter = original.clone();
    // Internal test-only outer work injection, not a valid successor profile.
    // In particular, the original document/node bounds are NOT increased.
    meter.payload["limits"]["parser_work"] = budget.to_string().into();
    read_operation::Operation::begin(connection, &meter, started).unwrap()
}

// Read-only fixture scopes only. Never extend this over writer calls whose
// commit handoff would exempt later work from the inherited meter.
fn fixture_read_operation(
    connection: &Connection,
    original: &OperationalProfile,
    diagnostic_budget: Option<usize>,
) -> read_operation::Operation {
    match diagnostic_budget {
        Some(budget) => diagnostic_operation(connection, original, budget, Instant::now()),
        None => read_operation::Operation::begin(connection, original, Instant::now()).unwrap(),
    }
}

fn genuine_fixture_inner(
    pure: bool,
    value_len: usize,
    file_completion_abort: Option<bool>,
    mapped: bool,
    diagnostic_budget: Option<usize>,
    completion_scope: bool,
    task_candidate: bool,
) {
    genuine_fixture_configured(FixtureSettings {
        pure,
        value_len,
        file_completion_abort,
        mapped,
        diagnostic_budget,
        completion_scope,
        task_candidate,
        cancellation_controls: false,
        sealing: false,
        guard_measurement: false,
        discovery: None,
        discovery_inputs: &[],
    });
}

struct FixtureSettings {
    pure: bool,
    value_len: usize,
    file_completion_abort: Option<bool>,
    mapped: bool,
    diagnostic_budget: Option<usize>,
    completion_scope: bool,
    task_candidate: bool,
    cancellation_controls: bool,
    sealing: bool,
    guard_measurement: bool,
    discovery: Option<(&'static [u8], Option<&'static str>)>,
    discovery_inputs: &'static [&'static str],
}

pub(super) fn cleanup_intent_fixture() {
    genuine_fixture_inner(false, 64, None, false, None, false, false);
}

pub(super) fn invocation_recovery_fixture() {
    genuine_fixture_inner(false, 64, None, false, None, false, false);
}

#[path = "workflow_cancellation_controls.rs"]
mod cancellation_controls;

#[path = "expansion_discovery_controls.rs"]
mod discovery_controls;

#[path = "collection_controls.rs"]
mod collection_controls;

#[path = "declared_expansion_controls.rs"]
mod declared_expansion_controls;

#[path = "sparse_port_planner_tests.rs"]
mod sparse_port_planner_tests;
pub(super) use sparse_port_planner_tests::mapped_plan_record::{
    FIELDS as TEST_MAPPED_ATTACHMENT_FIELDS, OPERATION as TEST_MAPPED_ATTACHMENT_OPERATION,
};
#[path = "weekly_planner_tests.rs"]
mod weekly_planner_tests;

#[test]
fn genuine_unstarted_cancellation_reaches_resource_and_rollback_gates() {
    genuine_fixture_configured(FixtureSettings {
        pure: false,
        value_len: 120,
        file_completion_abort: None,
        mapped: false,
        diagnostic_budget: None,
        completion_scope: false,
        task_candidate: false,
        cancellation_controls: true,
        sealing: false,
        guard_measurement: false,
        discovery: None,
        discovery_inputs: &[],
    });
}

const TASK_CANDIDATE_PROFILE: &[u8] =
    include_bytes!("../../../profiles/candidates/builder-linux-dx008.json");

fn genuine_fixture_configured(settings: FixtureSettings) {
    let profile_bytes: &[u8] = if settings.task_candidate {
        TASK_CANDIDATE_PROFILE
    } else {
        include_bytes!("../../../profiles/candidates/builder-linux.json")
    };
    genuine_fixture_with_profile(settings, profile_bytes);
}

fn genuine_fixture_with_profile(settings: FixtureSettings, profile_bytes: &[u8]) {
    genuine_fixture_mode(settings, profile_bytes, None, None);
}

#[path = "exact_upstream_tests.rs"]
mod exact_upstream_tests;

#[test]
fn native_port_registry_reads_exact_admitted_named_output() {
    port_origin_fixture(PortOriginFixture::Scalar);
}

#[test]
fn native_port_registry_exports_admitted_named_builder_fixture() {
    port_origin_fixture(PortOriginFixture::Named);
}

#[test]
fn native_port_registry_refuses_independent_consumer_without_workspace_right() {
    port_origin_fixture(PortOriginFixture::ConsumerProbe);
}

#[derive(Clone, Copy)]
enum PortOriginFixture {
    Scalar,
    Named,
    ConsumerProbe,
}

#[derive(Clone, Copy)]
enum PartitionPlannerFixture {
    Weekly,
    Backfill(Option<weekly_planner_tests::Handoff>),
    SparseRegions { executable: bool },
    SparseRecordAuthority { durable: bool },
    MappedNativeOrigin,
}

fn port_origin_fixture(fixture: PortOriginFixture) {
    genuine_fixture_mode(
        FixtureSettings {
            pure: false,
            value_len: 64,
            file_completion_abort: None,
            mapped: false,
            diagnostic_budget: None,
            completion_scope: false,
            task_candidate: true,
            cancellation_controls: false,
            sealing: false,
            guard_measurement: false,
            discovery: None,
            discovery_inputs: &[],
        },
        TASK_CANDIDATE_PROFILE,
        Some(fixture),
        None,
    );
}

fn native_executable_origin_round_trip(origin: &crate::RegisteredPortOrigin, source: &str) {
    use crate::native_task::{
        CommandError, ExecutableOriginPin, SqliteTaskStore,
        local_preview::{NAMESPACE, RUN, output_contract},
    };
    use flow_model::native_task::{Invocation, InvocationId, LossPolicy, TaskCommands};
    let source_json = serde_json::to_string(source).unwrap();
    let ordinary = identity::blob_digest(format!("rustflow/local-preview/plan/v1\0{{\"version\":1,\"source\":{source_json},\"tasks\":[{{\"name\":\"up\",\"inputs\":{{}}}}]}}").as_bytes());
    let revision = identity::blob_digest(
        format!(
            "rustflow/admitted-local-scalar/v1\0{ordinary}\0{}\0{}",
            origin.workspace(),
            origin.admission_digest()
        )
        .as_bytes(),
    );
    let invocation = Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: "up".into(),
        },
        definition: revision,
        inputs: identity::blob_digest(b"rustflow/local-preview/bindings/v1\0{}"),
        output_contract: output_contract(),
        loss_policy: LossPolicy::Hold,
    };
    let pin = ExecutableOriginPin::validate_local_scalar(origin, source, &invocation).unwrap();
    assert!(
        ExecutableOriginPin::validate_local_scalar(origin, &format!("{source}\n"), &invocation)
            .is_err()
    );
    let mut wrong = invocation.clone();
    wrong.id.task = "other".into();
    assert!(ExecutableOriginPin::validate_local_scalar(origin, source, &wrong).is_err());
    wrong = invocation.clone();
    wrong.definition = ordinary;
    assert!(ExecutableOriginPin::validate_local_scalar(origin, source, &wrong).is_err());

    let scratch = Scratch::new("native-executable-origin");
    let path = scratch.path().join("native");
    let mut native = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let authority = native.deployment().clone();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let raw = rusqlite::Connection::open(&path).unwrap();
    assert!(
        !reader
            .verify_local_executable_origin(&authority, &pin)
            .unwrap()
    );
    raw.execute_batch("CREATE TRIGGER fail_origin BEFORE UPDATE OF executable_origin ON invocation BEGIN SELECT RAISE(ABORT,'fixture'); END").unwrap();
    assert!(matches!(
        native.submit_local_executable_origin(&authority, &pin),
        Err(CommandError::Sqlite(_))
    ));
    raw.execute_batch("DROP TRIGGER fail_origin").unwrap();
    assert!(
        !reader
            .verify_local_executable_origin(&authority, &pin)
            .unwrap()
    );
    native
        .submit_local_executable_origin(&authority, &pin)
        .unwrap();
    native
        .submit_local_executable_origin(&authority, &pin)
        .unwrap();
    assert!(
        reader
            .verify_local_executable_origin(&authority, &pin)
            .unwrap()
    );
    assert!(native.submit(&invocation).is_err());
    let worker = native.register_worker("fixture").unwrap();
    assert!(native.ready(None, 10).unwrap().ready.is_empty());
    assert!(
        native
            .claim(&invocation.id, &worker, 1000)
            .unwrap()
            .is_none()
    );
    raw.execute("UPDATE invocation SET executable_origin = x'00'", [])
        .unwrap();
    assert!(
        reader
            .verify_local_executable_origin(&authority, &pin)
            .is_err()
    );
    assert!(
        native
            .submit_local_executable_origin(&authority, &pin)
            .is_err()
    );
    raw.execute_batch(
        "PRAGMA ignore_check_constraints=ON; UPDATE invocation SET executable_origin = NULL;",
    )
    .unwrap();
    assert!(
        reader
            .verify_local_executable_origin(&authority, &pin)
            .is_err()
    );
    assert!(
        native
            .claim(&invocation.id, &worker, 1000)
            .unwrap()
            .is_none()
    );
    native.deactivate().unwrap();
    assert!(SqliteTaskStore::restore_inactive(&path, &scratch.path().join("copy")).is_err());
    assert!(native.activate_restored().is_err());

    let mut unpinned =
        SqliteTaskStore::initialize(&scratch.path().join("unpinned"), NAMESPACE).unwrap();
    let authority = unpinned.deployment().clone();
    unpinned.submit(&invocation).unwrap();
    assert!(
        unpinned
            .verify_local_executable_origin(&authority, &pin)
            .is_err()
    );
    assert!(
        unpinned
            .submit_local_executable_origin(&authority, &pin)
            .is_err()
    );
    #[cfg(target_os = "linux")]
    native_executable_origin_attempt(scratch.path(), &pin, &mut unpinned);
}

#[cfg(target_os = "linux")]
fn native_executable_origin_attempt(
    root: &std::path::Path,
    pin: &crate::native_task::ExecutableOriginPin,
    unpinned: &mut crate::native_task::SqliteTaskStore,
) {
    use crate::native_task::{CommandError, SqliteTaskStore, local_preview::NAMESPACE};
    use flow_model::{
        native_task::{Completion, Rejection, TaskCommands},
        result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
    };
    let other = unpinned.deployment().clone();
    let worker = unpinned.register_worker("ordinary").unwrap();
    assert!(matches!(
        unpinned.claim_local_executable_origin(&other, pin, &worker, 1000),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    // The exact ordinary declaration still has its original claim route.
    assert!(
        unpinned
            .claim(&pin.invocation().id, &worker, 1000)
            .unwrap()
            .is_some()
    );

    let db = root.join("origin-attempt");
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let authority = store.deployment().clone();
    let worker = store.register_worker("origin").unwrap();
    let raw = rusqlite::Connection::open(&db).unwrap();
    assert!(
        store
            .claim_local_executable_origin(&authority, pin, &worker, 1000)
            .unwrap()
            .is_none()
    );
    store
        .submit_local_executable_origin(&authority, pin)
        .unwrap();
    assert!(matches!(
        store.claim_local_executable_origin(&other, pin, &worker, 1000),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut sibling = pin.invocation().clone();
    sibling.id.task = "sibling".into();
    store.submit(&sibling).unwrap();
    assert!(matches!(
        store.claim_local_executable_origin(&authority, pin, &worker, 1000),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    raw.execute("DELETE FROM invocation WHERE task = 'sibling'", [])
        .unwrap();
    raw.execute_batch("PRAGMA ignore_check_constraints=ON;")
        .unwrap();
    for bad in [Some(&[0_u8][..]), None] {
        raw.execute("UPDATE invocation SET executable_origin = ?1", [bad])
            .unwrap();
        assert!(matches!(
            store.claim_local_executable_origin(&authority, pin, &worker, 1000),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(
            store
                .claim(&pin.invocation().id, &worker, 1000)
                .unwrap()
                .is_none()
        );
    }
    raw.execute(
        "UPDATE invocation SET executable_origin = ?1",
        [pin.canonical_bytes()],
    )
    .unwrap();
    raw.execute_batch("PRAGMA ignore_check_constraints=OFF; CREATE TRIGGER fail_claim BEFORE UPDATE OF state ON invocation WHEN NEW.state = 'claimed' BEGIN SELECT RAISE(ABORT,'fixture'); END").unwrap();
    assert!(matches!(
        store.claim_local_executable_origin(&authority, pin, &worker, 1000),
        Err(CommandError::Sqlite(_))
    ));
    let count = |table: &str| {
        raw.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap()
    };
    assert_eq!(count("attempt"), 0);
    raw.execute_batch("DROP TRIGGER fail_claim").unwrap();

    let second = store.register_worker("competitor").unwrap();
    let barrier = std::sync::Barrier::new(2);
    let (attempt, second_attempt) = std::thread::scope(|scope| {
        let gate = &barrier;
        let db = &db;
        let authority = &authority;
        let competitor = scope.spawn(move || {
            let mut store = SqliteTaskStore::open(db).unwrap();
            gate.wait();
            store
                .claim_local_executable_origin(authority, pin, &second, 30_000)
                .unwrap()
        });
        barrier.wait();
        let result = store
            .claim_local_executable_origin(authority, pin, &worker, 30_000)
            .unwrap();
        (result, competitor.join().unwrap())
    });
    assert_ne!(attempt.is_some(), second_attempt.is_some());
    let attempt = attempt.or(second_attempt).unwrap();
    assert_eq!(count("attempt"), 1);
    assert_eq!(&attempt.admission().invocation, pin.invocation());
    assert_eq!(attempt.admission().fence.epoch, 1);
    assert!(attempt.admission().predecessors.is_empty());
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    reader.verify_local_executable_attempt(&attempt).unwrap();
    assert!(matches!(
        unpinned.verify_local_executable_attempt(&attempt),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    raw.execute("UPDATE attempt SET deadline = 0", []).unwrap();
    assert!(matches!(
        reader.verify_local_executable_attempt(&attempt),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        store.complete_local_executable_attempt(&attempt, None),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    raw.execute(
        "UPDATE attempt SET deadline = ?1",
        [attempt.admission().lease_until_ms],
    )
    .unwrap();
    raw.execute_batch("PRAGMA ignore_check_constraints=ON;")
        .unwrap();
    for bad in [Some(&[0_u8][..]), None] {
        raw.execute("UPDATE invocation SET executable_origin = ?1", [bad])
            .unwrap();
        assert!(matches!(
            reader.verify_local_executable_attempt(&attempt),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(matches!(
            store.complete_local_executable_attempt(&attempt, None),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    raw.execute(
        "UPDATE invocation SET executable_origin = ?1",
        [pin.canonical_bytes()],
    )
    .unwrap();
    raw.execute_batch("PRAGMA ignore_check_constraints=OFF;")
        .unwrap();

    let scalar = |value| {
        ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(value),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap()
    };
    let bundle = scalar(ReturnValue::Bool(false));
    let commit = format!("local:{}", attempt.admission().fence.attempt);
    let completion = Completion {
        fence: attempt.admission().fence.clone(),
        commit: commit.clone(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    assert!(matches!(
        store.complete_bundle(&completion, &bundle),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    raw.execute_batch("CREATE TRIGGER fail_completion BEFORE UPDATE OF state ON invocation WHEN NEW.state = 'accepted' BEGIN SELECT RAISE(ABORT,'fixture'); END").unwrap();
    assert!(matches!(
        store.complete_local_executable_attempt(&attempt, Some(&bundle)),
        Err(CommandError::Sqlite(_))
    ));
    raw.execute_batch("DROP TRIGGER fail_completion").unwrap();
    assert!(reader.lookup(&commit).unwrap().is_none());
    assert_eq!(count("outcome_outbox"), 0);
    reader.verify_local_executable_attempt(&attempt).unwrap();
    let receipt = store
        .complete_local_executable_attempt(&attempt, Some(&bundle))
        .unwrap();
    assert_eq!(reader.lookup(&commit).unwrap(), Some(receipt.clone()));
    assert_eq!(count("outcome_outbox"), 1);
    assert!(matches!(
        store.complete_bundle(&receipt.completion, &bundle),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        reader.verify_local_executable_attempt(&attempt),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        store
            .complete_local_executable_attempt(&attempt, Some(&bundle))
            .unwrap(),
        receipt
    );
    assert!(
        store
            .complete_local_executable_attempt(&attempt, Some(&scalar(ReturnValue::Null)))
            .is_err()
    );
    store
        .submit_local_executable_origin(&authority, pin)
        .unwrap();
    assert_eq!(count("outcome_outbox"), 1);
    assert!(
        reader
            .verify_local_executable_origin(&authority, pin)
            .unwrap()
    );
}

fn genuine_fixture_mode(
    settings: FixtureSettings,
    profile_bytes: &[u8],
    origin_fixture: Option<PortOriginFixture>,
    partition_planner: Option<PartitionPlannerFixture>,
) {
    genuine_fixture_with_lineage(
        settings,
        profile_bytes,
        origin_fixture,
        partition_planner,
        false,
    );
}

fn genuine_fixture_with_lineage(
    settings: FixtureSettings,
    profile_bytes: &[u8],
    origin_fixture: Option<PortOriginFixture>,
    partition_planner: Option<PartitionPlannerFixture>,
    exact_lineage: bool,
) {
    let port_origin = origin_fixture.is_some();
    let origin_pair = matches!(
        origin_fixture,
        Some(PortOriginFixture::Named | PortOriginFixture::ConsumerProbe)
    );
    let consumer_probe = matches!(origin_fixture, Some(PortOriginFixture::ConsumerProbe));
    let cleanup_control = cleanup::controls::requested();
    let invocation_control = invocation_segments::controls::requested();
    let FixtureSettings {
        pure,
        value_len,
        file_completion_abort,
        mapped,
        diagnostic_budget,
        completion_scope,
        task_candidate,
        cancellation_controls,
        sealing,
        guard_measurement,
        discovery,
        discovery_inputs,
    } = settings;
    // Complete positive impact/reuse/mapping workloads use the explicit task
    // candidate. Retained injected diagnostics still describe the original
    // profile's work and space limits; exact/short/zero controls below keep
    // their original assertions.
    assert!(!task_candidate || diagnostic_budget.is_none());
    // These composed debug fixtures assert work, bytes, rows, identity and
    // rollback, not wall-clock time. Bind the fresh workspace to the private
    // fixture profile that raises only the reader/owner wall-clock lifetimes,
    // so host load cannot expire a long-lived reader or writer before an oracle
    // is reached. Deadline oracles below use explicit expiry anchors.
    //
    // A workspace that a shipped binary opens out of process (the installed
    // mapped sensor/condition journeys and the exported native origin fixture)
    // must instead keep the exact candidate identity that binary embeds: the
    // binary correctly refuses any other profile_id with PROFILE_CONFLICT. Such
    // a fixture raises only the reader lifetime on its in-process profile
    // values, under the candidate's own identity (see test_profiles); the
    // binary applies its genuine embedded lifetimes to its own commands.
    let shipped_consumer = match partition_planner {
        Some(PartitionPlannerFixture::SparseRegions { executable: false }) => {
            sparse_port_planner_tests::hands_workspace_to_shipped_binary()
        }
        Some(PartitionPlannerFixture::MappedNativeOrigin) => true,
        _ => false,
    };
    let reidentified;
    let profile_bytes = if shipped_consumer {
        profile_bytes
    } else {
        reidentified = crate::test_profiles::fixture_profile_bytes(profile_bytes);
        &reidentified[..]
    };
    let parse_profile = || {
        let mut profile = flow_model::profile::parse(profile_bytes, true).unwrap();
        if shipped_consumer {
            crate::test_profiles::raise_reader_lifetime_in_process(&mut profile);
        }
        profile
    };
    let p = parse_profile();
    let mut cleanup_short = parse_profile();
    cleanup_short.payload["limits"]["transaction_batch_events"] = "1".into();
    let mut cleanup_short_bytes = parse_profile();
    let mut cleanup_exact = parse_profile();
    let mut resolution_no_events = parse_profile();
    resolution_no_events.payload["limits"]["transaction_batch_events"] = "0".into();
    let mut resolution_short_bytes = parse_profile();
    let mut resolution_exact = parse_profile();
    // Same-ID diagnostic ceilings, not admitted profiles or support promises.
    let with_asset_reads = discovery_inputs == ["label"];
    let graph_ceilings = if with_asset_reads {
        [(6, 10), (5, 10), (6, 9), (8, 24), (8, 23), (8, 10), (7, 10)]
    } else {
        [(5, 6), (4, 6), (5, 5), (7, 18), (7, 17), (7, 6), (6, 6)]
    };
    let graph_profiles = graph_ceilings.map(|(nodes, edges)| {
        let mut diagnostic = parse_profile();
        diagnostic.payload["limits"]["graph_nodes"] = nodes.to_string().into();
        diagnostic.payload["limits"]["graph_edges"] = edges.to_string().into();
        diagnostic
    });
    let mut construction_short = parse_profile();
    let mut construction_exact = parse_profile();
    let mut batch_short = parse_profile();
    let mut batch_exact = parse_profile();
    let mut closure_short_events = parse_profile();
    closure_short_events.payload["limits"]["transaction_batch_events"] = "2".into();
    let mut closure_short_bytes = parse_profile();
    let mut closure_exact = parse_profile();
    let mut proposal_short_response = parse_profile();
    let mut proposal_exact_response = parse_profile();
    let scratch = Scratch::new("dependency-budget");
    let path = scratch.path().join("workspace");
    if matches!(
        partition_planner,
        Some(PartitionPlannerFixture::SparseRecordAuthority { durable: true })
    ) {
        sparse_port_planner_tests::mapped_plan_record::initialize_fixture(&path, &p).unwrap();
    } else {
        initialize(&path, &event("command", 1), &p).unwrap();
    }
    'native_fixture: {
        let mut store = Store::open(&path, &p).unwrap();
        let owner = store.stamp();
        if collection_controls::requested() {
            discovery_controls::enable_family_fixture(&mut store, true);
        }
        declared_expansion_controls::configure(&mut store);
        let mut assignments = None;
        let mut relations = None;
        let native_mapped = matches!(
            partition_planner,
            Some(PartitionPlannerFixture::MappedNativeOrigin)
        );
        #[cfg(target_os = "linux")]
        let backfill_admission = matches!(
            partition_planner,
            Some(PartitionPlannerFixture::Backfill(Some(_)))
        );
        #[cfg(not(target_os = "linux"))]
        let backfill_admission = false;
        #[cfg(target_os = "linux")]
        let backfill_runtime = matches!(
            partition_planner,
            Some(PartitionPlannerFixture::Backfill(Some(
                weekly_planner_tests::Handoff::Uncertain
                    | weekly_planner_tests::Handoff::SlicedAcceptance { .. }
            )))
        )
        .then(weekly_planner_tests::observe_backfill_runtime);
        #[cfg(not(target_os = "linux"))]
        let backfill_runtime: Option<Value> = None;
        let native_environment = native_mapped.then(sparse_port_planner_tests::observe_interpreter);
        let weekly = match partition_planner {
            Some(PartitionPlannerFixture::Weekly) => {
                Some(weekly_planner_tests::register(&mut store, &owner))
            }
            Some(PartitionPlannerFixture::Backfill(handoff)) => Some(
                weekly_planner_tests::register_backfill(&mut store, &owner, handoff),
            ),
            _ => None,
        };
        let sparse = match partition_planner {
            Some(PartitionPlannerFixture::SparseRegions { executable }) => Some(
                sparse_port_planner_tests::register(&mut store, &owner, executable),
            ),
            Some(PartitionPlannerFixture::SparseRecordAuthority { .. }) => Some(
                sparse_port_planner_tests::register(&mut store, &owner, false),
            ),
            Some(PartitionPlannerFixture::MappedNativeOrigin) => Some(
                sparse_port_planner_tests::register(&mut store, &owner, true),
            ),
            _ => None,
        };
        if let Some(sparse) = &sparse {
            assignments = Some(sparse.assignments());
            relations = Some((sparse.mapping.clone(), sparse.excluded.clone()));
        } else if let Some(weekly) = &weekly {
            assignments = Some(weekly.assignments());
            relations = Some((weekly.mapping.clone(), weekly.excluded.clone()));
        } else if mapped {
            let hours = asset_record(
                &mut store,
                &owner,
                300,
                "partition_space",
                object!({"axes":["hour"],"members":[{"hour":{"tag":"int","decimal":"0"}},{"hour":{"tag":"int","decimal":"1"}}]}),
            );
            let day = asset_record(
                &mut store,
                &owner,
                301,
                "partition_space",
                object!({"axes":["day"],"members":[{"day":{"tag":"int","decimal":"0"}}]}),
            );
            let relation = asset_record(
                &mut store,
                &owner,
                302,
                "partition_mapping",
                object!({"source_space_revision_id":hours,"target_space_revision_id":day,"pairs":[[0,0],[1,0]]}),
            );
            let alternate = asset_record(
                &mut store,
                &owner,
                303,
                "partition_mapping",
                object!({"source_space_revision_id":hours,"target_space_revision_id":day,"pairs":[[0,0]]}),
            );
            assignments = Some(object!({"up":{"space_revision_id":hours,"member_index":0},
                "unused":{"space_revision_id":hours,"member_index":1},"down":{"space_revision_id":day,"member_index":0}}));
            relations = Some((relation, alternate));
        }
        let policy = capture_policy::record(&p).unwrap();
        store
            .register_source_capture_policy(&owner, &event("command", 2), &policy)
            .unwrap();
        let captured = CapturedSource::capture(
            match origin_fixture {
                Some(PortOriginFixture::Scalar) => {
                    b"def up(): return 20\ndef down(x, y): return x + y + 2\n"
                }
                Some(PortOriginFixture::Named | PortOriginFixture::ConsumerProbe) => br#"# rustflow-private-named-v1: {"producer":"up","slots":{"left":{"id":"json","version":1,"max_bytes":16},"right":{"id":"json","version":1,"max_bytes":32}}}
def up(): return {"left": False, "right": 20}
def down(payload): return payload + 22
"#,
                None if native_mapped => sparse_port_planner_tests::NATIVE_SOURCE.as_bytes(),
                None if backfill_admission => weekly_planner_tests::BACKFILL_SOURCE.as_bytes(),
                None if exact_lineage => exact_upstream_tests::SOURCE,
                None => b"def up(context): return None\ndef down(context): return None\n",
            },
            "python",
            policy["record_id"].as_str().unwrap(),
            p.limits,
            source_capture_budget(&p).unwrap(),
        )
        .unwrap();
        let source_id = captured.record()["record_id"].clone();
        let captured_file = path.join(format!(
            "source-{}.utf8",
            captured.record()["payload"]["source_blob"]
                .as_str()
                .unwrap()
                .strip_prefix("sha256:")
                .unwrap()
        ));
        let mut capture = store
            .prepare_source_capture(&owner, &event("command", 3), captured)
            .unwrap();
        capture.install().unwrap();
        capture.commit().unwrap();
        let interpreter = identity::content_id(
            "fingerprint",
            &backfill_runtime
                .as_ref()
                .or(native_environment.as_ref())
                .cloned()
                .unwrap_or_else(|| object!({"fixture":"native interpreter observation"})),
            p.limits,
        )
        .unwrap();
        let interpreter_digest = backfill_runtime
            .as_ref()
            .or(native_environment.as_ref())
            .map_or_else(
                || identity::blob_digest(b"native fixture interpreter"),
                |observed| observed["image"].as_str().unwrap().to_owned(),
            );
        let abi = backfill_runtime
            .as_ref()
            .or(native_environment.as_ref())
            .map_or(
                if port_origin {
                    "cpython-313-fixture"
                } else {
                    "fixture-abi"
                },
                |observed| observed["abi"].as_str().unwrap(),
            );
        let bootstrap = include_bytes!("../../../python/rflow/_worker/bootstrap.py");
        let executor = [
            include_bytes!("../../../python/rflow/_worker/values.py").as_slice(),
            b"\n",
            include_bytes!("../../../python/rflow/_worker/task.py").as_slice(),
        ]
        .concat();
        let sdk = b"native fixture SDK observation";
        let mut environment_payload = object!({"interpreter_identity":interpreter,"interpreter_digest":interpreter_digest,"abi":abi,"platform_profile_id":p.profile_id,
            "dependency_files":[{"path":"builtin:rflow/bundle-v1","digest":identity::blob_digest(sdk),"size_bytes":sdk.len().to_string(),"role":"TRUSTED_BOOTSTRAP"},
            {"path":"builtin:rflow/_worker/bootstrap.py","digest":identity::blob_digest(bootstrap),"size_bytes":bootstrap.len().to_string(),"role":"TRUSTED_BOOTSTRAP"},
            {"path":"builtin:rflow/_worker/task.py","digest":identity::blob_digest(&executor),"size_bytes":executor.len().to_string(),"role":"TRUSTED_TASK_EXECUTOR"}],
            "editable_source_ids":[],"relevant_context_fields":[],"preparation":{"tag":"map","entries":{}},"closure_status":"OPAQUE_NONCACHEABLE"});
        if native_mapped {
            let authoring = include_bytes!("../../../python/rflow/authoring.py");
            environment_payload["dependency_files"].as_array_mut().unwrap().push(
                object!({"path":"builtin:rflow/authoring.py","digest":identity::blob_digest(authoring),
                    "size_bytes":authoring.len().to_string(),"role":"TRUSTED_BOOTSTRAP"}));
        }
        if let Some(observed) = &backfill_runtime {
            environment_payload["dependency_files"].as_array_mut().unwrap().push(
                object!({"path":"builtin:private-backfill/checkout-sdk","digest":observed["sdk"],
                    "size_bytes":observed["sdk_bytes"],"role":"TRUSTED_BOOTSTRAP"}));
            environment_payload["dependency_files"]
                .as_array_mut()
                .unwrap()
                .push(
                    object!({"path":"builtin:rflow/_worker/framing.py","digest":observed["framing"],
                    "size_bytes":observed["framing_bytes"],"role":"TRUSTED_BOOTSTRAP"}),
                );
        }
        let environment = record("environment", environment_payload, &p);
        store
            .register_environment(&owner, &event("command", 4), &environment)
            .unwrap();
        let execution = execution_policy::record(&p).unwrap();
        store
            .register_task_execution_policy(&owner, &event("command", 5), &execution)
            .unwrap();
        let approval=store.approve_trusted_compile(&owner,&event("command",6),&object!({"source_snapshot_ids":[source_id],"environment_id":environment["record_id"]})).unwrap();
        let construction = event("command", 7);
        let builder_launch = event("command", 8);
        let workflow_id = event("command", 9);
        // The observed-empty recovery control is an independent invocation,
        // like the real public fixture. SOURCE-owned recovery is deliberately
        // unsupported; all other fixture modes retain that parent composition.
        let standalone_recovery = cleanup_control
            || invocation_control
            || (sealing && discovery.is_some_and(|(bytes, _)| bytes.is_empty()));
        let mut source_command = object!({"schema_version":1,"command_id":event("command",230),"workspace":state(&store.connection).unwrap()["workspace_id"],"operation":"run_source",
            "arguments":{"source":path.join("source.py").to_str().unwrap(),"interpreter":"/fixture/python","cwd":path.to_str().unwrap(),"trust_project":true,
            "targets":[{"task_path":"down","output_name":"result"}]},"profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":owner.incarnation});
        if with_asset_reads {
            source_command["arguments"]["targets"]
                .as_array_mut()
                .unwrap()
                .push(object!({"task_path":"unused","output_name":"result"}));
        }
        collection_controls::target(&mut source_command);
        declared_expansion_controls::target(&mut source_command);
        if let Some(assignments) = &assignments {
            source_command["arguments"]["task_partitions"] = assignments.clone();
        }
        // Resources above are genuine pre-existing registrations. The SOURCE
        // composition reserves fresh optional child intents and the actual
        // construction/workflow slots consumed by this controller fixture.
        let absent_source = mapped.then(|| Snapshot::open(&path, &p).unwrap());
        if let Some(reader) = &absent_source {
            assert_eq!(reader.replay_source_command(&source_command).unwrap(), None);
        }
        if !standalone_recovery {
            store.begin_source_command(&source_command,
            &object!({"capture_policy":event("command",200),"execution_policy":event("command",201),"capture":event("command",202),"environment":event("command",203),"approval":event("command",204),
            "construction":construction,"launch":builder_launch,"workflow":workflow_id}),
              source_id.as_str().unwrap(),environment["record_id"].as_str().unwrap()).unwrap();
        }
        if let Some(reader) = &absent_source {
            assert_eq!(reader.replay_source_command(&source_command).unwrap(), None);
        }
        drop(absent_source);
        let pending_source = mapped.then(|| Snapshot::open(&path, &p).unwrap());
        if let Some(reader) = &pending_source {
            assert_eq!(
                reader.replay_source_command(&source_command),
                Err(Error("SOURCE_RECOVERY_REQUIRED"))
            );
            assert_eq!(reader.connection.total_changes(), 0);
        }
        drop(pending_source);
        let request = object!({"argv":["/bin/true"]});
        store.begin_construction(&owner,&construction,&object!({"operation":"trusted_builder","arguments":source_command["arguments"],"profile_id":p.profile_id,"trust_project":true}),
            &object!({"source_id":source_id,"environment_id":environment["record_id"],"approval_id":approval["record"]["record_id"],"policy_id":execution["record_id"],"launch_id":builder_launch,"launch_request_digest":identity::blob_digest(&identity::canonical(&request,p.limits).unwrap())})).unwrap();
        let launch = store.begin_launch(&builder_launch, &request).unwrap();
        let process = object!({"pid":"123","start_ticks":"456","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":"fixture-channel"});
        store.register_launch(&launch, &process).unwrap();
        drop(store.permit_launch(&launch).unwrap());
        let live_state = state(&store.connection).unwrap();
        if !standalone_recovery {
            assert_eq!(
                store.reject_source_selection(source_command["command_id"].as_str().unwrap()),
                Err(Error("UNFINISHED_LAUNCH"))
            );
        }
        assert_eq!(state(&store.connection).unwrap(), live_state);
        let exit = store
            .record_launch_exit(&launch, &process, Some(0), None)
            .unwrap();
        let ast = backfill_runtime.as_ref().map_or_else(
            || identity::blob_digest(b"fixture AST"),
            |observed| observed["ast"].as_str().unwrap().to_owned(),
        );
        let descriptor =
            object!({"kind":"PYTHON_AST_V1","interpreter_identity":interpreter,"ast_digest":ast});
        let implementation = identity::content_id("fingerprint", &descriptor, p.limits).unwrap();
        let resources = object!({"workers":"1","cpu_units":"1","memory_bytes":p.limit("memory_reservation_bytes").unwrap().to_string(),"staging_bytes":"0","log_bytes":p.limit("log_memory_bytes").unwrap().to_string(),"external":{}});
        let external = object!({"key":{"namespace":"fixture","path":["source"]},"scope":{"name":["local"],"account_scope":"local","resource_scope":"local"},"partition":null,
            "reference":{"namespace":"sdk","account_scope":"local","resource_scope":"local","locator":"fixture.txt","read_binding":"LOCATION_ONLY","version_id":null,"native_result_id":null,"schema_id":null,"observed_at_ms":"1","expires_at_ms":null,"integrity_digest":null,"observation_ids":[],"read_contract_id":null}});
        let task = |name: &str, bindings: Value| {
            let file = file_completion_abort.is_some() && name == "up";
            let mut task_resources = resources.clone();
            if file {
                task_resources["staging_bytes"] = discovery
                    .map_or(64, |case| case.0.len().max(64))
                    .to_string()
                    .into();
            }
            let mut result = object!({"path":name,"implementation":{"kind":"python","module":"rustflow_captured","qualname":if port_origin { name.to_owned() } else { format!("{name}.__wrapped__") },"source_identity":implementation,"environment_id":environment["record_id"]},
            "bindings":bindings,"outputs":[{"name":"result","optional":false,"codec":if file {"file"} else {"json"},"codec_version":"1","schema_id":null,"managed":true}],"control_rule":"all_success",
            "effect_contract":{"kind":if pure || (backfill_admission && name == "up") {"PURE"} else {"OPAQUE"},"adapter_id":null,"scope_id":null,"dedup_contract_id":null},"dependency_contract":{"mode":if pure {"DECLARED_TRUSTED"} else {"OPAQUE_NONCACHEABLE"},"code_ids":[implementation],"environment_id":environment["record_id"],"context_fields":[],"scope_observation_ids":[]},
            "configuration":{"tag":"map","entries":{}},"execution_policy_id":execution["record_id"],"resources":task_resources,"mapping_id":null,"partition_policy_id":null,"branch_contract_id":null,"continuation_contract_id":null,"required_validator_ids":[]});
            if (mapped && name != "down")
                || (port_origin && name == "up")
                || (consumer_probe && name == "down")
            {
                result["outputs"].as_array_mut().unwrap().insert(0,
                    object!({"name":"other","optional":false,"codec":"json","codec_version":"1","schema_id":null,"managed":true}));
            }
            if origin_pair && name == "up" {
                result["outputs"].as_array_mut().unwrap().push(
                    object!({"name":"right","optional":false,"codec":"json","codec_version":"1","schema_id":null,"managed":true}));
            }
            if name == "up" || (with_asset_reads && name == "unused") {
                for input in discovery_inputs {
                    result["bindings"][input] = object!({"kind":"literal","value":{"tag":"null"}});
                }
            }
            if name == "down" && discovery.is_some() {
                result["bindings"]["label"] =
                    object!({"kind":"literal","value":{"tag":"text","value":"fixed"}});
                result["bindings"]["seed"] = object!({"kind":"parameter","name":"seed"});
                result["bindings"]["run_marker"] = object!({"kind":"context","field":"run_id"});
                result["bindings"]["private_ref"] = object!({"kind":"secret","reference_id":"fixture-private","capability_scope":"task"});
            }
            if with_asset_reads && matches!(name, "up" | "down") {
                let request =
                    flow_model::asset::ExternalAssetRequest::parse(&external, p.limits).unwrap();
                let key = serde_json::from_value(external["key"].clone()).unwrap();
                let descriptor =
                    flow_model::asset_graph::descriptor_value(&key, &request, p.limits).unwrap();
                result["bindings"]["asset_source"] = object!({"kind":"literal","value":descriptor});
            }
            result
        };
        let mut data_bindings = object!({"x":{"kind":"output","task_path":"up","output_name":"result"},"y":{"kind":"output","task_path":"up","output_name":"result"}});
        if let Some((relation, _)) = &relations {
            data_bindings["x"]["mapping_relation_id"] = relation.clone().into();
            data_bindings["y"]["mapping_relation_id"] = relation.clone().into();
            data_bindings["y"]["task_path"] = "unused".into();
        }
        if partition_planner.is_some() {
            data_bindings["x"]["output_name"] = "other".into();
        }
        if sparse.is_some() {
            data_bindings["y"] = data_bindings["x"].clone();
        }
        let mut edges = object!([
            {"from_task":"up","to_task":"down","kind":"DATA","output_name":data_bindings["x"]["output_name"],"input_name":"x"},
            {"from_task":data_bindings["y"]["task_path"],"to_task":"down","kind":"DATA","output_name":data_bindings["y"]["output_name"],"input_name":"y"}
        ]);
        if sparse.is_some() {
            // Preserve the shared fixture's three-task workflow scope. The
            // sparse proof reads only the two DATA ports, not this control edge.
            edges.as_array_mut().unwrap().push(object!({
                "from_task":"unused","to_task":"down","kind":"CONTROL",
                "output_name":null,"input_name":null
            }));
        }
        let mut definition = record(
            "definition",
            object!({"dag_id":"native-dependency-fixture","tasks":[task("down",data_bindings),task("unused",object!({})),task("up",object!({}))],
            "edges":edges,"component_lock_ids":[],"construction_observation_ids":[],"parameters":{"tag":"map","entries":if discovery.is_some() {object!({"seed":{"tag":"int","decimal":"3"}})} else {object!({})}},"schedule_id":null,"partition_policy_ids":[],"required_outputs":[],"operational_policy_id":execution["record_id"]}),
            &p,
        );
        if exact_lineage {
            exact_upstream_tests::define(&mut definition, &p, task);
        }
        if origin_pair {
            definition["payload"]["tasks"][0]["bindings"] =
                object!({"payload":{"kind":"output","task_path":"up","output_name":"right"}});
            definition["payload"]["edges"] = object!([{"from_task":"up","to_task":"down","kind":"DATA","output_name":"right","input_name":"payload"}]);
            definition["record_id"] =
                identity::content_id("definition", &definition["payload"], p.limits)
                    .unwrap()
                    .into();
        }
        if with_asset_reads {
            definition["payload"]["asset_graph"] = object!({"external":[external],"aliases":[],"reads":[
                {"task_path":"up","input_name":"asset_source","key":external["key"]},
                {"task_path":"down","input_name":"asset_source","key":external["key"]}]});
            definition["record_id"] =
                identity::content_id("definition", &definition["payload"], p.limits)
                    .unwrap()
                    .into();
        }
        if cleanup_control {
            definition["payload"]["tasks"][0]["bindings"] =
                object!({"x":{"kind":"output","task_path":"up","output_name":"result"}});
            definition["payload"]["edges"] = object!([
                {"from_task":"up","to_task":"down","kind":"DATA","output_name":"result","input_name":"x"},
                {"from_task":"up","to_task":"unused","kind":"CONTROL","output_name":null,"input_name":null}]);
            definition["record_id"] =
                identity::content_id("definition", &definition["payload"], p.limits)
                    .unwrap()
                    .into();
        }
        collection_controls::definition(&mut definition, &p);
        declared_expansion_controls::definition(&mut definition, &p);
        task_unknown::controls::handler_definition(&store, &mut definition);
        let mapping = record(
            "source_map",
            object!({"source_snapshot_ids":[source_id],"entries":[]}),
            &p,
        );
        let mut proposal = object!({"definition":definition,"source_map":mapping,"implementation_identity":implementation,"implementation_descriptor":descriptor,"process_receipt":exit});
        if pure {
            proposal["configuration_resolutions"] = object!({});
        }
        let mut expected = constructions::read(&store.connection, &p, &construction)
            .unwrap()
            .unwrap()
            .into_owned(&store.connection)
            .unwrap();
        for (key, value) in proposal.as_object().unwrap() {
            expected[key] = value.clone();
        }
        expected["state"] = "COMMITTED".into();
        expected["construction_status"] = "OPAQUE_NONCACHEABLE".into();
        expected["validation"] = "SHAPE_AND_BINDINGS_ONLY".into();
        expected["execution_authorized"] = false.into();
        let mut next_state = state(&store.connection).unwrap();
        let next = next_state["last_sequence"]
            .as_str()
            .unwrap()
            .parse::<i64>()
            .unwrap()
            + 1;
        expected["committed_sequence"] = next.to_string().into();
        next_state["last_sequence"] = next.to_string().into();
        let members = [&definition["payload"], &mapping["payload"], &descriptor]
            .into_iter()
            .map(|value| canonical(value, &p).unwrap().len())
            .sum::<usize>();
        let compact = constructions::compact_outcome(&expected).unwrap();
        let exact = constructions::commit_bytes(
            canonical(&expected, &p).unwrap().len(),
            canonical(&compact, &p).unwrap().len(),
            members,
            canonical(&next_state, &p).unwrap().len(),
        )
        .unwrap();
        construction_short.payload["limits"]["transaction_batch_bytes"] =
            (exact - 1).to_string().into();
        construction_exact.payload["limits"]["transaction_batch_bytes"] = exact.to_string().into();
        let before_construction = state(&store.connection).unwrap();
        store.profile = &construction_short;
        assert_eq!(
            store.commit_construction(&owner, &construction, &proposal),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(state(&store.connection).unwrap(), before_construction);
        store.profile = &construction_exact;
        store.connection.execute_batch("CREATE TEMP TRIGGER construction_late_abort BEFORE UPDATE ON constructions WHEN NEW.state='COMMITTED' BEGIN SELECT RAISE(ABORT,'injected final construction update'); END;").unwrap();
        assert!(
            store
                .commit_construction(&owner, &construction, &proposal)
                .is_err()
        );
        assert_eq!(state(&store.connection).unwrap(), before_construction);
        for sql in [
            "SELECT count(*) FROM records WHERE created_sequence=?1",
            "SELECT count(*) FROM facts WHERE sequence=?1",
            "SELECT count(*) FROM read_projection_versions WHERE valid_from=?1",
            "SELECT count(*) FROM intents WHERE committed_sequence=?1",
        ] {
            assert_eq!(
                store
                    .connection
                    .query_row(sql, [next], |r| r.get::<_, i64>(0))
                    .unwrap(),
                0
            );
        }
        assert_eq!(
            constructions::read(&store.connection, &p, &construction)
                .unwrap()
                .unwrap()["state"],
            "INTENDED"
        );
        store
            .connection
            .execute_batch("DROP TRIGGER construction_late_abort;")
            .unwrap();
        let constructed = store
            .commit_construction(&owner, &construction, &proposal)
            .unwrap();
        store.profile = &p;
        if exact_lineage {
            exact_upstream_tests::exercise(
                store,
                &source_command,
                &definition,
                Selection {
                    interpreter_identity: &interpreter,
                    interpreter_digest: &interpreter_digest,
                    abi,
                    profile_id: &p.profile_id,
                },
                bootstrap,
                &path,
            );
            return;
        }
        constructions::member_tests::verify_fixture(&store, &constructed);
        let workspace = state(&store.connection).unwrap()["workspace_id"].clone();
        let mut workflow_command = object!({"schema_version":1,"command_id":workflow_id,"workspace":workspace,"operation":"run_workflow",
            "arguments":{"construction_id":construction,"construction_request_digest":constructed["request_digest"],"targets":[{"task_path":"down","output_name":"result"}]},"profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":owner.incarnation});
        if with_asset_reads {
            workflow_command["arguments"]["targets"]
                .as_array_mut()
                .unwrap()
                .push(object!({"task_path":"unused","output_name":"result"}));
        }
        collection_controls::target(&mut workflow_command);
        declared_expansion_controls::target(&mut workflow_command);
        if let Some(assignments) = &assignments {
            workflow_command["arguments"]["task_partitions"] = assignments.clone();
        }
        if mapped && !standalone_recovery {
            // Independently assembled against real registered spaces above;
            // neither the assignments nor expected request come from derivation.
            assert_eq!(
                store.source_workflow_request(&source_command).unwrap(),
                workflow_command
            );
        }
        let before_selection = state(&store.connection).unwrap();
        if invocation_control {
            invocation_segments::controls::check(&mut store, &workflow_command);
            if task_publication::controls::requested() {
                task_publication::controls::check(&mut store, &workflow_id);
                break 'native_fixture;
            }
            if task_proposals::controls::requested() {
                task_proposals::controls::check(
                    &mut store,
                    &workflow_id,
                    task_proposals::controls::Profiles {
                        short_events: &cleanup_short,
                        short_bytes: &mut resolution_short_bytes,
                        exact: &mut resolution_exact,
                        short_response: &mut proposal_short_response,
                        exact_response: &mut proposal_exact_response,
                    },
                );
                break 'native_fixture;
            }
            if task_unknown::controls::requested() {
                task_unknown::controls::check(&mut store, &workflow_id);
                break 'native_fixture;
            }
            // Reuse the same genuine cancellation transaction controls under
            // an acquired successor: full rollback, inherited work, one-short
            // bytes and exact success must include its new authority reference.
            let measured = cancellation_controls::measure(&mut store, &workflow_id, "up");
            batch_short.payload["limits"]["transaction_batch_bytes"] =
                (measured.batch_bytes - 1).to_string().into();
            batch_exact.payload["limits"]["transaction_batch_bytes"] =
                measured.batch_bytes.to_string().into();
            cancellation_controls::verify(
                &mut store,
                &p,
                &batch_short,
                &batch_exact,
                &workflow_id,
                "up",
                measured,
            );
            workflow_recovery::closed_controls(
                &mut store,
                &workflow_id,
                cancellation_controls::image,
                workflow_recovery::ClosureProfiles {
                    short_events: &closure_short_events,
                    short_bytes: &mut closure_short_bytes,
                    exact: &mut closure_exact,
                },
            );
            break 'native_fixture;
        }
        if cleanup_control {
            cleanup::controls::intent(
                &mut store,
                &p,
                &cleanup_short,
                &mut cleanup_short_bytes,
                &mut cleanup_exact,
                &workflow_command,
                cleanup::controls::ResolutionProfiles {
                    no_events: &resolution_no_events,
                    short_bytes: &mut resolution_short_bytes,
                    exact: &mut resolution_exact,
                },
            );
            break 'native_fixture;
        }
        if !standalone_recovery {
            assert_eq!(
                store.reject_source_selection(source_command["command_id"].as_str().unwrap()),
                Err(Error("SOURCE_REJECTION_NOT_DETERMINISTIC"))
            );
            assert_eq!(state(&store.connection).unwrap(), before_selection);
            assert_eq!(
                store.reject_source_partition_selection(
                    source_command["command_id"].as_str().unwrap()
                ),
                Err(Error("SOURCE_REJECTION_NOT_DETERMINISTIC"))
            );
            assert_eq!(state(&store.connection).unwrap(), before_selection);
            // Exercise native parent agreement with the complete genuine SOURCE/
            // construction chain valid. An actual child cannot add, drop or
            // substitute the complete original assignment map.
            for task_partitions in [
                Value::Null,
                object!({}),
                object!({"up":{
            "space_revision_id":format!("partition_space:sha256:{}", "a".repeat(64)),"member_index":0}}),
            ] {
                let mut changed = workflow_command.clone();
                changed["arguments"]["task_partitions"] = task_partitions;
                assert_eq!(
                    source_commands::verify_workflow_parent(
                        &store.connection,
                        &p,
                        &changed,
                        Some(&owner)
                    ),
                    Err(Error("WORKFLOW_SCOPE_MISMATCH"))
                );
                assert_eq!(state(&store.connection).unwrap(), before_selection);
            }
            for targets in [
                None,
                Some(object!([{"task_path":"unused","output_name":"result"}])),
                Some(object!([{"task_path":"down","output_name":null}])),
            ] {
                let mut changed = workflow_command.clone();
                match targets {
                    Some(value) => changed["arguments"]["targets"] = value,
                    None => {
                        changed["arguments"]
                            .as_object_mut()
                            .unwrap()
                            .remove("targets");
                    }
                }
                assert_eq!(
                    store.begin_workflow(
                        &changed,
                        &event("run", 9),
                        &object!({"down":event("command",20),"up":event("command",10)})
                    ),
                    Err(Error("WORKFLOW_SCOPE_MISMATCH"))
                );
                assert_eq!(state(&store.connection).unwrap(), before_selection);
            }
        }
        if !port_origin {
            for commands in [
                object!({"down":event("command",20)}),
                if mapped || with_asset_reads {
                    object!({"down":event("command",20),"up":event("command",10),"unknown":event("command",15)})
                } else {
                    object!({"down":event("command",20),"up":event("command",10),"unused":event("command",15)})
                },
            ] {
                assert_eq!(
                    store.begin_workflow(&workflow_command, &event("run", 9), &commands),
                    Err(Error("INVALID_WORKFLOW_SCOPE"))
                );
                assert_eq!(state(&store.connection).unwrap(), before_selection);
            }
            let mut children = object!({"down":event("command",20),"up":event("command",10)});
            declared_expansion_controls::commands(&mut children);
            if collection_controls::requested() {
                children["collector"] = event("command", 30).into();
            }
            if mapped || with_asset_reads {
                children["unused"] = event("command", 15).into();
            }
            let operation =
                read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            let work = read_operation::remaining_work(&store.connection);
            workflows::arm_preparation_probe();
            let probed = store.begin_workflow(&workflow_command, &event("run", 9), &children);
            assert_eq!(probed, Err(Error("WORKFLOW_PREPARATION_PROBE")));
            let preparation_cost = work
                - workflows::take_preparation_remaining().expect("real pre-write gate reached");
            assert_eq!(
                operation.finish(&store.connection, probed),
                Err(Error("WORKFLOW_PREPARATION_PROBE"))
            );
            assert_eq!(state(&store.connection).unwrap(), before_selection);
            for allowed in [preparation_cost - 1, 0] {
                let operation =
                    read_operation::Operation::begin(&store.connection, &p, Instant::now())
                        .unwrap();
                read_operation::step(&store.connection, work - allowed).unwrap();
                let refused = store.begin_workflow(&workflow_command, &event("run", 9), &children);
                assert_eq!(refused, Err(Error("RESOURCE_LIMIT")));
                assert_eq!(
                    operation.finish(&store.connection, refused),
                    Err(Error("RESOURCE_LIMIT"))
                );
                assert_eq!(state(&store.connection).unwrap(), before_selection);
            }
            let operation =
                read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            read_operation::step(&store.connection, work - preparation_cost).unwrap();
            let began = store
                .begin_workflow(&workflow_command, &event("run", 9), &children)
                .unwrap();
            operation.finish(&store.connection, Ok(())).unwrap();
            assert_eq!(began["command"], workflow_command);
            if discovery.is_some() {
                let before = state(&store.connection).unwrap();
                assert_eq!(
                    store
                        .prepare_workflow_keyed_expansion(
                            &workflow_id,
                            "down",
                            &event("command", 244)
                        )
                        .err()
                        .map(|e| e.0),
                    Some("WORKFLOW_PARENT_NOT_COMPLETE")
                );
                assert_eq!(state(&store.connection).unwrap(), before);
            }
            if cancellation_controls {
                let measured = cancellation_controls::measure(&mut store, &workflow_id, "up");
                // Test-only diagnostic ceilings, not valid successor profiles or a
                // claim to support smaller public transaction envelopes.
                batch_short.payload["limits"]["transaction_batch_bytes"] =
                    (measured.batch_bytes - 1).to_string().into();
                batch_exact.payload["limits"]["transaction_batch_bytes"] =
                    measured.batch_bytes.to_string().into();
                cancellation_controls::verify(
                    &mut store,
                    &p,
                    &batch_short,
                    &batch_exact,
                    &workflow_id,
                    "up",
                    measured,
                );
                break 'native_fixture;
            }
            let operation =
                read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            let initial_work = read_operation::remaining_work(&store.connection);
            let initial_proof = workflows::initial(&store.connection, &p, &workflow_id)
                .unwrap()
                .unwrap();
            assert_eq!(
                initial_proof["records"]["plan"]["payload"]["selected_units"]
                    .as_array()
                    .unwrap()
                    .len(),
                workflow_command["arguments"]["targets"]
                    .as_array()
                    .unwrap()
                    .len()
            );
            let plan_cost = initial_work - read_operation::remaining_work(&store.connection);
            operation.finish(&store.connection, Ok(())).unwrap();
            let before_budget = state(&store.connection).unwrap();
            for allowed in [plan_cost - 1, 0] {
                let operation =
                    read_operation::Operation::begin(&store.connection, &p, Instant::now())
                        .unwrap();
                read_operation::step(&store.connection, initial_work - allowed).unwrap();
                let refused = workflows::initial(&store.connection, &p, &workflow_id);
                assert!(refused.is_err());
                assert_eq!(
                    operation.finish(&store.connection, refused).map(|_| ()),
                    Err(Error("RESOURCE_LIMIT"))
                );
                assert_eq!(state(&store.connection).unwrap(), before_budget);
            }
            assert_eq!(
                workflows::initial(&store.connection, &p, &workflow_id)
                    .unwrap()
                    .unwrap(),
                initial_proof
            );
        }
        let port_binding = port_origin.then(|| {
            let scope = object!({"name":["fixture"],"account_scope":"local","resource_scope":"fixture"});
            let key = asset_record(&mut store, &owner, 380, "asset_key", object!({"namespace":"fixture","path":["named"]}));
            let asset = asset_record(&mut store, &owner, 381, "asset_definition", object!({"asset_key_id":key,"revision":"1","kind":"MANAGED","description":"","owners":[],"tags":{},"partition_space_id":null,"inputs":[],"producer_names":["fixture"],"check_contract_ids":[],"automation_policy_id":null,"publication_scope":["fixture"]}));
            let up_footprint = if origin_pair { object!([{"task_path":"up","output_name":"other"},{"task_path":"up","output_name":"result"},{"task_path":"up","output_name":"right"}]) } else { object!([{"task_path":"up","output_name":"other"},{"task_path":"up","output_name":"result"}]) };
            let producer = asset_record(&mut store, &owner, 382, "producer_binding", object!({"producer_name":"fixture","definition_id":definition["record_id"],"environment_id":environment["record_id"],"scope":scope,"outputs":[{"asset_key_id":key,"asset_definition_id":asset,"output":{"task_path":"up","output_name":"other"}}],"subset_capability":"TASK_ANCESTOR_CLOSED","execution_task_paths":["up"],"execution_footprint":up_footprint,"effect_scope_ids":[],"unscoped_effects":true}));
            let binding = asset_record(&mut store, &owner, 383, "asset_binding", object!({"asset_key_id":key,"asset_definition_id":asset,"scope":scope,"partition":null,"target":{"kind":"PRODUCED","producer_binding_id":producer,"output":{"task_path":"up","output_name":"other"}}}));
            let result_key = asset_record(&mut store, &owner, 384, "asset_key", object!({"namespace":"fixture","path":["ordinary"]}));
            let result_asset = asset_record(&mut store, &owner, 385, "asset_definition", object!({"asset_key_id":result_key,"revision":"1","kind":"MANAGED","description":"","owners":[],"tags":{},"partition_space_id":null,"inputs":[],"producer_names":["fixture"],"check_contract_ids":[],"automation_policy_id":null,"publication_scope":["fixture"]}));
            let result_producer = asset_record(&mut store, &owner, 386, "producer_binding", object!({"producer_name":"fixture","definition_id":definition["record_id"],"environment_id":environment["record_id"],"scope":scope,"outputs":[{"asset_key_id":result_key,"asset_definition_id":result_asset,"output":{"task_path":"up","output_name":"result"}}],"subset_capability":"TASK_ANCESTOR_CLOSED","execution_task_paths":["up"],"execution_footprint":up_footprint,"effect_scope_ids":[],"unscoped_effects":true}));
            let result_binding = asset_record(&mut store, &owner, 387, "asset_binding", object!({"asset_key_id":result_key,"asset_definition_id":result_asset,"scope":scope,"partition":null,"target":{"kind":"PRODUCED","producer_binding_id":result_producer,"output":{"task_path":"up","output_name":"result"}}}));
            (key, binding, result_binding, scope, Snapshot::open(&path, &p).unwrap())
        });
        if origin_pair {
            use flow_model::workflow::partitions::ports::{TaskOwner, TaskPort};
            let definition_id = definition["record_id"].as_str().unwrap();
            let up = TaskOwner::new(definition_id, "up", p.limits).unwrap();
            let down = TaskOwner::new(definition_id, "down", p.limits).unwrap();
            let right = TaskPort::named_output(&up, "right", p.limits).unwrap();
            let other = TaskPort::named_output(&up, "other", p.limits).unwrap();
            let payload = TaskPort::input(&down, "payload", p.limits).unwrap();
            let source = std::fs::read(&captured_file).unwrap();
            let cut = publication::cut(&store.connection).unwrap();
            let constructed_at = constructed["committed_sequence"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap();
            let selected = store
                .read_constructed_named_consumer(&construction, cut, &right, &payload)
                .unwrap();
            assert_eq!(selected.ports(), (&right, &payload));
            assert_eq!(
                selected.construction_request_digest(),
                constructed["request_digest"].as_str().unwrap()
            );
            assert_eq!(
                selected.environment_id(),
                environment["record_id"].as_str().unwrap()
            );
            selected
                .verify_selection(&source, ("rustflow_captured", "down"), (3, 13))
                .unwrap();
            assert_eq!(
                selected.verify_selection(&source, ("rustflow_captured", "up"), (3, 13)),
                Err(Error("PORT_EXECUTABLE_CALLABLE_MISMATCH"))
            );
            assert_eq!(
                selected.verify_selection(b"modified", ("rustflow_captured", "down"), (3, 13)),
                Err(Error("PORT_EXECUTABLE_SOURCE_MISMATCH"))
            );
            assert_eq!(
                selected.verify_selection(&source, ("rustflow_captured", "down"), (3, 14)),
                Err(Error("PORT_EXECUTABLE_ENVIRONMENT_MISMATCH"))
            );
            assert!(matches!(
                store.read_constructed_named_consumer(&construction, cut, &other, &payload),
                Err(Error("PORT_CONSUMER_EDGE_MISMATCH"))
            ));
            assert!(matches!(
                store.read_constructed_named_consumer(
                    &construction,
                    constructed_at - 1,
                    &right,
                    &payload
                ),
                Err(Error("PORT_CONSTRUCTION_NOT_AT_CUT"))
            ));
            let wrong_id =
                identity::content_id("definition", &object!({"other":true}), p.limits).unwrap();
            let wrong_down = TaskOwner::new(&wrong_id, "down", p.limits).unwrap();
            let wrong_payload = TaskPort::input(&wrong_down, "payload", p.limits).unwrap();
            assert!(matches!(
                store.read_constructed_named_consumer(&construction, cut, &right, &wrong_payload),
                Err(Error("PORT_CONSUMER_DEFINITION_MISMATCH"))
            ));
        }
        let down_binding = consumer_probe.then(|| {
            let scope = object!({"name":["fixture"],"account_scope":"local","resource_scope":"fixture"});
            let key = asset_record(&mut store, &owner, 390, "asset_key", object!({"namespace":"fixture","path":["down-origin"]}));
            let asset = asset_record(&mut store, &owner, 391, "asset_definition", object!({"asset_key_id":key,"revision":"1","kind":"MANAGED","description":"","owners":[],"tags":{},"partition_space_id":null,"inputs":[],"producer_names":["fixture"],"check_contract_ids":[],"automation_policy_id":null,"publication_scope":["fixture"]}));
            let producer = asset_record(&mut store, &owner, 392, "producer_binding", object!({"producer_name":"fixture","definition_id":definition["record_id"],"environment_id":environment["record_id"],"scope":scope,"outputs":[{"asset_key_id":key,"asset_definition_id":asset,"output":{"task_path":"down","output_name":"other"}}],"subset_capability":"TASK_ANCESTOR_CLOSED","execution_task_paths":["down","up"],"execution_footprint":[{"task_path":"down","output_name":"other"},{"task_path":"down","output_name":"result"},{"task_path":"up","output_name":"other"},{"task_path":"up","output_name":"result"},{"task_path":"up","output_name":"right"}],"effect_scope_ids":[],"unscoped_effects":true}));
            asset_record(&mut store, &owner, 393, "asset_binding", object!({"asset_key_id":key,"asset_definition_id":asset,"scope":scope,"partition":null,"target":{"kind":"PRODUCED","producer_binding_id":producer,"output":{"task_path":"down","output_name":"other"}}}))
        });
        let mut upstream = None;
        let mut downstream = String::new();
        let mut deferred_input_controls = None;
        for (n, name) in [(10usize, "up"), (15, "unused"), (20, "down")] {
            if origin_pair && name == "unused" {
                continue;
            }
            let command_id = event("command", n);
            let header = state(&store.connection).unwrap();
            let mut command = object!({"schema_version":1,"command_id":command_id,"workspace":header["workspace_id"],"operation":"run","arguments":{"construction_id":construction,"construction_request_digest":constructed["request_digest"],"task_path":name},"profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":owner.incarnation});
            if !port_origin {
                command["arguments"]["workflow_id"] = workflow_id.clone().into();
            }
            if let Some(assignments) = &assignments {
                command["arguments"]["partition"] = assignments[name].clone();
            }
            if let Some(prior) = upstream.as_ref().filter(|_| name == "down") {
                command["arguments"]["input_results"] = object!({"x":{"producer_command_id":event("command",10),"output_name":"result","result_id":prior},"y":{"producer_command_id":event("command",10),"output_name":"result","result_id":prior}});
                if mapped {
                    command["arguments"]["input_results"]["y"]["producer_command_id"] =
                        event("command", 15).into();
                }
            }
            let binding = Binding {
                channel_id: event("channel", n),
                incarnation: owner.incarnation.clone(),
                owner_generation: owner.generation as u64,
                run_id: event("run", 9),
                attempt_id: event("attempt", n),
                segment_id: event("segment", n),
                task_path: name.into(),
            };
            let mut spawn = object!({"argv":["/fixture/python","-I","-S","-c","@rustflow:python-worker/1"],"cwd":path.to_str().unwrap(),"environment":{},"bootstrap":{"interpreter_digest":interpreter_digest,"source_digest":identity::blob_digest(bootstrap),
                "binding":{"channel_id":binding.channel_id,"incarnation":binding.incarnation,"owner_generation":binding.owner_generation.to_string(),"run_id":binding.run_id,"attempt_id":binding.attempt_id,"segment_id":binding.segment_id,"task_path":binding.task_path},"profile_id":p.profile_id}});
            if file_completion_abort.is_some() {
                let context = store
                    .review_construction_task(
                        &owner,
                        &command,
                        &interpreter,
                        &interpreter_digest,
                        "fixture-abi",
                    )
                    .unwrap();
                spawn = store.file_task_spawn_request(&context, spawn).unwrap();
            }
            if origin_pair && name == "down" {
                let mut missing = command.clone();
                missing["arguments"]
                    .as_object_mut()
                    .unwrap()
                    .remove("input_results");
                assert!(matches!(
                    store.review_construction_task(
                        &owner,
                        &missing,
                        &interpreter,
                        &interpreter_digest,
                        "cpython-313-fixture",
                    ),
                    Err(Error("UNRESOLVED_TASK_DEPENDENCIES"))
                ));
                assert!(matches!(
                    flow_model::environment::match_selection(
                        &environment,
                        &Selection {
                            interpreter_identity: &interpreter,
                            interpreter_digest: &interpreter_digest,
                            abi: "cpython-314-fixture",
                            profile_id: &p.profile_id,
                        },
                        p.limits,
                    ),
                    Err(Error("ENVIRONMENT_MISMATCH"))
                ));
                // A well-shaped selector is not a committed workspace
                // Result. Neither a local receipt nor equal bytes supplies it.
                let uncommitted = format!("result:{}", identity::blob_digest(b"uncommitted right"));
                command["arguments"]["input_results"] = object!({
                    "payload":{"producer_command_id":event("command",10),"output_name":"right","result_id":uncommitted}
                });
                assert_eq!(
                    store.review_construction_task(
                        &owner,
                        &command,
                        &interpreter,
                        &interpreter_digest,
                        "cpython-313-fixture",
                    ),
                    Err(Error("INPUT_RESULT_NOT_COMMITTED"))
                );
            }
            let admitted = store.admit_construction_task(
                &owner,
                AdmissionSpec {
                    command: &command,
                    selection: Selection {
                        interpreter_identity: &interpreter,
                        interpreter_digest: &interpreter_digest,
                        abi,
                        profile_id: &p.profile_id,
                    },
                    binding: &binding,
                    launch_intent_id: &event("command", n + 1),
                    spawn_request: &spawn,
                },
            );
            if name == "unused" && !mapped {
                assert!(matches!(admitted, Err(Error("WORKFLOW_SCOPE_MISMATCH"))));
                assert_eq!(state(&store.connection).unwrap(), header);
                continue;
            }
            if origin_pair && name == "down" {
                // The previously refused producer completion also leaves
                // its native workspace reservation held.
                assert_eq!(admitted.err(), Some(Error("RESOURCE_BUSY")));
                assert_eq!(state(&store.connection).unwrap(), header);
                let (_, up_binding, _, _, _) = port_binding.as_ref().unwrap();
                let down_binding = down_binding.as_ref().unwrap();
                let up = event("command", 10);
                let reader = Snapshot::open(&path, &p).unwrap();
                let prior = reader.read_admitted_port_origin(&up, up_binding).unwrap();
                let mut bytes = fs::read(&captured_file).unwrap();
                prior
                    .verify_source_and_callable(&bytes, "rustflow_captured", "up")
                    .unwrap();
                assert_eq!(prior.portable_python(), Some((3, 13)));
                assert_eq!(
                    prior.verify_source_and_callable(&bytes, "rustflow_captured", "down"),
                    Err(Error("PORT_EXECUTABLE_CALLABLE_MISMATCH"))
                );
                bytes.push(b'\n');
                assert_eq!(
                    prior.verify_source_and_callable(&bytes, "rustflow_captured", "down"),
                    Err(Error("PORT_EXECUTABLE_SOURCE_MISMATCH"))
                );
                assert_eq!(
                    reader.read_admitted_port_origin(&up, down_binding),
                    Err(Error("PORT_ADMITTED_IMPLEMENTATION_MISMATCH"))
                );
                assert_eq!(
                    reader.read_admitted_port_origin(&command_id, down_binding),
                    Err(Error("PORT_ADMISSION_NOT_AT_CUT"))
                );
                assert_eq!(state(&store.connection).unwrap(), header);
                return;
            }
            let admitted = admitted.unwrap_or_else(|error| panic!("admit {name}: {error:?}"));
            if consumer_probe {
                if name == "up" {
                    // Try the exact named result through real workspace
                    // validation, with synthetic process fixture evidence.
                    let launch = store.admitted_task_launch(&admitted, &spawn).unwrap();
                    let process = object!({"pid":"10","start_ticks":"567","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":binding.channel_id});
                    store
                        .register_admitted_process(&admitted, &launch, &process)
                        .unwrap();
                    drop(store.permit_launch(&launch).unwrap());
                    store
                        .task_execution_permit(&admitted)
                        .unwrap()
                        .authorize(&binding, &process)
                        .unwrap();
                    let mut proposal =
                        completion(&binding, object!({"tag":"int","decimal":"20"}), &p);
                    let slots = proposal["payload"]["entries"]["output_slots"]["items"]
                        .as_array_mut()
                        .unwrap();
                    let clone_slot = |name: &str| {
                        let mut slot = slots[0].clone();
                        slot["entries"]["output_name"]["value"] = name.into();
                        slot
                    };
                    let other = clone_slot("other");
                    let right = clone_slot("right");
                    slots.insert(0, other);
                    slots.push(right);
                    let exit = store
                        .record_launch_exit(&launch, &process, Some(0), None)
                        .unwrap();
                    let before = state(&store.connection).unwrap();
                    assert_eq!(
                        store.commit_task_completion(&admitted, &proposal, &exit),
                        Err(Error("UNSUPPORTED_TASK_COMPLETION"))
                    );
                    assert_eq!(state(&store.connection).unwrap(), before);
                    continue;
                }
                unreachable!("consumer probe ends at refusal");
            }
            if let Some((key, binding_id, result_binding, scope, old)) = port_binding {
                assert_eq!(name, "up");
                let command = command["command_id"].as_str().unwrap();
                assert_eq!(
                    old.read_admitted_port_origin(command, &binding_id),
                    Err(Error("PORT_ADMISSION_NOT_AT_CUT"))
                );
                let reader = Snapshot::open(&path, &p).unwrap();
                let state_before = state(&store.connection).unwrap();
                let exact = reader
                    .read_admitted_port_origin(command, &binding_id)
                    .unwrap();
                assert_eq!(
                    reader.read_admitted_port_origin(command, &result_binding),
                    Err(Error("RESERVED_RESULT_PORT"))
                );
                assert_eq!(
                    exact,
                    reader
                        .read_admitted_port_origin(command, &binding_id)
                        .unwrap()
                );
                assert_eq!(
                    exact.port().owner().definition_id(),
                    definition["record_id"]
                );
                assert_eq!(exact.port().owner().task_path(), "up");
                assert_eq!(exact.port().name(), "other");
                assert_eq!(
                    exact.admitted_plan_id(),
                    admitted.receipt()["plan"]["record_id"]
                );
                assert_eq!(
                    exact.source_digest(),
                    admitted.receipt()["context"]["source_digest"]
                );
                assert_eq!(exact.environment_id(), environment["record_id"]);
                assert_eq!(exact.slice().asset_key_id(), key);
                assert!(exact.slice().partition().is_none());
                assert_eq!(exact.slot().binding, binding_id);
                let coordinate = flow_model::release::AssetCoordinate {
                    asset_key_id: key,
                    scope: serde_json::from_value(scope).unwrap(),
                    partition: None,
                };
                assert_eq!(exact.slot().coordinate, coordinate.id(p.limits).unwrap());
                let contract = flow_model::result_bundle::MaterializedOutputContract::new(vec![
                    exact.slot().clone(),
                ])
                .unwrap();
                assert_eq!(
                    contract.writes("fixture").unwrap().scopes(),
                    std::slice::from_ref(exact.write_scope())
                );
                assert_eq!(state(&store.connection).unwrap(), state_before);
                let bytes = fs::read(&captured_file).unwrap();
                let mut changed = bytes.clone();
                changed[0] = if changed[0] == b'#' { b'!' } else { b'#' };
                assert_eq!(exact.callable(), ("rustflow_captured", "up"));
                assert_eq!(exact.portable_python(), Some((3, 13)));
                exact
                    .verify_source_and_callable(&bytes, "rustflow_captured", "up")
                    .unwrap();
                let export = match origin_fixture.unwrap() {
                    PortOriginFixture::Scalar => {
                        native_executable_origin_round_trip(
                            &exact,
                            std::str::from_utf8(&bytes).unwrap(),
                        );
                        "RF_PORT_ORIGIN_FIXTURE"
                    }
                    PortOriginFixture::Named => "RF_NAMED_ORIGIN_FIXTURE",
                    PortOriginFixture::ConsumerProbe => unreachable!(),
                };
                assert_eq!(
                    exact.verify_source_and_callable(&changed, "rustflow_captured", "up"),
                    Err(Error("PORT_EXECUTABLE_SOURCE_MISMATCH"))
                );
                assert_eq!(
                    exact.verify_source_and_callable(&bytes, "_flow_local_source", "up"),
                    Err(Error("PORT_EXECUTABLE_CALLABLE_MISMATCH"))
                );
                fs::write(&captured_file, changed).unwrap();
                let rejected = reader.read_admitted_port_origin(command, &binding_id);
                fs::write(&captured_file, bytes).unwrap();
                assert_eq!(rejected, Err(Error("CORRUPT_SOURCE_BYTES")));
                assert_eq!(
                    reader
                        .read_admitted_port_origin(command, &binding_id)
                        .unwrap(),
                    exact
                );
                if let Some(destination) = std::env::var_os(export) {
                    let destination = std::path::PathBuf::from(destination);
                    assert!(!destination.exists());
                    let mut fixture = object!({"binding":binding_id,"command":command,"source":String::from_utf8(fs::read(&captured_file).unwrap()).unwrap()});
                    if origin_pair {
                        fixture["construction"] = construction.clone().into();
                    }
                    fs::write(path.join("port-origin-test.json"), fixture.to_string()).unwrap();
                    drop(reader);
                    drop(old);
                    drop(store);
                    fs::rename(&path, &destination).unwrap();
                }
                return;
            }
            if guard_measurement && name == "up" {
                discovery_controls::ordinary_guard_history_controls(
                    &mut store,
                    &owner,
                    AdmissionSpec {
                        command: &command,
                        selection: Selection {
                            interpreter_identity: &interpreter,
                            interpreter_digest: &interpreter_digest,
                            abi: "fixture-abi",
                            profile_id: &p.profile_id,
                        },
                        binding: &binding,
                        launch_intent_id: &event("command", n + 1),
                        spawn_request: &spawn,
                    },
                );
                break 'native_fixture;
            }
            if name == "down" && !pure && file_completion_abort.is_none() {
                let expected = &admitted.receipt()["context"]["input_provenance"];
                // Independent read-only corruption campaigns must follow the
                // lifecycle writes, not consume their existing owner lifetime.
                deferred_input_controls = Some((command.clone(), expected.clone()));
            }
            if name == "up" && !pure && file_completion_abort.is_none() {
                admission_projection_controls(
                    &store,
                    command["command_id"].as_str().unwrap(),
                    false,
                );
            }
            let active_state = state(&store.connection).unwrap();
            if !standalone_recovery {
                assert_eq!(
                    store.reject_source_selection(source_command["command_id"].as_str().unwrap()),
                    Err(Error("RESOURCE_BUSY"))
                );
            }
            assert_eq!(state(&store.connection).unwrap(), active_state);
            let launch = store.admitted_task_launch(&admitted, &spawn).unwrap();
            let mut stages = if file_completion_abort.is_some() {
                store.prepare_task_file_stages(&admitted, &launch).unwrap()
            } else {
                std::collections::BTreeMap::new()
            };
            if file_completion_abort.is_some() {
                let paths = store
                    .task_stage_paths(&admitted.receipt()["context"])
                    .unwrap();
                for output in declared_expansion_controls::file_output_names() {
                    fs::write(
                        paths[*output].as_str().unwrap(),
                        discovery.map_or(b"phase-file-bytes".as_slice(), |case| case.0),
                    )
                    .unwrap();
                }
            }
            let process = object!({"pid":n.to_string(),"start_ticks":"567","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":binding.channel_id});
            store
                .register_admitted_process(&admitted, &launch, &process)
                .unwrap();
            drop(store.permit_launch(&launch).unwrap());
            store
                .task_execution_permit(&admitted)
                .unwrap()
                .authorize(&binding, &process)
                .unwrap();
            // The sparse condition fixture needs the registered asset and
            // exact durable launch together, before completion is accepted.
            let sparse_active = sparse.as_ref().map(|sparse| {
                let binding = sparse.register_binding(&mut store, &path, &definition, &environment);
                let active_cut = Snapshot::open(&path, &p).unwrap().cut;
                (binding, active_cut)
            });
            if mapped && name == "down" {
                mapped_permit_preparation_controls(&store, &admitted);
            }
            let value = if name == "up" || mapped && name == "unused" {
                object!({"tag":"text","value":"x".repeat(value_len)})
            } else {
                object!({"tag":"int","decimal":"7"})
            };
            let mut proposal = completion(&binding, value, &p);
            if mapped && name != "down" {
                let slots = proposal["payload"]["entries"]["output_slots"]["items"]
                    .as_array_mut()
                    .unwrap();
                let mut other = slots[0].clone();
                other["entries"]["output_name"]["value"] = "other".into();
                slots.insert(0, other);
            }
            if file_completion_abort.is_some() {
                let slot = proposal["payload"]["entries"]["output_slots"]["items"][0]["entries"]
                    .as_object_mut()
                    .unwrap();
                slot.remove("value");
                slot.insert("codec".into(), object!({"tag":"text","value":"file"}));
                declared_expansion_controls::file_proposal(&mut proposal);
            }
            let exit = store
                .record_launch_exit(&launch, &process, Some(0), None)
                .unwrap();
            if let Some(abort) = file_completion_abort {
                let blob = store
                    .install_computed_blob(stages.remove("result").unwrap(), &launch)
                    .unwrap();
                let mut file_blobs = std::collections::BTreeMap::new();
                for output in declared_expansion_controls::file_output_names() {
                    if *output != "result" {
                        let other = store
                            .install_computed_blob(stages.remove(*output).unwrap(), &launch)
                            .unwrap();
                        file_blobs.insert((*output).to_owned(), other);
                    }
                }
                let blob_path = path.join(format!(
                    "blob-{}",
                    blob.digest.strip_prefix("sha256:").unwrap()
                ));
                assert_eq!(
                    fs::read(&blob_path).unwrap(),
                    discovery.map_or(b"phase-file-bytes".as_slice(), |case| case.0)
                );
                let before = state(&store.connection).unwrap();
                let tables = [
                    "records",
                    "facts",
                    "task_output_slots",
                    "task_completions",
                    "read_projection_versions",
                    "runtime_admissions",
                    "file_outputs",
                ];
                let snapshot = |c: &Connection| {
                    tables.map(|table| {
                        let mut statement = c
                            .prepare(&format!("SELECT * FROM {table} ORDER BY rowid"))
                            .unwrap();
                        let columns = statement.column_count();
                        statement
                            .query_map([], |row| {
                                (0..columns)
                                    .map(|index| row.get::<_, rusqlite::types::Value>(index))
                                    .collect::<Result<Vec<_>, _>>()
                            })
                            .unwrap()
                            .collect::<Result<Vec<_>, _>>()
                            .unwrap()
                    })
                };
                let before_rows = snapshot(&store.connection);
                let reached = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let signal = reached.clone();
                store
                    .connection
                    .update_hook(Some(
                        move |action: rusqlite::hooks::Action, _: &str, table: &str, _: i64| {
                            if action == rusqlite::hooks::Action::SQLITE_INSERT {
                                let bit = match table {
                                    "records" => 1,
                                    "facts" => 2,
                                    "task_output_slots" => 4,
                                    "task_completions" => 8,
                                    _ => 0,
                                };
                                signal.fetch_or(bit, std::sync::atomic::Ordering::SeqCst);
                            }
                        },
                    ))
                    .unwrap();
                if abort {
                    store.connection.execute_batch("CREATE TEMP TRIGGER late_completion_abort BEFORE UPDATE ON runtime_admissions WHEN NEW.state='TERMINAL' AND EXISTS(SELECT 1 FROM task_completions WHERE command_id=NEW.command_id) AND EXISTS(SELECT 1 FROM task_output_slots WHERE command_id=NEW.command_id) BEGIN SELECT RAISE(ABORT,'injected after output and completion writes'); END;").unwrap();
                }
                file_blobs.insert("result".to_owned(), blob);
                let result = store.commit_output_set_completion(
                    &admitted,
                    &proposal,
                    &exit,
                    file_blobs,
                    std::collections::BTreeMap::new(),
                );
                if abort {
                    assert_eq!(result.unwrap_err(), Error("STORAGE_IO"));
                    if discovery.is_some() {
                        assert_eq!(
                            store
                                .prepare_keyed_discovery(&command_id, "result", &[])
                                .err()
                                .map(|e| e.0),
                            Some("EXPANSION_PRODUCER_INCOMPLETE")
                        );
                    }
                    assert_eq!(reached.load(std::sync::atomic::Ordering::SeqCst), 15);
                    assert_eq!(state(&store.connection).unwrap(), before);
                    assert_eq!(snapshot(&store.connection), before_rows);
                    for table in ["task_output_slots", "task_completions"] {
                        assert_eq!(
                            store
                                .connection
                                .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                                    .get::<_, i64>(0))
                                .unwrap(),
                            0
                        );
                    }
                    assert_eq!(
                        store
                            .connection
                            .query_row(
                                "SELECT count(*) FROM records WHERE domain='result'",
                                [],
                                |r| r.get::<_, i64>(0)
                            )
                            .unwrap(),
                        0
                    );
                    assert!(store.connection.query_row("SELECT state='ADMITTED' AND terminal_sequence IS NULL FROM runtime_admissions WHERE command_id=?1",[command_id.as_str()],|r|r.get::<_,bool>(0)).unwrap());
                    assert_eq!(
                        launch::read_body(&store.connection, &p, launch.id()).unwrap()["state"],
                        "QUIESCENT"
                    );
                } else {
                    let result = result.unwrap();
                    assert_eq!(
                        result["outputs"]["result"]["result"]["payload"]["codec"],
                        "file"
                    );
                    assert_eq!(result["resources_released"], true);
                    if declared_expansion_controls::requested() {
                        declared_expansion_controls::check(
                            &mut store,
                            &result,
                            AdmissionSpec {
                                command: &command,
                                selection: Selection {
                                    interpreter_identity: &interpreter,
                                    interpreter_digest: &interpreter_digest,
                                    abi: "fixture-abi",
                                    profile_id: &p.profile_id,
                                },
                                binding: &binding,
                                launch_intent_id: &event("command", n + 1),
                                spawn_request: &spawn,
                            },
                        );
                        break 'native_fixture;
                    }
                    if let Some((bytes, expected)) = discovery {
                        discovery_controls::check(
                            &mut store,
                            &result,
                            &blob_path,
                            discovery_controls::DiscoveryControlCase {
                                bytes,
                                expected,
                                sealing,
                            },
                            &graph_profiles,
                            &discovery_inputs
                                .iter()
                                .map(|name| (*name).to_owned())
                                .collect::<Vec<_>>(),
                        );
                        if collection_controls::requested()
                            || discovery_controls::membership_witness_requested()
                        {
                            break 'native_fixture;
                        }
                    }
                    let mut consumer = command.clone();
                    consumer["command_id"] = event("command", 20).into();
                    consumer["arguments"]["task_path"] = "down".into();
                    consumer["arguments"]["input_results"] = object!({
                        "x":{"producer_command_id":command_id,"output_name":"result","result_id":result["outputs"]["result"]["result"]["record_id"]},
                        "y":{"producer_command_id":command_id,"output_name":"result","result_id":result["outputs"]["result"]["result"]["record_id"]}});
                    let task = flow_model::task_context::select_task(&definition, "down", p.limits)
                        .unwrap();
                    let cut = state(&store.connection).unwrap()["last_sequence"]
                        .as_str()
                        .unwrap()
                        .parse()
                        .unwrap();
                    let operation =
                        read_operation::Operation::begin(&store.connection, &p, Instant::now())
                            .unwrap();
                    let expected = data_inputs::provenance(
                        &store.connection,
                        &p,
                        &consumer,
                        &definition,
                        task,
                        cut,
                    )
                    .unwrap();
                    operation.finish(&store.connection, Ok(())).unwrap();
                    assert_eq!(expected["y"]["codec"], "file");
                    input_verification_controls(&store, &consumer, &definition, &expected);
                }
                store
                    .connection
                    .update_hook(None::<fn(rusqlite::hooks::Action, &str, &str, i64)>)
                    .unwrap();
                assert_eq!(
                    fs::read(&blob_path).unwrap(),
                    discovery.map_or(b"phase-file-bytes".as_slice(), |case| case.0)
                );
                drop(store);
                if sealing {
                    let recovered = discovery.is_some_and(|(bytes, _)| bytes.is_empty());
                    if recovered {
                        let reopened = Store::open(&path, &p).unwrap();
                        assert_eq!(reopened.stamp.generation, owner.generation + 2);
                        drop(reopened);
                    } else {
                        let refused = if discovery
                            .is_some_and(|(bytes, _)| bytes == discovery_controls::EXACT_KEYED_ROWS)
                        {
                            // The exact-key fixture retained child allocations;
                            // opening a new writer cannot implicitly take them over.
                            "WORKFLOW_RECOVERY_REQUIRED"
                        } else {
                            "UNFINISHED_LAUNCH"
                        };
                        assert_eq!(Store::open(&path, &p).err().map(|e| e.0), Some(refused));
                    }
                    let reader = Snapshot::open(&path, &p).unwrap();
                    let seal = reader
                        .workflow_expansion_seal(&event("command", 250))
                        .unwrap()
                        .unwrap();
                    assert_eq!(
                        seal["record"]["payload"]["workflow"]["owner_generation"],
                        owner.generation.to_string()
                    );
                    assert_eq!(
                        state(&reader.connection).unwrap()["generation"],
                        (owner.generation + if recovered { 2 } else { 0 }).to_string()
                    );
                    drop(reader);
                }
                if discovery.is_some_and(|(_, error)| error.is_none()) && !abort {
                    let reopened = Snapshot::open(&path, &p).unwrap();
                    let intent = event("command", 241);
                    let observed = reopened.keyed_discovery(&intent).unwrap().unwrap();
                    assert_eq!(
                        observed["record"]["payload"]["producer"]["command_id"],
                        command_id
                    );
                    drop(reopened);
                }
                fs::remove_dir_all(path).unwrap();
                return;
            }
            // Snapshot pins the native cut, not a long-lived SQLite transaction.
            // A later observed completion must remain uncommitted at this cut.
            let prior_completion =
                (task_candidate && !completion_scope).then(|| Snapshot::open(&path, &p).unwrap());
            let completed = store
                .commit_task_completion(&admitted, &proposal, &exit)
                .unwrap();
            if let Some(sparse) = &sparse {
                assert_eq!(name, "up");
                let (binding, active_cut) = sparse_active.unwrap();
                if let Some(PartitionPlannerFixture::SparseRecordAuthority { durable }) =
                    partition_planner
                {
                    drop(prior_completion);
                    sparse.check_record_authority(
                        store,
                        &path,
                        &workflow_id,
                        &completed,
                        &binding,
                        durable,
                    );
                    return;
                }
                sparse.check(
                    &mut store,
                    &path,
                    &workflow_id,
                    &completed,
                    (&binding, active_cut),
                    native_environment.as_ref(),
                );
                if native_mapped {
                    drop(prior_completion);
                    drop(store);
                    let destination = std::path::PathBuf::from(
                        std::env::var_os("RF_MAPPED_ORIGIN_FIXTURE").unwrap(),
                    );
                    assert!(!destination.exists());
                    fs::rename(&path, destination).unwrap();
                }
                return;
            }
            if let Some(weekly) = &weekly {
                assert_eq!(name, "up");
                weekly.check(
                    &mut store,
                    &path,
                    &workflow_id,
                    &completed,
                    &definition,
                    &environment,
                );
                return;
            }
            if let Some(prior) = prior_completion {
                let before = cancellation_controls::image(&prior.connection);
                assert_eq!(
                    prior.native_output_impact(&command_id, "result", None),
                    Err(Error("INPUT_RESULT_NOT_COMMITTED"))
                );
                assert_eq!(cancellation_controls::image(&prior.connection), before);
                assert_eq!(prior.connection.total_changes(), 0);
            }
            if completion_scope {
                // This fresh fixture is used only through its first completed
                // task. Never reopen an inactive retained owner for controls.
                populated_completion_scope_tests::check(
                    &mut store,
                    &p,
                    &mut batch_exact,
                    &mut batch_short,
                    &command,
                    &completed,
                );
                return;
            }
            if name == "up" && !pure && file_completion_abort.is_none() {
                admission_projection_controls(
                    &store,
                    command["command_id"].as_str().unwrap(),
                    true,
                );
            }
            if name == "up" {
                upstream = Some(completed["outputs"]["result"]["result"]["record_id"].clone());
            } else {
                downstream = command_id;
            }
        }
        let required = workflows::completion_batch_size(&store, &workflow_id).unwrap();
        batch_short.payload["limits"]["transaction_batch_bytes"] =
            Value::String((required - 1).to_string());
        batch_exact.payload["limits"]["transaction_batch_bytes"] =
            Value::String(required.to_string());
        let before_finish = state(&store.connection).unwrap();
        let counts = |c: &Connection| {
            c.query_row("SELECT (SELECT count(*) FROM facts),(SELECT count(*) FROM intents),(SELECT count(*) FROM read_projection_versions),(SELECT terminal_sequence FROM workflows WHERE command_id=?1)", [&workflow_id], |r| Ok((r.get::<_,i64>(0)?,r.get::<_,i64>(1)?,r.get::<_,i64>(2)?,r.get::<_,Option<i64>>(3)?))).unwrap()
        };
        let before_counts = counts(&store.connection);
        let mut finalization_budget = None;
        if !pure {
            let operation =
                read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            let start = read_operation::remaining_work(&store.connection);
            workflows::arm_finalization_probe();
            let result = store.finish_workflow(&workflow_id);
            assert_eq!(result, Err(Error("WORKFLOW_FINALIZATION_PROBE")));
            let precommit_cost = start
                - workflows::take_finalization_remaining()
                    .expect("full precommit boundary reached");
            // A deliberate refusal also meters SQLite transaction rollback.
            // Successful commit hands off at the earlier precommit boundary.
            let cost = start - read_operation::remaining_work(&store.connection);
            assert_eq!(
                operation.finish(&store.connection, result),
                Err(Error("WORKFLOW_FINALIZATION_PROBE"))
            );
            for allowed in [cost, cost - 1, 0] {
                let operation =
                    read_operation::Operation::begin(&store.connection, &p, Instant::now())
                        .unwrap();
                read_operation::step(&store.connection, start - allowed).unwrap();
                workflows::arm_finalization_probe();
                let result = store.finish_workflow(&workflow_id);
                let reached = workflows::take_finalization_remaining();
                let expected = if allowed == cost {
                    "WORKFLOW_FINALIZATION_PROBE"
                } else {
                    "RESOURCE_LIMIT"
                };
                assert_eq!(
                    operation.finish(&store.connection, result),
                    Err(Error(expected))
                );
                if allowed == cost {
                    assert!(reached.is_some());
                }
                assert_eq!(state(&store.connection).unwrap(), before_finish);
                assert_eq!(counts(&store.connection), before_counts);
            }
            for allowed in [precommit_cost - 1, 0] {
                let operation =
                    read_operation::Operation::begin(&store.connection, &p, Instant::now())
                        .unwrap();
                read_operation::step(&store.connection, start - allowed).unwrap();
                let result = store.finish_workflow(&workflow_id);
                assert_eq!(
                    operation.finish(&store.connection, result),
                    Err(Error("RESOURCE_LIMIT"))
                );
                assert_eq!(state(&store.connection).unwrap(), before_finish);
                assert_eq!(counts(&store.connection), before_counts);
            }
            finalization_budget = Some((start, precommit_cost));
        }
        store.profile = &batch_short;
        workflows::take_finalization_quota();
        assert_eq!(
            store.finish_workflow(&workflow_id),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            workflows::take_finalization_quota(),
            Some(required),
            "one-short refusal must reach aggregate write admission"
        );
        assert_eq!(state(&store.connection).unwrap(), before_finish);
        assert_eq!(counts(&store.connection), before_counts);
        store.profile = &batch_exact;
        let exact_operation = finalization_budget.map(|(start, cost)| {
            let operation =
                read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            read_operation::step(&store.connection, start - cost).unwrap();
            operation
        });
        let finished = store.finish_workflow(&workflow_id).unwrap();
        if let Some(operation) = exact_operation {
            operation.finish(&store.connection, Ok(())).unwrap();
        }
        assert_eq!(workflows::take_finalization_quota(), Some(required));
        // Cold native replay still authenticates the larger history under the
        // smaller prospective write quota; the preceding operation is finished.
        assert_eq!(
            store.workflow_outcome(&finished["command"]).unwrap(),
            Some(finished.clone())
        );
        store.profile = &p;
        if mapped {
            assert_eq!(finished["execution"], "SUCCEEDED");
            assert_eq!(finished["tasks"].as_object().unwrap().len(), 3);
        }
        let stored: (i64,i64,i64) = store.connection.query_row("SELECT length(f.canonical_body),length(p.body),length(w.body) FROM facts f JOIN read_projection_versions p ON p.entity_key=f.entity_id AND p.valid_from=f.sequence JOIN read_projection_versions w ON w.entity_key='workspace' AND w.valid_from=f.sequence WHERE f.kind='WORKFLOW_COMPLETED' AND f.entity_id=?1", [&workflow_id], |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        // The public response remains expanded; persistence contains exact task
        // references. Independently derive those references rather than equating
        // logical response length with the compact fact's write quota.
        let mut compact = finished.clone();
        compact["tasks"] = Value::Object(finished["tasks"].as_object().unwrap().iter().map(|(path, task)| {
            let reference = if task["resolution"] == "REUSED" {
                object!({"format":1,"kind":"REUSED", "resolution_command_id":task["resolution_command_id"],
                    "origin_workflow_id":task["origin_workflow_id"],"origin_command_id":task["origin_command_id"],
                    "origin_completion_sequence":task["origin_completion_sequence"],"reuse_decision_sequence":task["reuse_decision_sequence"],
                    "committed_sequence":task["committed_sequence"]})
            } else {
                object!({"format":1,"kind":"COMPLETED","command_id":task["command_id"],
                    "request_digest":task["request_digest"],"committed_sequence":task["committed_sequence"]})
            };
            (path.clone(), reference)
        }).collect());
        let compact_bytes = canonical(&compact, &p).unwrap();
        let actual_bytes: Vec<u8> = store
            .connection
            .query_row(
                "SELECT canonical_body FROM facts WHERE kind='WORKFLOW_COMPLETED' AND entity_id=?1",
                [&workflow_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(actual_bytes, compact_bytes);
        assert_eq!(stored.0 as usize, compact_bytes.len());
        assert_eq!(stored.0, stored.1);
        assert_eq!(required, (stored.0 + stored.1 + stored.2) as usize);
        assert_eq!(
            store.workflow_outcome(&finished["command"]).unwrap(),
            Some(finished.clone())
        );
        eprintln!(
            "workflow_completion_write_bytes={required} fact={} projection={} workspace={} logical={} mapped={mapped} pure={pure} cold_exact_write_and_replay=true one_short_aggregate_reached=true",
            stored.0,
            stored.1,
            stored.2,
            canonical(&finished, &p).unwrap().len()
        );
        let after_counts = counts(&store.connection);
        assert_eq!(after_counts.0, before_counts.0 + 1);
        assert_eq!(after_counts.1, before_counts.1);
        assert_eq!(after_counts.2, before_counts.2 + 2);
        assert!(after_counts.3.is_some());
        // A separate genuine cut immediately before terminal publication tests
        // cut authority without holding a reader across the entire workflow.
        let terminal_cut_reader = mapped.then(|| Snapshot::open(&path, &p).unwrap());
        let source_finished = store
            .finish_source_command(source_command["command_id"].as_str().unwrap())
            .unwrap();
        assert_eq!(
            store.source_outcome(&source_command).unwrap().unwrap(),
            source_finished
        );
        if let Some(reader) = &terminal_cut_reader {
            assert_eq!(
                reader.replay_source_command(&source_command),
                Err(Error("SOURCE_RECOVERY_REQUIRED"))
            );
            assert_eq!(reader.connection.total_changes(), 0);
        }
        drop(terminal_cut_reader);
        let scope =
            object!({"name":["fixture"],"account_scope":"local","resource_scope":"fixture"});
        let partition = if let Some(assignments) = &assignments {
            object!({"space_revision_id":assignments["down"]["space_revision_id"],
                "values":{"day":{"tag":"int","decimal":"0"}}})
        } else {
            Value::Null
        };
        let key = asset_record(
            &mut store,
            &owner,
            30,
            "asset_key",
            object!({"namespace":"fixture","path":["down"]}),
        );
        let asset = asset_record(
            &mut store,
            &owner,
            31,
            "asset_definition",
            object!({"asset_key_id":key,"revision":"1","kind":"MANAGED","description":"","owners":[],"tags":{},"partition_space_id":partition.get("space_revision_id").unwrap_or(&Value::Null),"inputs":[],"producer_names":["fixture"],"check_contract_ids":[],"automation_policy_id":null,"publication_scope":["fixture"]}),
        );
        let task_paths = if mapped {
            object!(["down", "unused", "up"])
        } else {
            object!(["down", "up"])
        };
        let footprint = if mapped {
            object!([{"task_path":"down","output_name":"result"},
                {"task_path":"unused","output_name":"other"},{"task_path":"unused","output_name":"result"},
                {"task_path":"up","output_name":"other"},{"task_path":"up","output_name":"result"}])
        } else {
            object!([{"task_path":"down","output_name":"result"},{"task_path":"up","output_name":"result"}])
        };
        let producer = asset_record(
            &mut store,
            &owner,
            32,
            "producer_binding",
            object!({"producer_name":"fixture","definition_id":definition["record_id"],"environment_id":environment["record_id"],"scope":scope,"outputs":[{"asset_key_id":key,"asset_definition_id":asset,"output":{"task_path":"down","output_name":"result"}}],"subset_capability":"TASK_ANCESTOR_CLOSED","execution_task_paths":task_paths,"execution_footprint":footprint,"effect_scope_ids":[],"unscoped_effects":!pure}),
        );
        let binding = asset_record(
            &mut store,
            &owner,
            33,
            "asset_binding",
            object!({"asset_key_id":key,"asset_definition_id":asset,"scope":scope,"partition":partition,"target":{"kind":"PRODUCED","producer_binding_id":producer,"output":{"task_path":"down","output_name":"result"}}}),
        );
        let old = Snapshot::open(&path, &p).unwrap();
        let materialization_started = Instant::now();
        let materialization_operation =
            read_operation::Operation::begin(&store.connection, &p, materialization_started)
                .unwrap();
        let materialization_initial = read_operation::remaining_work(&store.connection);
        let materialized = store.record_asset_materialization(
            &owner,
            &event("command", 34),
            &binding,
            &downstream,
            &object!({"tag":"map","entries":{}}),
        );
        let materialization_work =
            materialization_initial - read_operation::remaining_work(&store.connection);
        eprintln!(
            "native_materialization_work={materialization_work} mapped={mapped} elapsed_ms={} result={:?}",
            materialization_started.elapsed().as_millis(),
            materialized.as_ref().map(|_| ()).map_err(|error| error.0)
        );
        let materialized = materialization_operation
            .finish(&store.connection, materialized)
            .unwrap();
        let id = materialized["record"]["record_id"].as_str().unwrap();
        assert_eq!(
            old.materialization_dependencies(id),
            Err(Error("CONTEXT_NOT_AT_CUT"))
        );
        assert_eq!(
            old.materialization_impact(id, None),
            Err(Error("CONTEXT_NOT_AT_CUT"))
        );
        drop(old);
        // The native-output parity and quota matrix is a separate query
        // family. Run it at the same cut before starting the pinned reader's
        // lifetime, rather than spending that lifetime on unrelated checks.
        let (impact_cut, original_impact) = {
            let reader = Snapshot::open(&path, &p).unwrap();
            let impact = reader.materialization_impact(id, None).unwrap();
            assert_eq!(impact["consumers"], object!([]));
            native_output_impact_controls(&reader, &downstream, &impact);
            (reader.cut, impact)
        };
        let snapshot = Snapshot::open(&path, &p).unwrap();
        assert_eq!(snapshot.cut, impact_cut);
        // A warm read must not let the shared asset registration operation
        // substitute another requested record domain.
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
        context_records::read(
            &snapshot.connection,
            &p,
            &owner,
            snapshot.cut,
            &key,
            context_records::Kind::Asset("asset_key"),
        )
        .unwrap();
        assert_eq!(
            context_records::read(
                &snapshot.connection,
                &p,
                &owner,
                snapshot.cut,
                &key,
                context_records::Kind::Asset("asset_definition")
            ),
            Err(Error("INVALID_RECORD"))
        );
        operation.finish(&snapshot.connection, Ok(())).unwrap();
        let expected = snapshot.materialization_dependencies(id).unwrap();
        assert_eq!(
            expected["inputs"]["x"]["proof"]["result_id"],
            upstream.unwrap()
        );
        assert!(
            !serde_json::to_string(&expected)
                .unwrap()
                .contains(&"x".repeat(100))
        );
        // Prove the pinned reader survives an unrelated later registration
        // before running the independent quota/deadline scenarios below. Those
        // scenarios must not assume this reader's finite lifetime is extended.
        asset_record(
            &mut store,
            &owner,
            35,
            "asset_key",
            object!({"namespace":"fixture","path":["unrelated"]}),
        );
        assert_eq!(snapshot.materialization_dependencies(id).unwrap(), expected);
        let before = state(&snapshot.connection).unwrap();
        // Stronger passive metadata oracle, captured outside the measured work
        // operations. This observation also consumes real Snapshot lifetime.
        let recovery_image = cancellation_controls::image(&store.connection);
        let recovery_header = fs::read(store.root.path("format.json")).unwrap();
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
        let initial = read_operation::remaining_work(&snapshot.connection);
        assert_eq!(snapshot.materialization_dependencies(id).unwrap(), expected);
        let cost = initial - read_operation::remaining_work(&snapshot.connection);
        operation.finish(&snapshot.connection, Ok(())).unwrap();
        assert!(cost > value_len && cost < initial);
        for allowed in [cost - 1, 0] {
            let operation =
                read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
            read_operation::step(&snapshot.connection, initial - allowed).unwrap();
            assert_eq!(
                snapshot.materialization_dependencies(id),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(
                operation.finish(&snapshot.connection, Ok(())),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(state(&snapshot.connection).unwrap(), before);
        }
        assert_eq!(snapshot.materialization_dependencies(id).unwrap(), expected);
        let impact = snapshot.materialization_impact(id, None).unwrap();
        assert_eq!(impact, original_impact);
        let operation =
            read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
        let initial = read_operation::remaining_work(&snapshot.connection);
        assert_eq!(snapshot.materialization_impact(id, None).unwrap(), impact);
        let cost = initial - read_operation::remaining_work(&snapshot.connection);
        operation.finish(&snapshot.connection, Ok(())).unwrap();
        for allowed in [cost - 1, 0] {
            let operation =
                read_operation::Operation::begin(&snapshot.connection, &p, Instant::now()).unwrap();
            read_operation::step(&snapshot.connection, initial - allowed).unwrap();
            assert_eq!(
                snapshot.materialization_impact(id, None),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(
                operation.finish(&snapshot.connection, Ok(())),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(state(&snapshot.connection).unwrap(), before);
        }
        // Finishing a work refusal releases that operation's latch, not this
        // Snapshot's opening-anchored lifetime. Never renew the reader merely
        // to make this final additional recovery observation positive.
        let lifetime = std::time::Duration::from_millis(
            u64::try_from(p.limit("reader_lifetime_ms").unwrap()).unwrap(),
        );
        let recovery_changes = snapshot.connection.total_changes();
        assert_eq!(recovery_changes, 0);
        let recovery_start = snapshot.opened_at.elapsed();
        let recovered = snapshot.materialization_impact(id, None);
        let recovery_end = snapshot.opened_at.elapsed();
        assert_eq!(snapshot.connection.total_changes(), recovery_changes);
        match recovered {
            Ok(recovered) => {
                assert_eq!(recovered, impact);
                eprintln!(
                    "late_impact_recovery=LIVE_POSITIVE_RECOVERY mapped={} pure={} before_ns={} after_ns={} lifetime_ns={}",
                    mapped,
                    pure,
                    recovery_start.as_nanos(),
                    recovery_end.as_nanos(),
                    lifetime.as_nanos(),
                );
            }
            Err(Error("ARTIFACT_DEADLINE")) => {
                assert!(
                    recovery_end >= lifetime,
                    "impact deadline before Snapshot expiry"
                );
                eprintln!(
                    "late_impact_recovery=EXPIRED_NOT_POSITIVE_RECOVERY mapped={} pure={} before_ns={} after_ns={} lifetime_ns={}",
                    mapped,
                    pure,
                    recovery_start.as_nanos(),
                    recovery_end.as_nanos(),
                    lifetime.as_nanos(),
                );
                assert_eq!(
                    cancellation_controls::image(&store.connection),
                    recovery_image
                );
                assert_eq!(
                    fs::read(store.root.path("format.json")).unwrap(),
                    recovery_header
                );
                assert_eq!(state(&snapshot.connection).unwrap(), before);
                assert_eq!(
                    snapshot.materialization_impact(id, None),
                    Err(Error("ARTIFACT_DEADLINE"))
                );
                assert_eq!(snapshot.connection.total_changes(), 0);
                eprintln!(
                    "late_impact_same_expired_reader=REFUSED mapped={} pure={}",
                    mapped, pure
                );
            }
            Err(error) => panic!(
                "unexpected late impact recovery refusal {error:?}, ages {recovery_start:?}..{recovery_end:?}"
            ),
        }
        assert_eq!(
            cancellation_controls::image(&store.connection),
            recovery_image
        );
        assert_eq!(
            fs::read(store.root.path("format.json")).unwrap(),
            recovery_header
        );
        assert_eq!(state(&snapshot.connection).unwrap(), before);
        assert_eq!(snapshot.connection.total_changes(), 0);
        // Tighten only this test reader's reply allowance. Its registered
        // context/profile identity and all document/work limits remain intact.
        // New independent readers observe the later unrelated registration.
        // Every dependency/impact field remains equal except the explicit cut.
        let fresh_cut = state(&snapshot.connection).unwrap()["last_sequence"].clone();
        let mut fresh_expected = expected.clone();
        fresh_expected["read_cut"] = fresh_cut.clone();
        let mut fresh_impact = impact.clone();
        fresh_impact["read_cut"] = fresh_cut;
        let reply_bytes = canonical(&fresh_expected, &p).unwrap().len();
        assert!(canonical(&definition, &p).unwrap().len() > reply_bytes);
        let mut bounded = parse_profile();
        bounded.query_bytes = reply_bytes;
        let exact = Snapshot::open(&path, &bounded).unwrap();
        assert_eq!(
            exact.materialization_dependencies(id).unwrap(),
            fresh_expected
        );
        drop(exact);
        bounded.query_bytes = reply_bytes - 1;
        let short = Snapshot::open(&path, &bounded).unwrap();
        assert_eq!(
            short.materialization_dependencies(id),
            Err(Error("RESOURCE_LIMIT"))
        );
        drop(short);
        let impact_bytes = canonical(&fresh_impact, &p).unwrap().len();
        assert!(reply_bytes > impact_bytes);
        for (allowed, succeeds) in [(impact_bytes, true), (impact_bytes - 1, false)] {
            bounded.query_bytes = allowed;
            let reader = Snapshot::open(&path, &bounded).unwrap();
            let result = reader.materialization_impact(id, None);
            if succeeds {
                assert_eq!(result.unwrap(), fresh_impact);
            } else {
                assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            }
        }
        let mut fresh_native = fresh_impact.clone();
        fresh_native
            .as_object_mut()
            .unwrap()
            .remove("materialization_id");
        fresh_native["source_kind"] = "NATIVE_TASK_OUTPUT".into();
        let native_bytes = canonical(&fresh_native, &p).unwrap().len();
        for allowed in [native_bytes, native_bytes - 1] {
            bounded.query_bytes = allowed;
            let reader = Snapshot::open(&path, &bounded).unwrap();
            let result = reader.native_output_impact(&downstream, "result", None);
            if allowed == native_bytes {
                assert_eq!(result.unwrap(), fresh_native);
            } else {
                assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
            }
            assert_eq!(reader.connection.total_changes(), 0);
        }
        let mut expired = Snapshot::open(&path, &p).unwrap();
        expired.opened_at = crate::deadline_clock::now()
            .checked_sub(std::time::Duration::from_millis(
                p.limit("reader_lifetime_ms").unwrap() as u64,
            ))
            .unwrap();
        assert_eq!(
            expired.materialization_dependencies(id),
            Err(Error("ARTIFACT_DEADLINE"))
        );
        assert_eq!(
            expired.materialization_impact(id, None),
            Err(Error("ARTIFACT_DEADLINE"))
        );
        assert_eq!(
            expired.native_output_impact(&downstream, "result", None),
            Err(Error("ARTIFACT_DEADLINE"))
        );
        assert_eq!(
            expired.workflow_outcome(&workflow_id),
            Err(Error("ARTIFACT_DEADLINE"))
        );
        assert_eq!(
            expired.source_outcome(source_command["command_id"].as_str().unwrap()),
            Err(Error("ARTIFACT_DEADLINE"))
        );
        drop(expired);
        assert_eq!(state(&snapshot.connection).unwrap(), before);
        drop(snapshot);
        if mapped {
            // Both ordinary native producers have equal Result content, and
            // both named outputs on each producer are equal too. Only exact
            // physical command/output selection may identify the observed edge.
            let reader = Snapshot::open(&path, &p).unwrap();
            let before = cancellation_controls::image(&reader.connection);
            let alternate = &relations.as_ref().unwrap().1;
            let mut native_results = Vec::new();
            for (number, task_path, input, hour, status) in [
                (10, "up", "x", "0", "PAIR_INCLUDED"),
                (15, "unused", "y", "1", "PAIR_EXCLUDED"),
            ] {
                let command = event("command", number);
                let observed = reader
                    .native_output_impact(&command, "result", None)
                    .unwrap();
                assert_eq!(observed["source_kind"], "NATIVE_TASK_OUTPUT");
                assert!(observed.get("materialization_id").is_none());
                assert_eq!(observed["producer_command_id"], command);
                assert_eq!(observed["task_path"], task_path);
                assert_eq!(observed["output_name"], "result");
                assert_eq!(
                    observed["result_id"],
                    expected["inputs"][input]["proof"]["result_id"]
                );
                assert_eq!(
                    observed["partition"],
                    object!({
                        "space_revision_id":assignments.as_ref().unwrap()[task_path]["space_revision_id"],
                        "values":{"hour":{"tag":"int","decimal":hour}}
                    })
                );
                let edges = observed["consumers"].as_array().unwrap();
                assert_eq!(edges.len(), 1);
                assert_eq!(edges[0]["materialization_id"], id);
                assert_eq!(edges[0]["input_name"], input);
                assert_eq!(edges[0]["proof"]["producer_command_id"], command);
                let other = reader
                    .native_output_impact(&command, "other", None)
                    .unwrap();
                assert_eq!(other["result_id"], observed["result_id"]);
                assert_eq!(other["consumers"], object!([]));
                let mut annotated = observed.clone();
                annotated["mapping_relation_id"] = alternate.clone().into();
                annotated["consumers"][0]["relation_status"] = status.into();
                assert_eq!(
                    reader
                        .native_output_impact(&command, "result", Some(alternate))
                        .unwrap(),
                    annotated
                );
                native_results.push(observed["result_id"].clone());
            }
            assert_eq!(native_results[0], native_results[1]);
            assert_eq!(cancellation_controls::image(&reader.connection), before);
            assert_eq!(reader.connection.total_changes(), 0);
            drop(reader);
            let (command, expected) = deferred_input_controls.take().unwrap();
            input_verification_controls(&store, &command, &definition, &expected);
            mapped_substitution_controls(
                &store,
                &command,
                &definition,
                &expected,
                &relations.as_ref().unwrap().1,
            );
            mapped_passive_operation_controls(
                &path,
                &p,
                id,
                source_command["command_id"].as_str().unwrap(),
                &source_finished,
                diagnostic_budget,
            );
            eprintln!("late_impact_downstream_controls=COMPLETE mapped=true pure={pure}");
            drop(store);
            if diagnostic_budget.is_none() {
                fs::remove_dir_all(path).unwrap();
            }
            return;
        }
        let old = Snapshot::open(&path, &p).unwrap();
        let key_up = asset_record(
            &mut store,
            &owner,
            36,
            "asset_key",
            object!({"namespace":"fixture","path":["up"]}),
        );
        let def_up = asset_record(
            &mut store,
            &owner,
            37,
            "asset_definition",
            object!({"asset_key_id":key_up,"revision":"1","kind":"MANAGED","description":"","owners":[],"tags":{},"partition_space_id":null,"inputs":[],"producer_names":["fixture"],"check_contract_ids":[],"automation_policy_id":null,"publication_scope":["fixture"]}),
        );
        let prod_up = asset_record(
            &mut store,
            &owner,
            38,
            "producer_binding",
            object!({"producer_name":"fixture","definition_id":definition["record_id"],"environment_id":environment["record_id"],"scope":scope,"outputs":[{"asset_key_id":key_up,"asset_definition_id":def_up,"output":{"task_path":"up","output_name":"result"}}],"subset_capability":"TASK_ANCESTOR_CLOSED","execution_task_paths":["down","up"],"execution_footprint":[{"task_path":"down","output_name":"result"},{"task_path":"up","output_name":"result"}],"effect_scope_ids":[],"unscoped_effects":!pure}),
        );
        let bind_up = asset_record(
            &mut store,
            &owner,
            39,
            "asset_binding",
            object!({"asset_key_id":key_up,"asset_definition_id":def_up,"scope":scope,"partition":null,"target":{"kind":"PRODUCED","producer_binding_id":prod_up,"output":{"task_path":"up","output_name":"result"}}}),
        );
        let mat_up = store
            .record_asset_materialization(
                &owner,
                &event("command", 40),
                &bind_up,
                &event("command", 10),
                &object!({"tag":"map","entries":{}}),
            )
            .unwrap();
        let up_id = mat_up["record"]["record_id"].as_str().unwrap();
        assert_eq!(
            old.materialization_impact(up_id, None),
            Err(Error("CONTEXT_NOT_AT_CUT"))
        );
        assert_eq!(
            old.materialization_impact(id, None).unwrap()["consumers"],
            object!([])
        );
        // Check native-output parity and its quotas before starting the pinned
        // reader's lifetime. Both readers must see the exact same native cut.
        let (parity_cut, inverse) = {
            let parity = Snapshot::open(&path, &p).unwrap();
            let inverse = parity.materialization_impact(up_id, None).unwrap();
            native_output_impact_controls(&parity, &event("command", 10), &inverse);
            (parity.cut, inverse)
        };
        let current = Snapshot::open(&path, &p).unwrap();
        assert_eq!(current.cut, parity_cut);
        assert_eq!(
            current.materialization_impact(up_id, None).unwrap(),
            inverse
        );
        let edges = inverse["consumers"].as_array().unwrap();
        assert_eq!(edges.len(), 2);
        assert_eq!(edges[0]["input_name"], "x");
        assert_eq!(edges[1]["input_name"], "y");
        assert!(edges.iter().all(|edge| edge["materialization_id"] == id));
        for edge in edges {
            // Both the copied first edge and moved last edge retain complete
            // consumer identity/coordinate and their separate named proofs.
            assert_eq!(edge["producer_command_id"], downstream);
            assert_eq!(edge["task_path"], "down");
            assert_eq!(edge["output_name"], "result");
            assert_eq!(edge.get("partition"), Some(&Value::Null));
            assert_eq!(edge["proof"]["producer_command_id"], event("command", 10));
            assert_eq!(edge["proof"]["producer_task_path"], "up");
            assert_eq!(edge["proof"]["producer_output_name"], "result");
        }
        // A response-only nonmatch must still authenticate the entire consumer
        // history. Use a writable test connection solely for a rolled-back
        // corruption probe; no production writer/reader boundary is changed.
        let mut probe = Snapshot::open(&path, &p).unwrap();
        probe.connection = Connection::open(path.join("metadata.sqlite")).unwrap();
        let mut unrelated = current.materialization_dependencies(up_id).unwrap();
        unrelated["producer_command_id"] = event("command", 99999).into();
        let run_nonmatch = || {
            let operation =
                read_operation::Operation::begin(&probe.connection, &p, Instant::now()).unwrap();
            let result = probe.observed_dependencies_matching(id, Some(&unrelated));
            operation.finish(&probe.connection, result)
        };
        let before_probe = state(&probe.connection).unwrap();
        assert_eq!(run_nonmatch().unwrap(), None);
        probe
            .connection
            .execute_batch("SAVEPOINT impact_nonmatching_history")
            .unwrap();
        let changed = probe
            .connection
            .execute(
                "UPDATE task_completions SET body_digest=?1 WHERE command_id=?2",
                params![format!("sha256:{}", "f".repeat(64)), downstream],
            )
            .unwrap();
        assert_eq!(changed, 1);
        assert_eq!(run_nonmatch(), Err(Error("CORRUPT_STORE")));
        probe
            .connection
            .execute_batch(
                "ROLLBACK TO impact_nonmatching_history; RELEASE impact_nonmatching_history",
            )
            .unwrap();
        assert_eq!(run_nonmatch().unwrap(), None);
        assert_eq!(state(&probe.connection).unwrap(), before_probe);
        drop(probe);
        assert!(
            !serde_json::to_string(&inverse)
                .unwrap()
                .contains(&"x".repeat(100))
        );
        // Exercise the inverse operation itself with matching edges, not merely
        // the dependency reader or an empty impact result.
        let operation =
            read_operation::Operation::begin(&current.connection, &p, Instant::now()).unwrap();
        let initial = read_operation::remaining_work(&current.connection);
        assert_eq!(
            current.materialization_impact(up_id, None).unwrap(),
            inverse
        );
        let cost = initial - read_operation::remaining_work(&current.connection);
        operation.finish(&current.connection, Ok(())).unwrap();
        let operation =
            read_operation::Operation::begin(&current.connection, &p, Instant::now()).unwrap();
        read_operation::step(&current.connection, initial - cost + 1).unwrap();
        assert_eq!(
            current.materialization_impact(up_id, None),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            operation.finish(&current.connection, Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            current.materialization_impact(up_id, None).unwrap(),
            inverse
        );
        let mut row_bounded = parse_profile();
        row_bounded.query_rows = 8;
        for n in 0..4 {
            store
                .record_asset_materialization(
                    &owner,
                    &event("command", 50 + n),
                    &binding,
                    &downstream,
                    &object!({"tag":"text","value":format!("alias-{n}")}),
                )
                .unwrap();
            if n == 2 {
                let exact = Snapshot::open(&path, &row_bounded).unwrap();
                // Keep the enclosing admitted operation/cache at the ordinary
                // profile while tightening only this test projection's row cap.
                // This isolates cardinality from the separate cache-work gate.
                let operation = fixture_read_operation(&exact.connection, &p, diagnostic_budget);
                let initial = read_operation::remaining_work(&exact.connection);
                asset_impact::take_row_limit();
                assert_eq!(
                    exact.materialization_impact(up_id, None).unwrap()["consumers"]
                        .as_array()
                        .unwrap()
                        .len(),
                    8
                );
                assert_eq!(asset_impact::take_row_limit(), None);
                if let Some(budget) = diagnostic_budget {
                    eprintln!(
                        "impact_prefix_work_measurement {}",
                        object!({
                            "scope":"EXPLORATORY_PASSIVE_PREFIX_NOT_QUALIFICATION",
                            "boundary":"EIGHT_MATCHED_EDGES_POSITIVE","injected_budget":budget,
                            "cut":exact.cut,"projected_query_rows":row_bounded.query_rows,
                            "work":initial-read_operation::remaining_work(&exact.connection)
                        })
                    );
                }
                operation.finish(&exact.connection, Ok(())).unwrap();
                let operation = fixture_read_operation(&exact.connection, &p, diagnostic_budget);
                asset_impact::take_row_limit();
                assert_eq!(
                    exact
                        .native_output_impact(&event("command", 10), "result", None)
                        .unwrap()["consumers"]
                        .as_array()
                        .unwrap()
                        .len(),
                    8
                );
                assert_eq!(asset_impact::take_row_limit(), None);
                operation.finish(&exact.connection, Ok(())).unwrap();
                assert_eq!(exact.connection.total_changes(), 0);
            }
        }
        assert_eq!(
            current.materialization_impact(up_id, None).unwrap(),
            inverse
        );
        let later = Snapshot::open(&path, &p).unwrap();
        let operation = diagnostic_budget
            .map(|_| fixture_read_operation(&later.connection, &p, diagnostic_budget));
        let initial = diagnostic_budget.map(|_| read_operation::remaining_work(&later.connection));
        let expanded = later.materialization_impact(up_id, None);
        let expanded = if let Some(operation) = operation {
            eprintln!(
                "impact_prefix_work_measurement {}",
                object!({
                    "scope":"EXPLORATORY_PASSIVE_PREFIX_NOT_QUALIFICATION",
                    "boundary":"TEN_MATCHED_EDGES_POSITIVE","injected_budget":diagnostic_budget,
                    "cut":later.cut,
                    "work":initial.unwrap()-read_operation::remaining_work(&later.connection),
                    "raw_error":expanded.as_ref().err().map(|error|error.0)
                })
            );
            operation.finish(&later.connection, expanded).unwrap()
        } else {
            expanded.unwrap()
        };
        assert_eq!(expanded["consumers"].as_array().unwrap().len(), 10);
        let edge_limited = Snapshot::open(&path, &row_bounded).unwrap();
        edge_limited.materialization_dependencies(up_id).unwrap();
        let operation = fixture_read_operation(&edge_limited.connection, &p, diagnostic_budget);
        asset_impact::take_row_limit();
        assert_eq!(
            edge_limited.materialization_impact(up_id, None),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(asset_impact::take_row_limit(), Some("MATCHED_EDGES"));
        operation.finish(&edge_limited.connection, Ok(())).unwrap();
        let operation = fixture_read_operation(&edge_limited.connection, &p, diagnostic_budget);
        asset_impact::take_row_limit();
        assert_eq!(
            edge_limited.native_output_impact(&event("command", 10), "result", None),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(asset_impact::take_row_limit(), Some("MATCHED_EDGES"));
        operation.finish(&edge_limited.connection, Ok(())).unwrap();
        assert_eq!(edge_limited.connection.total_changes(), 0);
        drop(edge_limited);
        for n in 4..7 {
            store
                .record_asset_materialization(
                    &owner,
                    &event("command", 50 + n),
                    &binding,
                    &downstream,
                    &object!({"tag":"text","value":format!("alias-{n}")}),
                )
                .unwrap();
            if n == 5 {
                let exact = Snapshot::open(&path, &row_bounded).unwrap();
                let operation = fixture_read_operation(&exact.connection, &p, diagnostic_budget);
                let initial = read_operation::remaining_work(&exact.connection);
                asset_impact::take_row_limit();
                let answer = exact.materialization_impact(id, None).unwrap();
                assert_eq!(answer["registered_materializations_examined"], "8");
                assert_eq!(asset_impact::take_row_limit(), None);
                if let Some(budget) = diagnostic_budget {
                    eprintln!(
                        "impact_prefix_work_measurement {}",
                        object!({
                            "scope":"EXPLORATORY_PASSIVE_PREFIX_NOT_QUALIFICATION",
                            "boundary":"EIGHT_REGISTERED_MATERIALIZATIONS_POSITIVE","injected_budget":budget,
                            "cut":exact.cut,"projected_query_rows":row_bounded.query_rows,
                            "work":initial-read_operation::remaining_work(&exact.connection)
                        })
                    );
                }
                operation.finish(&exact.connection, Ok(())).unwrap();
                let operation = fixture_read_operation(&exact.connection, &p, diagnostic_budget);
                asset_impact::take_row_limit();
                assert_eq!(
                    exact
                        .native_output_impact(&downstream, "result", None)
                        .unwrap()["registered_materializations_examined"],
                    "8"
                );
                assert_eq!(asset_impact::take_row_limit(), None);
                operation.finish(&exact.connection, Ok(())).unwrap();
                assert_eq!(exact.connection.total_changes(), 0);
            }
        }
        let record_limited = Snapshot::open(&path, &row_bounded).unwrap();
        record_limited.materialization_dependencies(up_id).unwrap();
        let operation = fixture_read_operation(&record_limited.connection, &p, diagnostic_budget);
        asset_impact::take_row_limit();
        assert_eq!(
            record_limited.materialization_impact(up_id, None),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            asset_impact::take_row_limit(),
            Some("REGISTERED_MATERIALIZATIONS")
        );
        operation
            .finish(&record_limited.connection, Ok(()))
            .unwrap();
        let operation = fixture_read_operation(&record_limited.connection, &p, diagnostic_budget);
        asset_impact::take_row_limit();
        assert_eq!(
            record_limited.native_output_impact(&event("command", 10), "result", None),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            asset_impact::take_row_limit(),
            Some("REGISTERED_MATERIALIZATIONS")
        );
        operation
            .finish(&record_limited.connection, Ok(()))
            .unwrap();
        assert_eq!(record_limited.connection.total_changes(), 0);
        drop(record_limited);
        drop(later);
        drop(current);
        drop(old);
        if diagnostic_budget.is_some() && !pure {
            let backup = path.parent().unwrap().join(format!(
                "impact-cardinality-input-{}.sqlite",
                event_id("command").unwrap()
            ));
            store
                .connection
                .backup(rusqlite::MAIN_DB, &backup, None)
                .unwrap();
            let output = path.parent().unwrap().join(format!(
                "impact-cardinality-measurements-{}.json",
                event_id("command").unwrap()
            ));
            let measurement = object!({
                "scope":"EXPLORATORY_IMPACT_CARDINALITY_NOT_CANDIDATE_QUALIFICATION",
                "workspace":path,"input_backup":backup,"output_file":output,
                "original_work":p.limit("parser_work").unwrap(),"injected_work":diagnostic_budget,
                "original_query_rows":p.query_rows,"projected_query_rows":row_bounded.query_rows,
                "eight_edges_positive":true,"ten_edges_positive":true,
                "matched_edges_gate_asserted":true,"eight_records_positive":true,
                "registered_materializations_gate_asserted":true,
                "input_backup_sha256":identity::blob_digest(&fs::read(&backup).unwrap())
            });
            fs::write(&output, serde_json::to_vec_pretty(&measurement).unwrap()).unwrap();
            eprintln!("impact_cardinality_diagnostic_measurement {measurement}");
            return;
        }
        let verify_reuse_budget = |store: &mut Store<'_>| {
            let mut reuse_command = workflow_command.clone();
            reuse_command["command_id"] = event("command", 500).into();
            reuse_command["arguments"]["reuse_eligible"] = true.into();
            // Start from this actual eligible execution, not equal output bytes.
            // Until mapped identity/invalidation is qualified, neither explicit
            // per-task coordinates nor an input mapping may inherit its key.
            let eligible_construction = constructions::read(
                &store.connection,
                &p,
                workflow_command["arguments"]["construction_id"]
                    .as_str()
                    .unwrap(),
            )
            .unwrap()
            .unwrap();
            let operation =
                read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            assert!(
                flow_core::reuse::key(&reuse_command, &eligible_construction, &p, &mut |n| {
                    read_operation::step(&store.connection, n)
                })
                .unwrap()
                .is_some()
            );
            let mut assigned = reuse_command.clone();
            assigned["arguments"]["task_partitions"] = object!({"up":{
                "space_revision_id":format!("partition_space:sha256:{}", "a".repeat(64)),"member_index":0}});
            assert!(
                flow_core::reuse::key(&assigned, &eligible_construction, &p, &mut |n| {
                    read_operation::step(&store.connection, n)
                })
                .unwrap()
                .is_none()
            );
            let mut mapped = (*eligible_construction).clone();
            let downstream = mapped["definition"]["payload"]["tasks"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|task| task["path"] == "down")
                .unwrap();
            let binding = downstream["bindings"]
                .as_object_mut()
                .unwrap()
                .values_mut()
                .find(|binding| binding["kind"] == "output")
                .unwrap();
            binding["mapping_relation_id"] =
                object!(format!("partition_mapping:sha256:{}", "b".repeat(64)));
            assert!(
                flow_core::reuse::key(&reuse_command, &mapped, &p, &mut |n| read_operation::step(
                    &store.connection,
                    n
                ))
                .unwrap()
                .is_none()
            );
            let mut only_up = reuse_command.clone();
            only_up["arguments"]["targets"] = object!([{"task_path":"up","output_name":null}]);
            assert!(
                flow_core::reuse::key(&only_up, &eligible_construction, &p, &mut |n| {
                    read_operation::step(&store.connection, n)
                })
                .unwrap()
                .is_some()
            );
            assert!(
                flow_core::reuse::key(&only_up, &mapped, &p, &mut |n| read_operation::step(
                    &store.connection,
                    n
                ))
                .unwrap()
                .is_none()
            );
            let mut predecessor = (*eligible_construction).clone();
            predecessor["definition"]["payload"]["partition_predecessors"] =
                seed_only_predecessor_groups();
            flow_model::workflow::predecessors::PredecessorGroups::parse(
                &predecessor["definition"]["payload"]["partition_predecessors"],
                predecessor["definition"]["payload"]["tasks"]
                    .as_array()
                    .unwrap(),
                p.limits,
                &mut |n| read_operation::step(&store.connection, n),
            )
            .unwrap();
            for candidate in [&reuse_command, &only_up] {
                assert!(
                    flow_core::reuse::key(candidate, &predecessor, &p, &mut |n| {
                        read_operation::step(&store.connection, n)
                    })
                    .unwrap()
                    .is_none()
                );
            }
            operation.finish(&store.connection, Ok(())).unwrap();
            drop(eligible_construction);
            let commands = object!({"down":event("command",501),"up":event("command",502)});
            let before_reuse = state(&store.connection).unwrap();
            let operation =
                read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            let work = read_operation::remaining_work(&store.connection);
            workflows::arm_preparation_probe();
            let prepared = store.begin_workflow(&reuse_command, &event("run", 500), &commands);
            assert_eq!(prepared, Err(Error("WORKFLOW_PREPARATION_PROBE")));
            let cost = work
                - workflows::take_preparation_remaining().expect("reuse prewrite gate reached");
            assert_eq!(
                operation.finish(&store.connection, prepared),
                Err(Error("WORKFLOW_PREPARATION_PROBE"))
            );
            assert_eq!(state(&store.connection).unwrap(), before_reuse);
            for left in [cost - 1, 0] {
                let operation =
                    read_operation::Operation::begin(&store.connection, &p, Instant::now())
                        .unwrap();
                read_operation::step(&store.connection, work - left).unwrap();
                let refused = store.begin_workflow(&reuse_command, &event("run", 500), &commands);
                assert_eq!(refused, Err(Error("RESOURCE_LIMIT")));
                assert_eq!(
                    operation.finish(&store.connection, refused),
                    Err(Error("RESOURCE_LIMIT"))
                );
                assert_eq!(state(&store.connection).unwrap(), before_reuse);
            }
            let retained_source = path.join("temporarily-unavailable-source.utf8");
            fs::rename(&captured_file, &retained_source).unwrap();
            assert_eq!(
                store.begin_workflow(&reuse_command, &event("run", 500), &commands),
                Err(Error("SOURCE_BYTES_UNAVAILABLE"))
            );
            assert_eq!(state(&store.connection).unwrap(), before_reuse);
            fs::rename(&retained_source, &captured_file).unwrap();
            let began = store
                .begin_workflow(&reuse_command, &event("run", 500), &commands)
                .unwrap();
            assert_eq!(began["reuse"]["action"], "REUSE");
            let forbidden = object!({"schema_version":1,"command_id":event("command",502),"workspace":workspace,"operation":"run","arguments":{"construction_id":construction,"construction_request_digest":constructed["request_digest"],"task_path":"up","workflow_id":event("command",500)},"profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":owner.incarnation});
            assert_eq!(
                store.review_construction_task(
                    &owner,
                    &forbidden,
                    &interpreter,
                    &interpreter_digest,
                    "fixture-abi"
                ),
                Err(Error("WORKFLOW_ALREADY_RESOLVED_BY_REUSE"))
            );
            let operation =
                read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            let start = read_operation::remaining_work(&store.connection);
            let verified = workflows::initial(&store.connection, &p, &event("command", 500))
                .unwrap()
                .unwrap();
            let verification_cost = start - read_operation::remaining_work(&store.connection);
            operation.finish(&store.connection, Ok(())).unwrap();
            let before_verify = state(&store.connection).unwrap();
            let operation =
                read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            read_operation::step(&store.connection, start - verification_cost + 1).unwrap();
            let refused = workflows::initial(&store.connection, &p, &event("command", 500));
            assert_eq!(
                operation.finish(&store.connection, refused).map(|_| ()),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(state(&store.connection).unwrap(), before_verify);
            assert_eq!(
                workflows::initial(&store.connection, &p, &event("command", 500))
                    .unwrap()
                    .unwrap(),
                verified
            );
            let operation =
                read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            let cut = publication::cut(&store.connection).unwrap();
            let origin_id = began["reuse"]["origin_workflow_id"].as_str().unwrap();
            let origin =
                workflow_reuse::origin_proof(&store.connection, &p, origin_id, cut).unwrap();
            let terminal = origin["committed_sequence"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap();
            assert_eq!(
                workflow_reuse::origin_proof(&store.connection, &p, origin_id, terminal - 1),
                Err(Error("CONTEXT_NOT_AT_CUT"))
            );
            assert_eq!(
                workflow_reuse::origin_proof(&store.connection, &p, origin_id, cut).unwrap(),
                origin
            );
            operation.finish(&store.connection, Ok(())).unwrap();
            // Even with the immutable initial proof warm, current execution
            // rows must be queried afresh. These deliberately corrupt rows live
            // only inside rolled-back savepoints; deferred FK checks let the
            // fixture reach this specific guard instead of an unrelated join.
            if diagnostic_budget.is_some() {
                workflows::arm_progress_work_probe();
            }
            let progress_writes = store.connection.total_changes();
            let progress = store.workflow_progress(&event("command", 500));
            if diagnostic_budget.is_some() {
                assert_eq!(store.connection.total_changes(), progress_writes);
                eprintln!(
                    "workflow_progress_stage_measurement {}",
                    object!({
                        "scope":"ORIGINAL_BUDGET_SAME_OWNER_PROGRESS_NOT_QUALIFICATION",
                        "original_work_budget":p.limit("parser_work").unwrap(),
                        "stages_remaining_work":workflows::take_progress_work_probe(),
                        "error":progress.as_ref().err().map(|error|error.0)
                    })
                );
            }
            let progress = progress.unwrap();
            let view = store
                .workflow_progress_view(&event("command", 500))
                .unwrap();
            assert_eq!(view.tasks().len(), 2);
            for (path, receipt) in view.tasks() {
                assert_eq!(receipt, &progress["tasks"][path]);
                assert_eq!(receipt["execution"], "REUSED");
                assert_eq!(view.completed_task(path), Some(receipt));
            }
            for table in ["runtime_admissions", "task_completions"] {
                let operation =
                    read_operation::Operation::begin(&store.connection, &p, Instant::now())
                        .unwrap();
                workflows::initial(&store.connection, &p, &event("command", 500))
                    .unwrap()
                    .unwrap();
                store
                    .connection
                    .execute_batch("SAVEPOINT reuse_activity; PRAGMA defer_foreign_keys=ON;")
                    .unwrap();
                let changed = store.connection.execute(
                    &format!("UPDATE {table} SET command_id=?1 WHERE command_id=(SELECT command_id FROM {table} ORDER BY command_id LIMIT 1)"),
                    [event("command", 502)],
                ).unwrap();
                assert_eq!(changed, 1);
                assert_eq!(
                    store.workflow_progress(&event("command", 500)),
                    Err(Error("CORRUPT_STORE"))
                );
                store
                    .connection
                    .execute_batch("ROLLBACK TO reuse_activity; RELEASE reuse_activity;")
                    .unwrap();
                operation.finish(&store.connection, Ok(())).unwrap();
                assert_eq!(state(&store.connection).unwrap(), before_verify);
            }
            let reused = store.finish_workflow(&event("command", 500)).unwrap();
            assert_eq!(reused["tasks"]["down"]["execution"], "REUSED");
        };
        // A second genuine SOURCE has an unknown (but legal) long target. Keep
        // its stopped builder's file-output intent pending to distinguish the
        // file fence from process quiescence, then finish that ordinary lane.
        let mut bad = source_command.clone();
        bad["command_id"] = event("command", 300).into();
        bad["arguments"]["targets"] = object!([{"task_path":"missing","output_name":null}]);
        bad["arguments"]["reuse_eligible"] = true.into();
        let children = object!({"capture_policy":event("command",301),"execution_policy":event("command",302),"capture":event("command",303),"environment":event("command",304),"approval":event("command",305),"construction":event("command",306),"launch":event("command",307),"workflow":event("command",308)});
        store
            .begin_source_command(
                &bad,
                &children,
                source_id.as_str().unwrap(),
                environment["record_id"].as_str().unwrap(),
            )
            .unwrap();
        let spawn = object!({"argv":["/bin/true"],"file_size_limit_bytes":"0"});
        let digest = identity::blob_digest(&canonical(&spawn, &p).unwrap());
        store.begin_construction(&owner,&event("command",306),&object!({"operation":"trusted_builder","arguments":bad["arguments"],"profile_id":p.profile_id,"trust_project":true}),
            &object!({"source_id":source_id,"environment_id":environment["record_id"],"approval_id":approval["record"]["record_id"],"policy_id":execution["record_id"],"launch_id":event("command",307),"launch_request_digest":digest})).unwrap();
        let launch = store.begin_launch(&event("command", 307), &spawn).unwrap();
        let empty = identity::blob_digest(b"");
        let output_request = object!({"intent_id":event("command",309),"launch_id":event("command",307),"launch_request_digest":digest,"output_name":"result","codec":"opaque.test","codec_version":"1","schema_id":null,"expected_digest":empty,"expected_bytes":"0"});
        let output = store.prepare_file_output(&launch, &output_request).unwrap();
        let stage = store.begin_artifact_stage(&launch).unwrap();
        let stage = store.register_artifact_stage(stage, &launch).unwrap();
        let process = object!({"pid":"345","start_ticks":"678","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":"fixture-second-builder"});
        store.register_launch(&launch, &process).unwrap();
        drop(store.permit_launch(&launch).unwrap());
        let exited = store
            .record_launch_exit(&launch, &process, Some(0), None)
            .unwrap();
        store.commit_construction(&owner,&event("command",306),&object!({"definition":definition,"source_map":mapping,"implementation_identity":implementation,"implementation_descriptor":descriptor,"process_receipt":exited})).unwrap();
        for id in [
            definition["record_id"].as_str().unwrap(),
            mapping["record_id"].as_str().unwrap(),
            implementation.as_str(),
        ] {
            let birth: i64 = store
                .connection
                .query_row(
                    "SELECT created_sequence FROM records WHERE record_id=?1",
                    [id],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                birth,
                constructed["committed_sequence"]
                    .as_str()
                    .unwrap()
                    .parse::<i64>()
                    .unwrap()
            );
        }
        let bad_construction = constructions::read(&store.connection, &p, &event("command", 306))
            .unwrap()
            .unwrap();
        let preparation = object!({"schema_version":1,"command_id":event("command",308),"workspace":workspace,"operation":"run_workflow","arguments":{"construction_id":event("command",306),"construction_request_digest":bad_construction["request_digest"],"targets":bad["arguments"]["targets"],"reuse_eligible":true},"profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":owner.incarnation});
        let pending = state(&store.connection).unwrap();
        assert_eq!(
            store.reject_source_selection(&event("command", 300)),
            Err(Error("OUTPUT_RECOVERY_REQUIRED"))
        );
        assert_eq!(state(&store.connection).unwrap(), pending);
        assert_eq!(
            store.reject_source_preparation(&preparation),
            Err(Error("OUTPUT_RECOVERY_REQUIRED"))
        );
        assert_eq!(state(&store.connection).unwrap(), pending);
        let installed = store.install_blob(stage, &launch, &empty).unwrap();
        store.commit_file_output(output, installed).unwrap();
        let saved = store.stamp.clone();
        store.stamp.generation += 1;
        assert_eq!(
            store.reject_source_selection(&event("command", 300)),
            Err(Error("STALE_OWNER"))
        );
        assert_eq!(
            store.reject_source_preparation(&preparation),
            Err(Error("STALE_OWNER"))
        );
        store.stamp = saved;
        let before = state(&store.connection).unwrap();
        let operation =
            read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
        let remaining = read_operation::remaining_work(&store.connection);
        read_operation::step(&store.connection, remaining).unwrap();
        assert_eq!(
            store.reject_source_selection(&event("command", 300)),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            store.reject_source_preparation(&preparation),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            operation.finish(&store.connection, Ok(())),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(state(&store.connection).unwrap(), before);
        let rejected = store
            .reject_source_selection(&event("command", 300))
            .unwrap();
        assert_eq!(rejected["source_status"], "REJECTED");
        assert_eq!(store.source_outcome(&bad).unwrap().unwrap(), rejected);
        let committed = constructions::read(&store.connection, &p, &event("command", 306))
            .unwrap()
            .unwrap();
        for id in [event("command", 308), event("command", 350)] {
            let wf = object!({"schema_version":1,"command_id":id,"workspace":workspace,"operation":"run_workflow","arguments":{"construction_id":event("command",306),"construction_request_digest":committed["request_digest"],"targets":[{"task_path":"up","output_name":null}]},"profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":owner.incarnation});
            assert_eq!(
                store.begin_workflow(
                    &wf,
                    &event("run", 350),
                    &object!({"up":event("command",351)})
                ),
                Err(Error("SOURCE_SELECTION_REJECTED"))
            );
        }
        assert_eq!(
            source_commands::authorized_construction(
                &store.connection,
                &p,
                &event("command", 306),
                publication::cut(&store.connection).unwrap()
            ),
            Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"))
        );
        // A later explicit direct native task is its own operation, not a replay
        // or fabricated completion of the rejected SOURCE. Historical rejection
        // proofs must keep their original admission cut after it completes.
        let direct = object!({"schema_version":1,"command_id":event("command",400),"workspace":workspace,"operation":"run","arguments":{"construction_id":event("command",306),"construction_request_digest":committed["request_digest"],"task_path":"up"},"profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":owner.incarnation});
        let binding = Binding {
            channel_id: event("channel", 400),
            incarnation: owner.incarnation.clone(),
            owner_generation: owner.generation as u64,
            run_id: event("run", 400),
            attempt_id: event("attempt", 400),
            segment_id: event("segment", 400),
            task_path: "up".into(),
        };
        let spawn = object!({"argv":["/fixture/python","-I","-S","-c","@rustflow:python-worker/1"],"cwd":path.to_str().unwrap(),"environment":{},"bootstrap":{"interpreter_digest":interpreter_digest,"source_digest":identity::blob_digest(bootstrap),
            "binding":{"channel_id":binding.channel_id,"incarnation":binding.incarnation,"owner_generation":binding.owner_generation.to_string(),"run_id":binding.run_id,"attempt_id":binding.attempt_id,"segment_id":binding.segment_id,"task_path":binding.task_path},"profile_id":p.profile_id}});
        let admitted = store
            .admit_construction_task(
                &owner,
                AdmissionSpec {
                    command: &direct,
                    selection: Selection {
                        interpreter_identity: &interpreter,
                        interpreter_digest: &interpreter_digest,
                        abi: "fixture-abi",
                        profile_id: &p.profile_id,
                    },
                    binding: &binding,
                    launch_intent_id: &event("command", 401),
                    spawn_request: &spawn,
                },
            )
            .unwrap();
        let launch = store.admitted_task_launch(&admitted, &spawn).unwrap();
        let process = object!({"pid":"400","start_ticks":"900","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":binding.channel_id});
        store
            .register_admitted_process(&admitted, &launch, &process)
            .unwrap();
        drop(store.permit_launch(&launch).unwrap());
        store
            .task_execution_permit(&admitted)
            .unwrap()
            .authorize(&binding, &process)
            .unwrap();
        let proposal = completion(&binding, object!({"tag":"int","decimal":"7"}), &p);
        let exit = store
            .record_launch_exit(&launch, &process, Some(0), None)
            .unwrap();
        store
            .commit_task_completion(&admitted, &proposal, &exit)
            .unwrap();
        assert_eq!(store.source_outcome(&bad).unwrap().unwrap(), rejected);
        if pure {
            verify_reuse_budget(&mut store);
            // Separate native writer controls for failed construction. Process
            // and validation testimony here are synthetic; public tests provide
            // actual pidfd/launcher/log-EOF and compiler observations.
            let mut failed_source = source_command.clone();
            failed_source["command_id"] = event("command", 600).into();
            let children = object!({"capture_policy":event("command",601),"execution_policy":event("command",602),"capture":event("command",603),"environment":event("command",604),"approval":event("command",605),"construction":event("command",606),"launch":event("command",607),"workflow":event("command",608)});
            store
                .begin_source_command(
                    &failed_source,
                    &children,
                    source_id.as_str().unwrap(),
                    environment["record_id"].as_str().unwrap(),
                )
                .unwrap();
            let spawn = object!({"argv":["/bin/true"],"file_size_limit_bytes":"0"});
            let digest = identity::blob_digest(&canonical(&spawn, &p).unwrap());
            store.begin_construction(&owner,&event("command",606),&object!({"operation":"trusted_builder","arguments":failed_source["arguments"],"profile_id":p.profile_id,"trust_project":true}),
                &object!({"source_id":source_id,"environment_id":environment["record_id"],"approval_id":approval["record"]["record_id"],"policy_id":execution["record_id"],"launch_id":event("command",607),"launch_request_digest":digest})).unwrap();
            let launch = store.begin_launch(&event("command", 607), &spawn).unwrap();
            let process = object!({"pid":"645","start_ticks":"978","boot_id":"fixture-boot","containment":"fixture-namespace","channel_id":"fixture-rejected-builder"});
            let diagnostic =
                object!({"code":"INVALID_AUTHORING_DEFINITION","source_spans":[],"cause_codes":[]});
            let live = launch::read_body(&store.connection, &p, launch.id()).unwrap();
            let before = state(&store.connection).unwrap();
            assert_eq!(
                store.reject_source_builder(
                    &event("command", 600),
                    "AUTHORING_DECLARATION",
                    diagnostic.clone(),
                    live
                ),
                Err(Error("UNFINISHED_LAUNCH"))
            );
            assert_eq!(state(&store.connection).unwrap(), before);
            let output_request = object!({"intent_id":event("command",609),"launch_id":event("command",607),"launch_request_digest":digest,"output_name":"result","codec":"opaque.test","codec_version":"1","schema_id":null,"expected_digest":empty,"expected_bytes":"0"});
            let output = store.prepare_file_output(&launch, &output_request).unwrap();
            let stage = store.begin_artifact_stage(&launch).unwrap();
            let stage = store.register_artifact_stage(stage, &launch).unwrap();
            store.register_launch(&launch, &process).unwrap();
            drop(store.permit_launch(&launch).unwrap());
            let exited = store
                .record_launch_exit(&launch, &process, Some(0), None)
                .unwrap();
            let before = state(&store.connection).unwrap();
            assert_eq!(
                store.reject_source_builder(
                    &event("command", 600),
                    "AUTHORING_DECLARATION",
                    diagnostic.clone(),
                    exited.clone()
                ),
                Err(Error("OUTPUT_RECOVERY_REQUIRED"))
            );
            assert_eq!(state(&store.connection).unwrap(), before);
            let installed = store.install_blob(stage, &launch, &empty).unwrap();
            store.commit_file_output(output, installed).unwrap();
            let saved = store.stamp.clone();
            store.stamp.generation += 1;
            assert_eq!(
                store.reject_source_builder(
                    &event("command", 600),
                    "AUTHORING_DECLARATION",
                    diagnostic.clone(),
                    exited.clone()
                ),
                Err(Error("STALE_OWNER"))
            );
            store.stamp = saved;
            let before = state(&store.connection).unwrap();
            let operation =
                read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            read_operation::step(
                &store.connection,
                read_operation::remaining_work(&store.connection),
            )
            .unwrap();
            let refused = store.reject_source_builder(
                &event("command", 600),
                "AUTHORING_DECLARATION",
                diagnostic.clone(),
                exited.clone(),
            );
            assert_eq!(
                operation.finish(&store.connection, refused),
                Err(Error("RESOURCE_LIMIT"))
            );
            assert_eq!(state(&store.connection).unwrap(), before);
            // Optional headroom belongs only to the explicitly ignored
            // diagnostic. The controlling case passes None and keeps its
            // original profile/budget/assertions. This is outer-meter injection,
            // not a valid successor profile or a larger document/node bound.
            if diagnostic_budget.is_some() {
                let mut measurements = Vec::new();
                for mode in [
                    "old_reservation",
                    "logical_admission",
                    "native_authentication",
                ] {
                    let operation =
                        read_operation::Operation::begin(&store.connection, &p, Instant::now())
                            .unwrap();
                    let start = read_operation::remaining_work(&store.connection);
                    let started = Instant::now();
                    match mode {
                        "old_reservation" => {
                            read_operation::copy_value(&store.connection, &p, &exited, 0).unwrap()
                        }
                        "logical_admission" => {
                            read_operation::admit_logical(&store.connection, &exited).unwrap();
                        }
                        _ => launch::verify_terminal(&store.connection, &p, &exited).unwrap(),
                    }
                    let elapsed = started.elapsed();
                    let units = start - read_operation::remaining_work(&store.connection);
                    operation.finish(&store.connection, Ok(())).unwrap();
                    measurements.push(serde_json::json!({"mode":mode,"current_meter_units":units,"wall_ns":elapsed.as_nanos().to_string()}));
                }
                eprintln!(
                    "builder_receipt_accounting_measurement {}",
                    serde_json::json!({
                        "scope":"EXPLORATORY_ACCOUNTING_NOT_QUALIFICATION",
                        "receipt_bytes":canonical(&exited, &p).unwrap().len(),
                        "measurements":measurements,
                        "limitations":"native authentication decode/hash/canonical work is bounded but not fully proportional in the current meter",
                    })
                );
            }
            let operation = diagnostic_budget
                .map(|budget| diagnostic_operation(&store.connection, &p, budget, Instant::now()));
            let started = Instant::now();
            let rejected = store.reject_source_builder(
                &event("command", 600),
                "AUTHORING_DECLARATION",
                diagnostic.clone(),
                exited.clone(),
            );
            let elapsed = started.elapsed();
            let rejected = if let Some(operation) = operation {
                let budget = diagnostic_budget.unwrap();
                let work = budget - read_operation::remaining_work(&store.connection);
                let result = operation.finish(&store.connection, rejected);
                eprintln!(
                    "complete_builder_rejection_measurement {}",
                    serde_json::json!({
                        "scope":"EXPLORATORY_INJECTED_WORK_NOT_QUALIFICATION",
                        "work":work,"injected_budget":budget,"document_nodes":p.limits.nodes,
                        "wall_ns":elapsed.as_nanos().to_string(),"workspace":path,
                        "error":result.as_ref().err().map(|error|error.0),
                    })
                );
                result.unwrap()
            } else {
                rejected.unwrap()
            };
            assert_eq!(
                rejected["construction_disposition"],
                "REJECTED_NO_DEFINITION"
            );
            assert_eq!(
                store.source_outcome(&failed_source).unwrap().unwrap(),
                rejected
            );
            let before = state(&store.connection).unwrap();
            let proposal = object!({"definition":definition,"source_map":mapping,"implementation_identity":implementation,"implementation_descriptor":descriptor,"process_receipt":exited});
            assert_eq!(
                store.commit_construction(&owner, &event("command", 606), &proposal),
                Err(Error("CONSTRUCTION_REJECTED"))
            );
            assert_eq!(state(&store.connection).unwrap(), before);
            assert_eq!(
                store
                    .reject_source_builder(
                        &event("command", 600),
                        "AUTHORING_DECLARATION",
                        diagnostic,
                        proposal["process_receipt"].clone()
                    )
                    .unwrap(),
                rejected
            );
        }
        if let Some((command, expected)) = deferred_input_controls {
            input_verification_controls(&store, &command, &definition, &expected);
        }
        // Candidate root assertion cut selection is independent of task-map,
        // window and mapped-input lanes. The live Definition grammar still
        // refuses this candidate field; this probes the original-cut seam only.
        if !mapped {
            let mut candidate = definition.clone();
            candidate["payload"]["partition_predecessors"] = seed_only_predecessor_groups();
            flow_model::workflow::predecessors::PredecessorGroups::parse(
                &candidate["payload"]["partition_predecessors"],
                candidate["payload"]["tasks"].as_array().unwrap(),
                p.limits,
                &mut |_| Ok(()),
            )
            .unwrap();
            let source = source_commands::initial(
                &store.connection,
                &p,
                source_command["command_id"].as_str().unwrap(),
            )
            .unwrap()
            .unwrap();
            let source_cut = source["committed_sequence"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap();
            let invocation = workflows::initial(
                &store.connection,
                &p,
                workflow_command["command_id"].as_str().unwrap(),
            )
            .unwrap()
            .unwrap();
            let workflow_cut = invocation["committed_sequence"]
                .as_str()
                .unwrap()
                .parse::<i64>()
                .unwrap();
            assert!(workflow_cut > source_cut);
            let before = state(&store.connection).unwrap();
            let writes = store.connection.total_changes();
            let operation =
                read_operation::Operation::begin(&store.connection, &p, Instant::now()).unwrap();
            assert_eq!(
                source_commands::original_partition_cut(
                    &store.connection,
                    &p,
                    &workflow_command,
                    &definition,
                    workflow_cut
                )
                .unwrap(),
                workflow_cut
            );
            assert_eq!(
                source_commands::original_partition_cut(
                    &store.connection,
                    &p,
                    &workflow_command,
                    &candidate,
                    workflow_cut
                )
                .unwrap(),
                source_cut
            );
            assert_eq!(
                source_commands::original_partition_cut(
                    &store.connection,
                    &p,
                    &workflow_command,
                    &candidate,
                    source_cut - 1
                ),
                Err(Error("CONTEXT_NOT_AT_CUT"))
            );
            let mut independent = workflow_command.clone();
            independent["command_id"] = event("command", 99999).into();
            assert_eq!(
                source_commands::original_partition_cut(
                    &store.connection,
                    &p,
                    &independent,
                    &candidate,
                    workflow_cut
                )
                .unwrap(),
                workflow_cut
            );
            operation.finish(&store.connection, Ok(())).unwrap();
            assert_eq!(state(&store.connection).unwrap(), before);
            assert_eq!(store.connection.total_changes(), writes);
        }
        eprintln!("late_impact_downstream_controls=COMPLETE mapped=false pure={pure}");
    }
    if diagnostic_budget.is_none() {
        std::fs::remove_dir_all(path).unwrap();
    }
}
#[cfg(target_os = "linux")]
#[path = "daily_predecessor_custody.rs"]
mod daily_predecessor_custody;
#[path = "routing_controls_fixture.rs"]
pub(super) mod routing_controls_fixture;
#[path = "routing_independent_tests.rs"]
mod routing_independent_tests;
