use super::*;
use flow_model::{Error, profile::OperationalProfile};
use serde_json::{Value, json};

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}
fn event_id(domain: &str) -> String {
    format!("{domain}:r128:{}", "1".repeat(32))
}
fn fixture() -> (Value, Value, Value) {
    (
        json!({"bindings":{"value":{"kind":"output","task_path":"group/parent","output_name":"named"}}}),
        json!({"task_commands":{"child":event_id("command"),"group/parent":event_id("command")},"records":{"run":{"record_id":event_id("run")}}}),
        json!({"group/parent":{"outputs":{"named":{"presence":"PRESENT","result":{"record_id":format!("result:sha256:{}", "a".repeat(64)),"payload":{"value":{"tag":"null"}}}}}}}),
    )
}
fn parse<'a>(
    task: &'a Value,
    initial: &'a Value,
    completed: &'a Value,
    p: &OperationalProfile,
    work: usize,
) -> Result<DispatchReferences<'a>, Error> {
    let completed = completed.as_object().ok_or(Error("CORRUPT_STORE"))?;
    DispatchReferences::parse_with_lookup(
        task,
        InvocationReferences {
            commands: &initial["task_commands"],
            run_id: &initial["records"]["run"]["record_id"],
        },
        "child",
        p,
        work,
        completed.len(),
        |path| completed.get(path),
    )
}

#[test]
fn missing_input_reference_is_not_a_null_command_field() {
    let p = profile();
    let (task, initial, _) = fixture();
    assert_eq!(
        parse(&task, &initial, &json!({}), &p, 100000).err(),
        Some(Error("CORRUPT_STORE"))
    );
}

#[test]
fn explicit_present_null_file_and_repeated_named_inputs_preserve_wire_fields() {
    let p = profile();
    let (mut task, initial, mut completed) = fixture();
    task["bindings"]["second"] = task["bindings"]["value"].clone();
    for payload in [
        json!({"value":{"tag":"null"}}),
        json!({"artifact":{"kind":"file"}}),
    ] {
        completed["group/parent"]["outputs"]["named"]["result"]["payload"] = payload;
        let resolved = parse(&task, &initial, &completed, &p, 100000).unwrap();
        assert_eq!(resolved.command_id, event_id("command"));
        assert_eq!(resolved.run_id, event_id("run"));
        let reference = json!({"producer_command_id":event_id("command"),"output_name":"named","result_id":format!("result:sha256:{}", "a".repeat(64))});
        assert_eq!(
            resolved.input_results(),
            json!({"value":reference,"second":reference})
        );
    }
}

#[test]
fn valid_nonoutput_bindings_and_control_only_task_require_no_result() {
    let p = profile();
    let (_, initial, _) = fixture();
    for bindings in [
        json!({}),
        json!({
            "literal":{"kind":"literal","value":{"tag":"null"}},
            "parameter":{"kind":"parameter","name":"seed"},
            "context":{"kind":"context","field":"run_id"},
            "secret":{"kind":"secret","reference_id":"private","capability_scope":"task"}
        }),
    ] {
        let task = json!({"bindings":bindings});
        assert_eq!(
            parse(&task, &initial, &json!({}), &p, 100000)
                .unwrap()
                .input_results(),
            json!({})
        );
    }
}

#[test]
fn missing_null_unknown_absent_or_incomplete_slots_refuse_without_mutation() {
    let p = profile();
    let (task, initial, original) = fixture();
    for producer in [
        Value::Null,
        json!({}),
        json!({"outputs":null}),
        json!({"outputs":{}}),
    ] {
        let completed = json!({"group/parent":producer});
        assert_eq!(
            parse(&task, &initial, &completed, &p, 100000).err(),
            Some(Error("CORRUPT_STORE"))
        );
    }
    for slot in [
        Value::Null,
        json!({}),
        json!({"presence":null}),
        json!({"presence":"UNKNOWN"}),
        json!({"presence":"ABSENT"}),
        json!({"presence":"PRESENT"}),
        json!({"presence":"PRESENT","result":null}),
    ] {
        let mut completed = original.clone();
        completed["group/parent"]["outputs"]["named"] = slot;
        let before = (task.clone(), initial.clone(), completed.clone());
        assert_eq!(
            parse(&task, &initial, &completed, &p, 100000).err(),
            Some(Error("CORRUPT_STORE"))
        );
        assert_eq!((task.clone(), initial.clone(), completed), before);
    }
    for id in [None, Some(Value::Null), Some(json!("")), Some(json!(7))] {
        let mut completed = original.clone();
        let result = completed["group/parent"]["outputs"]["named"]["result"]
            .as_object_mut()
            .unwrap();
        result.remove("record_id");
        if let Some(id) = id {
            result.insert("record_id".into(), id);
        }
        assert_eq!(
            parse(&task, &initial, &completed, &p, 100000).err(),
            Some(Error("CORRUPT_STORE"))
        );
    }
}

#[test]
fn command_run_ids_and_malformed_late_binding_refuse_before_serialization() {
    let p = profile();
    let (task, initial, completed) = fixture();
    for field in [
        "/task_commands/child",
        "/task_commands/group~1parent",
        "/records/run/record_id",
    ] {
        for id in [Value::Null, json!(""), json!(7), json!(event_id("attempt"))] {
            let mut candidate = initial.clone();
            *candidate.pointer_mut(field).unwrap() = id;
            assert_eq!(
                parse(&task, &candidate, &completed, &p, 100000).err(),
                Some(Error("CORRUPT_STORE"))
            );
        }
        let mut candidate = initial.clone();
        if field.starts_with("/task_commands/") {
            candidate["task_commands"].as_object_mut().unwrap().remove(
                if field.ends_with("child") {
                    "child"
                } else {
                    "group/parent"
                },
            );
        } else {
            candidate["records"]["run"]
                .as_object_mut()
                .unwrap()
                .remove("record_id");
        }
        assert_eq!(
            parse(&task, &candidate, &completed, &p, 100000).err(),
            Some(Error("CORRUPT_STORE"))
        );
    }
    let mut candidate = task.clone();
    candidate["bindings"]["z_late"] =
        json!({"kind":"output","task_path":"group/parent","output_name":null});
    let before = candidate.clone();
    assert_eq!(
        parse(&candidate, &initial, &completed, &p, 100000).err(),
        Some(Error("CORRUPT_STORE"))
    );
    assert_eq!(candidate, before);
}

#[test]
fn nonempty_result_reference_is_not_claimed_as_identifier_or_provenance_proof() {
    let p = profile();
    let (task, initial, mut completed) = fixture();
    completed["group/parent"]["outputs"]["named"]["result"]["record_id"] = json!("not-a-result");
    assert_eq!(
        parse(&task, &initial, &completed, &p, 100000)
            .unwrap()
            .input_results()["value"]["result_id"],
        "not-a-result"
    );
}

#[test]
fn projection_local_budget_has_exact_boundary_and_fresh_neighbor() {
    let p = profile();
    let (task, initial, completed) = fixture();
    let before = (task.clone(), initial.clone(), completed.clone());
    let expected = parse(&task, &initial, &completed, &p, 100000)
        .unwrap()
        .input_results();
    let (mut low, mut high) = (0, 100000);
    while low < high {
        let middle = low + (high - low) / 2;
        match parse(&task, &initial, &completed, &p, middle) {
            Ok(_) => high = middle,
            Err(Error("RESOURCE_LIMIT")) => low = middle + 1,
            Err(error) => panic!("unexpected error: {}", error.0),
        }
    }
    assert!(low > 0);
    for work in [0, low - 1] {
        assert_eq!(
            parse(&task, &initial, &completed, &p, work).err(),
            Some(Error("RESOURCE_LIMIT"))
        );
    }
    assert_eq!(
        parse(&task, &initial, &completed, &p, low)
            .unwrap()
            .input_results(),
        expected
    );
    assert_eq!((task, initial, completed), before);
}
