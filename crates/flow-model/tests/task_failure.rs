use flow_model::{Error, task_failure::TaskFailureDiagnostic};
use serde_json::{Value, json};

fn fields(kind: &str) -> Value {
    let source = format!("source_snapshot:sha256:{}", "a".repeat(64));
    json!({"outcome":{"tag":"text","value":"FAILED"},"failure":{"tag":"map","entries":{
        "kind":{"tag":"text","value":kind},
        "exception_type":if kind=="USER_EXCEPTION" {json!({"tag":"text","value":"ValueError"})}else{json!({"tag":"null"})},
        "captured_source_id":if kind=="USER_EXCEPTION" {json!({"tag":"text","value":source})}else{json!({"tag":"null"})},
        "source_line":if kind=="USER_EXCEPTION" {json!({"tag":"int","decimal":"7"})}else{json!({"tag":"null"})}
    }}})
}

#[test]
fn failure_metadata_is_context_bound_and_private_details_are_refused() {
    let source = format!("source_snapshot:sha256:{}", "a".repeat(64));
    let user = fields("USER_EXCEPTION");
    assert!(TaskFailureDiagnostic::validate_context(&user, &source, false, false).is_ok());
    assert_eq!(
        TaskFailureDiagnostic::validate_context(&user, &source, true, false),
        Err(Error("PRIVATE_TASK_FAILURE_REFUSED"))
    );
    assert_eq!(
        TaskFailureDiagnostic::validate_context(&user, "wrong", false, false),
        Err(Error("TASK_FAILURE_SOURCE_MISMATCH"))
    );
    assert_eq!(
        TaskFailureDiagnostic::validate_context(&user, &source, false, true),
        Err(Error("UNSUPPORTED_TASK_FAILURE"))
    );
    assert!(
        TaskFailureDiagnostic::validate_context(
            &fields("PRIVATE_EXCEPTION_SUPPRESSED"),
            &source,
            true,
            false
        )
        .is_ok()
    );
    assert!(
        TaskFailureDiagnostic::parse(&fields("TASK_CONTRACT_FAILURE"))
            .unwrap()
            .is_some()
    );
    assert!(
        TaskFailureDiagnostic::parse(&json!({"outcome":{"tag":"text","value":"FAILED"}}))
            .unwrap()
            .is_none()
    );
}

#[test]
fn unknown_exception_text_bad_coordinates_and_success_metadata_are_rejected_without_mutation() {
    let base = fields("USER_EXCEPTION");
    let mut candidates = Vec::new();
    let mut value = base.clone();
    value["failure"]["entries"]["message"] = json!({"tag":"text","value":"must not retain"});
    candidates.push(value);
    for (field, replacement) in [
        (
            "exception_type",
            json!({"tag":"text","value":"CustomSecretName"}),
        ),
        ("source_line", json!({"tag":"int","decimal":"0"})),
        ("source_line", json!({"tag":"int","decimal":"4294967296"})),
        ("source_line", json!({"tag":"int","decimal":"01"})),
        ("captured_source_id", json!({"tag":"null"})),
    ] {
        let mut value = base.clone();
        value["failure"]["entries"][field] = replacement;
        candidates.push(value);
    }
    let mut success = base.clone();
    success["outcome"]["value"] = "SUCCEEDED".into();
    candidates.push(success);
    for candidate in candidates {
        let before = candidate.clone();
        assert!(TaskFailureDiagnostic::parse(&candidate).is_err());
        assert_eq!(candidate, before);
    }
}

#[test]
fn absent_failure_keeps_an_actual_predecessor_completion_digest() {
    fn find(value: &Value) -> Option<Value> {
        match value {
            Value::Object(object) => {
                if object.get("completion_proposal").is_some_and(|proposal| {
                    proposal["payload"]["entries"]["outcome"]["value"] == "SUCCEEDED"
                }) && object.contains_key("completion_digest")
                {
                    return Some(value.clone());
                }
                object.values().find_map(find)
            }
            Value::Array(values) => values.iter().find_map(find),
            Value::String(text) if text.starts_with('{') => serde_json::from_str::<Value>(text)
                .ok()
                .as_ref()
                .and_then(find),
            _ => None,
        }
    }
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(
        "../../qualification/progress/LF-T011/sdk-external-client-development-v1/observations.json",
    );
    let observations: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let retained = find(&observations).expect("actual predecessor success completion");
    let proposal = &retained["completion_proposal"];
    assert!(
        TaskFailureDiagnostic::parse(&proposal["payload"]["entries"])
            .unwrap()
            .is_none()
    );
    let text = |field: &str| proposal[field].as_str().unwrap().to_owned();
    let binding = flow_model::worker::Binding {
        channel_id: text("channel_id"),
        incarnation: text("incarnation"),
        owner_generation: text("owner_generation").parse().unwrap(),
        run_id: text("run_id"),
        attempt_id: text("attempt_id"),
        segment_id: text("segment_id"),
        task_path: text("task_path"),
    };
    let profile = flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let checked = flow_model::worker::validate(
        proposal.clone(),
        &binding,
        flow_model::worker::Sender::Worker,
        1,
        profile.limits,
    )
    .unwrap();
    assert_eq!(checked.canonical_digest, retained["completion_digest"]);
}
