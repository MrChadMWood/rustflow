use flow_model::{capture_policy, profile, runtime_admission, worker::Binding};
use serde_json::json;
fn profile() -> profile::OperationalProfile {
    profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}
fn event(domain: &str) -> String {
    format!("{domain}:r128:{}", "1".repeat(32))
}
fn content(domain: &str) -> String {
    format!("{domain}:sha256:{}", "2".repeat(64))
}
#[test]
fn borrowed_manual_context_matches_owned_metadata_and_rejects_absence_substitution() {
    use flow_model::runtime_context::{manual, verify_invocation_metadata};
    use serde_json::Value;
    let p = profile();
    let binding = Binding {
        channel_id: event("channel"),
        incarnation: event("incarnation"),
        owner_generation: 7,
        run_id: event("run"),
        attempt_id: event("attempt"),
        segment_id: event("segment"),
        task_path: "task".into(),
    };
    let raw = json!({"channel_id":binding.channel_id,"incarnation":binding.incarnation,
        "owner_generation":"7","run_id":binding.run_id,"attempt_id":binding.attempt_id,
        "segment_id":binding.segment_id,"task_path":binding.task_path});
    let configuration = json!({"tag":"map","entries":{}});
    let owned = manual(&raw, &configuration, p.limits).unwrap();
    assert_eq!(
        verify_invocation_metadata(&binding, &configuration, &owned, p.limits).unwrap(),
        None
    );
    let mut candidates = vec![Value::Null, json!({})];
    for field in owned.as_object().unwrap().keys() {
        let mut missing = owned.clone();
        missing.as_object_mut().unwrap().remove(field);
        candidates.push(missing);
        for value in [
            Value::Null,
            json!({"presence":"PRESENT"}),
            json!({"presence":"ABSENT","value":null}),
            json!({"presence":"PRESENT","value":null}),
        ] {
            let mut changed = owned.clone();
            changed[field] = value;
            // A present partition is intentionally returned to native checking.
            if field == "partition_key"
                && changed[field] == json!({"presence":"PRESENT","value":null})
            {
                assert_eq!(
                    verify_invocation_metadata(&binding, &configuration, &changed, p.limits)
                        .unwrap(),
                    Some(&Value::Null)
                );
            } else {
                candidates.push(changed);
            }
        }
    }
    let mut extra = owned.clone();
    extra["extra"] = Value::Null;
    candidates.push(extra);
    let mut wrong = owned.clone();
    wrong["task_path"]["value"]["value"] = json!("other");
    candidates.push(wrong);
    for candidate in candidates {
        let before = candidate.clone();
        assert!(
            verify_invocation_metadata(&binding, &configuration, &candidate, p.limits).is_err(),
            "{candidate}"
        );
        assert_eq!(candidate, before);
    }
}
#[test]
fn runtime_records_bind_explicit_request_and_unregistered_fresh_segment() {
    let p = profile();
    let binding = Binding {
        channel_id: event("channel"),
        incarnation: event("incarnation"),
        owner_generation: 7,
        run_id: event("run"),
        attempt_id: event("attempt"),
        segment_id: event("segment"),
        task_path: "task".into(),
    };
    let command = json!({"command_id":event("command"),"workspace":event("workspace")});
    let context = json!({"definition_id":content("definition"),"source_map_id":content("source_map"),"environment_id":content("environment"),
        "declared_outputs":[{"name":"result"}]});
    let result =
        runtime_admission::records(&command, &context, &binding, &event("acceptance"), &p).unwrap();
    assert_eq!(
        result["plan"]["payload"]["request_id"],
        command["command_id"]
    );
    assert_eq!(result["plan"]["payload"]["units"][0]["action"], "EXECUTE");
    assert_eq!(
        result["run"]["payload"]["plan_id"],
        result["plan"]["record_id"]
    );
    assert_eq!(result["attempt"]["payload"]["run_id"], binding.run_id);
    assert!(result["attempt"]["payload"]["computation_fingerprint"].is_null());
    assert!(result["segment"]["payload"]["process_registration_id"].is_null());
    assert_eq!(result["segment"]["payload"]["owner_generation"], "7");
    assert_eq!(
        result["expiry_policy"]["payload"]["resume"],
        "FORBIDDEN_AFTER_OWNER_CHANGE"
    );
}
#[test]
fn nonsecret_capture_policy_cannot_be_rehashed_into_execution_or_secret_clearance() {
    let p = profile();
    let original = capture_policy::record(&p).unwrap();
    capture_policy::validate(&original, &p).unwrap();
    assert_eq!(original["payload"]["secret_detection"], "NOT_IMPLEMENTED");
    for (field, value) in [
        ("execution_authority", json!(true)),
        ("secret_detection", json!("VERIFIED")),
        ("max_source_bytes", json!("0")),
    ] {
        let mut changed = original.clone();
        changed["payload"][field] = value;
        changed["record_id"] =
            flow_model::identity::content_id("policy", &changed["payload"], p.limits)
                .unwrap()
                .into();
        assert!(capture_policy::validate(&changed, &p).is_err());
    }
}

#[test]
fn workflow_records_retain_shared_wire_identity_and_reject_scope_substitution() {
    let p = profile();
    let binding = Binding {
        channel_id: event("channel"),
        incarnation: event("incarnation"),
        owner_generation: 7,
        run_id: event("run"),
        attempt_id: event("attempt"),
        segment_id: event("segment"),
        task_path: "task".into(),
    };
    let command = json!({"command_id":event("command"),"workspace":event("workspace")});
    let mut context = json!({"definition_id":content("definition"),"source_map_id":content("source_map"),"environment_id":content("environment"),"declared_outputs":[{"name":"result"}]});
    let original =
        runtime_admission::records(&command, &context, &binding, &event("acceptance"), &p).unwrap();
    context["workflow_scope"] = json!({"expiry_policy":original["expiry_policy"],"plan":original["plan"],"run":original["run"]});
    let joined =
        runtime_admission::records(&command, &context, &binding, &event("acceptance"), &p).unwrap();
    assert_eq!(joined, original);
    for (pointer, value) in [
        (
            "/workflow_scope/run/record_id",
            json!("run:r128:33333333333333333333333333333333"),
        ),
        (
            "/workflow_scope/expiry_policy/payload/owner_generation",
            json!("8"),
        ),
        (
            "/workflow_scope/run/payload/environment_id",
            json!(content("policy")),
        ),
    ] {
        let mut changed = context.clone();
        *changed.pointer_mut(pointer).unwrap() = value;
        assert_eq!(
            runtime_admission::records(&command, &changed, &binding, &event("acceptance"), &p),
            Err(flow_model::Error("WORKFLOW_SCOPE_MISMATCH"))
        );
        assert_eq!(context["workflow_scope"]["plan"], original["plan"]);
    }
}
