use flow_model::{Limits, profile, task_context};
use serde_json::{Value, json};
fn limits() -> Limits {
    Limits {
        bytes: 65536,
        depth: 32,
        nodes: 4096,
        integer_digits: 20,
    }
}

#[test]
fn sdk_classification_bytes_match_owned_policy_and_full_parse_errors() {
    let limits = limits();
    let original = |value: &Value| {
        value["kind"] == "provider_operation"
            || value["qualname"]
                .as_str()
                .is_some_and(|name| name.ends_with(".__wrapped__"))
    };
    for value in [
        Value::Null,
        json!(false),
        json!(1),
        json!([]),
        json!([{"qualname":"a.__wrapped__"}]),
        json!({}),
        json!({"kind":null,"qualname":null}),
        json!({"kind":[],"qualname":{}}),
        json!({"kind":"provider_operation","qualname":null}),
        json!({"kind":"other","qualname":"a.__wrapped__"}),
        json!({"qualname":"escaped\nλ.__wrapped__"}),
        json!({"qualname":"a.__wrapped__.suffix"}),
        json!({"unselected":{"kind":"provider_operation","qualname":"a.__wrapped__"}}),
    ] {
        assert_eq!(task_context::uses_sdk(&value), original(&value));
        let raw = flow_model::identity::canonical(&value, limits).unwrap();
        assert_eq!(
            task_context::uses_sdk_from_bytes(&raw, limits),
            Ok(original(&value))
        );
    }
    // Match the old parse-then-predicate path, including noncanonical structural
    // JSON, late malformed input, duplicates and each SOURCE limit refusal.
    let valid = br#"{ "kind": "provider_operation", "z": [null, true, {"a":0}] }"#;
    for raw in [
        valid.as_slice(),
        br#"{"kind":"provider_operation","z":[1.0]}"#,
        br#"{"kind":"provider_operation","z":[9007199254740992]}"#,
        br#"{"kind":"provider_operation","kind":"other"}"#,
        br#"{"kind":"provider_operation"} trailing"#,
        br#"{"kind":"provider_operation","z":["\ud800"]}"#,
    ] {
        let expected = flow_model::json::parse(raw, limits).map(|value| original(&value));
        assert_eq!(task_context::uses_sdk_from_bytes(raw, limits), expected);
    }
    for limited in [
        Limits {
            bytes: valid.len() - 1,
            ..limits
        },
        Limits { nodes: 2, ..limits },
        Limits { depth: 1, ..limits },
        Limits {
            integer_digits: 0,
            ..limits
        },
    ] {
        let expected = flow_model::json::parse(valid, limited).map(|value| original(&value));
        assert_eq!(task_context::uses_sdk_from_bytes(valid, limited), expected);
    }
}
fn resources() -> Value {
    json!({"workers":"1","cpu_units":"1","memory_bytes":"67108864","staging_bytes":"0","log_bytes":"65536","external":{}})
}

fn reservation_profile(overflow_pool: bool) -> profile::OperationalProfile {
    let mut candidate: Value = serde_json::from_slice(include_bytes!(
        "../../../profiles/candidates/builder-linux.json"
    ))
    .unwrap();
    candidate["limits"]["worker_count"] = "2".into();
    candidate["limits"]["cpu_units"] = "2".into();
    if overflow_pool {
        candidate["limits"]["external_resource_units"]["pool"] = u64::MAX.to_string().into();
    }
    candidate.as_object_mut().unwrap().remove("profile_id");
    candidate["profile_id"] = flow_model::identity::content_id("profile", &candidate, limits())
        .unwrap()
        .into();
    profile::parse(&serde_json::to_vec(&candidate).unwrap(), true).unwrap()
}

#[test]
fn declared_resource_totals_respect_every_axis_and_preserve_single_task_grammar() {
    let p = reservation_profile(false);
    let mut request = resources();
    request["memory_bytes"] = "33554432".into();
    request["log_bytes"] = "32768".into();
    let one = task_context::ResourceUsage::from_task(&request, &p).unwrap();
    let two = one.checked_add(&one).unwrap();
    assert!(two.within(&p).unwrap());
    assert!(!two.checked_add(&one).unwrap().within(&p).unwrap());
    for field in ["cpu_units", "memory_bytes", "staging_bytes", "log_bytes"] {
        let mut full = request.clone();
        let limit = match field {
            "cpu_units" => "cpu_units",
            "memory_bytes" => "memory_reservation_bytes",
            "staging_bytes" => "staging_bytes",
            _ => "log_memory_bytes",
        };
        full[field] = p.limit(limit).unwrap().to_string().into();
        let full = task_context::ResourceUsage::from_task(&full, &p).unwrap();
        let extra = if field == "staging_bytes" {
            let mut small = request.clone();
            small[field] = "1".into();
            task_context::ResourceUsage::from_task(&small, &p).unwrap()
        } else {
            one.clone()
        };
        assert!(
            !full.checked_add(&extra).unwrap().within(&p).unwrap(),
            "{field}"
        );
    }
    for invalid in [json!(null), json!(false), json!(1), json!("01")] {
        let mut changed = request.clone();
        changed["memory_bytes"] = invalid;
        assert!(task_context::ResourceUsage::from_task(&changed, &p).is_err());
    }
    request["workers"] = "2".into();
    assert_eq!(
        task_context::ResourceUsage::from_task(&request, &p),
        Err(flow_model::Error("UNSUPPORTED_TASK_WORKERS"))
    );
}

#[test]
fn resource_addition_overflow_is_atomic_and_never_releases_capacity() {
    let p = reservation_profile(true);
    let mut request = resources();
    request["external"]["pool"] = u64::MAX.to_string().into();
    let usage = task_context::ResourceUsage::from_task(&request, &p).unwrap();
    let before = usage.clone();
    assert_eq!(
        usage.checked_add(&usage),
        Err(flow_model::Error("RESOURCE_LIMIT"))
    );
    assert_eq!(usage, before);
}
#[test]
fn restricted_run_command_cannot_smuggle_implicit_overrides_or_trust() {
    let id = |domain: &str| format!("{domain}:r128:{}", "1".repeat(32));
    let command = json!({"schema_version":1,"command_id":id("command"),"workspace":id("workspace"),"operation":"run",
        "arguments":{"construction_id":id("command"),"construction_request_digest":format!("sha256:{}","2".repeat(64)),"task_path":"group/task"},
        "profile_id":format!("profile:sha256:{}","3".repeat(64)),"trust_grants":[],"expected_incarnation":id("incarnation")});
    task_context::validate_run_intent(&command, limits()).unwrap();
    let mut changed = command.clone();
    changed["arguments"]["input_override"] = json!({"tag":"null"});
    assert!(task_context::validate_run_intent(&changed, limits()).is_err());
    let mut changed = command.clone();
    changed["trust_grants"] = json!([id("approval")]);
    assert!(task_context::validate_run_intent(&changed, limits()).is_err());
    let mut changed = command.clone();
    changed["operation"] = "apply".into();
    assert_eq!(
        task_context::validate_run_intent(&changed, limits())
            .unwrap_err()
            .0,
        "UNSUPPORTED_COMMAND"
    );
    let mut changed = command;
    changed["arguments"]["task_path"] = "group/../task".into();
    assert!(task_context::validate_run_intent(&changed, limits()).is_err());
}
#[test]
fn literal_values_never_coerce_expressions_or_absence() {
    let task = json!({"bindings":{"a":{"kind":"literal","value":{"tag":"text","value":"x.y; $(no shell)"}},
        "b":{"kind":"literal","value":{"tag":"null"}}}});
    let actual = task_context::literal_bindings(&task, limits()).unwrap();
    assert_eq!(actual["entries"]["a"]["value"], "x.y; $(no shell)");
    assert_eq!(actual["entries"]["b"], json!({"tag":"null"}));
    assert!(actual["entries"].get("missing").is_none());
    assert!(
        task_context::literal_bindings(
            &json!({"bindings":{"x":{"kind":"context","field":"run_id"}}}),
            limits()
        )
        .is_err()
    );
    assert!(
        task_context::literal_bindings(
            &json!({"bindings":{"x":{"kind":"literal","value":{"tag":"int","decimal":"01"}}}}),
            limits()
        )
        .is_err()
    );
}
#[test]
fn dynamic_or_descriptor_callable_resolution_is_not_implied() {
    let mut task =
        json!({"implementation":{"kind":"python","module":"rustflow_captured","qualname":"run"}});
    task_context::callable(&task).unwrap();
    for name in [
        "Class.method",
        "<locals>.run",
        "__import__('os')",
        "",
        "9run",
    ] {
        task["implementation"]["qualname"] = name.into();
        assert!(task_context::callable(&task).is_err());
    }
}
#[test]
fn static_resource_fit_checks_all_dimensions_without_reservations() {
    let profile = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    task_context::check_resources(&resources(), &profile).unwrap();
    for field in [
        "workers",
        "cpu_units",
        "memory_bytes",
        "staging_bytes",
        "log_bytes",
    ] {
        let mut excessive = resources();
        excessive[field] = u64::MAX.to_string().into();
        assert!(task_context::check_resources(&excessive, &profile).is_err());
    }
    let mut external = resources();
    external["external"] = json!({"unconfigured-db":"1"});
    assert!(task_context::check_resources(&external, &profile).is_err());
    let mut malformed = resources();
    malformed["cpu_units"] = json!(1);
    assert!(task_context::check_resources(&malformed, &profile).is_err());
}
