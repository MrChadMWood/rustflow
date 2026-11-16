use flow_model::{
    Error,
    cleanup::{ResourceObservation, ResourceObservationState, ResourceScopeDeclaration},
    identity, profile,
};
use serde_json::{Value, json};

fn declaration() -> Value {
    json!({"version":1,"setup_task":"setup","handle_output":"result",
        "protected_tasks":["consume","produce"],"cleanup_task":"cleanup","handle_input":"resource",
        "release_output":"result","cleanup_command_id":format!("command:r128:{}","a".repeat(32)),
        "ownership_contract":"CREATOR_RUN_ATTEMPT:1"})
}

fn fixture() -> (profile::OperationalProfile, Value, Value) {
    let p = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let id = |domain| format!("{domain}:sha256:{}", "1".repeat(64));
    let task = |path: &str, bindings: Value| {
        json!({
        "path":path,"implementation":{"kind":"python","module":"tasks","qualname":format!("{path}.__wrapped__"),"source_identity":id("fingerprint"),"environment_id":id("environment")},
        "bindings":bindings,"outputs":[{"name":"result","optional":false,"codec":"json","codec_version":"1","schema_id":null,"managed":true}],
        "control_rule":"all_success","effect_contract":{"kind":"OPAQUE","adapter_id":null,"scope_id":null,"dedup_contract_id":null},
        "dependency_contract":{"mode":"OPAQUE_NONCACHEABLE","code_ids":[id("fingerprint")],"environment_id":id("environment"),"context_fields":[],"scope_observation_ids":[]},
        "configuration":{"tag":"map","entries":{}},"execution_policy_id":id("policy"),
        "resources":{"workers":"1","cpu_units":"1","memory_bytes":"1024","staging_bytes":"0","log_bytes":"0","external":{}},
        "mapping_id":null,"partition_policy_id":null,"branch_contract_id":null,"continuation_contract_id":null,"required_validator_ids":[]})
    };
    let payload = json!({"dag_id":"lifecycle","tasks":[task("setup",json!({})),task("produce",json!({})),task("consume",json!({})),
        task("cleanup",json!({"resource":{"kind":"output","task_path":"setup","output_name":"result"}}))],
        "edges":[{"from_task":"setup","to_task":"produce","kind":"CONTROL","output_name":null,"input_name":null},
            {"from_task":"produce","to_task":"consume","kind":"CONTROL","output_name":null,"input_name":null},
            {"from_task":"setup","to_task":"cleanup","kind":"DATA","output_name":"result","input_name":"resource"}],
        "component_lock_ids":[],"construction_observation_ids":[],"parameters":{"tag":"map","entries":{}},
        "schedule_id":null,"partition_policy_ids":[],"required_outputs":[],"operational_policy_id":id("policy")});
    let record = json!({"schema_version":1,"record_type":"definition","record_id":identity::content_id("definition",&payload,p.limits).unwrap(),"payload":payload});
    (
        p,
        record,
        json!({"arguments":{"targets":[{"task_path":"consume","output_name":"result"}]}}),
    )
}

#[test]
fn resource_scope_is_closed_and_does_not_mutate_rejected_declarations() {
    let (p, _, _) = fixture();
    let valid = declaration();
    ResourceScopeDeclaration::parse(&valid, p.limits).unwrap();
    let mut malformed = vec![Value::Null, json!(1), json!([]), json!({})];
    for (field, value) in [
        ("version", json!(2)),
        ("setup_task", Value::Null),
        ("protected_tasks", json!(["produce", "consume"])),
        ("protected_tasks", json!(["consume", "consume"])),
        ("cleanup_command_id", json!("wrong")),
        ("ownership_contract", json!("unknown")),
    ] {
        let mut changed = valid.clone();
        changed[field] = value;
        malformed.push(changed);
    }
    let mut extra = valid.clone();
    extra["authorization"] = json!(true);
    malformed.push(extra);
    for candidate in malformed {
        let original = candidate.clone();
        assert!(ResourceScopeDeclaration::parse(&candidate, p.limits).is_err());
        assert_eq!(candidate, original);
    }
}

#[test]
fn workflow_scope_argument_is_explicit_and_not_a_standalone_attachment() {
    let (p, _, _) = fixture();
    let event = |kind| format!("{kind}:r128:{}", "1".repeat(32));
    let command = json!({"schema_version":1,"command_id":event("command"),"workspace":event("workspace"),
        "operation":"run_workflow","arguments":{"construction_id":event("command"),
            "construction_request_digest":format!("sha256:{}","a".repeat(64)),"resource_scope":declaration()},
        "profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":event("incarnation")});
    flow_model::workflow::validate_request(&command, &p).unwrap();
    let mut standalone = command.clone();
    standalone["operation"] = "run".into();
    standalone["arguments"]["task_path"] = "cleanup".into();
    assert!(flow_model::task_context::validate_run_intent(&standalone, p.limits).is_err());
    for invalid in [Value::Null, json!([]), json!({}), json!({"version":1})] {
        let mut candidate = command.clone();
        candidate["arguments"]["resource_scope"] = invalid;
        let before = candidate.clone();
        assert!(flow_model::workflow::validate_request(&candidate, &p).is_err());
        assert_eq!(candidate, before);
    }
}

#[test]
fn explicit_cleanup_reference_is_closed_and_standalone_only() {
    let (p, _, _) = fixture();
    let event = |kind| format!("{kind}:r128:{}", "1".repeat(32));
    let command = json!({"schema_version":1,"command_id":event("command"),"workspace":event("workspace"),
        "operation":"run","arguments":{"construction_id":event("command"),
            "construction_request_digest":format!("sha256:{}","a".repeat(64)),"task_path":"cleanup",
            "cleanup_scope_id":format!("contract:sha256:{}","b".repeat(64))},
        "profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":event("incarnation")});
    flow_model::task_context::validate_run_intent(&command, p.limits).unwrap();
    for invalid in [
        Value::Null,
        json!(1),
        json!({}),
        json!([]),
        json!("scope:wrong"),
    ] {
        let mut changed = command.clone();
        changed["arguments"]["cleanup_scope_id"] = invalid;
        let before = changed.clone();
        assert!(flow_model::task_context::validate_run_intent(&changed, p.limits).is_err());
        assert_eq!(changed, before);
    }
    let mut workflow_qualified = command;
    workflow_qualified["arguments"]["workflow_id"] = event("command").into();
    assert!(flow_model::task_context::validate_run_intent(&workflow_qualified, p.limits).is_err());
}

#[test]
fn cleanup_selection_keeps_setup_order_and_teardown_outside_production() {
    let (p, definition, command) = fixture();
    let raw = declaration();
    let scope = ResourceScopeDeclaration::parse(&raw, p.limits).unwrap();
    scope
        .validate_invocation(&command, &definition, &p, &mut |_| Ok(()))
        .unwrap();
    let mut calls = 0;
    assert_eq!(
        scope.validate_invocation(&command, &definition, &p, &mut |_| {
            calls += 1;
            Err(Error("RESOURCE_LIMIT"))
        }),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(calls, 1);
    let all = json!({"arguments":{}});
    assert_eq!(
        scope.validate_invocation(&all, &definition, &p, &mut |_| Ok(())),
        Err(Error("RESOURCE_SCOPE_SELECTION_MISMATCH"))
    );
    let mut unordered = definition.clone();
    unordered["payload"]["edges"]
        .as_array_mut()
        .unwrap()
        .remove(0);
    unordered["record_id"] = identity::content_id("definition", &unordered["payload"], p.limits)
        .unwrap()
        .into();
    let separately_selected_setup = json!({"arguments":{"targets":[{"task_path":"consume","output_name":"result"},{"task_path":"setup","output_name":"result"}]}});
    assert_eq!(
        scope.validate_invocation(&separately_selected_setup, &unordered, &p, &mut |_| Ok(())),
        Err(Error("RESOURCE_SCOPE_SETUP_NOT_ORDERED"))
    );
}

#[test]
fn release_observation_needs_exact_resource_and_creator_not_null_or_success_alone() {
    let (p, _, _) = fixture();
    let creator_run = format!("run:r128:{}", "1".repeat(32));
    let creator_attempt = format!("attempt:r128:{}", "2".repeat(32));
    let incarnation = format!("incarnation:r128:{}", "3".repeat(32));
    let acquired = json!({"tag":"map","entries":{
        "state":{"tag":"text","value":"ACQUIRED"},"resource_id":{"tag":"text","value":"owned-test-resource"},
        "creator_run_id":{"tag":"text","value":creator_run},"creator_attempt_id":{"tag":"text","value":creator_attempt},
        "creator_incarnation":{"tag":"text","value":incarnation}}});
    let mut released = acquired.clone();
    released["entries"]["state"]["value"] = "RELEASED".into();
    let origin = ResourceObservation::parse(&acquired, p.limits).unwrap();
    let closure = ResourceObservation::parse(&released, p.limits).unwrap();
    assert_eq!(closure.state(), ResourceObservationState::Released);
    assert!(origin.same_resource(&closure));
    assert!(closure.matches_creator(&creator_run, &creator_attempt, &incarnation));
    let mut foreign = released.clone();
    foreign["entries"]["resource_id"]["value"] = "unrelated-resource".into();
    assert!(!origin.same_resource(&ResourceObservation::parse(&foreign, p.limits).unwrap()));
    for bad in [
        Value::Null,
        json!({"tag":"null"}),
        json!({"tag":"bool","value":true}),
    ] {
        assert!(ResourceObservation::parse(&bad, p.limits).is_err());
    }
    let mut unknown = released.clone();
    unknown["entries"]["state"]["value"] = "SUCCEEDED".into();
    assert!(ResourceObservation::parse(&unknown, p.limits).is_err());
}
