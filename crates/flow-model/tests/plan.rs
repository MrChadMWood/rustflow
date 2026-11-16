use flow_model::{Limits, identity, plan};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        depth: 32,
        nodes: 4096,
        integer_digits: 20,
    }
}
fn id(domain: &str) -> String {
    format!("{domain}:sha256:{}", "1".repeat(64))
}
fn event(domain: &str) -> String {
    format!("{domain}:r128:{}", "2".repeat(32))
}
fn unit(task: &str) -> Value {
    json!({"task_path":task,"output_name":"result","mapped_key":null,"partition_key":null})
}
fn action(task: &str, dependencies: Vec<Value>) -> Value {
    json!({"unit":unit(task),"action":"EXECUTE","reason_code":"EXPLICIT_REQUEST","reason_arguments":{"tag":"map","entries":{}},"eligibility":"READY","expected_result_id":null,"dependency_units":dependencies})
}
fn seal(payload: Value) -> Value {
    json!({"schema_version":1,"record_type":"plan","record_id":identity::content_id("plan",&payload,limits()).unwrap(),"payload":payload})
}
fn payload() -> Value {
    json!({"workspace_id":event("workspace"),"incarnation":event("incarnation"),"definition_id":id("definition"),
        "source_map_id":id("source_map"),"environment_id":id("environment"),"baseline_acceptance_event":event("acceptance"),
        "request_id":event("command"),"selected_units":[unit("b")],"units":[action("a",vec![]),action("b",vec![unit("a")])],
        "observation_ids":[],"approval_ids":[],"profile_id":id("profile"),"expansion_contract_ids":[],"effect_scope_ids":[],"expires_policy_id":id("policy")})
}

#[test]
fn plan_identity_and_reference_domains_are_checked_independently() {
    let mut valid = seal(payload());
    plan::validate(&valid, limits()).unwrap();
    valid["record_id"] = id("environment").into();
    assert_eq!(
        plan::validate(&valid, limits()).unwrap_err().0,
        "IDENTITY_MISMATCH"
    );
    let mut changed = payload();
    changed["environment_id"] = id("definition").into();
    assert_eq!(
        plan::validate(&seal(changed), limits()).unwrap_err().0,
        "INVALID_PLAN_REFERENCE"
    );
    let mut changed = payload();
    changed["execution_authorized"] = true.into();
    assert!(plan::validate(&seal(changed), limits()).is_err());
}

#[test]
fn selected_and_dependency_units_cannot_disappear_or_repeat() {
    let mut changed = payload();
    changed["selected_units"] = json!([unit("missing")]);
    assert_eq!(
        plan::validate(&seal(changed), limits()).unwrap_err().0,
        "UNACCOUNTED_PLAN_UNIT"
    );
    let mut changed = payload();
    changed["units"] = json!([action("b", vec![unit("a")])]);
    assert_eq!(
        plan::validate(&seal(changed), limits()).unwrap_err().0,
        "MISSING_PLAN_DEPENDENCY"
    );
    let mut changed = payload();
    changed["units"]
        .as_array_mut()
        .unwrap()
        .push(action("a", vec![]));
    assert_eq!(
        plan::validate(&seal(changed), limits()).unwrap_err().0,
        "DUPLICATE_PLAN_UNIT"
    );
    let mut changed = payload();
    changed["selected_units"] = json!([unit("b"), unit("b")]);
    assert_eq!(
        plan::validate(&seal(changed), limits()).unwrap_err().0,
        "DUPLICATE_PLAN_SELECTION"
    );
}

#[test]
fn cycles_and_rehashed_malformed_nested_values_reject() {
    let mut changed = payload();
    changed["units"][0]["dependency_units"] = json!([unit("b")]);
    assert_eq!(
        plan::validate(&seal(changed), limits()).unwrap_err().0,
        "CYCLIC_PLAN_UNITS"
    );
    let mut changed = payload();
    changed["units"][0]["reason_arguments"] = json!({"tag":"int","decimal":"01"});
    assert!(plan::validate(&seal(changed), limits()).is_err());
    let mut changed = payload();
    changed["units"][0]["expected_result_id"] = id("profile").into();
    assert_eq!(
        plan::validate(&seal(changed), limits()).unwrap_err().0,
        "INVALID_PLAN_REFERENCE"
    );
}

#[test]
fn mapped_null_and_unmapped_units_remain_distinct_and_budgets_are_finite() {
    let mut mapped = action("a", vec![]);
    mapped["unit"]["mapped_key"] = json!({"tag":"null"});
    let mut changed = payload();
    changed["units"] = json!([action("a", vec![]), mapped]);
    changed["selected_units"] = json!([unit("a"), changed["units"][1]["unit"].clone()]);
    let record = seal(changed);
    plan::validate(&record, limits()).unwrap();
    assert_eq!(
        plan::validate(
            &record,
            Limits {
                bytes: 64,
                ..limits()
            }
        )
        .unwrap_err()
        .0,
        "RESOURCE_LIMIT"
    );
}

#[test]
fn task_only_units_are_explicit_and_cannot_claim_a_data_result_or_publication() {
    let mut only = action("effect", vec![]);
    only["unit"]["output_name"] = Value::Null;
    let mut p = payload();
    p["selected_units"] = json!([only["unit"]]);
    p["units"] = json!([only]);
    plan::validate(&seal(p.clone()), limits()).unwrap();
    p["units"][0]["expected_result_id"] = id("result").into();
    assert_eq!(
        plan::validate(&seal(p.clone()), limits()).unwrap_err().0,
        "INVALID_TASK_ONLY_PLAN_UNIT"
    );
    p["units"][0]["expected_result_id"] = Value::Null;
    for action in ["REUSE", "VALIDATE", "PUBLISH"] {
        p["units"][0]["action"] = action.into();
        assert_eq!(
            plan::validate(&seal(p.clone()), limits()).unwrap_err().0,
            "INVALID_TASK_ONLY_PLAN_UNIT"
        );
    }
}
