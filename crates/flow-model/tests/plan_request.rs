use flow_model::{Limits, plan_request};
use serde_json::{Value, json};
fn limits() -> Limits {
    Limits {
        bytes: 65536,
        depth: 32,
        nodes: 4096,
        integer_digits: 20,
    }
}
fn content(domain: &str) -> String {
    format!("{domain}:sha256:{}", "1".repeat(64))
}
fn event(domain: &str) -> String {
    format!("{domain}:r128:{}", "2".repeat(32))
}
fn request() -> Value {
    json!({"schema_version":1,"command_id":event("command"),"workspace":event("workspace"),"operation":"plan",
        "arguments":{"definition_id":content("definition"),"source_map_id":content("source_map"),"environment_id":content("environment"),
            "selected_units":[{"task_path":"group/task","output_name":"result","mapped_key":null,"partition_key":null}]},
        "profile_id":content("profile"),"trust_grants":[],"expected_incarnation":event("incarnation")})
}
#[test]
fn normalized_planning_intent_is_exact_and_domain_typed() {
    plan_request::validate(&request(), limits()).unwrap();
    let mut changed = request();
    changed["arguments"]["environment_id"] = content("definition").into();
    assert!(plan_request::validate(&changed, limits()).is_err());
    let mut changed = request();
    changed["arguments"]["ignored_semantic_override"] = true.into();
    assert!(plan_request::validate(&changed, limits()).is_err());
    let mut changed = request();
    changed["schema_version"] = 2.into();
    assert!(plan_request::validate(&changed, limits()).is_err());
}
#[test]
fn planning_intent_does_not_imply_apply_or_trust_authority() {
    let mut changed = request();
    changed["operation"] = "apply".into();
    assert_eq!(
        plan_request::validate(&changed, limits()).unwrap_err().0,
        "UNSUPPORTED_COMMAND"
    );
    let mut changed = request();
    changed["trust_grants"] = json!([event("approval")]);
    assert_eq!(
        plan_request::validate(&changed, limits()).unwrap_err().0,
        "UNSUPPORTED_TRUST_GRANT"
    );
}
#[test]
fn request_unit_duplicates_and_budgets_reject_before_binding() {
    let mut changed = request();
    let unit = changed["arguments"]["selected_units"][0].clone();
    changed["arguments"]["selected_units"]
        .as_array_mut()
        .unwrap()
        .push(unit);
    assert_eq!(
        plan_request::validate(&changed, limits()).unwrap_err().0,
        "DUPLICATE_PLAN_SELECTION"
    );
    assert_eq!(
        plan_request::validate(
            &request(),
            Limits {
                bytes: 32,
                ..limits()
            }
        )
        .unwrap_err()
        .0,
        "RESOURCE_LIMIT"
    );
}
