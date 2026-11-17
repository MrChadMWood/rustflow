use flow_model::{Error, identity, profile, workflow};
use serde_json::{Value, json};

#[test]
fn saved_binding_is_explicit_and_both_request_readers_preserve_the_candidate() {
    let profile = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let event = |domain| format!("{domain}:r128:{}", "a".repeat(32));
    let ordinary = json!({"schema_version":1,"command_id":event("command"),
        "workspace":event("workspace"),"operation":"run_workflow",
        "arguments":{"construction_id":event("command"),
            "construction_request_digest":format!("sha256:{}", "b".repeat(64))},
        "profile_id":profile.profile_id,"trust_grants":[],"expected_incarnation":event("incarnation")});
    for saved in [false, true] {
        let mut request = ordinary.clone();
        if saved {
            request["arguments"]["saved_plan"] = "EXPLICIT_APPLY_V1".into();
        }
        let before = request.clone();
        workflow::validate_request(&request, &profile).unwrap();
        let bytes = identity::canonical(&request, profile.limits).unwrap();
        assert_eq!(
            workflow::read_request_canonical(&bytes, &profile).unwrap(),
            before
        );
        assert_eq!(request, before);
    }
    for binding in [
        Value::Null,
        json!(0),
        json!(false),
        json!({}),
        json!([]),
        json!(""),
        json!("EXPLICIT_APPLY_V2"),
    ] {
        let mut request = ordinary.clone();
        request["arguments"]["saved_plan"] = binding;
        let before = request.clone();
        assert_eq!(
            workflow::validate_request(&request, &profile),
            Err(Error("INVALID_WORKFLOW_REQUEST"))
        );
        let bytes = identity::canonical(&request, profile.limits).unwrap();
        assert!(workflow::read_request_canonical(&bytes, &profile).is_err());
        assert_eq!(request, before);
    }
}
