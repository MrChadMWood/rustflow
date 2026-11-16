use flow_model::{Limits, approval};
use serde_json::json;
fn limits() -> Limits {
    Limits {
        bytes: 65536,
        depth: 32,
        nodes: 4096,
        integer_digits: 20,
    }
}
fn event(domain: &str) -> String {
    format!("{domain}:r128:{}", "1".repeat(32))
}
fn content(domain: &str, digit: &str) -> String {
    format!("{domain}:sha256:{}", digit.repeat(64))
}

#[test]
fn compile_subject_is_an_exact_nonempty_source_set() {
    let a = content("source_snapshot", "a");
    let b = content("source_snapshot", "b");
    let environment = content("environment", "c");
    let make = |scope| {
        approval::compile_subject(
            &scope,
            &event("workspace"),
            &event("incarnation"),
            &content("profile", "d"),
            limits(),
        )
    };
    assert_eq!(
        make(json!({"source_snapshot_ids":[a,b],"environment_id":environment})).unwrap(),
        make(json!({"source_snapshot_ids":[b,a],"environment_id":environment})).unwrap()
    );
    assert!(make(json!({"source_snapshot_ids":[a,a],"environment_id":environment})).is_err());
    assert!(make(json!({"source_snapshot_ids":[],"environment_id":environment})).is_err());
    assert!(make(json!({"source_snapshot_ids":[a],"environment_id":environment,"operator_identity":"self asserted"})).is_err());
}
#[test]
fn approval_data_cannot_add_an_uncontracted_execution_role() {
    let mut record = json!({"schema_version":1,"record_type":"approval","record_id":event("approval"),"payload":{
        "scope_kind":"TRUSTED_COMPILE","subject_digest":format!("sha256:{}","2".repeat(64)),
        "operator_identity":"fixture declaration only","recorded_wall_utc":"2026-10-17T00:00:00Z",
        "validity_policy_id":content("policy","3"),"supersedes":null}});
    approval::validate(&record, limits()).unwrap();
    record["payload"]["scope_kind"] = "EXECUTION".into();
    assert!(approval::validate(&record, limits()).is_err());
    record["payload"]["scope_kind"] = "TRUSTED_COMPILE".into();
    record["payload"]["approved"] = true.into();
    assert!(approval::validate(&record, limits()).is_err());
}
#[test]
fn owner_policy_has_finite_canonical_bounds_and_no_allow_flag() {
    let original = approval::compile_policy(
        &event("workspace"),
        &event("incarnation"),
        1,
        &content("profile", "4"),
        10000,
    );
    approval::validate_compile_policy(&original, limits()).unwrap();
    for (field, value) in [
        ("owner_generation", json!("01")),
        ("max_owner_elapsed_ms", json!("0")),
        ("approved", json!(true)),
    ] {
        let mut changed = original.clone();
        changed[field] = value;
        assert!(approval::validate_compile_policy(&changed, limits()).is_err());
    }
}
