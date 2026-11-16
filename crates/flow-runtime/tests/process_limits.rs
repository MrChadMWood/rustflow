#![cfg(target_os = "linux")]
use flow_runtime::supervisor::validate_request;
use serde_json::json;

#[test]
fn ordinary_argv_limits_are_explicit_closed_and_canonical() {
    let original = json!({"argv":["/bin/true"],"cwd":"/tmp","environment":{}});
    validate_request(&original).unwrap();
    let mut limited = original.clone();
    limited["file_size_limit_bytes"] = json!("0");
    validate_request(&limited).unwrap();
    for value in [
        json!(true),
        json!(null),
        json!(0),
        json!("01"),
        json!("18446744073709551615"),
    ] {
        limited["file_size_limit_bytes"] = value;
        assert!(validate_request(&limited).is_err());
    }
}
#[test]
fn isolated_bootstrap_contract_cannot_silently_gain_an_argv_resource_extension() {
    let request = json!({"argv":["/bin/true"],"cwd":"/tmp","environment":{},"bootstrap":{},"file_size_limit_bytes":"1"});
    assert!(validate_request(&request).is_err());
}
