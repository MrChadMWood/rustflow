use flow_model::{Error, command};
use serde_json::json;

#[test]
fn runtime_error_precedence_matches_contract_for_every_pair() {
    let precedence = [
        ("EFFECT_UNCERTAIN", 6),
        ("READ_FAILED", 10),
        ("RESOURCE_LIMIT", 8),
        ("CANCELED", 9),
        ("WORKSPACE_BUSY", 7),
        ("PREREQUISITE_BLOCKED", 4),
        ("EXECUTION_FAILED", 5),
    ];
    for (index, (name, code)) in precedence.iter().enumerate() {
        for (less, _) in &precedence[index..] {
            assert_eq!(command::exit_code(&[Error(name), Error(less)]), *code);
            assert_eq!(command::exit_code(&[Error(less), Error(name)]), *code);
        }
    }
    assert_eq!(command::exit_code(&[]), 0);
    assert_eq!(
        command::exit_code(&[Error("SHUTDOWN_UNRESOLVED"), Error("DEADLINE_EXCEEDED")]),
        6
    );
}

#[test]
fn successful_read_preserves_failed_and_uncertain_domain_outcomes() {
    let outcomes = json!({"execution":"FAILED", "required_outputs":"MISSING", "checks":"FAIL",
        "publication":"UNCERTAIN", "shutdown":"SHUTDOWN_UNRESOLVED"});
    command::validate_outcomes(&outcomes).unwrap();
    let result = command::envelope(
        Some("command:r128:11111111111111111111111111111111"),
        "history",
        json!({}),
        outcomes.clone(),
        None,
    );
    assert_eq!(result["operation_status"], "OK");
    assert_eq!(result["outcomes"], outcomes);
    assert!(result["error"].is_null());
}

#[test]
fn unknown_domain_status_is_not_coerced_to_success() {
    let mut outcomes = command::no_domain_outcomes();
    outcomes["execution"] = "SORT_OF_SUCCEEDED".into();
    assert_eq!(
        command::validate_outcomes(&outcomes),
        Err(Error("INVALID_OUTCOMES"))
    );
}
