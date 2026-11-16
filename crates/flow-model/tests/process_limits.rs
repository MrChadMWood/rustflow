use flow_model::{Error, process_limits};
use serde_json::json;

#[test]
fn zero_is_finite_and_absence_is_distinct_from_an_explicit_limit() {
    assert_eq!(process_limits::file_size_limit(&json!({})).unwrap(), None);
    assert_eq!(
        process_limits::file_size_limit(&json!({"file_size_limit_bytes":"0"})).unwrap(),
        Some(0)
    );
    assert_eq!(
        process_limits::file_size_limit(&json!({"file_size_limit_bytes":"5368709120"})).unwrap(),
        Some(5368709120)
    );
}
#[test]
fn invalid_and_infinity_sentinel_values_do_not_create_a_finite_limit() {
    for value in [
        json!(true),
        json!(null),
        json!(1),
        json!("01"),
        json!("-1"),
        json!("18446744073709551615"),
        json!("9223372036854775808"),
    ] {
        assert_eq!(
            process_limits::file_size_limit(&json!({"file_size_limit_bytes":value})).unwrap_err(),
            Error("INVALID_FILE_SIZE_LIMIT")
        );
    }
}
