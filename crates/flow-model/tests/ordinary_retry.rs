use flow_model::ordinary_retry::{RetryBackoff, RetryPolicy};

#[test]
fn extended_budget_and_cap_use_the_failed_epoch() {
    let policy = RetryPolicy {
        delay_ms: 20_000,
        max_retries: 3,
        backoff: RetryBackoff::Exponential,
    };
    assert!(policy.is_extended());
    assert_eq!(policy.eligible_for_retry(100, 1), Some(20_100));
    assert_eq!(policy.eligible_for_retry(100, 2), Some(40_100));
    assert_eq!(policy.eligible_for_retry(100, 3), Some(60_100));
    assert_eq!(policy.eligible_for_retry(100, 4), None);
    assert_eq!(policy.eligible_for_retry(100, 0), None);
    assert_eq!(policy.eligible_for_retry(i64::MAX, 3), None);
    let fixed = RetryPolicy {
        backoff: RetryBackoff::Fixed,
        ..policy
    };
    assert_eq!(fixed.eligible_for_retry(100, 3), Some(20_100));
    assert_eq!(
        serde_json::to_value(RetryPolicy::fixed(250)).unwrap(),
        serde_json::json!({"delay_ms":250})
    );
}

#[test]
fn delay_is_inclusive_and_eligibility_is_deterministic() {
    for delay_ms in [1, 42, 60_000] {
        let policy = RetryPolicy::fixed(delay_ms);
        assert!(policy.is_valid());
        let expected = Some(1_800_000_000_000 + i64::from(delay_ms));
        assert_eq!(policy.eligible_after(1_800_000_000_000), expected);
        assert_eq!(policy.eligible_after(1_800_000_000_000), expected);
    }
    for delay_ms in [0, 60_001, u32::MAX] {
        let policy = RetryPolicy::fixed(delay_ms);
        assert!(!policy.is_valid());
        assert_eq!(policy.eligible_after(1), None);
    }
}

#[test]
fn eligibility_requires_a_positive_epoch_and_no_overflow() {
    let policy = RetryPolicy::fixed(60_000);
    for now_ms in [i64::MIN, -1, 0, i64::MAX - 59_999, i64::MAX] {
        assert_eq!(policy.eligible_after(now_ms), None);
    }
    assert_eq!(policy.eligible_after(1), Some(60_001));
    assert_eq!(policy.eligible_after(i64::MAX - 60_000), Some(i64::MAX));
}

#[test]
fn wire_policy_round_trips_and_rejects_extra_or_malformed_fields() {
    let policy = RetryPolicy::fixed(250);
    let json = r#"{"delay_ms":250}"#;
    assert_eq!(serde_json::to_string(&policy).unwrap(), json);
    assert_eq!(serde_json::from_str::<RetryPolicy>(json).unwrap(), policy);

    for malformed in [
        r#"{}"#,
        r#"{"delay_ms":250,"retries":2}"#,
        r#"{"delay_ms":250,"jitter":true}"#,
        r#"{"delay_ms":250,"delay_ms":500}"#,
        r#"{"delay_ms":-1}"#,
        r#"{"delay_ms":4294967296}"#,
        r#"{"delay_ms":1.5}"#,
        r#"{"delay_ms":true}"#,
        r#"{"delay_ms":"250"}"#,
    ] {
        assert!(
            serde_json::from_str::<RetryPolicy>(malformed).is_err(),
            "accepted {malformed}"
        );
    }
}
