use flow_model::ordinary_retry::RetryPolicy;

#[test]
fn delay_is_inclusive_and_eligibility_is_deterministic() {
    for delay_ms in [1, 42, 60_000] {
        let policy = RetryPolicy { delay_ms };
        assert!(policy.is_valid());
        let expected = Some(1_800_000_000_000 + i64::from(delay_ms));
        assert_eq!(policy.eligible_after(1_800_000_000_000), expected);
        assert_eq!(policy.eligible_after(1_800_000_000_000), expected);
    }
    for delay_ms in [0, 60_001, u32::MAX] {
        let policy = RetryPolicy { delay_ms };
        assert!(!policy.is_valid());
        assert_eq!(policy.eligible_after(1), None);
    }
}

#[test]
fn eligibility_requires_a_positive_epoch_and_no_overflow() {
    let policy = RetryPolicy { delay_ms: 60_000 };
    for now_ms in [i64::MIN, -1, 0, i64::MAX - 59_999, i64::MAX] {
        assert_eq!(policy.eligible_after(now_ms), None);
    }
    assert_eq!(policy.eligible_after(1), Some(60_001));
    assert_eq!(policy.eligible_after(i64::MAX - 60_000), Some(i64::MAX));
}

#[test]
fn wire_policy_round_trips_and_rejects_extra_or_malformed_fields() {
    let policy = RetryPolicy { delay_ms: 250 };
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
