use flow_model::{
    Error,
    invocation_budget::{
        BOUND_CLOCK_KIND, CLOCK_KIND, ClockObservation, InvocationPolicy, SegmentProposal,
    },
    profile,
};
use serde_json::{Value, json};

fn profile() -> profile::OperationalProfile {
    profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}
fn policy() -> Value {
    json!({"version":1,"clock_kind":CLOCK_KIND,"maximum_segments":"3","overall_deadline_ms":"30000","segment_deadline_ms":"10000"})
}
fn clock(seconds: &str, p: &profile::OperationalProfile) -> ClockObservation {
    ClockObservation::from_linux_proc(
        "12345678-1234-1234-1234-123456789abc\n",
        "time:[4026531834]",
        &format!("{seconds} 100.00\n"),
        p,
    )
    .unwrap()
}

#[test]
fn current_segment_consumes_fixed_deadline_without_renewing_allowance() {
    let p = profile();
    let raw = policy();
    let policy = InvocationPolicy::parse(&raw, &p).unwrap();
    let anchor = clock("100.00", &p);
    assert_eq!(
        policy.current_segment_remaining_ms(&anchor, &anchor, &clock("101.00", &p), 1, 110000),
        Ok(8990)
    );
    assert_eq!(
        policy.current_segment_remaining_ms(&anchor, &anchor, &clock("109.98", &p), 1, 110000),
        Ok(10)
    );
    assert_eq!(
        policy.current_segment_remaining_ms(&anchor, &anchor, &clock("109.99", &p), 1, 110000),
        Err(Error("INVOCATION_SEGMENT_EXPIRED"))
    );
    assert_eq!(
        policy.current_segment_remaining_ms(&anchor, &anchor, &clock("101.00", &p), 1, 111000),
        Err(Error("INVALID_INVOCATION_BUDGET"))
    );
    assert_eq!(
        policy.current_segment_remaining_ms(&anchor, &anchor, &clock("99.99", &p), 1, 110000),
        Err(Error("INVOCATION_CLOCK_REGRESSED"))
    );
    assert_eq!(
        policy.current_segment_remaining_ms(&anchor, &anchor, &anchor, 0, 110000),
        Err(Error("INVOCATION_SEGMENTS_EXHAUSTED"))
    );
    assert_eq!(
        policy.current_segment_remaining_ms(&anchor, &anchor, &anchor, 4, 110000),
        Err(Error("INVOCATION_SEGMENTS_EXHAUSTED"))
    );
    let start = clock("125.00", &p);
    assert_eq!(
        policy.current_segment_remaining_ms(&anchor, &start, &clock("126.00", &p), 3, 130000),
        Ok(3990)
    );
    assert_eq!(
        policy.current_segment_remaining_ms(&anchor, &start, &clock("130.00", &p), 3, 130000),
        Err(Error("INVOCATION_BUDGET_EXPIRED"))
    );
    assert_eq!(
        policy.current_segment_remaining_ms(&anchor, &start, &clock("124.99", &p), 3, 130000),
        Err(Error("INVOCATION_CLOCK_REGRESSED"))
    );
    assert_eq!(
        policy.current_segment_remaining_ms(
            &anchor,
            &clock("101.00", &p),
            &clock("102.00", &p),
            1,
            110000
        ),
        Err(Error("INVALID_INVOCATION_BUDGET"))
    );
}

#[test]
fn successor_recovery_is_a_closed_version_two_opt_in_not_a_version_one_reinterpretation() {
    let p = profile();
    let legacy = policy();
    assert!(
        !InvocationPolicy::parse(&legacy, &p)
            .unwrap()
            .permits_recovery()
    );
    let mut successor = legacy.clone();
    successor["version"] = json!(2);
    successor["clock_kind"] = BOUND_CLOCK_KIND.into();
    successor["recovery"] = "QUIESCENT_NEVER_ADMITTED:1".into();
    assert!(
        InvocationPolicy::parse(&successor, &p)
            .unwrap()
            .permits_recovery()
    );
    for (field, value) in [
        ("recovery", json!(null)),
        ("recovery", json!("ANY_UNFINISHED")),
        ("clock_kind", json!(CLOCK_KIND)),
        ("version", json!(1)),
    ] {
        let mut invalid = successor.clone();
        invalid[field] = value;
        assert!(InvocationPolicy::parse(&invalid, &p).is_err());
    }
    successor.as_object_mut().unwrap().remove("recovery");
    assert!(InvocationPolicy::parse(&successor, &p).is_err());
}

#[test]
fn proc_clock_uses_checked_fixed_point_intervals_and_closed_identities() {
    let p = profile();
    let observed = clock("100.01", &p);
    assert_eq!(observed.observation()["lower_bound_ms"], "100010");
    assert_eq!(observed.observation()["upper_bound_ms"], "100020");
    for text in [
        "-1.00 0.00\n",
        "01.00 0.00\n",
        "1.0 0.00\n",
        "1.000 0.00\n",
        "1e2 0.00\n",
        "1.00  0.00\n",
        "1.00 0.00",
        "1.00 0.00\n\n",
        "18446744073709551615.00 0.00\n",
    ] {
        assert!(
            ClockObservation::from_linux_proc(
                "12345678-1234-1234-1234-123456789abc\n",
                "time:[1]",
                text,
                &p
            )
            .is_err(),
            "{text:?}"
        );
    }
    for domain in [
        "time:[0]",
        "time:[01]",
        "time:[18446744073709551616]",
        "time_for_children:[1]",
        "time:[1]\n",
    ] {
        assert!(
            ClockObservation::from_linux_proc(
                "12345678-1234-1234-1234-123456789abc\n",
                domain,
                "1.00 0.00\n",
                &p
            )
            .is_err()
        );
    }
    for boot in [
        "",
        "12345678-1234-1234-1234-123456789abc",
        "12345678-1234-1234-1234-123456789abX\n",
    ] {
        assert!(ClockObservation::from_linux_proc(boot, "time:[1]", "1.00 0.00\n", &p).is_err());
    }
}

#[test]
fn policy_and_observation_reject_malformed_values_without_mutating_candidates() {
    let p = profile();
    for primitive in [Value::Null, json!(true), json!(1), json!([]), json!({})] {
        assert!(InvocationPolicy::parse(&primitive, &p).is_err());
        assert!(ClockObservation::parse(&primitive, &p).is_err());
    }
    let mut malformed = Vec::new();
    for (field, value) in [
        ("version", json!(2)),
        ("maximum_segments", json!("0")),
        ("maximum_segments", json!(1)),
        ("segment_deadline_ms", json!("10001")),
        ("overall_deadline_ms", json!("9999")),
        ("clock_kind", json!("wall")),
    ] {
        let mut candidate = policy();
        candidate[field] = value;
        malformed.push(candidate);
    }
    let mut extra = policy();
    extra["reset_attempts"] = json!(true);
    malformed.push(extra);
    for candidate in malformed {
        let before = candidate.clone();
        assert!(InvocationPolicy::parse(&candidate, &p).is_err());
        assert_eq!(candidate, before);
    }
    let mut observed = clock("100.00", &p).observation().clone();
    observed["upper_bound_ms"] = "100011".into();
    assert!(ClockObservation::parse(&observed, &p).is_err());
}

#[test]
fn downtime_and_rounding_cannot_renew_original_deadline_or_segment_count() {
    let p = profile();
    let raw = policy();
    let policy = InvocationPolicy::parse(&raw, &p).unwrap();
    let anchor = clock("100.00", &p);
    let intended = policy.intend(&anchor).unwrap();
    assert_eq!(intended["deadline_lower_ms"], "130000");
    assert_eq!(intended["segments_used"], "1");
    assert_eq!(intended["segment_deadline_lower_ms"], "110000");
    let second = clock("115.00", &p);
    assert_eq!(
        policy.next_segment(&anchor, &anchor, &second, 1),
        Ok(SegmentProposal {
            index: 2,
            deadline_lower_ms: 125000,
            remaining_ms: 9990
        })
    );
    assert_eq!(
        policy.next_segment(&anchor, &second, &clock("129.98", &p), 2),
        Ok(SegmentProposal {
            index: 3,
            deadline_lower_ms: 130000,
            remaining_ms: 10
        })
    );
    assert_eq!(
        policy.next_segment(&anchor, &second, &clock("129.99", &p), 2),
        Err(Error("INVOCATION_BUDGET_EXPIRED"))
    );
    assert_eq!(
        policy.next_segment(&anchor, &second, &second, 3),
        Err(Error("INVOCATION_SEGMENTS_EXHAUSTED"))
    );
    assert_eq!(
        policy.next_segment(&anchor, &anchor, &anchor, 0),
        Err(Error("INVOCATION_SEGMENTS_EXHAUSTED"))
    );
    assert_eq!(
        policy.next_segment(&anchor, &second, &clock("114.99", &p), 2),
        Err(Error("INVOCATION_CLOCK_REGRESSED"))
    );
    assert_eq!(intended["deadline_lower_ms"], "130000");
}

#[test]
fn boot_and_time_namespace_mismatch_refuse_even_with_plausible_elapsed_time() {
    let p = profile();
    let raw = policy();
    let policy = InvocationPolicy::parse(&raw, &p).unwrap();
    let anchor = clock("100.00", &p);
    for (field, value) in [
        ("boot_id", "12345678-1234-1234-1234-123456789abd"),
        ("time_namespace", "time:[4026531835]"),
    ] {
        let mut other = clock("101.00", &p).observation().clone();
        other[field] = value.into();
        let other = ClockObservation::parse(&other, &p).unwrap();
        assert_eq!(
            policy.next_segment(&anchor, &anchor, &other, 1),
            Err(Error("INVOCATION_CLOCK_DOMAIN_MISMATCH"))
        );
    }
}

#[test]
fn overall_budget_is_not_the_segment_profile_limit_and_overflow_refuses() {
    let p = profile();
    let raw = policy();
    let policy = InvocationPolicy::parse(&raw, &p).unwrap();
    assert!(policy.intend(&clock("1.00", &p)).is_ok());
    for duration in ["1", "10"] {
        let mut short = raw.clone();
        short["segment_deadline_ms"] = duration.into();
        assert_eq!(
            InvocationPolicy::parse(&short, &p)
                .unwrap()
                .intend(&clock("1.00", &p)),
            Err(Error("INVOCATION_SEGMENT_EXPIRED"))
        );
    }
    let mut near_end = clock("1.00", &p).observation().clone();
    near_end["lower_bound_ms"] = "18446744073709551600".into();
    near_end["upper_bound_ms"] = "18446744073709551610".into();
    assert_eq!(
        policy.intend(&ClockObservation::parse(&near_end, &p).unwrap()),
        Err(Error("RESOURCE_LIMIT"))
    );
}

#[test]
fn bound_clock_rejects_reused_namespace_with_changed_offset_and_pending_child_domain() {
    let p = profile();
    let make = |offset: &str, now: &str| {
        ClockObservation::from_bound_linux_proc(
            "12345678-1234-1234-1234-123456789abc\n",
            "time:[4026531834]",
            "time:[4026531834]",
            &format!("monotonic           0         0\nboottime            {offset}\n"),
            now,
            &p,
        )
        .unwrap()
    };
    let anchor = make("0 0", "100.00 0.00\n");
    let mut raw = policy();
    let legacy = raw.clone();
    raw["clock_kind"] = BOUND_CLOCK_KIND.into();
    let policy = InvocationPolicy::parse(&raw, &p).unwrap();
    assert!(
        policy
            .next_segment(&anchor, &anchor, &make("0 0", "101.00 0.00\n"), 1)
            .is_ok()
    );
    for offset in ["1 0", "-1 0", "0 1"] {
        assert_eq!(
            policy.next_segment(&anchor, &anchor, &make(offset, "101.00 0.00\n"), 1),
            Err(Error("INVOCATION_CLOCK_DOMAIN_MISMATCH"))
        );
    }
    assert!(matches!(
        ClockObservation::from_bound_linux_proc(
            "12345678-1234-1234-1234-123456789abc\n",
            "time:[1]",
            "time:[2]",
            "monotonic 0 0\nboottime 0 0\n",
            "100.00 0.00\n",
            &p
        ),
        Err(Error("INVOCATION_CLOCK_DOMAIN_MISMATCH"))
    ));
    assert_eq!(
        policy.intend(&clock("100.00", &p)),
        Err(Error("INVOCATION_CLOCK_DOMAIN_MISMATCH"))
    );
    assert_eq!(
        InvocationPolicy::parse(&legacy, &p)
            .unwrap()
            .intend(&anchor),
        Err(Error("INVOCATION_CLOCK_DOMAIN_MISMATCH"))
    );
}

#[test]
fn bound_clock_offsets_are_closed_canonical_and_bounded() {
    let p = profile();
    for offsets in [
        "",
        "monotonic 0 0\n",
        "monotonic 0 0\nboottime 0 0",
        "boottime 0 0\nmonotonic 0 0\n",
        "monotonic 0 0\nboottime +0 0\n",
        "monotonic 0 0\nboottime -0 0\n",
        "monotonic 0 0\nboottime 0 1000000000\n",
        "monotonic 0 0\nboottime 0 -1\n",
        "monotonic 0 0\nboottime 9223372036854775808 0\n",
        "monotonic 0 0\nboottime 0 0\nextra 0 0\n",
    ] {
        assert!(
            ClockObservation::from_bound_linux_proc(
                "12345678-1234-1234-1234-123456789abc\n",
                "time:[1]",
                "time:[1]",
                offsets,
                "100.00 0.00\n",
                &p
            )
            .is_err(),
            "{offsets:?}"
        );
    }
    let valid = ClockObservation::from_bound_linux_proc(
        "12345678-1234-1234-1234-123456789abc\n",
        "time:[1]",
        "time:[1]",
        "monotonic -1 0\nboottime -1 999999999\n",
        "100.00 0.00\n",
        &p,
    )
    .unwrap();
    assert_eq!(
        valid.observation()["boottime_offset"],
        json!({"seconds":"-1","nanoseconds":"999999999"})
    );
    let mut extra = valid.observation().clone();
    extra["boottime_offset"]["reset"] = json!(true);
    assert!(ClockObservation::parse(&extra, &p).is_err());
    extra = valid.observation().clone();
    extra.as_object_mut().unwrap().remove("boottime_offset");
    assert!(ClockObservation::parse(&extra, &p).is_err());
}
