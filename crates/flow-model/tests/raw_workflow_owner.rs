//! Canonical-domain parity only; no native workflow/resource qualification.
use flow_model::{
    Error, Limits, identity,
    invocation_budget::{self, BOUND_CLOCK_KIND, CLOCK_KIND, InvocationPolicy},
    profile::{self, OperationalProfile},
    runtime_admission::{workflow_owner_matches, workflow_owner_matches_canonical},
};
use serde_json::{Value, json};

fn profile() -> OperationalProfile {
    profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap()
}

fn policy(version: u64) -> Value {
    let mut raw = json!({"version":version,"clock_kind":BOUND_CLOCK_KIND,
        "maximum_segments":"3","overall_deadline_ms":"20000","segment_deadline_ms":"1000"});
    if version == 2 {
        raw["recovery"] = "QUIESCENT_NEVER_ADMITTED:1".into();
    }
    raw
}

fn scope(policy: Value) -> Value {
    json!({"expiry_policy":{"payload":{"owner_generation":"6",
        "kind":"WORKFLOW_INVOCATION_SEGMENTS_V1","resume":"EXPLICIT_QUIESCENT_SEGMENT_AUTHORITY:1",
        "invocation_policy":policy}},"execution_segment":{"kind":"SUCCESSOR_INVOCATION_SEGMENT:1",
        "owner_generation":"7"}})
}

fn parity(scope: &Value, current: &OperationalProfile) -> Result<bool, Error> {
    let source = profile();
    let raw = identity::canonical(scope, source.limits).unwrap();
    let old = workflow_owner_matches(scope, 7, current);
    let new = workflow_owner_matches_canonical(&raw, source.limits, 7, current);
    assert_eq!(
        new, old,
        "exact Result parity: {scope:?} {:?}",
        current.limits
    );
    old
}

fn current_limits() -> Vec<Limits> {
    let base = profile().limits;
    let mut cases = vec![base];
    for bytes in [0, 1, 3, 4, 32, 256] {
        cases.push(Limits { bytes, ..base });
    }
    for nodes in [0, 1, 5, 6, 7, 20] {
        cases.push(Limits { nodes, ..base });
    }
    for depth in [0, 1, 2, 64, 65] {
        cases.push(Limits { depth, ..base });
    }
    for integer_digits in [0, 1, 2] {
        cases.push(Limits {
            integer_digits,
            ..base
        });
    }
    cases
}

#[test]
fn early_owner_and_kind_branches_do_not_use_current_limits_or_policy() {
    for limits in current_limits() {
        let mut p = profile();
        p.limits = limits;
        let mut raw = scope(json!({"bad": [null, false, 123]}));
        raw["expiry_policy"]["payload"]["owner_generation"] = "7".into();
        assert_eq!(parity(&raw, &p), Ok(true));
        raw["expiry_policy"]["payload"]["owner_generation"] = "6".into();
        raw["expiry_policy"]["payload"]["kind"] = false.into();
        assert_eq!(parity(&raw, &p), Ok(false));
        raw["expiry_policy"]["payload"]["kind"] = "WORKFLOW_INVOCATION_SEGMENTS_V1".into();
        raw["expiry_policy"]["payload"]["resume"] = json!([]);
        assert_eq!(parity(&raw, &p), Ok(false));
    }
}

#[test]
fn intermediate_and_reference_wrong_types_keep_indexing_semantics() {
    let p = profile();
    for raw in [
        json!(null),
        json!(false),
        json!([]),
        json!("scope"),
        json!({}),
        json!({"expiry_policy":null}),
        json!({"expiry_policy":[]}),
        json!({"expiry_policy":{"payload":7}}),
    ] {
        assert_eq!(parity(&raw, &p), Ok(false));
    }
    for reference in [
        json!(null),
        json!([]),
        json!(false),
        json!({}),
        json!({"kind":false,"owner_generation":"7"}),
        json!({"kind":"SUCCESSOR_INVOCATION_SEGMENT:1","owner_generation":7}),
        json!({"kind":"SUCCESSOR_INVOCATION_SEGMENT:1","owner_generation":"07"}),
    ] {
        let mut raw = scope(policy(2));
        raw["execution_segment"] = reference;
        assert_eq!(parity(&raw, &p), Ok(false));
    }
    let mut raw = scope(policy(2));
    raw.as_object_mut().unwrap().remove("execution_segment");
    assert_eq!(parity(&raw, &p), Ok(false));
    assert_eq!(parity(&scope(policy(2)), &p), Ok(true));
    assert_eq!(parity(&scope(policy(1)), &p), Ok(false));
}

#[test]
fn scalar_owner_wrong_types_follow_legacy_recovery_not_semantic_errors() {
    let p = profile();
    for owner in [json!(null), json!(7), json!(false), json!([]), json!({})] {
        let mut raw = scope(policy(2));
        raw["expiry_policy"]["payload"]["owner_generation"] = owner;
        assert_eq!(parity(&raw, &p), Ok(true));
    }
    for field in ["kind", "resume"] {
        for value in [json!(null), json!(7), json!(false), json!([]), json!({})] {
            let mut raw = scope(policy(2));
            raw["expiry_policy"]["payload"][field] = value;
            assert_eq!(parity(&raw, &p), Ok(false));
        }
        let mut raw = scope(policy(2));
        raw["expiry_policy"]["payload"]
            .as_object_mut()
            .unwrap()
            .remove(field);
        assert_eq!(parity(&raw, &p), Ok(false));
    }
}

#[test]
fn policy_gate_keeps_errors_before_bad_reference_and_current_limit_refusals() {
    let mut policies = vec![
        policy(1),
        policy(2),
        json!(null),
        json!([]),
        json!(false),
        policy(3),
    ];
    for version in [
        json!(null),
        json!("2"),
        json!(false),
        json!([]),
        json!({}),
        json!(-1),
    ] {
        let mut raw = policy(1);
        raw["version"] = version;
        policies.push(raw);
    }
    for (name, value) in [
        ("clock_kind", json!(CLOCK_KIND)),
        ("clock_kind", json!(false)),
        ("clock_kind", json!(null)),
        ("clock_kind", json!({})),
        ("clock_kind", json!([])),
        ("clock_kind", json!(2)),
        ("recovery", json!("WRONG")),
        ("recovery", json!(null)),
        ("recovery", json!(false)),
        ("recovery", json!([])),
        ("recovery", json!({})),
        ("recovery", json!(1)),
        ("maximum_segments", json!("0")),
        ("maximum_segments", json!("01")),
        ("maximum_segments", json!(3)),
        ("overall_deadline_ms", json!("0")),
        ("overall_deadline_ms", json!(null)),
        ("segment_deadline_ms", json!("20001")),
        ("segment_deadline_ms", json!("10001")),
        ("segment_deadline_ms", json!("18446744073709551616")),
        ("extra", json!(null)),
    ] {
        let mut raw = policy(2);
        raw[name] = value;
        policies.push(raw);
    }
    for name in [
        "version",
        "clock_kind",
        "maximum_segments",
        "overall_deadline_ms",
        "segment_deadline_ms",
        "recovery",
    ] {
        let mut raw = policy(2);
        raw.as_object_mut().unwrap().remove(name);
        policies.push(raw);
    }
    for limits in current_limits() {
        let mut p = profile();
        p.limits = limits;
        for policy in &policies {
            let mut raw = scope(policy.clone());
            raw["execution_segment"] = json!({"kind":false,"owner_generation":null});
            let expected = InvocationPolicy::parse(policy, &p).map(|_| false);
            assert_eq!(parity(&raw, &p), expected);
            let policy_raw = identity::canonical(policy, profile().limits).unwrap();
            assert_eq!(
                invocation_budget::policy_permits_recovery_canonical(Some(&policy_raw), &p),
                InvocationPolicy::parse(policy, &p).map(|policy| policy.permits_recovery()),
                "exact policy Result parity: {policy:?} {:?}",
                p.limits,
            );
        }
        let mut missing = scope(json!(null));
        missing["expiry_policy"]["payload"]
            .as_object_mut()
            .unwrap()
            .remove("invocation_policy");
        assert_eq!(
            parity(&missing, &p),
            InvocationPolicy::parse(&Value::Null, &p).map(|_| false)
        );
        assert_eq!(
            invocation_budget::policy_permits_recovery_canonical(None, &p),
            InvocationPolicy::parse(&Value::Null, &p).map(|policy| policy.permits_recovery())
        );
    }
}

#[test]
fn legacy_policy_errors_and_declaration_remain_explicit() {
    let p = profile();
    let valid = policy(2);
    assert_eq!(
        InvocationPolicy::parse(&valid, &p).unwrap().declaration(),
        &valid
    );
    let mut invalid = valid.clone();
    invalid["maximum_segments"] = "01".into();
    assert_eq!(
        InvocationPolicy::parse(&invalid, &p).err(),
        Some(Error("INVALID_INVOCATION_BUDGET"))
    );
    invalid["clock_kind"] = "WRONG".into();
    assert_eq!(
        InvocationPolicy::parse(&invalid, &p).err(),
        Some(Error("UNSUPPORTED_INVOCATION_BUDGET"))
    );
    invalid["extra"] = true.into();
    assert_eq!(
        InvocationPolicy::parse(&invalid, &p).err(),
        Some(Error("INVALID_INVOCATION_BUDGET"))
    );
    let mut tiny = p.clone();
    tiny.limits.bytes = 1;
    assert_eq!(
        InvocationPolicy::parse(&invalid, &tiny).err(),
        Some(Error("RESOURCE_LIMIT"))
    );
}

#[test]
fn profile_deadline_lookup_remains_after_numerical_bounds() {
    let mut p = profile();
    p.payload["limits"]
        .as_object_mut()
        .unwrap()
        .remove("invocation_deadline_ms");
    assert_eq!(parity(&scope(policy(2)), &p), Err(Error("INVALID_PROFILE")));
    let mut zero = policy(2);
    zero["maximum_segments"] = "0".into();
    assert_eq!(
        parity(&scope(zero), &p),
        Err(Error("INVALID_INVOCATION_BUDGET"))
    );
    let mut early = scope(json!(null));
    early["expiry_policy"]["payload"]["owner_generation"] = "7".into();
    assert_eq!(parity(&early, &p), Ok(true));
}
