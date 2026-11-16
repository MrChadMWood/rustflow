use flow_model::{execution_policy, identity, profile};
use serde_json::{Value, json};
fn profile() -> profile::OperationalProfile {
    profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}
fn reseal(record: &mut Value, profile: &profile::OperationalProfile) {
    record["record_id"] = identity::content_id("policy", &record["payload"], profile.limits)
        .unwrap()
        .into();
}
#[test]
fn fresh_policy_materializes_every_bound_without_conferring_authority() {
    let p = profile();
    let record = execution_policy::record(&p).unwrap();
    execution_policy::validate(&record, &p).unwrap();
    assert_eq!(record["payload"]["worker_mode"], "FRESH");
    assert_eq!(
        record["payload"]["task_deadline_ms"],
        p.limit("task_deadline_ms").unwrap().to_string()
    );
    assert_eq!(record["payload"]["requires_explicit_run"], true);
    assert_eq!(record["payload"]["publication_authority"], false);
}
#[test]
fn rehashed_unbounded_reusable_or_uncontracted_fields_reject() {
    let p = profile();
    for (field, value) in [
        ("task_deadline_ms", json!("0")),
        ("retry_count", json!("1")),
        ("worker_mode", json!("REUSABLE")),
        ("publication_authority", json!(true)),
        ("approved", json!(true)),
    ] {
        let mut changed = execution_policy::record(&p).unwrap();
        changed["payload"][field] = value;
        reseal(&mut changed, &p);
        assert!(execution_policy::validate(&changed, &p).is_err());
    }
}
#[test]
fn genesis_policy_and_mismatched_materialized_profile_cannot_substitute() {
    let p = profile();
    let mut wrong = execution_policy::record(&p).unwrap();
    wrong["payload"] = json!({"kind":"EMPTY_GENESIS_ONLY","profile_id":p.profile_id});
    reseal(&mut wrong, &p);
    assert!(execution_policy::validate(&wrong, &p).is_err());
    let mut p2 = profile();
    p2.payload["limits"]["task_deadline_ms"] = "4000".into();
    assert!(execution_policy::validate(&execution_policy::record(&p).unwrap(), &p2).is_err());
}
