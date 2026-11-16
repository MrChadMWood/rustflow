//! AUTHOR supplements: encoded length does not bound spare heap capacity.
use flow_model::{keyed_expansions::GenerationPlan, profile, workflow};
use serde_json::{Value, json};
use std::sync::Arc;

fn definition() -> Value {
    serde_json::from_slice(include_bytes!(
        "../../../tests/fixtures/generation-frontier-author/definition.json"
    ))
    .unwrap()
}

fn profile() -> profile::OperationalProfile {
    profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

fn selected(definition: &Value) -> Vec<&str> {
    definition["payload"]["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|task| task["path"].as_str().unwrap())
        .collect()
}

#[test]
fn spare_owner_and_profile_capacities_are_not_encoded_length() {
    for case in 0..4 {
        let mut p = profile();
        let limit = p.limit("parser_memory_bytes").unwrap();
        let mut object = serde_json::Map::new();
        object.insert("definition".into(), definition());
        match case {
            0 => {
                let padding = String::with_capacity(limit + 1);
                assert!(padding.is_empty());
                object.insert("padding".into(), Value::String(padding));
            }
            1 => {
                let padding = Vec::with_capacity(limit / std::mem::size_of::<Value>() + 1);
                assert!(padding.is_empty());
                object.insert("padding".into(), Value::Array(padding));
            }
            2 => {
                let mut key = String::with_capacity(limit + 1);
                key.push_str("padding");
                object.insert(key, Value::Null);
            }
            _ => p.profile_id.reserve(limit + 1),
        }
        let owner = Arc::new(Value::Object(object));
        let p = Arc::new(p);
        let paths = selected(&owner["definition"]);
        let plan =
            GenerationPlan::new_with_meter(&owner["definition"], &p, &paths, &mut |_| Ok(()))
                .unwrap();
        assert_eq!(
            plan.into_readiness(Arc::clone(&owner), Arc::clone(&p), &mut |_| Ok(()))
                .unwrap_err()
                .0,
            "RESOURCE_LIMIT",
            "case {case}"
        );
        assert_eq!(Arc::strong_count(&owner), 1);
        assert_eq!(Arc::strong_count(&p), 1);
    }
}

#[test]
fn bounded_envelope_preserves_exact_frontier_and_releases_all_owners() {
    let owner = Arc::new(json!({"definition": definition(), "sibling": ["retained", {"x": true}]}));
    let p = Arc::new(profile());
    let paths = selected(&owner["definition"]);
    let plan =
        GenerationPlan::new_with_meter(&owner["definition"], &p, &paths, &mut |_| Ok(())).unwrap();
    let expected = workflow::frontier_summary_for_generation_plan_with_meter(
        &plan,
        std::iter::empty(),
        &[],
        &mut |_| Ok(()),
    )
    .unwrap()
    .into_parts();
    let weak_owner = Arc::downgrade(&owner);
    let weak_profile = Arc::downgrade(&p);
    let retained = plan
        .into_readiness(Arc::clone(&owner), Arc::clone(&p), &mut |_| Ok(()))
        .unwrap();
    assert!(retained.retained_bytes() <= p.limit("parser_memory_bytes").unwrap());
    drop(paths);
    drop(owner);
    drop(p);
    assert!(weak_owner.upgrade().is_some());
    assert_eq!(
        retained
            .frontier_with_meter(std::iter::empty(), &[], &mut |_| Ok(()))
            .unwrap()
            .into_parts(),
        expected
    );
    drop(retained);
    assert!(weak_owner.upgrade().is_none());
    assert!(weak_profile.upgrade().is_none());
}
