//! Independent F1 controls: admission is valid before the ownership boundary.
//! No production logic, operational profile, or resource cap is changed.
use flow_model::{Error, keyed_expansions::GenerationPlan, profile, workflow};
use serde_json::{Value, json};
use std::sync::Arc;

fn inputs() -> (Arc<Value>, Arc<profile::OperationalProfile>) {
    let definition: Value = serde_json::from_slice(include_bytes!(
        "../../../tests/fixtures/generation-frontier-author/definition.json"
    ))
    .expect("unchanged source-bound Definition fixture");
    let profile = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .expect("unchanged builder profile");
    (Arc::new(definition), Arc::new(profile))
}

fn selection(definition: &Value) -> Vec<&str> {
    definition["payload"]["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|task| task["path"].as_str().unwrap())
        .collect()
}

#[test]
fn direct_owner_remains_usable_after_caller_drops_its_owners() {
    let (definition, profile) = inputs();
    let selected = selection(&definition);
    let plan = GenerationPlan::new_with_meter(&definition, &profile, &selected, &mut |_| Ok(()))
        .expect("valid complete admission");
    let expected = workflow::frontier_summary_for_generation_plan_with_meter(
        &plan,
        std::iter::empty(),
        &[],
        &mut |_| Ok(()),
    )
    .unwrap()
    .into_parts();
    let weak_definition = Arc::downgrade(&definition);
    let weak_profile = Arc::downgrade(&profile);
    let retained = plan
        .into_readiness(Arc::clone(&definition), Arc::clone(&profile), &mut |_| {
            Ok(())
        })
        .expect("exact direct owners must remain supported");
    assert!(retained.retained_bytes() <= profile.limit("parser_memory_bytes").unwrap());
    drop(selected);
    drop(definition);
    drop(profile);
    assert!(weak_definition.upgrade().is_some());
    assert!(weak_profile.upgrade().is_some());
    assert_eq!(
        retained
            .frontier_with_meter(std::iter::empty(), &[], &mut |_| Ok(()))
            .unwrap()
            .into_parts(),
        expected
    );
    drop(retained);
    assert!(weak_definition.upgrade().is_none());
    assert!(weak_profile.upgrade().is_none());
}

#[test]
fn equal_definition_bytes_do_not_substitute_for_the_admitted_owner() {
    let (definition, profile) = inputs();
    let selected = selection(&definition);
    let replacement = Arc::new((*definition).clone());
    let plan =
        GenerationPlan::new_with_meter(&definition, &profile, &selected, &mut |_| Ok(())).unwrap();
    assert_eq!(
        plan.into_readiness(replacement, Arc::clone(&profile), &mut |_| Ok(()))
            .unwrap_err()
            .0,
        "GENERATION_DEFINITION_OWNER_MISMATCH"
    );
}

#[test]
fn equal_profile_bytes_do_not_substitute_for_the_admitted_owner() {
    let (definition, profile) = inputs();
    let selected = selection(&definition);
    let replacement = Arc::new((*profile).clone());
    let plan =
        GenerationPlan::new_with_meter(&definition, &profile, &selected, &mut |_| Ok(())).unwrap();
    assert_eq!(
        plan.into_readiness(Arc::clone(&definition), replacement, &mut |_| Ok(()))
            .unwrap_err()
            .0,
        "GENERATION_PROFILE_OWNER_MISMATCH"
    );
}

#[test]
fn enclosing_copy_is_not_the_definition_that_was_admitted() {
    let (definition, profile) = inputs();
    let selected = selection(&definition);
    let envelope = Arc::new(json!({"definition": (*definition).clone()}));
    let plan =
        GenerationPlan::new_with_meter(&definition, &profile, &selected, &mut |_| Ok(())).unwrap();
    assert_eq!(
        plan.into_readiness(envelope, Arc::clone(&profile), &mut |_| Ok(()))
            .unwrap_err()
            .0,
        "GENERATION_DEFINITION_OWNER_MISMATCH"
    );
}

#[test]
fn ownership_transfer_propagates_meter_failure_without_leaking_an_owner() {
    let (definition, profile) = inputs();
    let selected = selection(&definition);
    let plan =
        GenerationPlan::new_with_meter(&definition, &profile, &selected, &mut |_| Ok(())).unwrap();
    let mut calls = 0;
    let result = plan.into_readiness(Arc::clone(&definition), Arc::clone(&profile), &mut |_| {
        calls += 1;
        Err(Error("INDEPENDENT_METER_ABORT"))
    });
    assert_eq!(result.unwrap_err().0, "INDEPENDENT_METER_ABORT");
    assert_eq!(calls, 1);
    assert_eq!(Arc::strong_count(&definition), 1);
    assert_eq!(Arc::strong_count(&profile), 1);
}

#[test]
fn oversized_enclosing_sibling_cannot_escape_the_retained_memory_bound() {
    let (definition, profile) = inputs();
    let limit = profile.limit("parser_memory_bytes").unwrap();
    let padding_bytes = limit.checked_mul(2).unwrap();
    // Allocate once, outside admission. The issue is the lifetime extended by
    // into_readiness, not preventing an ordinary caller's initial allocation.
    let mut envelope = serde_json::Map::new();
    envelope.insert("definition".into(), (*definition).clone());
    envelope.insert("padding".into(), Value::String("p".repeat(padding_bytes)));
    let owner = Arc::new(Value::Object(envelope));
    drop(definition);
    let selected = selection(&owner["definition"]);
    let plan =
        GenerationPlan::new_with_meter(&owner["definition"], &profile, &selected, &mut |_| Ok(()))
            .expect("oversized sibling must not hide a Definition admission failure");
    let weak_owner = Arc::downgrade(&owner);
    let result = plan.into_readiness(Arc::clone(&owner), Arc::clone(&profile), &mut |_| Ok(()));
    drop(selected);
    drop(owner);
    match result {
        Err(error) => {
            // A repair may reject excess memory or disallow the unconstrained
            // enclosing-owner contract; neither requires a particular new code.
            assert!(
                matches!(
                    error.0,
                    "RESOURCE_LIMIT" | "GENERATION_DEFINITION_OWNER_MISMATCH"
                ),
                "unexpected refusal, not the retention boundary: {error:?}"
            );
            assert!(weak_owner.upgrade().is_none());
        }
        Ok(retained) => {
            // Permit a repair that retains only the exact Definition, instead
            // of insisting on a specific implementation of the owner contract.
            if let Some(still_owned) = weak_owner.upgrade() {
                assert_eq!(
                    still_owned["padding"].as_str().unwrap().len(),
                    padding_bytes
                );
                let reported = retained.retained_bytes();
                eprintln!(
                    "F1: entire enclosing owner survives caller drop; padding={padding_bytes}, reported={reported}, parser_memory_bytes={limit}"
                );
                assert!(
                    reported >= padding_bytes,
                    "F1: accepted carrier extends oversized sibling lifetime but understates retained bytes"
                );
            }
            assert!(
                retained.retained_bytes() <= limit,
                "accepted carrier exceeds the unchanged parser memory bound"
            );
            retained
                .frontier_with_meter(std::iter::empty(), &[], &mut |_| Ok(()))
                .expect("a detached exact Definition must remain usable");
        }
    }
}
