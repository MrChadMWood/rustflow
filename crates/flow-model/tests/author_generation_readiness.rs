//! AUTHOR static ownership and fresh dynamic frontier differential controls.
use flow_model::{
    Error, asset_graph, identity, keyed_expansions::GenerationPlan, profile, workflow,
};
use serde_json::{Value, json};
use std::sync::Arc;

fn inputs() -> (Arc<Value>, Arc<profile::OperationalProfile>) {
    let definition = serde_json::from_str(include_str!(
        "../../../tests/fixtures/generation-frontier-author/definition.json"
    ))
    .unwrap();
    let profile = profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    (Arc::new(definition), Arc::new(profile))
}

fn paths(definition: &Value) -> Vec<&str> {
    definition["payload"]["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|task| task["path"].as_str().unwrap())
        .collect()
}

fn assert_same_plan(fresh: &GenerationPlan<'_>, borrowed: &GenerationPlan<'_>) {
    assert!(std::ptr::eq(fresh.definition(), borrowed.definition()));
    assert!(std::ptr::eq(fresh.profile(), borrowed.profile()));
    assert_eq!(
        fresh.selected_paths().collect::<Vec<_>>(),
        borrowed.selected_paths().collect::<Vec<_>>()
    );
    assert_eq!(fresh.cohorts().len(), borrowed.cohorts().len());
    for (fresh, borrowed) in fresh.cohorts().iter().zip(borrowed.cohorts()) {
        assert_eq!(fresh.index(), borrowed.index());
        assert_eq!(fresh.templates(), borrowed.templates());
    }
    assert_eq!(
        fresh.declaration().version(),
        borrowed.declaration().version()
    );
    assert_eq!(
        fresh.declaration().templates().len(),
        borrowed.declaration().templates().len()
    );
    for (fresh, borrowed) in fresh
        .declaration()
        .templates()
        .iter()
        .zip(borrowed.declaration().templates())
    {
        assert_eq!(fresh.task_path, borrowed.task_path);
        assert_eq!(fresh.producer_path, borrowed.producer_path);
        assert_eq!(fresh.output_name, borrowed.output_name);
        assert_eq!(fresh.input_names, borrowed.input_names);
    }
}

// Extend the existing multi-rank DATA/CONTROL fixture with the view/alias/read
// shape used by model_control_generations, keeping its physical prerequisite.
fn logical_inputs() -> (Arc<Value>, Arc<profile::OperationalProfile>) {
    let (definition, profile) = inputs();
    let mut definition = Arc::try_unwrap(definition).unwrap();
    let key = |name: &str| json!({"namespace":"model","path":[name]});
    let scope = json!({"name":["local"],"account_scope":"local","resource_scope":"local"});
    definition["payload"]["assets"] = json!([{
        "key":key("managed"),"scope":scope,"task_path":"b",
        "output_name":"result","producer_name":"b"
    }]);
    let view = json!({"key":key("view"),"scope":scope,
        "inputs":[key("managed")],"expression":"ordinary SDK view"});
    let parsed: asset_graph::ViewDeclaration = serde_json::from_value(view.clone()).unwrap();
    let requested = serde_json::from_value(key("alias")).unwrap();
    let descriptor =
        asset_graph::view_descriptor_value(&requested, &parsed, profile.limits).unwrap();
    let task = definition["payload"]["tasks"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|task| task["path"] == "d")
        .unwrap();
    task["bindings"]["view"] = json!({"kind":"literal","value":descriptor});
    definition["payload"]["asset_graph"] = json!({"external":[],
        "aliases":[{"key":key("alias"),"target":key("view"),"scope":scope}],
        "views":[view],"reads":[{"task_path":"d","input_name":"view","key":key("alias")}]});
    definition["payload"]["edges"]
        .as_array_mut()
        .unwrap()
        .push(json!({
            "from_task":"b","to_task":"d","kind":"CONTROL","output_name":null,"input_name":null
        }));
    // Parsing must reconstruct the owned, sorted input-name strings too, not
    // just borrow declaration rows or assume their source order is final order.
    let task = definition["payload"]["tasks"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|task| task["path"] == "a")
        .unwrap();
    for name in ["zeta", "alpha"] {
        task["bindings"][name] = json!({"kind":"literal","value":{"tag":"null"}});
    }
    let declaration = definition["payload"]["keyed_expansions"]["templates"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|row| row["task_path"] == "a")
        .unwrap();
    declaration["input_names"] = json!(["zeta", "chunk", "alpha"]);
    definition["record_id"] =
        identity::content_id("definition", &definition["payload"], profile.limits)
            .unwrap()
            .into();
    (Arc::new(definition), profile)
}

#[test]
fn borrowed_plan_matches_full_admission_and_roundtrips_exact_owners() {
    for (definition, profile) in [inputs(), logical_inputs()] {
        for member in [false, true] {
            let owner = if member {
                Arc::new(json!({"definition": &*definition, "unrelated": ["retained sibling"]}))
            } else {
                Arc::clone(&definition)
            };
            let source = if member {
                &owner["definition"]
            } else {
                &*owner
            };
            for selected in [paths(source), vec!["rows"], vec![]] {
                let fresh =
                    GenerationPlan::new_with_meter(source, &profile, &selected, &mut |_| Ok(()))
                        .unwrap();
                let retained =
                    GenerationPlan::new_with_meter(source, &profile, &selected, &mut |_| Ok(()))
                        .unwrap()
                        .into_readiness(Arc::clone(&owner), Arc::clone(&profile), &mut |_| Ok(()))
                        .unwrap();
                // The public owner accessor also works on the plain admitted
                // readiness returned by into_readiness, not only on Arc<Self>.
                assert!(Arc::ptr_eq(&retained.profile_owner(), &profile));
                let borrowed = retained.plan_with_meter(&mut |_| Ok(())).unwrap().unwrap();
                assert_same_plan(&fresh, &borrowed);
                if selected.len() <= 1 {
                    assert!(borrowed.cohorts().is_empty());
                } else {
                    assert!(borrowed.cohorts().len() > 1);
                }
                let roundtrip = borrowed
                    .into_readiness(Arc::clone(&owner), Arc::clone(&profile), &mut |_| Ok(()))
                    .unwrap();
                assert_same_plan(
                    &fresh,
                    &roundtrip.plan_with_meter(&mut |_| Ok(())).unwrap().unwrap(),
                );
            }
        }
    }
}

#[test]
fn borrowed_plan_uses_the_shared_meter_and_failure_leaves_readiness_unchanged() {
    let (definition, profile) = inputs();
    let selected = paths(&definition);
    let fresh =
        GenerationPlan::new_with_meter(&definition, &profile, &selected, &mut |_| Ok(())).unwrap();
    let retained =
        GenerationPlan::new_with_meter(&definition, &profile, &selected, &mut |_| Ok(()))
            .unwrap()
            .into_readiness(Arc::clone(&definition), Arc::clone(&profile), &mut |_| {
                Ok(())
            })
            .unwrap();
    let before = retained.retained_bytes();
    let mut cost = 0;
    retained
        .plan_with_meter(&mut |n| {
            cost += n;
            Ok(())
        })
        .unwrap()
        .unwrap();
    assert!(cost > 0);
    for allowance in [0, cost - 1, cost] {
        // Prior work already consumed seven units of this same caller meter.
        let mut remaining = allowance + 7;
        let mut charge = |n| {
            remaining = remaining.checked_sub(n).ok_or(Error("CALLER_EXHAUSTED"))?;
            Ok(())
        };
        charge(7).unwrap();
        let result = retained.plan_with_meter(&mut charge);
        if allowance == cost {
            assert_same_plan(&fresh, &result.unwrap().unwrap());
            assert_eq!(remaining, 0);
        } else {
            assert_eq!(result.unwrap_err(), Error("CALLER_EXHAUSTED"));
        }
        assert_eq!(retained.retained_bytes(), before);
        assert_same_plan(
            &fresh,
            &retained.plan_with_meter(&mut |_| Ok(())).unwrap().unwrap(),
        );
    }
}

#[test]
fn fresh_admission_and_retention_share_exact_and_short_work_allowances() {
    fn sizing_work(value: &Value) -> usize {
        1 + match value {
            Value::Array(items) => items.iter().map(sizing_work).sum(),
            Value::Object(map) => map
                .iter()
                .map(|(key, child)| 1 + key.len() + sizing_work(child))
                .sum(),
            Value::String(text) => text.len(),
            _ => 0,
        }
    }
    for (definition, profile) in [inputs(), logical_inputs()] {
        for member in [false, true] {
            let owner = if member {
                Arc::new(json!({"definition": &*definition, "sibling": ["retained"]}))
            } else {
                Arc::clone(&definition)
            };
            let source = if member {
                &owner["definition"]
            } else {
                &*owner
            };
            let owner_before = (*owner).clone();
            let profile_before = profile.payload.clone();
            let selected = paths(source);
            let mut admission_debits = Vec::new();
            let plan = GenerationPlan::new_with_meter(source, &profile, &selected, &mut |n| {
                admission_debits.push(n);
                Ok(())
            })
            .unwrap();
            assert_eq!(admission_debits[0], 1);
            assert_eq!(admission_debits[1], sizing_work(source));
            assert!(
                admission_debits[1] <= identity::canonical_size(source, profile.limits).unwrap()
            );
            let mut retention_debits = Vec::new();
            let retained = plan
                .into_readiness(Arc::clone(&owner), Arc::clone(&profile), &mut |n| {
                    retention_debits.push(n);
                    Ok(())
                })
                .unwrap();
            let text_bytes = profile.profile_id.len()
                + profile.selected_store.len()
                + profile.target_identity.len();
            assert_eq!(
                retention_debits[0],
                sizing_work(&profile.payload) + text_bytes
            );
            assert!(
                retention_debits[0]
                    <= identity::canonical_size(&profile.payload, profile.limits).unwrap()
                        + text_bytes
            );
            let admission_cost: usize = admission_debits.iter().sum();
            let total = admission_cost + retention_debits.iter().sum::<usize>();
            for allowance in [0, admission_cost - 1, admission_cost, total - 1, total] {
                // Both fresh phases inherit the same callback after prior work;
                // no local retry or replacement allowance is supplied on error.
                let mut remaining = allowance + 7;
                let mut charge = |n| {
                    remaining = remaining.checked_sub(n).ok_or(Error("CALLER_EXHAUSTED"))?;
                    Ok(())
                };
                charge(7).unwrap();
                let result =
                    GenerationPlan::new_with_meter(source, &profile, &selected, &mut charge)
                        .and_then(|plan| {
                            plan.into_readiness(
                                Arc::clone(&owner),
                                Arc::clone(&profile),
                                &mut charge,
                            )
                        });
                if allowance == total {
                    let exact = result.unwrap();
                    assert_eq!(remaining, 0);
                    assert_eq!(exact.retained_bytes(), retained.retained_bytes());
                    assert!(Arc::ptr_eq(&exact.profile_owner(), &profile));
                    let expected = retained.plan_with_meter(&mut |_| Ok(())).unwrap().unwrap();
                    let actual = exact.plan_with_meter(&mut |_| Ok(())).unwrap().unwrap();
                    assert_same_plan(&expected, &actual);
                } else {
                    assert_eq!(result.unwrap_err(), Error("CALLER_EXHAUSTED"));
                }
                assert_eq!(*owner, owner_before);
                assert_eq!(profile.payload, profile_before);
            }
        }
    }
}

#[test]
fn borrowed_view_memory_fit_miss_is_optional_not_a_resource_error() {
    let (definition, profile) = inputs();
    let selected = paths(&definition);
    let baseline =
        GenerationPlan::new_with_meter(&definition, &profile, &selected, &mut |_| Ok(()))
            .unwrap()
            .into_readiness(Arc::clone(&definition), Arc::clone(&profile), &mut |_| {
                Ok(())
            })
            .unwrap();
    let mut candidate = profile.payload.clone();
    candidate["limits"]["parser_memory_bytes"] =
        (baseline.retained_bytes() + 4096).to_string().into();
    candidate["profile_id"] = identity::content_id("profile", &candidate, profile.limits)
        .unwrap()
        .into();
    let profile = Arc::new(profile::parse(&serde_json::to_vec(&candidate).unwrap(), true).unwrap());
    let retained =
        GenerationPlan::new_with_meter(&definition, &profile, &selected, &mut |_| Ok(()))
            .unwrap()
            .into_readiness(Arc::clone(&definition), Arc::clone(&profile), &mut |_| {
                Ok(())
            })
            .unwrap();
    assert!(retained.plan_with_meter(&mut |_| Ok(())).unwrap().is_none());
    // The optional miss must not replace the existing full-plan route.
    GenerationPlan::new_with_meter(&definition, &profile, &selected, &mut |_| Ok(())).unwrap();
    assert!(retained.plan_with_meter(&mut |_| Ok(())).unwrap().is_none());
}

#[test]
fn equal_bytes_do_not_replace_admitted_definition_or_profile_owner() {
    let (definition, profile) = inputs();
    let selected = paths(&definition);
    let plan =
        GenerationPlan::new_with_meter(&definition, &profile, &selected, &mut |_| Ok(())).unwrap();
    let other = Arc::new((*definition).clone());
    assert_eq!(
        plan.into_readiness(other, Arc::clone(&profile), &mut |_| Ok(()))
            .unwrap_err()
            .0,
        "GENERATION_DEFINITION_OWNER_MISMATCH"
    );
    let plan =
        GenerationPlan::new_with_meter(&definition, &profile, &selected, &mut |_| Ok(())).unwrap();
    let other = Arc::new((*profile).clone());
    assert_eq!(
        plan.into_readiness(Arc::clone(&definition), other, &mut |_| Ok(()))
            .unwrap_err()
            .0,
        "GENERATION_PROFILE_OWNER_MISMATCH"
    );
}

#[test]
fn retained_static_plan_consumes_each_fresh_classification() {
    let (definition, profile) = inputs();
    let selected = paths(&definition);
    let plan =
        GenerationPlan::new_with_meter(&definition, &profile, &selected, &mut |_| Ok(())).unwrap();
    let retained = plan
        .into_readiness(Arc::clone(&definition), Arc::clone(&profile), &mut |_| {
            Ok(())
        })
        .unwrap();
    for classified in [
        vec![],
        vec![("rows", workflow::NonExecutionState::Skipped)],
        vec![("rows", workflow::NonExecutionState::Canceled)],
        vec![("rows", workflow::NonExecutionState::Uncertain)],
    ] {
        let plan =
            GenerationPlan::new_with_meter(&definition, &profile, &selected, &mut |_| Ok(()))
                .unwrap();
        let fresh = workflow::frontier_summary_for_generation_plan_with_meter(
            &plan,
            std::iter::empty(),
            &classified,
            &mut |_| Ok(()),
        )
        .unwrap();
        let shared = retained
            .frontier_with_meter(std::iter::empty(), &classified, &mut |_| Ok(()))
            .unwrap();
        assert_eq!(
            fresh.all_supplied_completions_succeeded(),
            shared.all_supplied_completions_succeeded()
        );
        assert_eq!(fresh.into_parts(), shared.into_parts());
    }
}
