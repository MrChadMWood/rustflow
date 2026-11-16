//! Offline decomposition of an exact preserved plan input, not native authority.
use super::*;
use std::cell::Cell;

#[test]
fn static_frontier_borrow_many_admitted_cohorts_and_complete_fresh_states() {
    use serde_json::json;
    use std::sync::Arc;
    let profile = Arc::new(
        crate::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap(),
    );
    let base: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/generation-frontier-author/definition.json"
    ))
    .unwrap();
    let mut definition = base.clone();
    // Connect six copies through ordinary CONTROL edges. Every copy has a
    // two-member cohort followed by another rank; no raw cohort admission.
    for field in ["tasks", "edges"] {
        definition["payload"][field] = json!([]);
    }
    definition["payload"]["keyed_expansions"]["templates"] = json!([]);
    fn prefix_paths(value: &mut Value, prefix: &str) {
        match value {
            Value::Array(items) => {
                for item in items {
                    prefix_paths(item, prefix);
                }
            }
            Value::Object(items) => {
                for (key, item) in items {
                    if matches!(key.as_str(), "path" | "task_path" | "from_task" | "to_task") {
                        if let Some(path) = item.as_str() {
                            *item = json!(format!("{prefix}{path}"));
                        }
                    } else {
                        prefix_paths(item, prefix);
                    }
                }
            }
            _ => {}
        }
    }
    for rank in 0..6 {
        let mut copy = base.clone();
        prefix_paths(&mut copy, &format!("g{rank}_"));
        for field in ["tasks", "edges"] {
            definition["payload"][field]
                .as_array_mut()
                .unwrap()
                .extend(copy["payload"][field].as_array().unwrap().iter().cloned());
        }
        definition["payload"]["keyed_expansions"]["templates"]
            .as_array_mut()
            .unwrap()
            .extend(
                copy["payload"]["keyed_expansions"]["templates"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .cloned(),
            );
        if rank > 0 {
            definition["payload"]["edges"]
                .as_array_mut()
                .unwrap()
                .push(json!({
                    "from_task":format!("g{}_d",rank-1), "to_task":format!("g{rank}_rows"),
                    "kind":"CONTROL", "input_name":null,"output_name":null
                }));
        }
    }
    definition["record_id"] =
        json!(identity::content_id("definition", &definition["payload"], profile.limits).unwrap());
    let owner = Arc::new(json!({"definition":definition}));
    let definition = &owner["definition"];
    let selected: Vec<_> = definition["payload"]["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|task| task["path"].as_str().unwrap())
        .collect();
    // The ordinary constructor's duplicate identity encode reaches its retained
    // 100k limit on this exact fixture. Preserve that refusal; the actual native
    // typed-identity entry already supports this admitted owner at the SAME cap.
    assert_eq!(
        GenerationPlan::new_with_meter(definition, &profile, &selected, &mut |_| Ok(()))
            .unwrap_err(),
        Error("RESOURCE_LIMIT")
    );
    let (matches, token) =
        crate::keyed_expansions::ConstructionDefinitionIdentity::verify(&owner, profile.limits)
            .unwrap();
    assert!(matches);
    let plan = GenerationPlan::new_with_construction_identity(
        definition,
        &profile,
        &selected,
        token.as_ref(),
        &mut |_| Ok(()),
    )
    .unwrap();
    assert_eq!(plan.cohorts().len(), 12);
    assert_eq!(plan.cohorts()[0].templates().len(), 2);
    let ready = plan
        .into_readiness(Arc::clone(&owner), Arc::clone(&profile), &mut |_| Ok(()))
        .unwrap();
    let success = json!({"execution":"SUCCEEDED","required_outputs":"COMPLETE","outputs":{"result":{"presence":"PRESENT"}}});
    let failed = json!({"execution":"FAILED","required_outputs":"NOT_RUN","outputs":{}});
    let expected_saving = ready.selected.len() * 64
        + ready.cohorts.len() * std::mem::size_of::<GenerationCohort<'_>>()
        + ready
            .cohorts
            .iter()
            .map(|(_, paths)| paths.len() * std::mem::size_of::<&str>())
            .sum::<usize>()
        - 128;
    for receipt in [&success, &failed] {
        for prefix in 0..=selected.len() {
            let completed = selected[..prefix].iter().map(|&path| (path, receipt));
            let mut old_cost = 0;
            let old = ready
                .frontier_with_reconstructed_metadata(completed.clone(), &[], &mut |n| {
                    old_cost += n;
                    Ok(())
                })
                .unwrap();
            let mut new_cost = 0;
            let new = ready
                .frontier_with_meter(completed, &[], &mut |n| {
                    new_cost += n;
                    Ok(())
                })
                .unwrap();
            assert_eq!(
                old.all_supplied_completions_succeeded(),
                new.all_supplied_completions_succeeded()
            );
            assert_eq!(old.into_parts(), new.into_parts());
            assert_eq!(old_cost - new_cost, expected_saving);
        }
    }
}

// Unlike a cost-only oracle, this invokes the retained implementation which
// really constructs its BTreeSet and each Vec of borrowed cohort members.
#[test]
fn static_frontier_borrow_matches_reconstruction_and_native_error_frontiers() {
    use serde_json::json;
    use std::sync::Arc;
    use workflow::NonExecutionState as State;

    let profile = Arc::new(
        crate::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap(),
    );
    let base: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/generation-frontier-author/definition.json"
    ))
    .unwrap();
    let success = json!({"execution":"SUCCEEDED","required_outputs":"COMPLETE",
        "outputs":{"result":{"presence":"PRESENT"}}});
    let failed = json!({"execution":"FAILED","required_outputs":"NOT_RUN","outputs":{}});
    let unknown = json!({"execution":"UNKNOWN","required_outputs":"NOT_RUN","outputs":{}});
    let mismatch = json!({"execution":"SUCCEEDED","required_outputs":"COMPLETE","outputs":{}});
    let malformed = Value::Null;
    for long in [false, true] {
        let mut definition = base.clone();
        let rename = |path: &str| {
            if long {
                format!("{}_{path}", "common_prefix".repeat(8))
            } else {
                path.to_owned()
            }
        };
        fn rename_paths(value: &mut Value, rename: &impl Fn(&str) -> String) {
            match value {
                Value::Array(items) => {
                    for item in items {
                        rename_paths(item, rename);
                    }
                }
                Value::Object(items) => {
                    for (key, item) in items {
                        if matches!(key.as_str(), "path" | "task_path" | "from_task" | "to_task") {
                            if let Some(path) = item.as_str() {
                                *item = Value::String(rename(path));
                            }
                        } else {
                            rename_paths(item, rename);
                        }
                    }
                }
                _ => {}
            }
        }
        rename_paths(&mut definition, &rename);
        definition["record_id"] = json!(
            identity::content_id("definition", &definition["payload"], profile.limits).unwrap()
        );
        for member in [false, true] {
            let owner = Arc::new(if member {
                json!({"definition":definition})
            } else {
                definition.clone()
            });
            let source = if member {
                &owner["definition"]
            } else {
                &*owner
            };
            let all: Vec<_> = source["payload"]["tasks"]
                .as_array()
                .unwrap()
                .iter()
                .map(|task| task["path"].as_str().unwrap())
                .collect();
            let rows = rename("rows");
            let a = rename("a");
            let x = rename("x");
            for selected in [
                all.clone(),
                vec![rows.as_str()],
                vec![],
                vec![rows.as_str(), a.as_str(), x.as_str()],
            ] {
                let plan =
                    GenerationPlan::new_with_meter(source, &profile, &selected, &mut |_| Ok(()))
                        .unwrap();
                let ready = plan
                    .into_readiness(Arc::clone(&owner), Arc::clone(&profile), &mut |_| Ok(()))
                    .unwrap();
                let pointers = (
                    ready.selected.as_ptr(),
                    ready.cohorts.as_ptr(),
                    ready.retained_bytes(),
                );
                let mut cases = vec![
                    (vec![], vec![], None),
                    (vec![(rows.as_str(), &success)], vec![], None),
                    (vec![(rows.as_str(), &failed)], vec![], None),
                    (
                        vec![(rows.as_str(), &unknown)],
                        vec![],
                        Some(Error("INVALID_RECORD")),
                    ),
                    (
                        vec![(rows.as_str(), &malformed)],
                        vec![],
                        Some(Error("INVALID_RECORD")),
                    ),
                    (
                        vec![("outside", &malformed)],
                        vec![],
                        Some(Error("WORKFLOW_SCOPE_MISMATCH")),
                    ),
                    (
                        vec![(rows.as_str(), &success), (rows.as_str(), &success)],
                        vec![],
                        Some(Error("WORKFLOW_SCOPE_MISMATCH")),
                    ),
                    (
                        vec![(rows.as_str(), &success), (a.as_str(), &malformed)],
                        vec![],
                        Some(Error("INVALID_RECORD")),
                    ),
                ];
                if selected.len() > 1 {
                    cases.push((vec![(a.as_str(), &mismatch)], vec![], None));
                    for state in [
                        State::Skipped,
                        State::Canceled,
                        State::Blocked,
                        State::Uncertain,
                    ] {
                        cases.push((vec![], vec![(rows.as_str(), state)], None));
                        cases.push((vec![], vec![(a.as_str(), state)], None));
                    }
                    cases.push((
                        vec![(rows.as_str(), &success)],
                        vec![(rows.as_str(), State::Skipped)],
                        Some(Error("WORKFLOW_SCOPE_MISMATCH")),
                    ));
                    cases.push((
                        vec![],
                        vec![(a.as_str(), State::Skipped), (a.as_str(), State::Skipped)],
                        Some(Error("WORKFLOW_SCOPE_MISMATCH")),
                    ));
                }
                for (completed, classified, expected_error) in cases {
                    let run = |old: bool, allowance: usize| {
                        let mut remaining = allowance;
                        let latched = Cell::new(false);
                        let mut debit = 0;
                        let mut charge = |n| {
                            if latched.get() || n > remaining {
                                latched.set(true);
                                return Err(Error("RESOURCE_LIMIT"));
                            }
                            remaining -= n;
                            debit += n;
                            Ok(())
                        };
                        let result = if old {
                            ready.frontier_with_reconstructed_metadata(
                                completed.iter().copied(),
                                &classified,
                                &mut charge,
                            )
                        } else {
                            ready.frontier_with_meter(
                                completed.iter().copied(),
                                &classified,
                                &mut charge,
                            )
                        }
                        .map(|summary| {
                            (
                                summary.all_supplied_completions_succeeded(),
                                summary.into_parts(),
                            )
                        });
                        if latched.get() {
                            assert_eq!(charge(0), Err(Error("RESOURCE_LIMIT")));
                        }
                        (result, debit)
                    };
                    let (old, old_cost) = run(true, usize::MAX);
                    let (new, new_cost) = run(false, usize::MAX);
                    assert_eq!(new, old);
                    assert!(new_cost <= old_cost);
                    if selected.len() < 2 {
                        assert_eq!(new_cost, old_cost);
                    }
                    if let Some(error) = expected_error {
                        // Empty/partial selections can reject scope before parsing.
                        if completed.iter().all(|(path, _)| selected.contains(path)) {
                            assert_eq!(new, Err(error));
                        }
                    }
                    for allowance in [
                        0,
                        new_cost.saturating_sub(1),
                        new_cost,
                        new_cost + 1,
                        old_cost,
                    ] {
                        let (actual, _) = run(false, allowance);
                        if allowance < new_cost {
                            assert_eq!(actual, Err(Error("RESOURCE_LIMIT")));
                        } else {
                            assert_eq!(actual, new);
                        }
                        let (original, _) = run(true, allowance);
                        // A new resource refusal must never displace an original native error.
                        if original != Err(Error("RESOURCE_LIMIT")) {
                            assert_eq!(actual, original);
                        }
                    }
                }
                assert_eq!(
                    pointers,
                    (
                        ready.selected.as_ptr(),
                        ready.cohorts.as_ptr(),
                        ready.retained_bytes()
                    )
                );
            }
        }
    }
}

#[test]
#[ignore = "preserved input pure plan cost diagnostic, not runtime or profile qualification"]
fn preserved_generation_plan_cost_breakdown() {
    let input_path = std::env::var("GENERATION_PLAN_COST_INPUT").unwrap();
    let profile_path = std::env::var("GENERATION_PLAN_COST_PROFILE").unwrap();
    let input: Value = serde_json::from_slice(&std::fs::read(input_path).unwrap()).unwrap();
    let profile = crate::profile::parse(&std::fs::read(profile_path).unwrap(), true).unwrap();
    let definition = &input["definition"];
    let selected: Vec<_> = input["selected"]
        .as_array()
        .unwrap()
        .iter()
        .map(|path| path.as_str().unwrap())
        .collect();
    let limit = profile.limit("parser_work").unwrap();

    // First run the real portable constructor with its ordinary callback. There
    // is no Store operation/clock/writer here and no live allowance to renew.
    let complete = Cell::new(0usize);
    let mut meter = |amount| {
        let next = complete
            .get()
            .checked_add(amount)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if next > limit {
            return Err(Error("RESOURCE_LIMIT"));
        }
        complete.set(next);
        Ok(())
    };
    let plan = GenerationPlan::new_with_meter(definition, &profile, &selected, &mut meter).unwrap();
    let owner = std::sync::Arc::new(serde_json::json!({"definition":definition}));
    let (matches, positive) =
        crate::keyed_expansions::ConstructionDefinitionIdentity::verify(&owner, profile.limits)
            .unwrap();
    assert!(matches && positive.is_some());
    let mut typed_work = 0;
    let typed = GenerationPlan::new_with_construction_identity(
        &owner["definition"],
        &profile,
        &selected,
        positive.as_ref(),
        &mut |n| {
            typed_work += n;
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(plan.cohorts().len(), typed.cohorts().len());
    let encoded_identity = identity::canonical(&definition["payload"], profile.limits)
        .unwrap()
        .len();
    assert_eq!(complete.get() - typed_work, encoded_identity - 320);
    eprintln!(
        "GENERATION_PLAN_TYPED_IDENTITY old={} typed={typed_work} encoded_identity={encoded_identity}",
        complete.get()
    );
    assert_eq!(
        complete.get(),
        input["expected_native_constructor_work"].as_u64().unwrap() as usize
    );

    // Independently repeat the constructor's accepted-input prefix at the same
    // limits and in the same order, forwarding every charge to ONE local meter.
    // This second pure computation is not subtracted from a native allowance.
    let prefix = Cell::new(0usize);
    let mut spend = |amount| {
        let next = prefix
            .get()
            .checked_add(amount)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        if next > limit {
            return Err(Error("RESOURCE_LIMIT"));
        }
        prefix.set(next);
        Ok(())
    };
    spend(1).unwrap();
    let measurement = identity::canonical_measure(definition, profile.limits).unwrap();
    spend(measurement.work_units()).unwrap();
    let after_sizing = prefix.get();
    let graph = workflow::admit_definition_graph(definition, &profile, &mut spend).unwrap();
    let after_graph = prefix.get();
    crate::expansion_template::require_definition_identity(definition, &profile, &mut spend)
        .unwrap();
    let after_identity = prefix.get();
    let declaration = KeyedExpansions::parse(
        &definition["payload"]["keyed_expansions"],
        &profile,
        &mut spend,
    )
    .unwrap();
    let after_declaration = prefix.get();
    assert_eq!(declaration.version(), plan.declaration().version());
    assert_eq!(
        declaration.templates().len(),
        plan.declaration().templates().len()
    );
    assert!(selected.iter().all(|path| graph.index.contains_key(path)));
    let residual = complete.get().checked_sub(after_declaration).unwrap();
    eprintln!(
        "GENERATION_PLAN_COST_DIAGNOSTIC {}",
        serde_json::json!({
            "scope":"two independent pure computations on preserved native inputs, not a live Store operation or composed bound",
            "definition_id":definition["record_id"], "selected":selected,
            "complete_work":complete.get(), "entry_work":1,
            "canonical_sizing_work":after_sizing-1,
            "common_schema_graph_declaration_work":after_graph-after_sizing,
            "definition_identity_work":after_identity-after_graph,
            "second_declaration_parse_work":after_declaration-after_identity,
            "selection_ranking_closure_result_work":residual,
            "cohort_count":plan.cohorts().len(),
            "canonical_definition_bytes":measurement.bytes()
        })
    );
}
