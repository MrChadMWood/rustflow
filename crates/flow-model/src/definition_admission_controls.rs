//! Independent, UNRUN private admission controls; no cache or native authority.
use super::*;

#[test]
fn admitted_task_view_exact_hit_and_distinct_offers_borrow_the_offered_tree() {
    let (p, record) = fixture();
    let admitted = ValidatedExpansionDefinition::new_with_meter(&record, &p, &mut |_| Ok(()))
        .unwrap()
        .template_admitted("work", &["chunk".into()], &mut |_| Ok(()))
        .unwrap();
    // These are precisely the production branch predicates, not content IDs.
    assert!(std::ptr::eq(&record, admitted.definition));
    assert!(std::ptr::eq(&p, admitted.profile));
    assert_eq!(admitted.template.task_path, "work");
    let original = task_context::select_task(&record, "work", p.limits).unwrap();
    assert!(std::ptr::eq(
        admitted.task_for(&record, "work", &p).unwrap(),
        original
    ));
    let copy = record.clone();
    let profile_copy = p.clone();
    assert!(!std::ptr::eq(&copy, admitted.definition));
    assert!(!std::ptr::eq(&profile_copy, admitted.profile));
    for profile in [&p, &profile_copy] {
        let selected = admitted.task_for(&copy, "work", profile).unwrap();
        assert!(std::ptr::eq(
            selected,
            task_context::select_task(&copy, "work", profile.limits).unwrap()
        ));
        assert!(!std::ptr::eq(selected, original));
    }
    assert!(std::ptr::eq(
        admitted.task_for(&record, "work", &profile_copy).unwrap(),
        original
    ));
    assert_eq!(
        admitted.task_for(&record, "absent", &p).err(),
        Some(Error("TASK_NOT_FOUND"))
    );
}

#[test]
fn admitted_task_view_misses_run_real_selector_with_current_offers_and_error_order() {
    let (p, record) = fixture();
    let admitted = ValidatedExpansionDefinition::new_with_meter(&record, &p, &mut |_| Ok(()))
        .unwrap()
        .template_admitted("work", &["chunk".into()], &mut |_| Ok(()))
        .unwrap();
    let mut wrong_id = record.clone();
    wrong_id["record_id"] = json!(format!("definition:sha256:{}", "0".repeat(64)));
    assert_eq!(
        admitted.task_for(&wrong_id, "absent", &p).err(),
        Some(Error("IDENTITY_MISMATCH"))
    );
    let mut late = record.clone();
    late["payload"]["tasks"]
        .as_array_mut()
        .unwrap()
        .push(json!({"path":"late"}));
    let mut noncanonical = record.clone();
    noncanonical["payload"]["tasks"][0]["path"] = json!("e\u{301}");
    let offers = [
        record.clone(),
        wrong_id,
        late,
        noncanonical,
        Value::Null,
        json!({}),
        json!({"payload":{"tasks":[null]}}),
    ];
    for definition in &offers {
        let before = definition.clone();
        for path in ["work", "absent", "e\u{301}"] {
            let expected = task_context::select_task(definition, path, p.limits);
            let actual = admitted.task_for(definition, path, &p);
            assert_eq!(actual, expected);
            if let (Ok(a), Ok(b)) = (actual, expected) {
                assert!(std::ptr::eq(a, b));
            }
        }
        assert_eq!(*definition, before);
    }
    for field in 0..4 {
        let mut current = p.clone();
        match field {
            0 => current.limits.bytes = 1,
            1 => current.limits.nodes = 1,
            2 => current.limits.depth = 1,
            _ => current.limits.integer_digits = 0,
        }
        assert_eq!(current.profile_id, p.profile_id);
        for definition in std::iter::once(&record).chain(offers.iter()) {
            for path in ["work", "absent"] {
                let expected = task_context::select_task(definition, path, current.limits).err();
                assert!(expected.is_some());
                assert_eq!(
                    admitted.task_for(definition, path, &current).err(),
                    expected
                );
            }
        }
    }
}

// Frozen constructor at the bindings-length cut. Unlike the older clone-based
// oracle, this retains that optimization and really performs BOTH selections.
fn repeated_selection_reference(
    definition: &Value,
    path: &str,
    inputs: &[String],
    p: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<KeyedTemplate, Error> {
    charge(1)?;
    admit_definition(definition, p, charge)?;
    repeated_selection_from_admitted(definition, path, inputs, p, charge)
}

fn repeated_selection_from_admitted(
    definition: &Value,
    path: &str,
    inputs: &[String],
    p: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<KeyedTemplate, Error> {
    let task = task_context::select_task(definition, path, p.limits)?;
    let TemplateInputs {
        names,
        graph,
        managed,
        asset_reads,
    } = validate_input_slots(definition, path, inputs, p, charge)?;
    charge(
        graph
            .views
            .len()
            .checked_add(1)
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let (logical_nodes, logical_edges) = graph.logical_size(managed.len())?;
    let logical_nodes = u64::try_from(logical_nodes).map_err(|_| Error("RESOURCE_LIMIT"))?;
    let logical_edges = u64::try_from(logical_edges).map_err(|_| Error("RESOURCE_LIMIT"))?;
    let (task_bytes, layout) =
        identity::canonical_with_root_layout(task, p.limits, ["bindings", "path"])?;
    charge(task_bytes.len())?;
    let payload = json!({"format_version":1,"kind":"KEYED_TEMPLATE_BINDING",
        "definition_id":definition["record_id"],"task_path":path,"task_digest":identity::blob_digest(&task_bytes),
        "input_names":names,"binding_mode":"REPLACE_LITERAL_VALUES:1",
        "effect_declaration":task["effect_contract"],"profile_id":p.profile_id});
    let contract_id = identity::content_id("contract", &payload, p.limits)?;
    let (binding_bytes, binding_work) =
        bindings_length(task, p.limits, layout.ranges[0].as_ref(), task_bytes.len())?;
    charge(binding_work)?;
    let rows = KeyedRowContract::with_value_limits(
        &names,
        p.limit("map_key_bytes")?,
        p.limits,
        crate::Limits {
            bytes: p.limits.bytes.min(p.limit("inline_value_bytes")?),
            ..p.limits
        },
    )?;
    let mut existing_paths = std::collections::BTreeSet::new();
    for source in definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        let path = source["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
        charge(path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        existing_paths.insert(crate::definition::normalized_task_path(path, p.limits)?);
    }
    let edges = definition["payload"]["edges"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?;
    let mut incident_edges = 0u64;
    for edge in edges {
        charge(1)?;
        if edge["from_task"] == path || edge["to_task"] == path {
            incident_edges = incident_edges
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
    }
    let base_tasks = u64::try_from(existing_paths.len()).map_err(|_| Error("RESOURCE_LIMIT"))?;
    let base_edges = u64::try_from(edges.len()).map_err(|_| Error("RESOURCE_LIMIT"))?;
    let [Some(bindings_range), Some(path_range)] = layout.ranges else {
        return Err(Error("INVALID_RECORD"));
    };
    if bindings_range.end > path_range.start {
        return Err(Error("INVALID_RECORD"));
    }
    Ok(KeyedTemplate {
        payload,
        contract_id,
        task: task_bytes,
        source_limits: p.limits,
        task_path: task["path"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?
            .to_owned(),
        bindings_range,
        path_range,
        unchanged_nodes: layout.unchanged_nodes,
        unchanged_depth: layout.unchanged_depth,
        existing_paths,
        binding_bytes,
        rows,
        base_tasks,
        base_edges,
        incident_edges,
        logical_nodes,
        logical_edges,
        asset_reads,
    })
}

#[test]
fn selected_task_constructor_preserves_products_and_every_debit_frontier() {
    let (p, record) = fixture();
    let inputs = ["chunk".into()];
    let mut old_events = vec![];
    let old = repeated_selection_reference(&record, "work", &inputs, &p, &mut |n| {
        old_events.push(n);
        Ok(())
    })
    .unwrap();
    let mut events = vec![];
    let new = KeyedTemplate::new_with_meter(&record, "work", &inputs, &p, &mut |n| {
        events.push(n);
        Ok(())
    })
    .unwrap();
    assert_eq!(events, old_events);
    assert_eq!(old.payload, new.payload);
    assert_eq!(old.contract_id, new.contract_id);
    assert_eq!(old.task, new.task);
    assert_eq!(old.source_limits.bytes, new.source_limits.bytes);
    assert_eq!(old.source_limits.nodes, new.source_limits.nodes);
    assert_eq!(old.source_limits.depth, new.source_limits.depth);
    assert_eq!(
        old.source_limits.integer_digits,
        new.source_limits.integer_digits
    );
    assert_eq!(old.task_path, new.task_path);
    assert_eq!(old.bindings_range, new.bindings_range);
    assert_eq!(old.path_range, new.path_range);
    assert_eq!(old.unchanged_nodes, new.unchanged_nodes);
    assert_eq!(old.unchanged_depth, new.unchanged_depth);
    assert_eq!(old.existing_paths, new.existing_paths);
    assert_eq!(old.binding_bytes, new.binding_bytes);
    for count in [0, 1, 2] {
        assert_eq!(
            old.task_graph_envelope(count, &p, &mut |_| Ok(())),
            new.task_graph_envelope(count, &p, &mut |_| Ok(()))
        );
    }
    let row = json!({"key":"雪😀","inputs":{"chunk":{"tag":"text","value":"next"}}});
    let mut a = vec![];
    let mut b = vec![];
    let old_candidate = old
        .candidate(&row, &p, &mut |n| {
            a.push(n);
            Ok(())
        })
        .unwrap();
    let new_candidate = new
        .candidate(&row, &p, &mut |n| {
            b.push(n);
            Ok(())
        })
        .unwrap();
    assert_eq!(a, b);
    assert_eq!(old_candidate.task(), new_candidate.task());
    assert_eq!(
        old_candidate.canonical_bytes(),
        new_candidate.canonical_bytes()
    );
    // Every real callback frontier, not a synthetic price for the removed work.
    let mut allowances = vec![0];
    let mut total = 0;
    for debit in &events {
        total += debit;
        allowances.extend([total - 1, total, total + 1]);
    }
    for allowance in allowances {
        let mut outcomes = vec![];
        for reference in [true, false] {
            let mut left = allowance;
            let mut debits = vec![];
            let mut charge = |n| {
                debits.push(n);
                if n > left {
                    return Err(Error("ARTIFACT_DEADLINE"));
                }
                left -= n;
                Ok(())
            };
            let result = if reference {
                repeated_selection_reference(&record, "work", &inputs, &p, &mut charge)
            } else {
                KeyedTemplate::new_with_meter(&record, "work", &inputs, &p, &mut charge)
            };
            outcomes.push((result.err(), debits, left));
        }
        assert_eq!(outcomes[0], outcomes[1]);
    }
    eprintln!(
        "selected-task constructor callback work unchanged={total}; one complete unmetered selection removed"
    );
}

#[test]
fn selected_task_first_selection_and_input_errors_keep_original_checkpoints() {
    let (p, record) = fixture();
    let mut cases = vec![
        (record.clone(), "absent", vec!["chunk".into()]),
        (record.clone(), "work", vec!["missing".into()]),
        (record.clone(), "work", vec!["chunk".into(), "chunk".into()]),
        (record.clone(), "work", vec!["e\u{301}".into()]),
    ];
    let mut wrong_id = record.clone();
    wrong_id["record_id"] = json!(format!("definition:sha256:{}", "0".repeat(64)));
    assert_eq!(
        validate_input_slots(&wrong_id, "work", &["missing".into()], &p, &mut |_| Ok(()))
            .err()
            .map(|e| e.0),
        Some("IDENTITY_MISMATCH")
    );
    cases.push((wrong_id, "work", vec!["missing".into()]));
    let mut nonliteral = record.clone();
    nonliteral["payload"]["tasks"][0]["bindings"]["chunk"] =
        json!({"kind":"context","field":"run_id"});
    nonliteral["record_id"] =
        json!(identity::content_id("definition", &nonliteral["payload"], p.limits).unwrap());
    cases.push((nonliteral, "work", vec!["chunk".into()]));
    let mut late = record.clone();
    late["payload"]["tasks"]
        .as_array_mut()
        .unwrap()
        .push(json!({"path":"late"}));
    cases.push((late, "work", vec!["missing".into()]));
    cases.extend(
        [Value::Null, json!({}), json!({"payload":{"tasks":[null]}})]
            .into_iter()
            .map(|r| (r, "work", vec!["chunk".into()])),
    );
    for (r, path, inputs) in cases {
        let before = r.clone();
        // Exercise the actual public boundary and the constructor's first gate
        // separately: admission must not mask a lost first-selector checkpoint.
        for admitted in [false, true] {
            let mut outcomes = vec![];
            for reference in [true, false] {
                let mut debits = vec![];
                let mut charge = |n| {
                    debits.push(n);
                    Ok(())
                };
                let result = match (reference, admitted) {
                    (true, false) => {
                        repeated_selection_reference(&r, path, &inputs, &p, &mut charge)
                    }
                    (true, true) => {
                        repeated_selection_from_admitted(&r, path, &inputs, &p, &mut charge)
                    }
                    (false, false) => {
                        KeyedTemplate::new_with_meter(&r, path, &inputs, &p, &mut charge)
                    }
                    (false, true) => {
                        KeyedTemplate::from_admitted(&r, path, &inputs, &p, &mut charge)
                    }
                };
                outcomes.push((result.err(), debits));
            }
            assert!(outcomes[0].0.is_some());
            assert_eq!(outcomes[0], outcomes[1]);
        }
        assert_eq!(r, before);
    }
    for field in 0..4 {
        let mut current = p.clone();
        match field {
            0 => current.limits.bytes = 1,
            1 => current.limits.nodes = 1,
            2 => current.limits.depth = 1,
            _ => current.limits.integer_digits = 0,
        }
        let mut a = vec![];
        let mut b = vec![];
        let old = repeated_selection_from_admitted(&record, "absent", &[], &current, &mut |n| {
            a.push(n);
            Ok(())
        })
        .err();
        let new = KeyedTemplate::from_admitted(&record, "absent", &[], &current, &mut |n| {
            b.push(n);
            Ok(())
        })
        .err();
        assert!(old.is_some());
        assert_eq!(old, new);
        assert_eq!(a, b);
        assert!(a.is_empty(), "first selector must fail before any callback");
    }
}

#[test]
fn selected_task_large_profile_admitted_definition_matches_real_old_constructor() {
    let (_, mut record) = fixture();
    let p = crate::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap();
    assert_eq!(p.limits.nodes, 200_000);
    record["payload"]["parameters"] =
        json!({"tag":"list","items":vec![json!({"tag":"null"}); 51_000]});
    record["record_id"] =
        json!(identity::content_id("definition", &record["payload"], p.limits).unwrap());
    admit_definition(&record, &p, &mut |_| Ok(())).unwrap();
    let (nodes, _) = dimensions(&record);
    assert!(nodes > 100_000 && nodes < p.limits.nodes);
    let mut a = vec![];
    let mut b = vec![];
    assert_eq!(
        repeated_selection_from_admitted(&record, "work", &["chunk".into()], &p, &mut |n| {
            a.push(n);
            Ok(())
        })
        .err(),
        None
    );
    assert_eq!(
        KeyedTemplate::from_admitted(&record, "work", &["chunk".into()], &p, &mut |n| {
            b.push(n);
            Ok(())
        })
        .err(),
        None
    );
    assert_eq!(a, b);
    let mut a = vec![];
    let mut b = vec![];
    assert_eq!(
        repeated_selection_reference(&record, "work", &["chunk".into()], &p, &mut |n| {
            a.push(n);
            Ok(())
        })
        .err(),
        None
    );
    assert_eq!(
        KeyedTemplate::new_with_meter(&record, "work", &["chunk".into()], &p, &mut |n| {
            b.push(n);
            Ok(())
        })
        .err(),
        None
    );
    assert_eq!(a, b);
    eprintln!(
        "profile-admitted Definition nodes={nodes}: real old and new constructors both succeed with identical callbacks; no hard-schema refusal claimed for this shape"
    );
}

// Same current constructor, but really run the removed standalone encoder.
fn captured_bindings_reference(
    record: &Value,
    p: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<KeyedTemplate, Error> {
    charge(1)?;
    admit_definition(record, p, charge)?;
    KeyedTemplate::from_admitted_with_binding_length(
        record,
        "work",
        &["chunk".into()],
        p,
        charge,
        |task, limits, _, _| {
            let len = identity::canonical(&task["bindings"], limits)?.len();
            Ok((len, len))
        },
    )
}

#[test]
fn captured_bindings_length_uses_real_encoder_ranges_and_small_fallbacks() {
    let limits = fixture().0.limits;
    let mut values = vec![
        Value::Null,
        json!({}),
        json!([]),
        json!(true),
        json!(17),
        json!({"quoted\"\\雪😀":[-17, {}, [], "\n雪😀", {"nested":null}]}),
    ];
    for len in [
        CAPTURED_BINDINGS_LENGTH_WORK - 1,
        CAPTURED_BINDINGS_LENGTH_WORK,
        CAPTURED_BINDINGS_LENGTH_WORK + 1,
        51,
    ] {
        values.push(json!("x".repeat(len - 2)));
    }
    for value in values {
        let task = json!({"bindings":value,"path":"work"});
        let (bytes, layout) =
            identity::canonical_with_root_layout(&task, limits, ["bindings", "path"]).unwrap();
        let oracle = identity::canonical(&task["bindings"], limits).unwrap();
        let range = layout.ranges[0].as_ref().unwrap();
        assert_eq!(&bytes[range.clone()], oracle);
        let (len, debit) = bindings_length(&task, limits, Some(range), bytes.len()).unwrap();
        assert_eq!(len, oracle.len());
        assert_eq!(debit, oracle.len().min(CAPTURED_BINDINGS_LENGTH_WORK));
        let reversed = std::ops::Range { start: 2, end: 1 };
        for range in [None, Some(reversed), Some(0..bytes.len() + 1)] {
            assert_eq!(captured_bindings_len(range.as_ref(), bytes.len()), None);
            assert_eq!(
                bindings_length(&task, limits, range.as_ref(), bytes.len()).unwrap(),
                (oracle.len(), oracle.len())
            );
        }
        for budget in [0, debit - 1, debit, debit + 1] {
            let mut left = budget;
            let (_, work) = bindings_length(&task, limits, Some(range), bytes.len()).unwrap();
            let result = left.checked_sub(work).ok_or(Error("ARTIFACT_DEADLINE"));
            assert_eq!(result.is_ok(), budget >= debit);
        }
    }
    // Absent and null remain different; fallback preserves ordinary indexing
    // and the real canonical error point, not a fabricated metadata error.
    for task in [
        json!({"path":"work"}),
        json!({"bindings":null,"path":"work"}),
    ] {
        let (bytes, layout) =
            identity::canonical_with_root_layout(&task, limits, ["bindings", "path"]).unwrap();
        assert_eq!(
            bindings_length(&task, limits, layout.ranges[0].as_ref(), bytes.len()).unwrap(),
            (4, 4)
        );
    }
    let bad = json!({"bindings":1.5});
    assert_eq!(
        bindings_length(&bad, limits, None, 0),
        Err(Error("INVALID_STRUCTURAL_NUMBER"))
    );
}

#[test]
fn captured_bindings_constructor_reference_parity_limits_and_work_frontiers() {
    let (p, record) = fixture();
    let before = record.clone();
    let mut old_events = vec![];
    let old = captured_bindings_reference(&record, &p, &mut |n| {
        old_events.push(n);
        Ok(())
    })
    .unwrap();
    let mut events = vec![];
    let new = KeyedTemplate::new_with_meter(&record, "work", &["chunk".into()], &p, &mut |n| {
        events.push(n);
        Ok(())
    })
    .unwrap();
    assert_eq!(old.payload, new.payload);
    assert_eq!(old.contract_id, new.contract_id);
    assert_eq!(old.task, new.task);
    assert_eq!(old.bindings_range, new.bindings_range);
    assert_eq!(old.path_range, new.path_range);
    assert_eq!(old.binding_bytes, new.binding_bytes);
    let old_cost: usize = old_events.iter().sum();
    let cost: usize = events.iter().sum();
    assert_eq!(
        old_cost - cost,
        old.binding_bytes - CAPTURED_BINDINGS_LENGTH_WORK
    );
    eprintln!(
        "captured-bindings constructor old={old_cost} new={cost} bindings={} fixed={} saved={}",
        old.binding_bytes,
        CAPTURED_BINDINGS_LENGTH_WORK,
        old_cost - cost
    );
    for (reference, required) in [(false, cost), (true, old_cost)] {
        for allowance in [0, required - 1, required, required + 1] {
            let mut left = allowance;
            let mut failed = false;
            let mut charge = |n| {
                assert!(!failed);
                if n > left {
                    failed = true;
                    return Err(Error("ARTIFACT_DEADLINE"));
                }
                left -= n;
                Ok(())
            };
            let result = if reference {
                captured_bindings_reference(&record, &p, &mut charge)
            } else {
                KeyedTemplate::new_with_meter(&record, "work", &["chunk".into()], &p, &mut charge)
            };
            assert_eq!(result.is_ok(), allowance >= required);
            if allowance < required {
                assert_eq!(result.err(), Some(Error("ARTIFACT_DEADLINE")));
            }
        }
    }
    let row = json!({"key":"雪😀","inputs":{"chunk":{"tag":"text","value":"\"\\\n雪😀"}}});
    let a = old.candidate(&row, &p, &mut |_| Ok(())).unwrap();
    drop(record);
    let b = new.candidate(&row, &p, &mut |_| Ok(())).unwrap();
    assert_eq!(a.task(), b.task());
    assert_eq!(a.canonical_bytes(), b.canonical_bytes());
    for field in 0..4 {
        let mut current = p.clone();
        match field {
            0 => current.limits.bytes = 1,
            1 => current.limits.nodes = 1,
            2 => current.limits.depth = 1,
            _ => current.limits.integer_digits = 0,
        }
        let mut old_events = vec![];
        let old = captured_bindings_reference(&before, &current, &mut |n| {
            old_events.push(n);
            Ok(())
        })
        .err();
        let mut new_events = vec![];
        let new =
            KeyedTemplate::new_with_meter(&before, "work", &["chunk".into()], &current, &mut |n| {
                new_events.push(n);
                Ok(())
            })
            .err();
        assert!(old.is_some());
        assert_eq!(new, old);
        assert_eq!(new_events, old_events);
    }
    let mut bad = vec![Value::Null, json!({})];
    for bindings in [
        Value::Null,
        json!([]),
        json!({}),
        json!({"chunk":{"kind":"literal","value":null}}),
    ] {
        let mut r = before.clone();
        r["payload"]["tasks"][0]["bindings"] = bindings;
        bad.push(r);
    }
    let mut missing = before.clone();
    missing["payload"]["tasks"][0]
        .as_object_mut()
        .unwrap()
        .remove("bindings");
    bad.push(missing);
    let mut graph = before.clone();
    graph["payload"]["edges"] = json!([{"from_task":"absent","to_task":"work","kind":"CONTROL","output_name":null,"input_name":null}]);
    bad.push(graph);
    for r in bad {
        let saved = r.clone();
        let mut a = vec![];
        let mut b = vec![];
        let old = captured_bindings_reference(&r, &p, &mut |n| {
            a.push(n);
            Ok(())
        })
        .err();
        let new = KeyedTemplate::new_with_meter(&r, "work", &["chunk".into()], &p, &mut |n| {
            b.push(n);
            Ok(())
        })
        .err();
        assert!(old.is_some());
        assert_eq!(new, old);
        assert_eq!(a, b);
        assert_eq!(r, saved);
    }
}

#[test]
fn construction_identity_handoff_preserves_plan_and_exact_owner_fallbacks() {
    use crate::keyed_expansions::GenerationPlan;
    use std::sync::Arc;
    let p = fixture().0;
    let definition: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/generation-frontier-author/definition.json"
    ))
    .unwrap();
    let owner = Arc::new(json!({"definition":definition,"other":definition}));
    let definition = &owner["definition"];
    let selected: Vec<_> = definition["payload"]["tasks"]
        .as_array()
        .unwrap()
        .iter()
        .map(|task| task["path"].as_str().unwrap())
        .collect();
    let (matches, token) = ConstructionDefinitionIdentity::verify(&owner, p.limits).unwrap();
    assert!(matches);
    let token = token.unwrap();
    let encoded = identity::canonical(&definition["payload"], p.limits)
        .unwrap()
        .len();
    let mut old_work = 0;
    let old = GenerationPlan::new_with_meter(definition, &p, &selected, &mut |n| {
        old_work += n;
        Ok(())
    })
    .unwrap();
    let mut new_work = 0;
    let new = GenerationPlan::new_with_construction_identity(
        definition,
        &p,
        &selected,
        Some(&token),
        &mut |n| {
            new_work += n;
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(
        old_work - new_work,
        encoded - ConstructionDefinitionIdentity::HANDOFF_WORK
    );
    assert_eq!(
        old.selected_paths().collect::<Vec<_>>(),
        new.selected_paths().collect::<Vec<_>>()
    );
    assert_eq!(
        old.cohorts()
            .iter()
            .map(|c| (c.index(), c.templates()))
            .collect::<Vec<_>>(),
        new.cohorts()
            .iter()
            .map(|c| (c.index(), c.templates()))
            .collect::<Vec<_>>()
    );
    let distinct = definition.clone();
    let mut changed_limits = p.clone();
    changed_limits.limits.bytes += 1;
    for (candidate, profile) in [
        (&distinct, &p),
        (&owner["other"], &p),
        (definition, &changed_limits),
    ] {
        let mut actual = 0;
        GenerationPlan::new_with_construction_identity(
            candidate,
            profile,
            &selected,
            Some(&token),
            &mut |n| {
                actual += n;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(actual, old_work);
    }
    // Even a shared record ID is no authority for a distinct/mutated owner.
    let mut corrupt = definition.clone();
    corrupt["record_id"] = json!(format!("definition:sha256:{}", "0".repeat(64)));
    assert!(
        !ConstructionDefinitionIdentity::verify(&Arc::new(json!({"definition":corrupt})), p.limits)
            .unwrap()
            .0
    );
    let mut variants = vec![corrupt, Value::Null, json!({}), json!({"payload":null})];
    let mut malformed = definition.clone();
    malformed["payload"]["tasks"][0]["path"] = json!(1);
    variants.push(malformed);
    let mut bad_graph = definition.clone();
    bad_graph["payload"]["edges"] = json!([{"from_task":"absent","to_task":"a","kind":"CONTROL","output_name":null,"input_name":null}]);
    variants.push(bad_graph);
    for candidate in variants {
        let mut old_debits = vec![];
        let old = GenerationPlan::new_with_meter(&candidate, &p, &selected, &mut |n| {
            old_debits.push(n);
            Ok(())
        })
        .err()
        .unwrap();
        let mut new_debits = vec![];
        let new = GenerationPlan::new_with_construction_identity(
            &candidate,
            &p,
            &selected,
            Some(&token),
            &mut |n| {
                new_debits.push(n);
                Ok(())
            },
        )
        .err()
        .unwrap();
        assert_eq!(old, new);
        assert_eq!(old_debits, new_debits);
    }
    // A positive identity for malformed schema still cannot waive graph/schema.
    let mut malformed = definition.clone();
    malformed["payload"]["tasks"][0]["path"] = json!(1);
    malformed["record_id"] =
        json!(identity::content_id("definition", &malformed["payload"], p.limits).unwrap());
    let malformed_owner = Arc::new(json!({"definition":malformed}));
    let (_, positive) = ConstructionDefinitionIdentity::verify(&malformed_owner, p.limits).unwrap();
    let a =
        GenerationPlan::new_with_meter(&malformed_owner["definition"], &p, &selected, &mut |_| {
            Ok(())
        })
        .err()
        .unwrap();
    let b = GenerationPlan::new_with_construction_identity(
        &malformed_owner["definition"],
        &p,
        &selected,
        positive.as_ref(),
        &mut |_| Ok(()),
    )
    .err()
    .unwrap();
    assert_eq!(a, b);

    // All four effective encoding limits are dependencies, independently of
    // profile ID. Guard misses preserve the old error and exact debit sequence.
    for field in 0..4 {
        let mut changed = p.clone();
        match field {
            0 => changed.limits.bytes -= 1,
            1 => changed.limits.depth -= 1,
            2 => changed.limits.nodes -= 1,
            _ => changed.limits.integer_digits += 1,
        }
        let mut a_debits = vec![];
        let a = GenerationPlan::new_with_meter(definition, &changed, &selected, &mut |n| {
            a_debits.push(n);
            Ok(())
        })
        .err();
        let mut b_debits = vec![];
        let b = GenerationPlan::new_with_construction_identity(
            definition,
            &changed,
            &selected,
            Some(&token),
            &mut |n| {
                b_debits.push(n);
                Ok(())
            },
        )
        .err();
        assert_eq!(a, b);
        assert_eq!(a_debits, b_debits);
    }
    for selected in [vec!["absent"], vec!["a", "a"], vec!["c"]] {
        let a = GenerationPlan::new_with_meter(definition, &p, &selected, &mut |_| Ok(())).err();
        let b = GenerationPlan::new_with_construction_identity(
            definition,
            &p,
            &selected,
            Some(&token),
            &mut |_| Ok(()),
        )
        .err();
        assert!(a.is_some());
        assert_eq!(a, b);
    }
}

#[test]
fn construction_identity_small_positive_retains_no_owner_or_token() {
    use std::sync::Arc;
    let p = fixture().0;
    for bytes in [319, 320] {
        let payload = json!("x".repeat(bytes - 2));
        let owner = Arc::new(json!({"definition":{"payload":payload,
            "record_id":identity::content_id("definition", &payload, p.limits).unwrap()}}));
        let (matches, token) = ConstructionDefinitionIdentity::verify(&owner, p.limits).unwrap();
        assert!(matches);
        assert_eq!(token.is_some(), bytes == 320);
        assert_eq!(Arc::strong_count(&owner), if bytes == 320 { 2 } else { 1 });
        assert_eq!(
            identity::canonical(&owner["definition"]["payload"], p.limits)
                .unwrap()
                .len(),
            bytes
        );
        if let Some(token) = &token {
            assert!(token.matches(&owner["definition"], p.limits));
            assert_eq!(ConstructionDefinitionIdentity::HANDOFF_WORK, bytes);
        }
        // A below-threshold positive has no typed handoff: its ordinary gate
        // still executes the real encoder/hash and charges the full body once.
        let mut debits = Vec::new();
        require_definition_identity(&owner["definition"], &p, &mut |n| {
            debits.push(n);
            Ok(())
        })
        .unwrap();
        assert_eq!(debits, vec![bytes]);
        // These tiny identity-valid records are not schema-valid Definitions.
        // An optional positive must not move the fixed charge before that error.
        let mut old_debits = Vec::new();
        let old = crate::keyed_expansions::GenerationPlan::new_with_meter(
            &owner["definition"],
            &p,
            &[],
            &mut |n| {
                old_debits.push(n);
                Ok(())
            },
        )
        .err()
        .unwrap();
        let mut typed_debits = Vec::new();
        let typed = crate::keyed_expansions::GenerationPlan::new_with_construction_identity(
            &owner["definition"],
            &p,
            &[],
            token.as_ref(),
            &mut |n| {
                typed_debits.push(n);
                Ok(())
            },
        )
        .err()
        .unwrap();
        assert_eq!(old, typed);
        assert_eq!(old_debits, typed_debits);
        drop(token);
        assert_eq!(Arc::strong_count(&owner), 1);
    }
}

// Original constructor representation and operations, independent of the new
// production primary wire/layout. This really retains the old TaskDef clone.
struct OriginalTemplate {
    payload: Value,
    contract_id: String,
    task: Value,
    task_bytes: usize,
    binding_bytes: usize,
    rows: KeyedRowContract,
    existing_paths: std::collections::BTreeSet<String>,
    // Preserve the old constructor's actual graph arithmetic and retained data.
    _graph_counts: [u64; 6],
}

impl OriginalTemplate {
    fn admitted(
        definition: &Value,
        path: &str,
        inputs: &[String],
        p: &OperationalProfile,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        // Original complete Definition handle followed by its template() gate.
        charge(1)?;
        admit_definition(definition, p, charge)?;
        charge(1)?;
        Self::from_admitted(definition, path, inputs, p, charge)
    }

    fn new(
        definition: &Value,
        path: &str,
        inputs: &[String],
        p: &OperationalProfile,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        charge(1)?;
        admit_definition(definition, p, charge)?;
        Self::from_admitted(definition, path, inputs, p, charge)
    }

    fn from_admitted(
        definition: &Value,
        path: &str,
        inputs: &[String],
        p: &OperationalProfile,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        let task = task_context::select_task(definition, path, p.limits)?;
        let TemplateInputs {
            names,
            graph,
            managed,
            asset_reads,
        } = validate_input_slots(definition, path, inputs, p, charge)?;
        charge(
            graph
                .views
                .len()
                .checked_add(1)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        let (logical_nodes, logical_edges) = graph.logical_size(managed.len())?;
        let logical_nodes = u64::try_from(logical_nodes).map_err(|_| Error("RESOURCE_LIMIT"))?;
        let logical_edges = u64::try_from(logical_edges).map_err(|_| Error("RESOURCE_LIMIT"))?;
        let task_bytes = identity::canonical(task, p.limits)?;
        charge(task_bytes.len())?;
        let payload = json!({"format_version":1,"kind":"KEYED_TEMPLATE_BINDING",
            "definition_id":definition["record_id"],"task_path":path,"task_digest":identity::blob_digest(&task_bytes),
            "input_names":names,"binding_mode":"REPLACE_LITERAL_VALUES:1",
            "effect_declaration":task["effect_contract"],"profile_id":p.profile_id});
        let contract_id = identity::content_id("contract", &payload, p.limits)?;
        let binding_bytes = identity::canonical(&task["bindings"], p.limits)?.len();
        charge(binding_bytes)?;
        let rows = KeyedRowContract::with_value_limits(
            &names,
            p.limit("map_key_bytes")?,
            p.limits,
            crate::Limits {
                bytes: p.limits.bytes.min(p.limit("inline_value_bytes")?),
                ..p.limits
            },
        )?;
        let mut existing_paths = std::collections::BTreeSet::new();
        for source in definition["payload"]["tasks"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
        {
            let path = source["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
            charge(path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
            existing_paths.insert(crate::definition::normalized_task_path(path, p.limits)?);
        }
        let edges = definition["payload"]["edges"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?;
        let mut incident_edges = 0u64;
        for edge in edges {
            charge(1)?;
            if edge["from_task"] == path || edge["to_task"] == path {
                incident_edges = incident_edges
                    .checked_add(1)
                    .ok_or(Error("RESOURCE_LIMIT"))?;
            }
        }
        let base_tasks =
            u64::try_from(existing_paths.len()).map_err(|_| Error("RESOURCE_LIMIT"))?;
        let base_edges = u64::try_from(edges.len()).map_err(|_| Error("RESOURCE_LIMIT"))?;
        Ok(Self {
            payload,
            contract_id,
            task: task.clone(),
            task_bytes: task_bytes.len(),
            binding_bytes,
            rows,
            existing_paths,
            _graph_counts: [
                base_tasks,
                base_edges,
                incident_edges,
                logical_nodes,
                logical_edges,
                asset_reads,
            ],
        })
    }
}

// Frozen-operation control: actually clone the source bindings and whole task,
// then execute the original aggregate encoder and schema/semantic validator.
fn original_candidate(
    t: &OriginalTemplate,
    row: &Value,
    p: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<ValidatedTaskCandidate, Error> {
    let source = &t.task;
    if t.payload["profile_id"] != p.profile_id {
        return Err(Error("EXPANSION_PROFILE_MISMATCH"));
    }
    let prepared = t.rows.prepare(row, charge)?;
    charge(
        t.binding_bytes
            .checked_add(prepared.canonical_row().len())
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let mut bindings = source["bindings"].clone();
    for (name, value) in row["inputs"]
        .as_object()
        .ok_or(Error("INVALID_EXPANSION_INPUTS"))?
    {
        bindings[name]["value"] = value.clone();
    }
    let key = std::str::from_utf8(prepared.canonical_key())
        .map_err(|_| Error("INVALID_EXPANSION_KEY"))?;
    let fingerprint = identity::content_id(
        "fingerprint",
        &json!({"template_contract_id":t.contract_id,"key":key}),
        p.limits,
    )?;
    let suffix = fingerprint
        .rsplit(':')
        .next()
        .ok_or(Error("INVALID_EXPANSION_KEY"))?;
    let path = format!(
        "{}.__map_{suffix}",
        source["path"].as_str().ok_or(Error("INVALID_RECORD"))?
    );
    let normalized = crate::definition::normalized_task_path(&path, p.limits)?;
    if t.existing_paths.contains(&normalized) {
        return Err(Error("EXPANSION_TASK_PATH_COLLISION"));
    }
    let encoded_bindings = identity::canonical(&bindings, p.limits)?;
    let old_path = identity::canonical(&source["path"], p.limits)?.len();
    let path = Value::String(path);
    let path_bytes = identity::canonical(&path, p.limits)?.len();
    let bytes = t
        .task_bytes
        .checked_sub(t.binding_bytes)
        .and_then(|n| n.checked_sub(old_path))
        .and_then(|n| n.checked_add(encoded_bindings.len()))
        .and_then(|n| n.checked_add(path_bytes))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    if bytes > p.limits.bytes {
        return Err(Error("RESOURCE_LIMIT"));
    }
    charge(bytes)?;
    let mut task = source.clone();
    task["bindings"] = bindings;
    task["path"] = path;
    let canonical = identity::canonical(&task, p.limits)?;
    workflow::validate_task_candidate(&task, p)?;
    Ok(ValidatedTaskCandidate {
        task,
        canonical,
        key: prepared.canonical_key().to_vec(),
    })
}

#[derive(Clone, Copy, Debug)]
enum ConstructorLane {
    PublicOwned,
    AdmittedOwned,
    AdmittedView,
}

fn original_pipeline(
    record: &Value,
    p: &OperationalProfile,
    offered: &OperationalProfile,
    row: &Value,
    lane: ConstructorLane,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Vec<u8>, Error> {
    let template = match lane {
        ConstructorLane::PublicOwned => {
            OriginalTemplate::new(record, "work", &["chunk".into()], p, charge)?
        }
        _ => OriginalTemplate::admitted(record, "work", &["chunk".into()], p, charge)?,
    };
    original_candidate(&template, row, offered, charge).map(|candidate| candidate.canonical)
}

fn prototype_pipeline(
    record: &Value,
    p: &OperationalProfile,
    offered: &OperationalProfile,
    row: &Value,
    lane: ConstructorLane,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Vec<u8>, Error> {
    if matches!(lane, ConstructorLane::PublicOwned) {
        let template = KeyedTemplate::new_with_meter(record, "work", &["chunk".into()], p, charge)?;
        return template
            .candidate(row, offered, charge)
            .map(|candidate| candidate.canonical);
    }
    let definition = ValidatedExpansionDefinition::new_with_meter(record, p, charge)?;
    let template = definition.template_admitted("work", &["chunk".into()], charge)?;
    if matches!(lane, ConstructorLane::AdmittedOwned) {
        template
            .template()
            .candidate(row, offered, charge)
            .map(|candidate| candidate.canonical)
    } else {
        assert!(std::ptr::eq(p, offered)); // The view has no substitute-offer API.
        let view = template.candidate_view(row, charge)?;
        let mut bytes = Vec::new();
        view.visit_canonical_bytes(|part| {
            bytes.extend_from_slice(part);
            Ok(())
        })?;
        Ok(bytes)
    }
}

#[test]
fn original_constructor_plus_row_frontiers_preserve_priority_and_save_net_work() {
    let (p, record) = fixture();
    let good = json!({"key":"part","inputs":{"chunk":{"tag":"int","decimal":"1"}}});
    let mut wrong_profile = p.clone();
    wrong_profile.profile_id.push_str("-different");
    for lane in [
        ConstructorLane::PublicOwned,
        ConstructorLane::AdmittedOwned,
        ConstructorLane::AdmittedView,
    ] {
        let mut old_constructor = Vec::new();
        let mut new_constructor = Vec::new();
        if matches!(lane, ConstructorLane::PublicOwned) {
            OriginalTemplate::new(&record, "work", &["chunk".into()], &p, &mut |n| {
                old_constructor.push(n);
                Ok(())
            })
            .unwrap();
            KeyedTemplate::new_with_meter(&record, "work", &["chunk".into()], &p, &mut |n| {
                new_constructor.push(n);
                Ok(())
            })
            .unwrap();
        } else {
            OriginalTemplate::admitted(&record, "work", &["chunk".into()], &p, &mut |n| {
                old_constructor.push(n);
                Ok(())
            })
            .unwrap();
            let mut charge = |n| {
                new_constructor.push(n);
                Ok(())
            };
            let definition =
                ValidatedExpansionDefinition::new_with_meter(&record, &p, &mut charge).unwrap();
            definition
                .template_admitted("work", &["chunk".into()], &mut charge)
                .unwrap();
        }
        let binding_len = identity::canonical(&record["payload"]["tasks"][0]["bindings"], p.limits)
            .unwrap()
            .len();
        let saved = binding_len - CAPTURED_BINDINGS_LENGTH_WORK;
        let changed: Vec<_> = old_constructor
            .iter()
            .zip(&new_constructor)
            .enumerate()
            .filter(|(_, (a, b))| a != b)
            .collect();
        assert_eq!(changed.len(), 1, "constructor gate sequence {lane:?}");
        assert_eq!(*changed[0].1.0, binding_len);
        assert_eq!(*changed[0].1.1, CAPTURED_BINDINGS_LENGTH_WORK);
        let constructor_cost: usize = old_constructor.iter().sum();
        let mut old_events = Vec::new();
        let old = original_pipeline(&record, &p, &p, &good, lane, &mut |n| {
            old_events.push(n);
            Ok(())
        })
        .unwrap();
        let mut new_events = Vec::new();
        let new = prototype_pipeline(&record, &p, &p, &good, lane, &mut |n| {
            new_events.push(n);
            Ok(())
        })
        .unwrap();
        assert_eq!(new, old);
        let old_cost: usize = old_events.iter().sum();
        let new_cost: usize = new_events.iter().sum();
        if matches!(lane, ConstructorLane::AdmittedView) {
            assert!(new_cost < old_cost);
        } else {
            assert_eq!(old_cost - new_cost, saved);
            assert_eq!(
                &new_events[new_constructor.len()..],
                &old_events[old_constructor.len()..]
            );
        }
        eprintln!(
            "constructor-plus-one-row lane={lane:?} constructor={constructor_cost} original_total={old_cost} prototype_total={new_cost} saved={}",
            old_cost - new_cost
        );

        // Sample both sides of every actual old/new gate, not a fake old debit.
        let mut allowances = std::collections::BTreeSet::from([
            0,
            constructor_cost,
            constructor_cost + 1,
            old_cost,
            new_cost,
        ]);
        for events in [&old_events, &new_events] {
            let mut total = 0usize;
            for n in events {
                total += n;
                allowances.extend([total.saturating_sub(1), total, total + 1]);
            }
        }
        for allowance in &allowances {
            let mut left = *allowance;
            let old = original_pipeline(&record, &p, &p, &good, lane, &mut |n| {
                left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                Ok(())
            });
            let mut left = *allowance;
            let new = prototype_pipeline(&record, &p, &p, &good, lane, &mut |n| {
                left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                Ok(())
            });
            if matches!(lane, ConstructorLane::AdmittedView) || saved > 0 {
                assert_eq!(old.is_ok(), *allowance >= old_cost);
                assert_eq!(new.is_ok(), *allowance >= new_cost);
                if old.is_ok() {
                    assert_eq!(new, old);
                }
            } else {
                assert_eq!(new, old, "owned frontier {lane:?} {allowance}");
            }
        }
        for bad in [
            Value::Null,
            json!({"key":"bad","inputs":{}}),
            json!({"key":"bad","inputs":{"chunk":{"tag":"list","items":[{"tag":"null"},{"tag":"int","decimal":"01"}]}}}),
        ] {
            for allowance in &allowances {
                let mut left = *allowance;
                let old = original_pipeline(&record, &p, &p, &bad, lane, &mut |n| {
                    left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                    Ok(())
                });
                let mut left = *allowance;
                let new = prototype_pipeline(&record, &p, &p, &bad, lane, &mut |n| {
                    left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                    Ok(())
                });
                if old != Err(Error("RESOURCE_LIMIT")) {
                    assert_eq!(new, old, "malformed row priority {lane:?} {allowance}");
                } else {
                    let unmetered =
                        prototype_pipeline(&record, &p, &p, &bad, lane, &mut |_| Ok(()));
                    assert!(new == old || new == unmetered);
                }
            }
        }
        // The view cannot take another profile. Its owned escape still must
        // return the original mismatch at exact constructor work, not RESOURCE.
        let owned_lane = if matches!(lane, ConstructorLane::PublicOwned) {
            lane
        } else {
            ConstructorLane::AdmittedOwned
        };
        for allowance in &allowances {
            let mut left = *allowance;
            let old = original_pipeline(
                &record,
                &p,
                &wrong_profile,
                &Value::Null,
                owned_lane,
                &mut |n| {
                    left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                    Ok(())
                },
            );
            let mut left = *allowance;
            let new = prototype_pipeline(
                &record,
                &p,
                &wrong_profile,
                &Value::Null,
                owned_lane,
                &mut |n| {
                    left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                    Ok(())
                },
            );
            assert!(
                new == old
                    || (old == Err(Error("RESOURCE_LIMIT"))
                        && new == Err(Error("EXPANSION_PROFILE_MISMATCH"))),
                "profile-before-row priority {lane:?} {allowance}"
            );
            if *allowance >= constructor_cost {
                assert_eq!(new.err(), Some(Error("EXPANSION_PROFILE_MISMATCH")));
            }
        }
    }
}

#[test]
fn candidate_view_matches_actual_original_operations_and_work_frontiers() {
    let (p, mut record) = fixture();
    // Collision normalization must not replace the authored prefix spelling.
    record["payload"]["tasks"][0]["path"] = json!("groupe\u{301}/雪😀\"");
    let bindings = record["payload"]["tasks"][0]["bindings"]
        .as_object_mut()
        .unwrap();
    bindings.insert(
        "quoted\"\\雪😀".into(),
        json!({"kind":"literal","value":{"tag":"text","value":"unchanged\n"}}),
    );
    record["record_id"] = identity::content_id("definition", &record["payload"], p.limits)
        .unwrap()
        .into();
    let admitted =
        ValidatedExpansionDefinition::new_with_meter(&record, &p, &mut |_| Ok(())).unwrap();
    let t = admitted
        .template_admitted("groupe\u{301}/雪😀\"", &["chunk".into()], &mut |_| Ok(()))
        .unwrap();
    let reference = OriginalTemplate::new(
        &record,
        "groupe\u{301}/雪😀\"",
        &["chunk".into()],
        &p,
        &mut |_| Ok(()),
    )
    .unwrap();
    let mut deep = json!({"tag":"null"});
    for _ in 0..5 {
        deep = json!({"tag":"list","items":[deep]});
    }
    let values = [
        json!({"tag":"null"}),
        json!({"tag":"bool","value":true}),
        json!({"tag":"int","decimal":"-123"}),
        json!({"tag":"f64","bits":"3ff0000000000000"}),
        json!({"tag":"text","value":"\"\\\n雪😀e\u{301}"}),
        json!({"tag":"bytes","base64url":"AA"}),
        json!({"tag":"map","entries":{"\u{e000}":{"tag":"null"},"\u{10000}":deep}}),
        json!({"tag":"list","items":[{"tag":"null"},{"tag":"int","decimal":"01"}]}),
    ];
    let mut successes = 0;
    for value in values {
        let row = json!({"key":"e\u{301}","inputs":{"chunk":value}});
        let before = row.clone();
        let mut old_cost = 0;
        let old = original_candidate(&reference, &row, &p, &mut |n| {
            old_cost += n;
            Ok(())
        });
        let mut new_cost = 0;
        let view = t.candidate_view(&row, &mut |n| {
            new_cost += n;
            Ok(())
        });
        let mut owned_cost = 0;
        let owned = t.template().candidate(&row, &p, &mut |n| {
            owned_cost += n;
            Ok(())
        });
        assert_eq!(owned_cost, old_cost);
        match (old, view, owned) {
            (Ok(old), Ok(view), Ok(owned)) => {
                successes += 1;
                assert_eq!(old.canonical_bytes(), owned.canonical_bytes());
                assert_eq!(old.task(), owned.task());
                assert_eq!(view.canonical_key(), old.canonical_key());
                assert_eq!(view.canonical_len(), old.canonical_bytes().len());
                assert!(view.equals_canonical(old.canonical_bytes()));
                let mut streamed = vec![];
                view.visit_canonical_bytes(|part| {
                    streamed.extend_from_slice(part);
                    Ok(())
                })
                .unwrap();
                assert_eq!(streamed, old.canonical_bytes());
                let mut hash = identity::BlobHasher::default();
                view.visit_canonical_bytes(|part| hash.update(part))
                    .unwrap();
                assert_eq!(
                    hash.finish().0,
                    identity::blob_digest(old.canonical_bytes())
                );
                streamed[0] ^= 1;
                assert!(!view.equals_canonical(&streamed));
                assert!(!view.equals_canonical(&streamed[1..]));
                assert_eq!(view.materialize_task(&mut |_| Ok(())).unwrap(), *old.task());
                assert!(
                    old.task()["path"]
                        .as_str()
                        .unwrap()
                        .starts_with("groupe\u{301}/雪😀\".__map_")
                );
                assert!(new_cost < old_cost);
                eprintln!(
                    "candidate-view parity bytes={} original_work={} view_work={}",
                    view.canonical_len(),
                    old_cost,
                    new_cost
                );
                for allowance in [0, new_cost - 1, new_cost, new_cost + 1] {
                    let mut left = allowance;
                    let result = t.candidate_view(&row, &mut |n| {
                        left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                        Ok(())
                    });
                    assert_eq!(result.is_ok(), allowance >= new_cost);
                }
                for allowance in [0, old_cost - 1, old_cost] {
                    let mut left = allowance;
                    let result = original_candidate(&reference, &row, &p, &mut |n| {
                        left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                        Ok(())
                    });
                    assert_eq!(result.is_ok(), allowance == old_cost);
                }
                let required = view.canonical_len() * 2;
                for allowance in [0, required - 1, required] {
                    let mut left = allowance;
                    assert_eq!(
                        view.materialize_task(&mut |n| {
                            left = left.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                            Ok(())
                        })
                        .is_ok(),
                        allowance == required
                    );
                }
            }
            (Err(a), Err(b), Err(c)) => {
                assert_eq!(a, b);
                assert_eq!(a, c);
            }
            _ => panic!("candidate outcome mismatch"),
        }
        assert_eq!(row, before);
    }
    assert_eq!(successes, 7);
}

#[test]
fn candidate_view_exact_aggregate_limits_collisions_and_distinct_offers() {
    let (base, record) = fixture();
    let mut reference =
        OriginalTemplate::new(&record, "work", &["chunk".into()], &base, &mut |_| Ok(())).unwrap();
    let row = json!({"key":"part","inputs":{"chunk":{"tag":"list","items":vec![json!({"tag":"null"});1000]}}});
    let admitted =
        ValidatedExpansionDefinition::new_with_meter(&record, &base, &mut |_| Ok(())).unwrap();
    let t = admitted
        .template_admitted("work", &["chunk".into()], &mut |_| Ok(()))
        .unwrap();
    let original = original_candidate(&reference, &row, &base, &mut |_| Ok(())).unwrap();
    let (nodes, _) = dimensions(original.task());
    for bytes in [
        original.canonical_bytes().len() - 1,
        original.canonical_bytes().len(),
    ] {
        let mut p = base.clone();
        p.limits.bytes = bytes;
        let admitted =
            ValidatedExpansionDefinition::new_with_meter(&record, &p, &mut |_| Ok(())).unwrap();
        let t = admitted
            .template_admitted("work", &["chunk".into()], &mut |_| Ok(()))
            .unwrap();
        assert_eq!(
            t.candidate_view(&row, &mut |_| Ok(())).is_ok(),
            bytes == original.canonical_bytes().len()
        );
    }
    for count in [nodes - 1, nodes] {
        let mut p = base.clone();
        p.limits.nodes = count;
        let admitted =
            ValidatedExpansionDefinition::new_with_meter(&record, &p, &mut |_| Ok(())).unwrap();
        let t = admitted
            .template_admitted("work", &["chunk".into()], &mut |_| Ok(()))
            .unwrap();
        assert_eq!(
            t.candidate_view(&row, &mut |_| Ok(())).is_ok(),
            count == nodes
        );
    }
    let mut deep = json!({"tag":"null"});
    for _ in 0..12 {
        deep = json!({"tag":"list","items":[deep]});
    }
    let deep_row = json!({"key":"deep","inputs":{"chunk":deep}});
    let original = original_candidate(&reference, &deep_row, &base, &mut |_| Ok(())).unwrap();
    let (_, depth) = dimensions(original.task());
    for d in [depth - 1, depth] {
        let mut p = base.clone();
        p.limits.depth = d;
        let admitted =
            ValidatedExpansionDefinition::new_with_meter(&record, &p, &mut |_| Ok(())).unwrap();
        let t = admitted
            .template_admitted("work", &["chunk".into()], &mut |_| Ok(()))
            .unwrap();
        assert_eq!(
            t.candidate_view(&deep_row, &mut |_| Ok(())).is_ok(),
            d == depth
        );
    }
    // A distinct current offer still takes the original full candidate checks,
    // even with an equal profile ID. No such offer can enter candidate_view.
    let mut offered = base.clone();
    offered.limits.nodes = nodes - 1;
    assert_eq!(
        t.template()
            .candidate(&row, &offered, &mut |_| Ok(()))
            .err()
            .map(|e| e.0),
        Some("RESOURCE_LIMIT")
    );
    let mut t = t;
    let path = original.task()["path"].as_str().unwrap();
    t.template
        .existing_paths
        .insert(crate::definition::normalized_task_path(path, base.limits).unwrap());
    reference
        .existing_paths
        .insert(crate::definition::normalized_task_path(path, base.limits).unwrap());
    assert_eq!(
        t.candidate_view(&deep_row, &mut |_| Ok(()))
            .err()
            .map(|e| e.0),
        Some("EXPANSION_TASK_PATH_COLLISION")
    );
    assert_eq!(
        original_candidate(&reference, &deep_row, &base, &mut |_| Ok(()))
            .err()
            .map(|e| e.0),
        Some("EXPANSION_TASK_PATH_COLLISION")
    );
    let invalid = json!({"key":"deep","inputs":{"chunk":{"tag":"int","decimal":"01"}}});
    assert_eq!(
        t.candidate_view(&invalid, &mut |_| Ok(())).err(),
        t.template()
            .candidate(&invalid, &base, &mut |_| Ok(()))
            .err()
    );
}

#[test]
fn candidate_view_keeps_exact_inline_integer_and_complete_definition_admission() {
    let (base, record) = fixture();
    let value = json!({"tag":"text","value":"x".repeat(100)});
    let bytes = identity::canonical(&value, base.limits).unwrap().len();
    for cap in [bytes - 1, bytes] {
        let mut p = base.clone();
        p.payload["limits"]["inline_value_bytes"] = cap.to_string().into();
        let admitted =
            ValidatedExpansionDefinition::new_with_meter(&record, &p, &mut |_| Ok(())).unwrap();
        let t = admitted
            .template_admitted("work", &["chunk".into()], &mut |_| Ok(()))
            .unwrap();
        let row = json!({"key":"inline","inputs":{"chunk":value}});
        let reference =
            OriginalTemplate::new(&record, "work", &["chunk".into()], &p, &mut |_| Ok(())).unwrap();
        let old = original_candidate(&reference, &row, &p, &mut |_| Ok(()));
        let view = t.candidate_view(&row, &mut |_| Ok(()));
        assert_eq!(old.is_ok(), cap == bytes);
        assert_eq!(view.is_ok(), old.is_ok());
        assert_eq!(view.err(), old.err());
        let mut bad = record.clone();
        bad["payload"]["tasks"][0]["configuration"] =
            json!({"tag":"text","value":"x".repeat(bytes)});
        bad["record_id"] = identity::content_id("definition", &bad["payload"], p.limits)
            .unwrap()
            .into();
        assert_eq!(
            ValidatedExpansionDefinition::new_with_meter(&bad, &p, &mut |_| Ok(()))
                .err()
                .map(|e| e.0),
            Some("RESOURCE_LIMIT")
        );
    }
    let mut p = base.clone();
    p.limits.integer_digits = 2;
    let admitted =
        ValidatedExpansionDefinition::new_with_meter(&record, &p, &mut |_| Ok(())).unwrap();
    let t = admitted
        .template_admitted("work", &["chunk".into()], &mut |_| Ok(()))
        .unwrap();
    let reference =
        OriginalTemplate::new(&record, "work", &["chunk".into()], &p, &mut |_| Ok(())).unwrap();
    for decimal in ["12", "123", "01"] {
        let row = json!({"key":"int","inputs":{"chunk":{"tag":"int","decimal":decimal}}});
        let old = original_candidate(&reference, &row, &p, &mut |_| Ok(()));
        let view = t.candidate_view(&row, &mut |_| Ok(()));
        assert_eq!(view.is_ok(), decimal == "12");
        assert_eq!(view.err(), old.err());
    }
    for row in [
        Value::Null,
        json!({"key":"k","inputs":null}),
        json!({"key":"k","inputs":{}}),
        json!({"key":"k","inputs":{"chunk":{"tag":"null"},"late":{"tag":"null"}}}),
    ] {
        assert_eq!(
            t.candidate_view(&row, &mut |_| Ok(())).err(),
            original_candidate(&reference, &row, &p, &mut |_| Ok(())).err()
        );
    }
}

fn fixture() -> (OperationalProfile, Value) {
    let p = crate::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap();
    let id = |domain| format!("{domain}:sha256:{}", "1".repeat(64));
    let payload = json!({"dag_id":"mapped","tasks":[{
        "path":"work","implementation":{"kind":"python","module":"tasks","qualname":"work.__wrapped__","source_identity":id("fingerprint"),"environment_id":id("environment")},
        "bindings":{"chunk":{"kind":"literal","value":{"tag":"null"}},"fixed":{"kind":"literal","value":{"tag":"text","value":"constant"}}},
        "outputs":[{"name":"result","optional":false,"codec":"json","codec_version":"1","schema_id":null,"managed":true}],
        "control_rule":"all_success","effect_contract":{"kind":"OPAQUE","adapter_id":null,"scope_id":null,"dedup_contract_id":null},
        "dependency_contract":{"mode":"OPAQUE_NONCACHEABLE","code_ids":[id("fingerprint")],"environment_id":id("environment"),"context_fields":[],"scope_observation_ids":[]},
        "configuration":{"tag":"map","entries":{}},"execution_policy_id":id("policy"),
        "resources":{"workers":"1","cpu_units":"1","memory_bytes":"1024","staging_bytes":"0","log_bytes":"0","external":{}},
        "mapping_id":null,"partition_policy_id":null,"branch_contract_id":null,"continuation_contract_id":null,"required_validator_ids":[]}],
        "edges":[],"component_lock_ids":[],"construction_observation_ids":[],"parameters":{"tag":"map","entries":{}},
        "schedule_id":null,"partition_policy_ids":[],"required_outputs":[],"operational_policy_id":id("policy")});
    let record = json!({"schema_version":1,"record_type":"definition",
        "record_id":identity::content_id("definition", &payload, p.limits).unwrap(),"payload":payload});
    (p, record)
}

// Reference encodes a real full record independently, never the production helper.
fn reference_parts(record: &Value, limits: crate::Limits) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    let full = identity::canonical(record, limits).unwrap();
    let mut header = record.clone();
    header["payload"] = Value::Null;
    (
        full,
        identity::canonical(&header, limits).unwrap(),
        identity::canonical(&record["payload"], limits).unwrap(),
    )
}

fn dimensions(value: &Value) -> (usize, usize) {
    let children: Vec<_> = match value {
        Value::Object(fields) => fields.values().collect(),
        Value::Array(items) => items.iter().collect(),
        _ => vec![],
    };
    let (mut nodes, mut depth) = (1, 0);
    for child in children {
        let (n, d) = dimensions(child);
        nodes += n;
        depth = depth.max(d + 1);
    }
    (nodes, depth)
}

#[test]
fn actual_escaped_header_and_utf16_payload_match_full_canonical_bytes() {
    let (p, mut record) = fixture();
    record["record_id"] = json!("quoted\"\\\n雪😀"); // Encoding only; not a valid domain ID.
    record["payload"] = json!({"\u{e000}":{},"\u{10000}":[],"nested":[{},[],{"x":"雪😀"}]});
    let before = record.clone();
    let (full, header, payload) = reference_parts(&record, p.limits);
    let body = canonical_definition_payload(&record, p.limits, &mut |_| Ok(())).unwrap();
    assert_eq!(body.as_bytes(), payload);
    assert_eq!(
        body.content_id("definition").unwrap(),
        identity::content_id("definition", &record["payload"], p.limits).unwrap()
    );
    let marker = b"\"payload\":null";
    let at = header
        .windows(marker.len())
        .position(|part| part == marker)
        .unwrap()
        + 10;
    let mut composed = header[..at].to_vec();
    composed.extend_from_slice(body.as_bytes());
    composed.extend_from_slice(&header[at + 4..]);
    assert_eq!(composed, full);
    assert_eq!(full.len(), header.len() - 4 + payload.len());
    let text = std::str::from_utf8(body.as_bytes()).unwrap();
    assert!(text.find('\u{10000}').unwrap() < text.find('\u{e000}').unwrap());
    assert_eq!(record, before);
}

#[test]
fn full_record_exact_and_one_short_encoding_bounds_are_independent_of_schema_work() {
    let (p, record) = fixture();
    let full = identity::canonical(&record, p.limits).unwrap();
    let (nodes, depth) = dimensions(&record);
    let exact = crate::Limits {
        bytes: full.len(),
        nodes,
        depth,
        ..p.limits
    };
    assert_eq!(identity::canonical(&record, exact).unwrap(), full);
    assert!(canonical_definition_payload(&record, exact, &mut |_| Ok(())).is_ok());
    for short in [
        crate::Limits {
            bytes: exact.bytes - 1,
            ..exact
        },
        crate::Limits {
            nodes: nodes - 1,
            ..exact
        },
        crate::Limits {
            depth: depth - 1,
            ..exact
        },
    ] {
        assert_eq!(
            identity::canonical(&record, short).err(),
            Some(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            canonical_definition_payload(&record, short, &mut |_| Ok(())).err(),
            Some(Error("RESOURCE_LIMIT"))
        );
    }
}

#[test]
fn invalid_original_limits_and_exhausted_wrapper_remainders_keep_distinct_causes() {
    let (p, mut record) = fixture();
    record["payload"] = json!({});
    let (full, header, _) = reference_parts(&record, p.limits);
    for invalid in [
        crate::Limits {
            bytes: 0,
            ..p.limits
        },
        crate::Limits {
            nodes: 0,
            ..p.limits
        },
        crate::Limits {
            depth: 0,
            ..p.limits
        },
        crate::Limits {
            integer_digits: 0,
            ..p.limits
        },
    ] {
        assert_eq!(
            canonical_definition_payload(&record, invalid, &mut |_| Ok(())).err(),
            Some(Error("INVALID_LIMITS"))
        );
    }
    let tiny = crate::Limits {
        bytes: full.len().max(header.len()),
        nodes: 5,
        depth: 2,
        ..p.limits
    };
    assert!(canonical_definition_payload(&record, tiny, &mut |_| Ok(())).is_ok());
    // Depth-one full canonical {} is possible, but an adjusted zero is deliberately
    // refused. This is first-error control for an invalid Definition, not domain acceptance.
    assert!(identity::canonical(&record, crate::Limits { depth: 1, ..tiny }).is_ok());
    for exhausted in [
        crate::Limits {
            bytes: header.len() - 4,
            ..tiny
        },
        crate::Limits { nodes: 4, ..tiny },
        crate::Limits { depth: 1, ..tiny },
    ] {
        assert_eq!(
            canonical_definition_payload(&record, exhausted, &mut |_| Ok(())).err(),
            Some(Error("RESOURCE_LIMIT"))
        );
    }
}

#[test]
fn malformed_envelopes_and_primitive_payloads_never_admit_or_mutate() {
    let (p, record) = fixture();
    let mut bad = vec![Value::Null, json!([]), json!(3)];
    for field in ["schema_version", "record_type", "record_id", "payload"] {
        let mut missing = record.clone();
        missing.as_object_mut().unwrap().remove(field);
        let mut null = record.clone();
        null[field] = Value::Null;
        assert_ne!(missing, null); // Both refuse; absence is not rewritten to null.
        bad.extend([missing, null]);
    }
    for (field, value) in [
        ("extra", json!(true)),
        ("schema_version", json!(2)),
        ("record_type", json!("result")),
        ("record_id", json!(12)),
        ("record_id", json!("not-an-id")),
        ("payload", json!(false)),
        ("payload", json!([])),
        ("payload", json!("body")),
    ] {
        let mut candidate = record.clone();
        candidate[field] = value;
        bad.push(candidate);
    }
    for candidate in bad {
        let before = candidate.clone();
        assert!(admit_definition(&candidate, &p, &mut |_| Ok(())).is_err());
        assert_eq!(candidate, before);
    }
}

#[test]
fn successful_encoding_does_not_hide_late_semantics_or_wrong_identity() {
    let (p, mut record) = fixture();
    let mut late = record["payload"]["tasks"][0].clone();
    late["path"] = json!("unselected");
    record["payload"]["tasks"]
        .as_array_mut()
        .unwrap()
        .push(late);
    record["payload"]["edges"] = json!([{"from_task":"unselected","to_task":"missing",
        "kind":"CONTROL","output_name":null,"input_name":null}]);
    record["record_id"] = identity::content_id("definition", &record["payload"], p.limits)
        .unwrap()
        .into();
    let before = record.clone();
    assert!(canonical_definition_payload(&record, p.limits, &mut |_| Ok(())).is_ok());
    let expected = workflow::validate_definition(&record, &p).unwrap_err();
    assert_eq!(
        admit_definition(&record, &p, &mut |_| Ok(())),
        Err(expected)
    );
    assert!(KeyedTemplate::new(&record, "work", &["chunk".into()], &p).is_err());
    assert_eq!(record, before);
    let (_, mut wrong) = fixture();
    wrong["record_id"] = json!(format!("definition:sha256:{}", "0".repeat(64)));
    workflow::validate_definition(&wrong, &p).unwrap();
    let before = wrong.clone();
    assert_eq!(
        admit_definition(&wrong, &p, &mut |_| Ok(())),
        Err(Error("EXPANSION_DEFINITION_MISMATCH"))
    );
    assert_eq!(wrong, before);
}

#[test]
fn structural_numbers_keep_existing_safe_integer_boundary_and_digit_profile() {
    let (p, mut record) = fixture();
    let limits = crate::Limits {
        integer_digits: 1,
        ..p.limits
    };
    for number in [
        json!(9_007_199_254_740_991u64),
        json!(-9_007_199_254_740_991i64),
    ] {
        record["payload"] = json!({"number":number});
        let expected = identity::canonical(&record["payload"], limits).unwrap();
        assert_eq!(
            canonical_definition_payload(&record, limits, &mut |_| Ok(()))
                .unwrap()
                .as_bytes(),
            expected
        );
    }
    for number in [json!(1.5), json!(9_007_199_254_740_992u64)] {
        record["payload"] = json!({"number":number});
        assert_eq!(
            canonical_definition_payload(&record, limits, &mut |_| Ok(())).err(),
            Some(Error("INVALID_STRUCTURAL_NUMBER"))
        );
    }
}

// OLD-PRODUCTION-COMPATIBLE: copy fixture + reference_parts + this test unchanged.
// No new helper dependency: old work F+P must fail the new actual-work H+P+1 gate.
#[test]
fn direct_admission_actual_work_and_exact_short_zero_inherited_budgets() {
    let (p, record) = fixture();
    let before = record.clone();
    let (full, header, payload) = reference_parts(&record, p.limits);
    let expected = header.len() + payload.len() + 1;
    assert_eq!(full.len() + payload.len() - expected, payload.len() - 5);
    let mut observed = 0;
    admit_definition(&record, &p, &mut |n| {
        observed += n;
        Ok(())
    })
    .unwrap();
    assert_eq!(observed, expected, "actual single-payload admission work");
    for budget in [expected, expected - 1, 0] {
        let (mut left, mut calls, mut refused) = (budget, 0, false);
        let result = admit_definition(&record, &p, &mut |n| {
            assert!(!refused, "must stop immediately at inherited refusal");
            calls += 1;
            if n > left {
                refused = true;
                return Err(Error("RESOURCE_LIMIT"));
            }
            left -= n;
            Ok(())
        });
        assert_eq!(
            result,
            if budget == expected {
                Ok(())
            } else {
                Err(Error("RESOURCE_LIMIT"))
            }
        );
        if budget == 0 {
            assert_eq!(calls, 1);
        }
        if budget == expected {
            assert_eq!(left, 0);
        }
    }
    assert_eq!(record, before);
}

#[test]
fn callback_deadline_cause_survives_body_and_composition_refusals() {
    let (p, record) = fixture();
    let (_, header, payload) = reference_parts(&record, p.limits);
    for (allowed, failing_charge) in [
        (header.len(), payload.len()),
        (header.len() + payload.len(), 1),
    ] {
        let (mut spent, mut failed) = (0, false);
        let result = admit_definition(&record, &p, &mut |n| {
            assert!(!failed);
            if spent + n > allowed {
                assert_eq!(n, failing_charge);
                failed = true;
                return Err(Error("ARTIFACT_DEADLINE"));
            }
            spent += n;
            Ok(())
        });
        assert!(failed);
        assert_eq!(result, Err(Error("ARTIFACT_DEADLINE")));
    }
}

#[test]
fn two_ordinary_constructors_keep_contract_and_full_candidate_outputs_equal() {
    let (p, record) = fixture();
    let before = record.clone();
    let inputs = ["chunk".into()];
    let a = KeyedTemplate::new_with_meter(&record, "work", &inputs, &p, &mut |_| Ok(())).unwrap();
    let b = KeyedTemplate::new_with_meter(&record, "work", &inputs, &p, &mut |_| Ok(())).unwrap();
    assert_eq!(a.contract_id(), b.contract_id());
    assert_eq!(a.payload(), b.payload());
    let row = json!({"key":"one","inputs":{"chunk":{"tag":"int","decimal":"7"}}});
    let ca = a.candidate(&row, &p, &mut |_| Ok(())).unwrap();
    let cb = b.candidate(&row, &p, &mut |_| Ok(())).unwrap();
    assert_eq!(ca.task(), cb.task());
    assert_eq!(ca.canonical_bytes(), cb.canonical_bytes());
    assert_eq!(ca.canonical_key(), cb.canonical_key());
    assert_eq!(
        ca.canonical_bytes(),
        identity::canonical(ca.task(), p.limits).unwrap()
    );
    assert_eq!(record, before);
}
