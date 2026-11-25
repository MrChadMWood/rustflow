//! Terminal copy admission and exact borrowed comparison, not publication authority.
use super::*;

fn inputs() -> (Value, Value, Value, Value) {
    (
        object!({"command":{"command_id":"command:r128:11111111111111111111111111111111"},
            "children":{"workflow":"command:r128:22222222222222222222222222222222"},
            "request_digest":"sha256:request","incarnation":"incarnation:r128:33333333333333333333333333333333",
            "owner_generation":"7","profile_id":"profile:sha256:profile"}),
        object!({"definition_id":"definition:sha256:definition","nested":["é\n\"",null]}),
        "20".into(),
        "30".into(),
    )
}

// Deliberately independent of terminal_fields and the production copy builder.
fn expected(
    start: &Value,
    definition: &Value,
    construction: &Value,
    workflow: Option<&Value>,
    seq: i64,
) -> Value {
    object!({"command_id":start["command"]["command_id"],"request_digest":start["request_digest"],
        "definition_ref":definition,"construction_sequence":construction,
        "workflow_id":if workflow.is_some(){start["children"]["workflow"].clone()}else{Value::Null},
        "workflow_sequence":workflow.unwrap_or(&Value::Null),"incarnation":start["incarnation"],
        "owner_generation":start["owner_generation"],"profile_id":start["profile_id"],"committed_sequence":seq.to_string()})
}

#[test]
fn ordinary_borrowed_terminal_append_keeps_exact_bytes_absence_and_pre_growth_admission() {
    let (_scratch, p, path, _) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let (start, definition, construction, _) = inputs();
    // Pure encoding inputs, never a persisted or execution-authorized workflow.
    let joined = JoinedSource {
        value: object!({"definition_ref":definition,"construction_sequence":construction}),
        workflow: None,
        workflow_bytes: 4,
        workflow_shape: read_operation::LogicalShape { nodes: 1, depth: 0 },
    };
    let expected = expected(&start, &definition, &construction, None, 100);
    let operation = reader.read_operation().unwrap();
    let initial = read_operation::remaining_work(c);
    let (prepared, bounds) = prepare_ordinary_terminal_append(c, &p, &start, &joined, 100).unwrap();
    let required = initial - read_operation::remaining_work(c);
    assert_eq!(prepared.body.as_bytes(), canonical(&expected, &p).unwrap());
    assert_eq!(
        bounds.definition.0,
        canonical(&definition, &p).unwrap().len()
    );
    assert!(bounds.recovery.is_none());
    assert!(
        json::parse(prepared.body.as_bytes(), p.limits)
            .unwrap()
            .get("recovery")
            .is_none()
    );
    operation.finish(c, Ok(())).unwrap();
    for allowance in [required, required - 1, 0] {
        let operation = reader.read_operation().unwrap();
        let initial = read_operation::remaining_work(c);
        read_operation::step(c, initial - allowance).unwrap();
        let result = prepare_ordinary_terminal_append(c, &p, &start, &joined, 100);
        let result = operation.finish(c, result);
        if allowance == required {
            assert_eq!(
                result.unwrap().0.body.as_bytes(),
                canonical(&expected, &p).unwrap()
            );
        } else {
            assert!(matches!(result, Err(Error("RESOURCE_LIMIT"))));
        }
        assert_eq!(c.total_changes(), 0);
    }
}

#[test]
fn source_terminal_copy_reserves_complete_object_before_any_field_clone() {
    let (_scratch, p, path, _) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let before = image(c);
    let (start, definition, construction, workflow) = inputs();
    for workflow in [None, Some(&workflow)] {
        for sequence in [0, 1, -1, 10, i64::MIN, i64::MAX] {
            let expected = expected(&start, &definition, &construction, workflow, sequence);
            let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
            let budget = read_operation::remaining_work(c);
            read_operation::copy_value(c, &p, &expected, 0).unwrap();
            let required = budget - read_operation::remaining_work(c);
            operation.finish(c, Ok(())).unwrap();
            for allowed in [required, required - 1, 0] {
                let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
                let budget = read_operation::remaining_work(c);
                read_operation::step(c, budget - allowed).unwrap();
                take_terminal_copies();
                let result = terminal_from_refs(
                    c,
                    &p,
                    &start,
                    &definition,
                    &construction,
                    workflow,
                    sequence,
                );
                assert_eq!(
                    operation.finish(c, result),
                    if allowed == required {
                        Ok(expected.clone())
                    } else {
                        Err(Error("RESOURCE_LIMIT"))
                    }
                );
                assert_eq!(take_terminal_copies(), usize::from(allowed == required));
                assert_eq!(c.total_changes(), 0);
                assert_eq!(image(c), before);
            }
        }
    }
    // Synthetic negative/extreme sequence coverage above tests formatting/cost
    // only; it grants no native right to append a negative sequence.
}

#[test]
fn source_terminal_owned_reference_transfers_payload_with_exact_short_and_zero_work() {
    let (_scratch, p, path, _) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let before = image(c);
    let (start, definition, construction, workflow) = inputs();
    let expected = expected(&start, &definition, &construction, Some(&workflow), 100);
    let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
    let initial = read_operation::remaining_work(c);
    read_operation::copy_value(c, &p, &expected, 0).unwrap();
    let full_copy = initial - read_operation::remaining_work(c);
    let initial = read_operation::remaining_work(c);
    read_operation::copy_value(c, &p, &definition, 1).unwrap();
    let reference_copy = initial - read_operation::remaining_work(c);
    operation.finish(c, Ok(())).unwrap();
    let required = full_copy - reference_copy;
    assert!(required > 0 && reference_copy > 0);
    for allowed in [required, required - 1, 0] {
        // The native joined proof already owns/admitted this reference. Fixture
        // ownership is established before measuring this transfer boundary.
        let owned = definition.clone();
        let pointer = owned["definition_id"].as_str().unwrap().as_ptr();
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        let initial = read_operation::remaining_work(c);
        read_operation::step(c, initial - allowed).unwrap();
        let result = terminal_from_reference(
            c,
            &p,
            &start,
            std::borrow::Cow::Owned(owned),
            &construction,
            Some(&workflow),
            100,
        );
        let result = operation.finish(c, result);
        if allowed == required {
            let result = result.unwrap();
            assert_eq!(result, expected);
            assert_eq!(
                result["definition_ref"]["definition_id"]
                    .as_str()
                    .unwrap()
                    .as_ptr(),
                pointer
            );
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
        assert_eq!(c.total_changes(), 0);
        assert_eq!(image(c), before);
    }
}

#[test]
fn source_terminal_borrowed_comparison_preserves_all_fields_and_absence_rules() {
    let (start, definition, construction, workflow) = inputs();
    for workflow in [None, Some(&workflow)] {
        let valid = expected(&start, &definition, &construction, workflow, 100);
        take_terminal_copies();
        assert_eq!(
            verify_completed_terminal(&start, &valid, 100, &definition, &construction, workflow),
            Ok(())
        );
        for name in valid.as_object().unwrap().keys() {
            let mut missing = valid.clone();
            missing.as_object_mut().unwrap().remove(name);
            assert_eq!(
                verify_completed_terminal(
                    &start,
                    &missing,
                    100,
                    &definition,
                    &construction,
                    workflow
                ),
                Err(Error("CORRUPT_STORE")),
                "missing {name}"
            );
            let mut changed = valid.clone();
            changed[name] = object!({"wrong":"value"});
            assert_eq!(
                verify_completed_terminal(
                    &start,
                    &changed,
                    100,
                    &definition,
                    &construction,
                    workflow
                ),
                Err(Error("CORRUPT_STORE")),
                "changed {name}"
            );
        }
        let mut extra = valid.clone();
        extra["unknown"] = Value::Null;
        for invalid in [extra, Value::Null, object!([]), object!("not a record")] {
            assert_eq!(
                verify_completed_terminal(
                    &start,
                    &invalid,
                    100,
                    &definition,
                    &construction,
                    workflow
                ),
                Err(Error("CORRUPT_STORE"))
            );
        }
        // Even matching body/reference fields cannot use a future/equal child cut.
        let late: Value = "100".into();
        let late_body = expected(&start, &definition, &late, workflow, 100);
        assert_eq!(
            verify_completed_terminal(&start, &late_body, 100, &definition, &late, workflow),
            Err(Error("CORRUPT_STORE"))
        );
        if workflow.is_some() {
            let late_body = expected(&start, &definition, &construction, Some(&late), 100);
            assert_eq!(
                verify_completed_terminal(
                    &start,
                    &late_body,
                    100,
                    &definition,
                    &construction,
                    Some(&late)
                ),
                Err(Error("CORRUPT_STORE"))
            );
        }
        assert_eq!(
            take_terminal_copies(),
            0,
            "verification never builds the owned terminal"
        );
    }
}

#[test]
fn source_terminal_sequence_text_remains_exact_without_formatting_an_expected_string() {
    for number in [i64::MIN, -10, -1, 0, 1, 10, i64::MAX] {
        let canonical = number.to_string();
        for text in [
            canonical.clone(),
            format!("+{canonical}"),
            format!("0{canonical}"),
            format!(" {canonical}"),
            format!("{canonical} "),
            format!("{canonical}.0"),
        ] {
            let value: Value = text.clone().into();
            assert_eq!(exact_sequence(Some(&value), number), text == canonical);
        }
    }
    for text in [
        "-0",
        "-00",
        "-01",
        "1e0",
        "",
        "9223372036854775808",
        "-9223372036854775809",
    ] {
        assert!(!exact_sequence(Some(&Value::String(text.into())), 0));
    }
    assert!(!exact_sequence(None, 0));
    assert!(!exact_sequence(Some(&Value::Null), 0));
    assert!(!exact_sequence(Some(&object!(0)), 0));
    for (text, number) in [("-01", -1), ("-00", 0), ("01", 1), ("+1", 1)] {
        assert!(!exact_sequence(Some(&Value::String(text.into())), number));
    }
}

#[test]
fn source_terminal_copy_preserves_exact_and_short_caller_depth_before_cloning() {
    let (_scratch, p, path, _) = fixture();
    let reader = Snapshot::open(&path, &p).unwrap();
    let c = &reader.connection;
    let before = image(c);
    let (start, definition, construction, workflow) = inputs();
    let expected = expected(&start, &definition, &construction, Some(&workflow), 100);
    // Root terminal at 0, definition object at 1, nested list at 2, scalar at 3.
    for depth in [3, 2] {
        let mut bounded = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        bounded.limits.depth = depth;
        assert_eq!(
            identity::canonical(&expected, bounded.limits).is_ok(),
            depth == 3
        );
        let operation = read_operation::Operation::begin(c, &p, Instant::now()).unwrap();
        take_terminal_copies();
        let result = terminal_from_refs(
            c,
            &bounded,
            &start,
            &definition,
            &construction,
            Some(&workflow),
            100,
        );
        assert_eq!(
            operation.finish(c, result),
            if depth == 3 {
                Ok(expected.clone())
            } else {
                Err(Error("RESOURCE_LIMIT"))
            }
        );
        assert_eq!(take_terminal_copies(), usize::from(depth == 3));
        assert_eq!(c.total_changes(), 0);
        assert_eq!(image(c), before);
    }
}
