//! Representation/debit controls only. Toy memo entries grant no native authority.
use super::*;
use json_read::JsonRead;
use read_operation::{Operation, ReadValue};
use std::time::Instant;

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

fn body() -> Value {
    object!({"child":{"seal_id":"seal λ\n\\\"","workflow_id":"workflow",
        "task":{"path":"task"},"template_path":"template"},"committed_sequence":"12"})
}

fn reference(p: &OperationalProfile) -> Value {
    object!({"allocation_digest":identity::blob_digest(&canonical(&body(),p).unwrap()),
        "allocation_sequence":"12","seal_id":body()["child"]["seal_id"]})
}

fn prime(c: &Connection, p: &OperationalProfile) {
    let raw = canonical(&body(), p).unwrap();
    let value = ReadValue::with_allocation_encoding(
        body(),
        raw.len(),
        std::sync::Arc::new(AllocationEncoding {
            digest: identity::blob_digest(&raw),
            limits: p.limits,
        }),
    )
    .unwrap();
    read_operation::memo_prepared(c, "expansion-child-membership:toy", || Ok(Some(value))).unwrap();
}

fn command(value: &Value) -> TaskCommand<'_> {
    TaskCommand::Legacy(runtime_admissions::CommandView::Raw(value))
}

// Each run has a new finite operation. Canonical candidates are serialized test
// Values, not fabricated RawCommandEncoding pairs or native proof fixtures.
fn compare(
    current: &OperationalProfile,
    supplied: Option<&Value>,
    raw_selection: bool,
    allowance: Option<usize>,
) -> (Result<(), Error>, usize, usize, Result<(), Error>) {
    let p = profile();
    let raw = supplied.map(|value| canonical(value, &p).unwrap());
    let selected = if raw_selection {
        raw.as_deref().map(|raw| JsonRead::Canonical {
            raw,
            limits: p.limits,
        })
    } else {
        supplied.map(JsonRead::Value)
    };
    let c = Connection::open_in_memory().unwrap();
    let op = Operation::begin(&c, &p, Instant::now()).unwrap();
    prime(&c, &p);
    if let Some(allowance) = allowance {
        read_operation::step(&c, read_operation::remaining_work(&c) - allowance).unwrap();
    }
    take_allocation_reference_encoding_probe();
    let before = read_operation::remaining_work(&c);
    let value = object!({"command_id":"toy"});
    let result =
        verify_allocation_reference_for_task_command(&c, current, command(&value), selected);
    let debit = before - read_operation::remaining_work(&c);
    let encodings = take_allocation_reference_encoding_probe();
    let finish = op.finish(&c, Ok(()));
    (result, debit, encodings, finish)
}

#[test]
fn raw_reference_matches_value_at_each_debit_and_shape_gate() {
    let p = profile();
    let expected = reference(&p);
    let cost = 1
        + 4
        + 1
        + expected
            .as_object()
            .unwrap()
            .iter()
            .map(|(name, value)| name.len() + 1 + 1 + 2 * value.as_str().unwrap().len())
            .sum::<usize>();
    assert_eq!(
        compare(&p, Some(&expected), true, None),
        (Ok(()), cost, 0, Ok(()))
    );
    let mut cases = vec![
        None,
        Some(Value::Null),
        Some(object!([])),
        Some(object!({})),
    ];
    for name in ["allocation_digest", "allocation_sequence", "seal_id"] {
        for replacement in [
            Value::Null,
            object!([]),
            object!({}),
            object!(false),
            object!(7),
            object!("wrong λ"),
        ] {
            let mut changed = expected.clone();
            changed[name] = replacement;
            cases.push(Some(changed));
        }
        let mut changed = expected.clone();
        changed.as_object_mut().unwrap().remove(name);
        cases.push(Some(changed.clone()));
        changed["substituted"] = Value::Null;
        cases.push(Some(changed));
    }
    let mut extra = expected.clone();
    extra["extra"] = Value::Null;
    cases.push(Some(extra));
    cases.push(Some(expected.clone()));
    for supplied in &cases {
        let baseline = compare(&p, supplied.as_ref(), false, None);
        assert_eq!(compare(&p, supplied.as_ref(), true, None), baseline);
        if supplied.as_ref() != Some(&expected) {
            assert_eq!(baseline.0, Err(Error("CORRUPT_STORE")));
            assert_eq!(
                baseline.3,
                Ok(()),
                "shape errors do not latch resource failure"
            );
        }
        // Boundary immediately before every successful debit, not just total-1.
        for allowance in 0..=baseline.1 {
            assert_eq!(
                compare(&p, supplied.as_ref(), true, Some(allowance)),
                compare(&p, supplied.as_ref(), false, Some(allowance)),
            );
        }
    }
    for allowance in [0, cost - 1] {
        let outcome = compare(&p, Some(&expected), true, Some(allowance));
        assert_eq!(outcome.0, Err(Error("RESOURCE_LIMIT")));
        assert_eq!(outcome.3, Err(Error("RESOURCE_LIMIT")));
    }
}

#[test]
fn raw_reference_foreign_tuple_keeps_full_encoding_and_second_read() {
    let p = profile();
    let expected = reference(&p);
    let bytes = canonical(&body(), &p).unwrap().len();
    for field in ["bytes", "nodes", "depth", "integer_digits"] {
        for restrictive in [false, true] {
            let mut current = p.clone();
            let limit = match field {
                "bytes" => &mut current.limits.bytes,
                "nodes" => &mut current.limits.nodes,
                "depth" => &mut current.limits.depth,
                "integer_digits" => &mut current.limits.integer_digits,
                _ => unreachable!(),
            };
            *limit = if restrictive { 0 } else { *limit - 1 };
            assert_eq!(current.profile_id, p.profile_id);
            for supplied in [None, Some(&Value::Null), Some(&expected)] {
                let legacy = compare(&current, supplied, false, None);
                assert_eq!(compare(&current, supplied, true, None), legacy);
                assert_eq!(legacy.2, 1, "full child encoder remains the fallback");
                if !restrictive {
                    assert_eq!(
                        legacy.1,
                        1 + 4 + 1 + bytes,
                        "includes second native read and B/hash debit"
                    );
                }
            }
        }
    }
}

#[test]
fn shared_helpers_keep_id_errors_native_read_order_and_cut_boundary() {
    let p = profile();
    let c = Connection::open_in_memory().unwrap();
    for value in [
        object!({}),
        object!({"command_id":null}),
        object!({"command_id":7}),
    ] {
        assert_eq!(
            template_for_task_command(&c, &p, command(&value)),
            Err(Error("INVALID_COMMAND_INTENT"))
        );
        assert_eq!(
            require_allocated_before_task_command(&c, &p, command(&value), 13),
            Err(Error("CORRUPT_STORE"))
        );
        assert_eq!(
            verify_allocation_reference_for_task_command(&c, &p, command(&value), None),
            Err(Error("INVALID_COMMAND_INTENT"))
        );
    }
    let value =
        object!({"command_id":"toy","arguments":{"workflow_id":"workflow","task_path":"task"}});
    let op = Operation::begin(&c, &p, Instant::now()).unwrap();
    prime(&c, &p);
    assert_eq!(
        template_for_task_command(&c, &p, command(&value)),
        Ok("template".into())
    );
    assert_eq!(
        require_allocated_before_task_command(&c, &p, command(&value), 12),
        Err(Error("CORRUPT_STORE"))
    );
    assert_eq!(
        require_allocated_before_task_command(&c, &p, command(&value), 13),
        Ok(())
    );
    read_operation::latch_artifact_deadline_for_test(&c);
    assert_eq!(
        verify_allocation_reference_for_task_command(&c, &p, command(&value), None),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(
        template_for_task_command(&c, &p, command(&value)),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(op.finish(&c, Ok(())), Err(Error("ARTIFACT_DEADLINE")));
}
