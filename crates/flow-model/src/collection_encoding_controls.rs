//! Independent controls for cached reference wire length and wrapper admission.
use crate::asset::CollectionConsumption;
use crate::collection_input::CollectionReference;
use crate::{Error, Limits};
use serde_json::{Value, json};

fn loose() -> Limits {
    Limits {
        bytes: 65536,
        nodes: 4096,
        depth: 32,
        integer_digits: 64,
    }
}

fn reference_value(output: &str, sequence: &str) -> Value {
    json!({
        "kind": "WORKFLOW_EXPANSION_COLLECTION:1",
        "producer_command_id": format!("command:r128:{}", "3".repeat(32)),
        "output_name": output,
        "seal_id": format!("expansion:sha256:{}", "4".repeat(64)),
        "family_sequence": sequence,
        "family_digest": format!("sha256:{}", "5".repeat(64)),
    })
}

fn scope() -> (String, String) {
    (
        format!("command:r128:{}", "1".repeat(32)),
        format!("run:r128:{}", "2".repeat(32)),
    )
}

fn wrapper_value(workflow: &str, run: &str, path: &str, reference: &Value) -> Value {
    json!({
        "workflow_id": workflow,
        "run_id": run,
        "producer_task_path": path,
        "reference": reference,
    })
}

// Independent public JSON encoding oracle, not a measurement of the constructor.
fn expected_work(workflow: &str, run: &str, path: &str, reference: &Value) -> usize {
    let scope_bytes = serde_json::to_vec(&json!({
        "workflow_id": workflow,
        "run_id": run,
        "producer_task_path": path,
    }))
    .unwrap()
    .len();
    workflow.len()
        + run.len()
        + path.split('/').map(str::len).sum::<usize>()
        + reference["output_name"].as_str().unwrap().len()
        + 11
        + scope_bytes
        + 1
        + serde_json::to_vec(&wrapper_value(workflow, run, path, reference))
            .unwrap()
            .len()
}

#[test]
fn reference_metadata_matches_wire_for_reordered_escaped_and_unicode_inputs() {
    for output in ["rows", "résultats", "quoted\"é"] {
        for sequence in ["1", "9223372036854775807"] {
            let raw = reference_value(output, sequence);
            // Deliberately reverse the textual field order. Escape Unicode in the
            // input text: metadata describes the parsed wire value, not source text.
            let fields = raw.as_object().unwrap();
            let text = format!(
                "{{{}}}",
                fields
                    .iter()
                    .rev()
                    .map(|(key, value)| format!(
                        "{}:{}",
                        serde_json::to_string(key).unwrap(),
                        serde_json::to_string(value).unwrap()
                    ))
                    .collect::<Vec<_>>()
                    .join(",")
            )
            .replace('é', "\\u00e9");
            let reordered: Value = serde_json::from_str(&text).unwrap();
            let reference = CollectionReference::parse(&reordered, loose()).unwrap();
            let copied = reference;
            assert_eq!(copied, reference);
            assert_eq!(reference.to_value(), raw);
            assert_eq!(
                reference.encoded_bytes(),
                serde_json::to_vec(&reference).unwrap().len()
            );
            assert_eq!(
                reference.encoded_bytes(),
                serde_json::to_vec(&reordered).unwrap().len()
            );
            assert_eq!(reference.to_value().as_object().unwrap().len(), 6);
            assert!(reference.to_value().get("encoded_bytes").is_none());
        }
    }
}

#[test]
fn malformed_references_cannot_supply_cached_metadata() {
    let valid = reference_value("rows", "1");
    let mut invalid = vec![Value::Null, json!([])];
    for sequence in [
        "0",
        "01",
        "-1",
        "9223372036854775808",
        "18446744073709551615",
    ] {
        invalid.push(reference_value("rows", sequence));
    }
    for output in ["", ".", "..", "a/b", "a\\b", "a\n", "e\u{301}"] {
        invalid.push(reference_value(output, "1"));
    }
    for key in valid.as_object().unwrap().keys() {
        let mut missing = valid.clone();
        missing.as_object_mut().unwrap().remove(key);
        invalid.push(missing);
        let mut null = valid.clone();
        null[key] = Value::Null;
        invalid.push(null);
    }
    let mut extra = valid.clone();
    extra["encoded_bytes"] = json!(1);
    invalid.push(extra);
    for (key, replacement) in [
        ("kind", json!("WORKFLOW_EXPANSION_COLLECTION:2")),
        ("producer_command_id", json!("command:r128:bad")),
        ("seal_id", json!("expansion:sha256:bad")),
        ("family_digest", json!(format!("sha256:{}", "A".repeat(64)))),
        ("family_sequence", json!(1)),
    ] {
        let mut malformed = valid.clone();
        malformed[key] = replacement;
        invalid.push(malformed);
    }
    for candidate in invalid {
        assert!(
            CollectionReference::parse(&candidate, loose()).is_err(),
            "{candidate}"
        );
    }
}

#[test]
fn wrapper_stricter_aggregate_limits_preserve_exact_wire_and_closed_shape() {
    let (workflow, run) = scope();
    for (output, path) in [("rows", "group/child"), ("quoted\"é", "group/étape\"")] {
        let raw = reference_value(output, "9223372036854775807");
        let reference = CollectionReference::parse(&raw, loose()).unwrap();
        let expected = wrapper_value(&workflow, &run, path, &raw);
        let exact = Limits {
            bytes: serde_json::to_vec(&expected).unwrap().len(),
            nodes: 11,
            depth: 2,
            ..loose()
        };
        let result = CollectionConsumption::new(&workflow, &run, path, reference, exact).unwrap();
        assert_eq!(serde_json::to_value(&result).unwrap(), expected);
        assert_eq!(serde_json::to_vec(&result).unwrap().len(), exact.bytes);
        assert_eq!(expected.as_object().unwrap().len(), 4);
        result.validate(exact).unwrap();
        assert_eq!(result.reference(exact).unwrap(), reference);
        for short in [
            Limits {
                bytes: exact.bytes - 1,
                ..exact
            },
            Limits { nodes: 10, ..exact },
            Limits { depth: 1, ..exact },
        ] {
            assert_eq!(
                CollectionConsumption::new(&workflow, &run, path, reference, short),
                Err(Error("RESOURCE_LIMIT"))
            );
        }
        for (bad_workflow, bad_run, bad_path) in [
            ("command:r128:bad", run.as_str(), path),
            (workflow.as_str(), "run:r128:bad", path),
            (workflow.as_str(), run.as_str(), "group/.."),
            (workflow.as_str(), run.as_str(), "group/\\child"),
            (workflow.as_str(), run.as_str(), "group/\n"),
            (workflow.as_str(), run.as_str(), "group/e\u{301}"),
        ] {
            assert!(
                CollectionConsumption::new(bad_workflow, bad_run, bad_path, reference, loose())
                    .is_err()
            );
        }
    }
}

#[test]
fn wrapper_work_matches_independent_scope_plus_owned_wire_oracle() {
    let (workflow, run) = scope();
    for (output, path) in [("rows", "group/child"), ("quoted\"é", "group/étape\"")] {
        let raw = reference_value(output, "12");
        let reference = CollectionReference::parse(&raw, loose()).unwrap();
        let mut charged = 0;
        let result = CollectionConsumption::new_with_meter(
            &workflow,
            &run,
            path,
            reference,
            loose(),
            &mut |units| {
                charged += units;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(
            serde_json::to_value(result).unwrap(),
            wrapper_value(&workflow, &run, path, &raw)
        );
        assert_eq!(charged, expected_work(&workflow, &run, path, &raw));
    }
}

#[test]
fn inherited_work_exact_short_zero_and_distinct_callback_failure_are_preserved() {
    let (workflow, run) = scope();
    let path = "group/étape\"";
    let raw = reference_value("quoted\"é", "12");
    let reference = CollectionReference::parse(&raw, loose()).unwrap();
    let expected = expected_work(&workflow, &run, path, &raw);
    for budget in [expected, expected - 1, 0] {
        let mut remaining = budget;
        let mut refusals = 0;
        let result = CollectionConsumption::new_with_meter(
            &workflow,
            &run,
            path,
            reference,
            loose(),
            &mut |units| {
                remaining = remaining.checked_sub(units).ok_or_else(|| {
                    refusals += 1;
                    Error("AUTHOR_INHERITED_WORK_REFUSAL")
                })?;
                Ok(())
            },
        );
        if budget == expected {
            assert!(result.is_ok());
            assert_eq!(remaining, 0);
            assert_eq!(refusals, 0);
        } else {
            assert_eq!(result, Err(Error("AUTHOR_INHERITED_WORK_REFUSAL")));
            assert_eq!(refusals, 1);
        }
    }
    // The seventh callback follows ID/path/output validation and shape charge:
    // reject inside streamed scope encoding, not at an unrelated earlier gate.
    let mut calls = 0;
    let result = CollectionConsumption::new_with_meter(
        &workflow,
        &run,
        path,
        reference,
        loose(),
        &mut |_| {
            calls += 1;
            if calls == 7 {
                Err(Error("AUTHOR_SCOPE_ENCODING_REFUSAL"))
            } else {
                Ok(())
            }
        },
    );
    assert_eq!(result, Err(Error("AUTHOR_SCOPE_ENCODING_REFUSAL")));
    assert_eq!(calls, 7);
}

#[test]
fn reference_reservation_preserves_callback_error_and_exact_representation_limits() {
    let raw = reference_value("quoted\"é", "1");
    let bytes = serde_json::to_vec(&raw).unwrap().len();
    let exact = Limits {
        bytes,
        nodes: 7,
        depth: 1,
        ..loose()
    };
    let reference = CollectionReference::parse(&raw, exact).unwrap();
    assert_eq!(reference.encoded_bytes(), bytes);
    for short in [
        Limits {
            bytes: bytes - 1,
            ..exact
        },
        Limits { nodes: 6, ..exact },
    ] {
        assert_eq!(
            CollectionReference::parse(&raw, short),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
    let mut calls = 0;
    assert_eq!(
        CollectionReference::parse_with_meter(&raw, loose(), &mut |_| {
            calls += 1;
            Err(Error("AUTHOR_REFERENCE_RESERVATION_REFUSAL"))
        }),
        Err(Error("AUTHOR_REFERENCE_RESERVATION_REFUSAL"))
    );
    assert_eq!(calls, 1);
}
