//! Model syntax controls, not native provenance or execution qualification.
use flow_model::{Error, Limits, collection_input::CollectionReference};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 8192,
        depth: 32,
        nodes: 1024,
        integer_digits: 32,
    }
}

fn reference() -> Value {
    json!({"kind":"WORKFLOW_EXPANSION_COLLECTION:1",
        "producer_command_id":format!("command:r128:{}","1".repeat(32)),
        "output_name":"result","seal_id":format!("expansion:sha256:{}","2".repeat(64)),
        "family_sequence":"12","family_digest":format!("sha256:{}","3".repeat(64))})
}

#[test]
fn collection_reference_is_explicit_closed_and_round_trips() {
    let candidate = reference();
    let parsed = CollectionReference::parse(&candidate, limits()).unwrap();
    assert_eq!(parsed.to_value(), candidate);
    assert_eq!(parsed.family_sequence(), 12);
    assert_eq!(parsed.output_name(), "result");
    for invalid in [Value::Null, json!([]), json!(true), json!("collection")] {
        assert!(CollectionReference::parse(&invalid, limits()).is_err());
    }
    for field in candidate.as_object().unwrap().keys() {
        let mut absent = candidate.clone();
        absent.as_object_mut().unwrap().remove(field);
        assert!(
            CollectionReference::parse(&absent, limits()).is_err(),
            "missing {field}"
        );
        let mut null = candidate.clone();
        null[field] = Value::Null;
        assert!(
            CollectionReference::parse(&null, limits()).is_err(),
            "null {field}"
        );
    }
    for (field, invalid) in [
        ("kind", json!("output")),
        ("output_name", json!("")),
        (
            "seal_id",
            json!(format!("result:sha256:{}", "2".repeat(64))),
        ),
        ("family_sequence", json!("0")),
        ("family_sequence", json!("01")),
        ("family_sequence", json!("9223372036854775808")),
        ("family_sequence", json!(12)),
        ("family_digest", json!("sha256:bad")),
        ("mapping_relation_id", json!("not-a-collection-relation")),
    ] {
        let mut changed = candidate.clone();
        changed[field] = invalid;
        assert!(
            CollectionReference::parse(&changed, limits()).is_err(),
            "{field}"
        );
    }
    assert_eq!(
        CollectionReference::parse(&candidate, limits())
            .unwrap()
            .to_value(),
        candidate
    );
}

#[test]
fn collection_reference_inherits_exact_work_and_stops_on_exhaustion() {
    let candidate = reference();
    let bytes = flow_model::identity::canonical(&candidate, limits())
        .unwrap()
        .len();
    for (budget, passes) in [(0, false), (bytes - 1, false), (bytes, true)] {
        let mut remaining = budget;
        let result = CollectionReference::parse_with_meter(&candidate, limits(), &mut |n| {
            remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        });
        if passes {
            assert_eq!(result.unwrap().to_value(), candidate);
            assert_eq!(remaining, 0);
        } else {
            assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
        }
    }
}

#[test]
fn collection_selection_cannot_change_scalar_or_partition_binding_meaning() {
    use flow_model::binding::{Binding, parse};
    let selection =
        json!({"kind":"collection","task_path":"group/template","output_name":"result"});
    assert!(matches!(
        parse(&selection, limits()).unwrap(),
        Binding::Collection {
            task_path: "group/template",
            output_name: "result"
        }
    ));
    let mut scalar = selection.clone();
    scalar["kind"] = json!("output");
    assert!(matches!(
        parse(&scalar, limits()).unwrap(),
        Binding::Output {
            mapping_relation_id: None,
            ..
        }
    ));
    for field in ["task_path", "output_name"] {
        let mut absent = selection.clone();
        absent.as_object_mut().unwrap().remove(field);
        assert!(parse(&absent, limits()).is_err());
        let mut null = selection.clone();
        null[field] = Value::Null;
        assert!(parse(&null, limits()).is_err());
    }
    for path in ["", "/template", "group/", "group//template"] {
        let mut changed = selection.clone();
        changed["task_path"] = json!(path);
        assert!(parse(&changed, limits()).is_err(), "{path}");
    }
    let mut mapped = selection.clone();
    mapped["mapping_relation_id"] = json!(format!("partition_mapping:sha256:{}", "f".repeat(64)));
    assert!(parse(&mapped, limits()).is_err());
    assert!(matches!(
        parse(&selection, limits()).unwrap(),
        Binding::Collection { .. }
    ));
}
