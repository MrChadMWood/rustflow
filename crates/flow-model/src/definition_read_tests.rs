//! Portable read-view controls. Execution and native authority remain separate.
use super::*;
use crate::binding::{self, Binding, BindingKind};
use serde_json::json;

fn limits() -> Limits {
    Limits {
        bytes: 1_048_576,
        nodes: 200_000,
        depth: 64,
        integer_digits: 4096,
    }
}

fn task(path: &str) -> Value {
    let id = |domain| format!("{domain}:sha256:{}", "1".repeat(64));
    json!({
        "path": path,
        "implementation": {
            "kind": "python", "module": "tasks", "qualname": "work",
            "source_identity": id("fingerprint"), "environment_id": id("environment")
        },
        "bindings": {},
        "outputs": [],
        "control_rule": "all_success",
        "effect_contract": {
            "kind": "OPAQUE", "adapter_id": null, "scope_id": null,
            "dedup_contract_id": null
        },
        "dependency_contract": {
            "mode": "OPAQUE_NONCACHEABLE", "code_ids": [id("fingerprint")],
            "environment_id": id("environment"), "context_fields": [],
            "scope_observation_ids": []
        },
        "configuration": {"tag": "map", "entries": {}},
        "execution_policy_id": id("policy"),
        "resources": {
            "workers": "1", "cpu_units": "1", "memory_bytes": "1024",
            "staging_bytes": "0", "log_bytes": "0", "external": {}
        },
        "mapping_id": null, "partition_policy_id": null,
        "branch_contract_id": null, "continuation_contract_id": null,
        "required_validator_ids": []
    })
}

fn definition(tasks: Vec<Value>, parameters: Value) -> Value {
    json!({
        "schema_version": 1,
        "record_type": "definition",
        "record_id": format!("definition:sha256:{}", "1".repeat(64)),
        "payload": {
            "dag_id": "read", "tasks": tasks, "edges": [],
            "component_lock_ids": [], "construction_observation_ids": [],
            "parameters": parameters, "schedule_id": null,
            "partition_policy_ids": [], "required_outputs": [],
            "operational_policy_id": format!("policy:sha256:{}", "1".repeat(64))
        }
    })
}

fn assert_definition(record: &Value, expected: Result<(), Error>) {
    let before = record.clone();
    let raw = identity::canonical(record, limits()).unwrap();
    assert_eq!(validate(record, limits()), expected);
    assert_eq!(
        validate_read(FieldRead::canonical(&raw, limits()).unwrap(), limits()),
        expected
    );
    assert_eq!(record, &before);
}

fn assert_binding(input: &Value, expected: Result<BindingKind, Error>) {
    let raw = identity::canonical(input, limits()).unwrap();
    assert_eq!(
        binding::validate_read(FieldRead::Value(input), limits()),
        expected
    );
    assert_eq!(
        binding::validate_read(FieldRead::canonical(&raw, limits()).unwrap(), limits()),
        expected
    );
    assert_eq!(
        binding::parse(input, limits()).map(|_| ()),
        expected.map(|_| ())
    );
}

#[test]
fn binding_explicit_errors_and_presence_preserve_original_priority() {
    for (input, error) in [
        (Value::Null, "INVALID_BINDING"),
        (json!({}), "UNSUPPORTED_BINDING_KIND"),
        (json!({"kind": null}), "UNSUPPORTED_BINDING_KIND"),
        (json!({"kind": "literal"}), "INVALID_FIELDS"),
        (json!({"kind": "literal", "value": null}), "INVALID_VALUE"),
        (
            json!({"kind": "literal", "value": null, "extra": 0}),
            "INVALID_FIELDS",
        ),
        (json!({"kind": "parameter", "name": ""}), "INVALID_BINDING"),
        (
            json!({"kind": "context", "field": "e\u{301}"}),
            "NONCANONICAL_BINDING_IDENTIFIER",
        ),
        (
            json!({"kind": "output", "task_path": "x//y", "output_name": ""}),
            "INVALID_BINDING",
        ),
        (
            json!({"kind": "output", "task_path": "x//y", "output_name": "z"}),
            "INVALID_IDENTIFIER",
        ),
        (
            json!({"kind": "secret", "reference_id": null, "capability_scope": "s"}),
            "INVALID_BINDING",
        ),
    ] {
        assert_binding(&input, Err(Error(error)));
    }
    // Upfront canonicalization must still precede binding shape/kind checks for
    // arbitrary Value callers (not merely SOURCE-admitted raw inputs).
    let invalid_number = json!({"kind": "unknown", "extra": 1.5});
    assert_eq!(
        binding::parse(&invalid_number, limits()).map(|_| ()),
        Err(Error("INVALID_STRUCTURAL_NUMBER"))
    );
    assert_eq!(
        binding::parse(
            &json!({}),
            Limits {
                bytes: 1,
                ..limits()
            }
        )
        .map(|_| ()),
        Err(Error("RESOURCE_LIMIT"))
    );
}

#[test]
fn borrowed_projection_and_text_semantics_are_retained() {
    let literal = json!({"kind": "literal", "value": {"tag": "null"}});
    let Binding::Literal(value) = binding::parse(&literal, limits()).unwrap() else {
        panic!("literal projection");
    };
    assert!(std::ptr::eq(value, &literal["value"]));
    for (input, kind) in [
        (literal, BindingKind::Literal),
        (
            json!({"kind": "output", "task_path": "a/a", "output_name": "out"}),
            BindingKind::Output,
        ),
        (
            json!({"kind": "collection", "task_path": "a", "output_name": "out"}),
            BindingKind::Collection,
        ),
        (
            json!({"kind": "context", "field": "arbitrary_context"}),
            BindingKind::Context,
        ),
        (
            json!({"kind": "parameter", "name": "λ"}),
            BindingKind::Parameter,
        ),
        (
            json!({"kind": "secret", "reference_id": "\n/", "capability_scope": "e\u{301}"}),
            BindingKind::Secret,
        ),
    ] {
        assert_binding(&input, Ok(kind));
    }
    let parameter = json!({"kind": "parameter", "name": "λ"});
    let Binding::Parameter(name) = binding::parse(&parameter, limits()).unwrap() else {
        panic!("parameter projection");
    };
    assert!(std::ptr::eq(name, parameter["name"].as_str().unwrap()));
    let parameters = json!({"tag": "map", "entries": {"λ": {"tag": "null"}}});
    assert!(std::ptr::eq(
        binding::parameters(&parameters, limits()).unwrap(),
        parameters["entries"].as_object().unwrap()
    ));
}

#[test]
fn mapped_binding_matches_existing_partition_parser_and_explicit_errors() {
    let valid = json!({
        "kind": "output", "task_path": "a/a", "output_name": "out",
        "mapping_relation_id": format!("partition_mapping:sha256:{}", "a".repeat(64))
    });
    assert_binding(&valid, Ok(BindingKind::Output));
    let mut candidates = vec![(valid.clone(), None)];
    for (name, replacement, error) in [
        (
            "mapping_relation_id",
            Value::Null,
            "INVALID_MAPPED_DATA_INPUT",
        ),
        ("mapping_relation_id", json!(""), "INVALID_ASSET_REFERENCE"),
        (
            "mapping_relation_id",
            json!(format!("partition_mapping:sha256:{}", "A".repeat(64))),
            "INVALID_ASSET_REFERENCE",
        ),
        (
            "mapping_relation_id",
            json!(format!("partition_space:sha256:{}", "a".repeat(64))),
            "INVALID_ASSET_REFERENCE",
        ),
        (
            "task_path",
            json!("e\u{301}"),
            "NONCANONICAL_ASSET_IDENTIFIER",
        ),
        ("task_path", json!("a//b"), "INVALID_IDENTIFIER"),
        ("output_name", json!(""), "INVALID_IDENTIFIER"),
    ] {
        let mut candidate = valid.clone();
        candidate[name] = replacement;
        candidates.push((candidate, Some(error)));
    }
    for (candidate, error) in candidates {
        let expected = error.map_or(Ok(()), |error| Err(Error(error)));
        assert_eq!(
            crate::workflow::partitions::MappedDataInput::parse(&candidate, limits(), &mut |_| Ok(
                ()
            ))
            .map(|_| ()),
            expected
        );
        assert_binding(&candidate, expected.map(|_| BindingKind::Output));
    }
    let mut collection = valid.clone();
    collection["kind"] = json!("collection");
    assert_binding(&collection, Err(Error("INVALID_FIELDS")));
    let mut absent = valid.clone();
    absent
        .as_object_mut()
        .unwrap()
        .remove("mapping_relation_id");
    assert_binding(&absent, Ok(BindingKind::Output));
    let Binding::Output {
        mapping_relation_id,
        ..
    } = binding::parse(&valid, limits()).unwrap()
    else {
        panic!("mapped output projection");
    };
    assert!(std::ptr::eq(
        mapping_relation_id.unwrap(),
        valid["mapping_relation_id"].as_str().unwrap()
    ));
}

#[test]
fn definition_order_schema_dag_paths_bindings_and_parameter_trigger() {
    let mut first = task("work");
    first["bindings"] = json!({"input": {"kind": "parameter", "name": "p"}});
    assert_definition(
        &definition(vec![first.clone()], json!({"tag": "map", "entries": {}})),
        Ok(()),
    );
    // A valid non-map Value is legal until a parameter binding is encountered.
    assert_definition(
        &definition(vec![task("work")], json!({"tag": "null"})),
        Ok(()),
    );
    assert_definition(
        &definition(vec![first.clone()], json!({"tag": "null"})),
        Err(Error("INVALID_PARAMETERS")),
    );
    let mut invalid = definition(vec![first], json!({"tag": "null"}));
    invalid["payload"]["dag_id"] = json!("");
    assert_definition(&invalid, Err(Error("INVALID_IDENTIFIER")));
    invalid["payload"]["tasks"][0]["path"] = Value::Null;
    assert_definition(&invalid, Err(Error("INVALID_RECORD")));
    let mut collision = task("é");
    collision["bindings"] =
        json!({"input": {"kind": "output", "task_path": "", "output_name": "x"}});
    assert_definition(
        &definition(vec![task("e\u{301}"), collision], json!({"tag": "null"})),
        Err(Error("IDENTIFIER_COLLISION")),
    );
    // Rust map order must win over UTF-16 canonical wire order.
    let mut ordered = task("work");
    ordered["bindings"] = json!({
        "😀": {"kind": "context", "field": ""},
        "\u{e000}": {"kind": "parameter", "name": "p"}
    });
    assert_definition(
        &definition(vec![ordered], json!({"tag": "null"})),
        Err(Error("INVALID_PARAMETERS")),
    );
    let mut missing = definition(vec![], json!({"tag": "null"}));
    missing["payload"]
        .as_object_mut()
        .unwrap()
        .remove("parameters");
    assert_definition(&missing, Err(Error("INVALID_FIELDS")));
    missing["payload"]["parameters"] = Value::Null;
    assert_definition(&missing, Err(Error("INVALID_VALUE")));
}

#[test]
fn parameters_validate_values_before_identifier_keys() {
    for (parameters, expected) in [
        (json!({"tag": "null"}), Err(Error("INVALID_PARAMETERS"))),
        (
            json!({"tag": "map", "entries": {"": null}}),
            Err(Error("INVALID_VALUE")),
        ),
        (
            json!({"tag": "map", "entries": {"": {"tag": "null"}}}),
            Err(Error("INVALID_IDENTIFIER")),
        ),
        (
            json!({"tag": "map", "entries": {"e\u{301}": {"tag": "null"}}}),
            Err(Error("NONCANONICAL_BINDING_IDENTIFIER")),
        ),
    ] {
        let raw = identity::canonical(&parameters, limits()).unwrap();
        assert_eq!(
            binding::parameters(&parameters, limits()).map(|_| ()),
            expected
        );
        assert_eq!(
            binding::validate_parameters_read(
                FieldRead::canonical(&raw, limits()).unwrap(),
                limits()
            ),
            expected
        );
    }
}

#[test]
fn canonical_literal_forest_is_rejected_as_d03_without_container_hydration() {
    let raw = format!(
        "{{\"kind\":\"literal\",\"value\":{{\"items\":[{}],\"tag\":\"list\"}}}}",
        vec!["{\"\":0}"; 10_000].join(",")
    );
    let view = FieldRead::canonical(raw.as_bytes(), limits()).unwrap();
    crate::json::SEED_VISITS.with(|visits| visits.set(0));
    assert_eq!(
        binding::validate_read(view, limits()),
        Err(Error("INVALID_VALUE"))
    );
    // The representation itself cannot contain a decoded Value fallback.
    assert!(view.as_value().is_none());
    assert_eq!(crate::json::SEED_VISITS.with(|visits| visits.get()), 0);
}

#[test]
fn current_binding_encoder_limits_and_definition_schema_work_are_not_source_limits() {
    let binding = json!({"kind": "literal", "value": {"tag": "text", "value": "λ😀"}});
    let raw = identity::canonical(&binding, limits()).unwrap();
    let view = FieldRead::canonical(&raw, limits()).unwrap();
    for bytes in [1, raw.len() - 1, raw.len(), limits().bytes] {
        for nodes in [1, 2, 4, 8, 100] {
            for depth in [1, 2, 3, 64] {
                let current = Limits {
                    bytes,
                    nodes,
                    depth,
                    ..limits()
                };
                assert_eq!(
                    binding::validate_read(view, current),
                    binding::validate_read(FieldRead::Value(&binding), current)
                );
            }
        }
    }
    assert_eq!(
        binding::validate_read(
            view,
            Limits {
                bytes: raw.len() - 1,
                ..limits()
            }
        ),
        Err(Error("RESOURCE_LIMIT"))
    );
    let record = definition(vec![task("work")], json!({"tag": "map", "entries": {}}));
    let raw = identity::canonical(&record, limits()).unwrap();
    let view = FieldRead::canonical(&raw, limits()).unwrap();
    for nodes in [0, 1, 8, 64, 256, 4096, 200_000] {
        let current = Limits { nodes, ..limits() };
        assert_eq!(validate_read(view, current), validate(&record, current));
    }
    assert_eq!(
        validate_read(
            view,
            Limits {
                nodes: 1,
                ..limits()
            }
        ),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(validate_read(view, limits()), Ok(()));
}

#[test]
fn read_schema_kernel_keeps_explicit_node_debits_without_exposing_schema_authority() {
    let schema = json!({
        "type": "object", "required": ["a"],
        "properties": {"a": {"type": "array", "items": {"type": "boolean"}}}
    });
    let input = json!({"a": [true, false]});
    let raw = identity::canonical(&input, limits()).unwrap();
    for view in [
        FieldRead::Value(&input),
        FieldRead::canonical(&raw, limits()).unwrap(),
    ] {
        // Root, array and each boolean consume one schema-check node apiece.
        let mut left = 4;
        assert_eq!(
            check_read(view, &schema, &schema, limits(), &mut left),
            Ok(())
        );
        assert_eq!(left, 0);
        let mut left = 3;
        assert_eq!(
            check_read(view, &schema, &schema, limits(), &mut left),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(left, 0);
    }
}
