//! Read-view parity at the pure CFG boundary, not native qualification.
use super::*;

fn limits() -> Limits {
    Limits {
        bytes: 1_048_576,
        nodes: 200_000,
        depth: 64,
        integer_digits: 4096,
    }
}

fn empty_request() -> Value {
    json!({
        "schema_version": 1,
        "schema": {"type":"object", "properties":{}, "additionalProperties":false},
        "layers": LAYERS.map(|layer| json!({
            "layer":layer, "source_id":format!("fixture:{layer}"),
            "pointer":format!("/{layer}"), "values":{"tag":"map","entries":{}}
        })),
        "invocation_overrides": []
    })
}

fn fixture(name: &str) -> Value {
    serde_json::from_str(match name {
        "layers" => include_str!("../../../../tests/fixtures/config/literal-layers.json"),
        "defaults" => include_str!("../../../../tests/fixtures/config/schema-defaults.json"),
        _ => panic!("unknown fixture"),
    })
    .unwrap()
}

fn parity(request: &Value, current: Limits, work: usize) -> Result<Value, Error> {
    // Only canonical-constructible candidates have both representations. In
    // particular this does not claim raw-source equivalence for invalid floats.
    let raw = identity::canonical(request, limits()).unwrap();
    let read = FieldRead::canonical(&raw, limits()).unwrap();
    assert!(read.as_value().is_none());
    let expected = resolve(request, current, work);
    assert_eq!(resolve_read(read, current, work), expected);
    expected
}

fn rejects(request: &Value, code: &'static str) {
    assert_eq!(parity(request, limits(), 1024), Err(Error(code)));
}

fn values(request: &mut Value, layer: usize, entries: Value) {
    request["layers"][layer]["values"] = json!({"tag":"map","entries":entries});
}

#[test]
fn leaf_record_is_admitted_before_effective_value_copy() {
    let origin = json!({"origin":{"layer":"engine","source_id":"fixture","pointer":"/x"},"presence":"DEFAULTED"});
    let value = json!({"tag":"text","value":"a large leaf".repeat(100)});
    let mut record = origin.clone();
    record["value"] = value.clone();
    let size = identity::canonical(&record, limits()).unwrap().len();
    let schema = json!({"type":"string"});
    for available in [size - 1, size] {
        let mut resolver = Resolver {
            budget: Budget {
                limits: limits(),
                work: 1,
                bytes: available,
                schema_defaults: false,
            },
            allow: &[],
            origins: BTreeMap::from([(String::from("/x"), origin.clone())]),
        };
        let mut current = value.clone();
        let mut result = Map::new();
        let outcome = resolver.leaves(
            FieldRead::Value(&schema),
            Some(&mut current),
            "/x",
            &mut result,
            0,
        );
        if available < size {
            assert_eq!(outcome, Err(Error("RESOURCE_LIMIT")));
            // The owned value was moved into the refused record, not cloned
            // back into effective data before the byte gate.
            assert_eq!(current, Value::Null);
            assert!(result.is_empty());
            assert_eq!(resolver.budget.bytes, available);
        } else {
            assert_eq!(outcome, Ok(()));
            assert_eq!(current, value);
            assert_eq!(result["/x"], record);
            assert_eq!(resolver.budget.bytes, 0);
        }
    }
}

#[test]
fn delivered_cfg_controls_and_exact_occurrence_budget_parity() {
    for name in ["layers", "defaults"] {
        let request = fixture(name);
        let result = parity(&request, limits(), 1024).unwrap();
        assert_eq!(result["reference_binding"], "NOT_RESOLVED");
        assert_eq!(result["leaves"]["/missing"]["presence"], "ABSENT");
        // Every short/refusing budget and the first successful finish must agree.
        let first_success = (1..=1024)
            .find(|&work| resolve(&request, limits(), work).is_ok())
            .unwrap();
        for work in 0..=first_success {
            parity(&request, limits(), work).ok();
        }
    }
    let empty = empty_request();
    assert_eq!(parity(&empty, limits(), 0), Err(Error("INVALID_LIMITS")));
    assert_eq!(parity(&empty, limits(), 14), Err(Error("RESOURCE_LIMIT")));
    // 1 schema + 6*(check+merge) + final check + leaves. This is
    // schema_work occurrence accounting, not a native-operation work meter.
    assert!(parity(&empty, limits(), 15).is_ok());
    let mut one_property = empty;
    one_property["schema"]["properties"]["optional"] = json!({"type":"string"});
    assert_eq!(
        parity(&one_property, limits(), 16),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert!(parity(&one_property, limits(), 17).is_ok());
}

#[test]
fn late_schema_errors_keep_original_priority() {
    let mut request = empty_request();
    request["schema"]["type"] = json!(["unsupported", 7]);
    rejects(&request, "INVALID_CONFIG_SCHEMA");
    request["schema"]["type"] = json!(["unsupported", "object"]);
    rejects(&request, "UNSUPPORTED_CONFIG_SCHEMA");
    request["schema"]["type"] = json!(["object", "object"]);
    rejects(&request, "UNSUPPORTED_CONFIG_SCHEMA");
    request["schema"]["type"] = json!([]);
    rejects(&request, "UNSUPPORTED_CONFIG_SCHEMA");
    request["schema"]["title"] = json!(false);
    request["schema"]["z-unsupported"] = json!(true);
    rejects(&request, "UNSUPPORTED_CONFIG_SCHEMA");
    request["schema"]
        .as_object_mut()
        .unwrap()
        .remove("z-unsupported");
    rejects(&request, "INVALID_CONFIG_SCHEMA");

    let mut request = empty_request();
    request["schema"]["required"] = json!(["unknown"]);
    request["schema"]["properties"]["broken"] = json!({"type":false});
    rejects(&request, "INVALID_CONFIG_SCHEMA");
    assert_eq!(parity(&request, limits(), 1), Err(Error("RESOURCE_LIMIT")));
    // Required entries are stepped before property schemas.
    assert_eq!(
        parity(&request, limits(), 2),
        Err(Error("INVALID_CONFIG_SCHEMA"))
    );
    request["schema"]["required"] = json!(["broken", "broken"]);
    rejects(&request, "INVALID_CONFIG_SCHEMA");

    let mut request = empty_request();
    request["schema"]["properties"]["\u{e000}"] = json!({"type":false});
    request["schema"]["properties"]["😀"] = json!({"$ref":"no"});
    // UTF-16 wire order differs from decoded Rust string semantic order.
    rejects(&request, "INVALID_CONFIG_SCHEMA");
}

#[test]
fn request_layer_pointer_and_d03_gates_remain_ordered() {
    let mut cases = Vec::new();
    let mut request = empty_request();
    request["extra"] = json!(false);
    request["schema_version"] = json!(2);
    cases.push((request, "INVALID_FIELDS"));
    let mut request = empty_request();
    request["schema_version"] = json!(2);
    request["schema"] = Value::Null;
    cases.push((request, "UNSUPPORTED_FORMAT"));
    let mut request = empty_request();
    request["schema_defaults"] = Value::Null;
    request["schema"] = Value::Null;
    cases.push((request, "INVALID_SCHEMA_DEFAULT_ORIGIN"));
    let mut request = empty_request();
    request["invocation_overrides"] = json!(["/bad~2"]);
    request["layers"] = json!([]);
    cases.push((request, "INVALID_CONFIG_POINTER"));
    let mut request = empty_request();
    request["invocation_overrides"] = json!(["/unknown"]);
    cases.push((request, "UNKNOWN_CONFIG_FIELD"));
    let mut request = empty_request();
    request["invocation_overrides"] = json!(["", ""]);
    cases.push((request, "INVALID_CONFIG_POINTER"));
    let mut request = empty_request();
    request["layers"][1]["layer"] = json!("project");
    cases.push((request, "INVALID_CONFIG_LAYER_ORDER"));
    let mut request = empty_request();
    request["layers"].as_array_mut().unwrap().pop();
    cases.push((request, "INVALID_CONFIG_LAYER_ORDER"));
    let mut request = empty_request();
    request["layers"][0]["source_id"] = Value::Null;
    request["layers"][0]["pointer"] = json!("bad");
    cases.push((request, "INVALID_CONFIG_ORIGIN"));
    let mut request = empty_request();
    request["layers"][0]["pointer"] = json!("/bad~2");
    request["layers"][0]["values"] = Value::Null;
    cases.push((request, "INVALID_CONFIG_POINTER"));
    let mut request = empty_request();
    // Full D03 validation precedes the unknown-field CFG check.
    values(
        &mut request,
        0,
        json!({"a":{"tag":"text","value":"unknown"},"z":{"tag":"bool","value":0}}),
    );
    cases.push((request, "INVALID_VALUE"));
    let mut request = empty_request();
    values(
        &mut request,
        0,
        json!({"a":{"tag":"text","value":"unknown"}}),
    );
    cases.push((request, "UNKNOWN_CONFIG_FIELD"));
    for (request, error) in cases {
        rejects(&request, error);
    }
    for key in ["schema", "layers", "invocation_overrides", "schema_version"] {
        let mut request = empty_request();
        request.as_object_mut().unwrap().remove(key);
        rejects(&request, "INVALID_FIELDS");
    }
    let mut invalid_number = empty_request();
    invalid_number["schema"]["default"] = json!(1.0);
    assert_eq!(
        resolve(&invalid_number, limits(), 0),
        Err(Error("INVALID_STRUCTURAL_NUMBER"))
    );
    invalid_number["schema"]["default"] = json!(1u64 << 53);
    assert_eq!(
        resolve(&invalid_number, limits(), 0),
        Err(Error("INVALID_STRUCTURAL_NUMBER"))
    );
    let invalid_limits = Limits {
        nodes: 0,
        ..limits()
    };
    assert_eq!(
        resolve(&invalid_number, invalid_limits, 0),
        Err(Error("INVALID_LIMITS"))
    );
}

#[test]
fn escaped_unicode_keys_presence_and_scalar_outputs_are_owned_only_after_admission() {
    let mut request = empty_request();
    request["schema"]["properties"] = json!({
        "a/b~\"λ":{"type":"string"}, "😀":{"type":"number"},
        "\u{e000}":{"type":["string","null"]}, "missing":{"type":"null"},
        "flag":{"type":"boolean"}, "integer":{"type":"number"}
    });
    request["invocation_overrides"] = json!(["/a~1b~0\"λ"]);
    values(
        &mut request,
        0,
        json!({"\u{e000}":{"tag":"null"},"flag":{"tag":"bool","value":true},"integer":{"tag":"int","decimal":"9007199254740991"}}),
    );
    values(
        &mut request,
        5,
        json!({"a/b~\"λ":{"tag":"text","value":"${secret:literal}\n😀"},"😀":{"tag":"f64","bits":"8000000000000000"}}),
    );
    // The float is initially forbidden at invocation, independent of encoding.
    rejects(&request, "FORBIDDEN_CONFIG_OVERRIDE");
    request["invocation_overrides"] = json!([""]);
    let result = parity(&request, limits(), 1024).unwrap();
    assert_eq!(
        result["leaves"]["/a~1b~0\"λ"]["origin"]["pointer"],
        "/invocation/a~1b~0\"λ"
    );
    assert_eq!(result["leaves"]["/\u{e000}"]["presence"], "DEFAULTED");
    assert_eq!(
        result["leaves"]["/missing"],
        json!({"presence":"ABSENT","origin":null})
    );
    assert_eq!(
        result["effective"]["entries"]["😀"],
        json!({"tag":"f64","bits":"8000000000000000"})
    );
    let first_fingerprint = result["fingerprint_id"].clone();
    request["layers"][5]["source_id"] = json!("different");
    assert_eq!(
        parity(&request, limits(), 1024).unwrap()["fingerprint_id"],
        first_fingerprint
    );
    request["schema"]["properties"]["😀"]["type"] = json!("integer");
    rejects(&request, "CONFIG_TYPE_MISMATCH");
}

#[test]
fn explicit_defaults_preserve_absence_null_activation_and_origin_precedence() {
    let mut request = empty_request();
    request["schema_defaults"] =
        json!({"layer":"component","source_id":"schema:one","pointer":"/schema"});
    request["schema"]["properties"] = json!({
        "nullable":{"type":["string","null"],"default":null},
        "missing":{"type":"null"},
        "count":{"type":"integer","default":7},
        "names":{"type":"array","items":{"type":"string","default":"not-created"},"default":[]},
        "options":{"type":["object","null"],"additionalProperties":false,"properties":{
            "left":{"type":"string","default":"child"},
            "right":{"type":"integer","default":9}
        }}
    });
    values(
        &mut request,
        0,
        json!({"count":{"tag":"int","decimal":"1"}}),
    );
    let absent = parity(&request, limits(), 1024).unwrap();
    assert_eq!(absent["effective"]["entries"]["count"]["decimal"], "7");
    assert_eq!(absent["leaves"]["/options"]["presence"], "ABSENT");
    assert_eq!(absent["leaves"]["/missing"]["presence"], "ABSENT");
    assert_eq!(
        absent["leaves"]["/nullable"]["value"],
        json!({"tag":"null"})
    );
    assert_eq!(
        absent["effective"]["entries"]["names"],
        json!({"tag":"list","items":[]})
    );
    request["schema"]["properties"]["options"]["default"] = json!({"left":"parent"});
    let active = parity(&request, limits(), 1024).unwrap();
    assert_eq!(
        active["leaves"]["/options/left"]["origin"]["pointer"],
        "/schema/properties/options/default/left"
    );
    assert_eq!(
        active["leaves"]["/options/right"]["origin"]["pointer"],
        "/schema/properties/options/properties/right/default"
    );
    values(
        &mut request,
        4,
        json!({"nullable":{"tag":"null"},"options":{"tag":"null"}}),
    );
    let replaced = parity(&request, limits(), 1024).unwrap();
    assert_eq!(replaced["leaves"]["/nullable"]["presence"], "EXPLICIT");
    assert!(replaced["leaves"].get("/options/left").is_none());
    assert_ne!(replaced["fingerprint_id"], active["fingerprint_id"]);
    request["schema"]["properties"]["count"]["default"] = json!("invalid even if overridden");
    rejects(&request, "CONFIG_TYPE_MISMATCH");
    request.as_object_mut().unwrap().remove("schema_defaults");
    rejects(&request, "UNSUPPORTED_CONFIG_SCHEMA");
}

#[test]
fn schema_restrictions_and_default_primitive_lowering_controls() {
    for keyword in ["default", "$ref", "minimum", "unknown"] {
        let mut request = empty_request();
        request["schema"][keyword] = json!({});
        rejects(&request, "UNSUPPORTED_CONFIG_SCHEMA");
    }
    for (schema, error) in [
        (
            json!({"type":"object","properties":{},"additionalProperties":true}),
            "UNSUPPORTED_CONFIG_SCHEMA",
        ),
        (
            json!({"type":"object","additionalProperties":false}),
            "INVALID_CONFIG_SCHEMA",
        ),
        (
            json!({"type":"string","properties":{}}),
            "INVALID_CONFIG_SCHEMA",
        ),
        (
            json!({"type":"string","items":{"type":"string"}}),
            "INVALID_CONFIG_SCHEMA",
        ),
        (json!({"type":"array"}), "INVALID_CONFIG_SCHEMA"),
        (
            json!({"type":"object","properties":{},"additionalProperties":false,"$schema":"not-supported"}),
            "UNSUPPORTED_CONFIG_SCHEMA",
        ),
    ] {
        let mut request = empty_request();
        request["schema"] = schema;
        rejects(&request, error);
    }
    let mut request = empty_request();
    request["schema_defaults"] = json!({"layer":"engine","source_id":"schema","pointer":""});
    request["schema"]["properties"] = json!({
        "negative":{"type":"integer","default":-9007199254740991_i64},
        "positive":{"type":"number","default":9007199254740991_i64},
        "flag":{"type":"boolean","default":false},
        "literal":{"type":"object","additionalProperties":false,"properties":{
            "tag":{"type":"string"},"value":{"type":"string"}
        },"default":{"tag":"text","value":"${parameter.x}"}}
    });
    let result = parity(&request, limits(), 1024).unwrap();
    assert_eq!(
        result["effective"]["entries"]["negative"]["decimal"],
        "-9007199254740991"
    );
    assert_eq!(
        result["effective"]["entries"]["positive"]["decimal"],
        "9007199254740991"
    );
    assert_eq!(
        result["effective"]["entries"]["flag"],
        json!({"tag":"bool","value":false})
    );
    assert_eq!(
        result["effective"]["entries"]["literal"]["entries"]["value"],
        json!({"tag":"text","value":"${parameter.x}"})
    );
    // Default-shaped data is never a D03 or reference shortcut.
    request["schema"]["properties"]["literal"]["default"]["unknown"] = json!(1);
    rejects(&request, "UNKNOWN_CONFIG_FIELD");
    request["schema_defaults"]["layer"] = json!("task");
    rejects(&request, "INVALID_SCHEMA_DEFAULT_ORIGIN");
}

#[test]
fn map_merge_required_fields_and_atomic_replacement_controls() {
    let mut request = empty_request();
    request["schema"]["properties"]["options"] = json!({"type":["object","null"],"properties":{
        "left":{"type":"string"}, "right":{"type":"integer"}
    },"additionalProperties":false,"required":["left","right"]});
    request["schema"]["required"] = json!(["options"]);
    values(
        &mut request,
        0,
        json!({"options":{"tag":"map","entries":{"left":{"tag":"text","value":"engine"}}}}),
    );
    values(
        &mut request,
        4,
        json!({"options":{"tag":"map","entries":{"right":{"tag":"int","decimal":"9"}}}}),
    );
    let merged = parity(&request, limits(), 1024).unwrap();
    assert_eq!(merged["leaves"]["/options/left"]["presence"], "DEFAULTED");
    assert_eq!(merged["leaves"]["/options/right"]["presence"], "EXPLICIT");
    values(
        &mut request,
        4,
        json!({"options":{"tag":"map","entries":{}}}),
    );
    rejects(&request, "MISSING_CONFIG_FIELD");
    values(&mut request, 0, merged["effective"]["entries"].clone());
    assert_eq!(
        parity(&request, limits(), 1024).unwrap()["effective"],
        merged["effective"]
    );
    values(&mut request, 4, json!({"options":{"tag":"null"}}));
    let replaced = parity(&request, limits(), 1024).unwrap();
    assert!(replaced["leaves"].get("/options/right").is_none());
    values(&mut request, 5, json!({"options":{"tag":"null"}}));
    rejects(&request, "FORBIDDEN_CONFIG_OVERRIDE");
    request["invocation_overrides"] = json!(["/options/right"]);
    rejects(&request, "FORBIDDEN_CONFIG_OVERRIDE");
}

#[test]
fn current_limits_and_large_schema_default_refusals_do_not_require_hydrating_inputs() {
    let request = fixture("layers");
    for current in [
        Limits {
            bytes: 1,
            ..limits()
        },
        Limits {
            nodes: 1,
            ..limits()
        },
        Limits {
            depth: 1,
            ..limits()
        },
        Limits {
            integer_digits: 1,
            ..limits()
        },
    ] {
        parity(&request, current, 1024).ok();
    }
    let mut request = empty_request();
    for index in 0..2000 {
        request["schema"]["properties"][format!("field{index:04}")] = json!({"type":"string"});
    }
    assert_eq!(
        parity(&request, limits(), 1024),
        Err(Error("RESOURCE_LIMIT"))
    );
    let mut request = empty_request();
    request["schema_defaults"] = json!({"layer":"engine","source_id":"schema","pointer":""});
    request["schema"]["properties"]["large"] = json!({
        "type":"array", "items":{"type":"integer"}, "default":vec![0; 2000]
    });
    assert_eq!(
        parity(&request, limits(), 1024),
        Err(Error("RESOURCE_LIMIT"))
    );
    // These are behavioral early work refusals, not allocator/M64 evidence.
}

#[test]
fn reserve_and_pointer_boundaries_are_unchanged() {
    let value = json!({"tag":"text","value":"λ"});
    let raw = identity::canonical(&value, limits()).unwrap();
    for read in [
        FieldRead::Value(&value),
        FieldRead::canonical(&raw, limits()).unwrap(),
    ] {
        let mut budget = Budget {
            limits: limits(),
            work: 1,
            bytes: raw.len(),
            schema_defaults: false,
        };
        assert_eq!(budget.reserve_read(read), Ok(()));
        assert_eq!(budget.bytes, 0);
        assert_eq!(budget.reserve_read(read), Err(Error("RESOURCE_LIMIT")));
        assert_eq!(budget.step(0), Ok(()));
        assert_eq!(budget.step(0), Err(Error("RESOURCE_LIMIT")));
        let small = Budget {
            limits: Limits {
                bytes: 5,
                ..limits()
            },
            work: 1,
            bytes: 5,
            schema_defaults: false,
        };
        assert_eq!(small.pointer("", "~/"), Ok("/~0~1".to_owned()));
        assert_eq!(small.pointer("/x", "~/"), Err(Error("RESOURCE_LIMIT")));
    }
}

#[test]
fn batched_check_selections_keep_lazy_errors_and_occurrence_debits() {
    let cases = [
        (
            json!({"type":"array"}),
            json!({"tag":"list","items":[]}),
            false,
            Ok(()),
            1,
        ),
        (
            json!({"type":"array"}),
            json!({"tag":"list","items":[{"tag":"int","decimal":"1"}]}),
            false,
            Err(Error("INVALID_CONFIG_SCHEMA")),
            1,
        ),
        (
            json!({"type":"object"}),
            json!({"tag":"map"}),
            false,
            Err(Error("INVALID_CONFIG_SCHEMA")),
            1,
        ),
        (
            json!({"type":"integer"}),
            json!({"tag":"other"}),
            false,
            Err(Error("UNSUPPORTED_CONFIG_VALUE")),
            1,
        ),
        (
            json!({"type":"object","properties":{},"required":["x"]}),
            json!({"tag":"map","entries":{}}),
            true,
            Err(Error("MISSING_CONFIG_FIELD")),
            0,
        ),
        (
            json!({"type":["unsupported",0]}),
            json!({"tag":"int","decimal":"1"}),
            false,
            Err(Error("INVALID_CONFIG_SCHEMA")),
            1,
        ),
    ];
    for (schema, instance, final_value, expected, remaining) in cases {
        let schema_raw = identity::canonical(&schema, limits()).unwrap();
        let instance_raw = identity::canonical(&instance, limits()).unwrap();
        for schema in [
            FieldRead::Value(&schema),
            FieldRead::canonical(&schema_raw, limits()).unwrap(),
        ] {
            for instance in [
                FieldRead::Value(&instance),
                FieldRead::canonical(&instance_raw, limits()).unwrap(),
            ] {
                let mut budget = Budget {
                    limits: limits(),
                    work: 2,
                    bytes: limits().bytes,
                    schema_defaults: false,
                };
                assert_eq!(
                    check(schema, instance, final_value, &mut budget, 0),
                    expected
                );
                assert_eq!(budget.work, remaining);
                assert_eq!(budget.bytes, limits().bytes);
                budget.work = 0;
                assert_eq!(
                    check(schema, instance, final_value, &mut budget, 0),
                    Err(Error("RESOURCE_LIMIT"))
                );
            }
        }
    }
}

#[test]
fn task_proof_views_preserve_recomputation_selection_and_error_priority() {
    use crate::task_config::{verify, verify_read};
    let request = fixture("defaults");
    let resolved = resolve(&request, limits(), 1024).unwrap();
    let payload = json!({"tasks":[{"path":"task","configuration":resolved["effective"]}]});
    let proofs = json!({"task":{"request":request,"resolution":resolved}});
    let compare = |payload: &Value, proofs: &Value, work: usize| {
        let payload_raw = identity::canonical(payload, limits()).unwrap();
        let proof_raw = identity::canonical(proofs, limits()).unwrap();
        let expected = verify(payload, proofs, limits(), work);
        for payload_read in [
            FieldRead::Value(payload),
            FieldRead::canonical(&payload_raw, limits()).unwrap(),
        ] {
            for proofs_read in [
                FieldRead::Value(proofs),
                FieldRead::canonical(&proof_raw, limits()).unwrap(),
            ] {
                assert_eq!(
                    verify_read(payload_read, proofs_read, limits(), work),
                    expected
                );
            }
        }
        expected
    };
    assert_eq!(compare(&payload, &proofs, 1024), Ok(()));
    assert_eq!(compare(&payload, &proofs, 0), Err(Error("RESOURCE_LIMIT")));
    let mut forged = proofs.clone();
    forged["task"]["resolution"] = Value::Null;
    assert_eq!(
        compare(&Value::Null, &forged, 1024),
        Err(Error("CONFIGURATION_BINDING_MISMATCH"))
    );
    assert_eq!(
        compare(&Value::Null, &proofs, 1024),
        Err(Error("INVALID_RECORD"))
    );
    assert_eq!(
        compare(&json!({"tasks":[]}), &proofs, 1024),
        Err(Error("CONFIG_TASK_NOT_FOUND"))
    );
    let duplicate = json!({"tasks":[payload["tasks"][0],payload["tasks"][0]]});
    assert_eq!(
        compare(&duplicate, &proofs, 1024),
        Err(Error("IDENTIFIER_COLLISION"))
    );
    let mut missing = payload.clone();
    missing["tasks"][0]
        .as_object_mut()
        .unwrap()
        .remove("configuration");
    assert_eq!(
        compare(&missing, &proofs, 1024),
        Err(Error("CONFIGURATION_BINDING_MISMATCH"))
    );
    missing["tasks"][0]["configuration"] = Value::Null;
    assert_eq!(
        compare(&missing, &proofs, 1024),
        Err(Error("CONFIGURATION_BINDING_MISMATCH"))
    );
    assert_eq!(compare(&Value::Null, &json!({}), 1), Ok(()));
    assert_eq!(
        compare(&Value::Null, &json!({}), 0),
        Err(Error("RESOURCE_LIMIT"))
    );
}
