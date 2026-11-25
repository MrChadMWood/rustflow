use flow_model::{Error, Limits, definition, identity, json, value};
use serde_json::{Value, json as object};

const LIMITS: Limits = Limits {
    bytes: 1_048_576,
    depth: 64,
    nodes: 10_000,
    integer_digits: 4096,
};

#[test]
fn public_canonical_measurement_reports_validated_size_and_linear_work() {
    fn work(value: &Value) -> usize {
        1 + match value {
            Value::String(text) => text.len(),
            Value::Array(items) => items.iter().map(work).sum(),
            Value::Object(fields) => fields
                .iter()
                .map(|(key, child)| 1 + key.len() + work(child))
                .sum(),
            _ => 0,
        }
    }
    let corpus: Value =
        serde_json::from_str(include_str!("../../../contracts/identity-vectors.json")).unwrap();
    let mut values: Vec<_> = corpus["vectors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["input"].clone())
        .collect();
    values.extend([
        Value::Null,
        object!(true),
        object!(-17),
        object!([]),
        object!({"λ": ["😀\n", {"é": "e\u{301}"}]} ),
    ]);
    for value in values {
        let measured: identity::CanonicalMeasurement =
            identity::canonical_measure(&value, LIMITS).unwrap();
        assert_eq!(
            measured.bytes(),
            identity::canonical(&value, LIMITS).unwrap().len()
        );
        assert_eq!(measured.work_units(), work(&value));
        assert!(measured.work_units() <= measured.bytes());
    }
}

#[test]
fn independent_retained_golden_corpus() {
    let corpus: Value =
        serde_json::from_str(include_str!("../../../contracts/identity-vectors.json")).unwrap();
    for vector in corpus["vectors"].as_array().unwrap() {
        let payload = &vector["input"];
        let domain = vector["domain"].as_str().unwrap();
        assert_eq!(
            identity::hex(&identity::canonical(payload, LIMITS).unwrap()),
            vector["canonical_utf8_hex"]
        );
        assert_eq!(
            identity::content_id(domain, payload, LIMITS).unwrap(),
            vector["content_id"]
        );
        let encoded = identity::CanonicalValue::new(payload, LIMITS).unwrap();
        assert_eq!(
            identity::canonical_matches(payload, encoded.as_bytes(), LIMITS),
            Ok(true)
        );
        assert_eq!(
            identity::canonical_size(payload, LIMITS),
            Ok(encoded.as_bytes().len())
        );
        assert_eq!(
            identity::hex(encoded.as_bytes()),
            vector["canonical_utf8_hex"]
        );
        assert_eq!(encoded.content_id(domain).unwrap(), vector["content_id"]);
        if let Some(fields) = payload.as_object() {
            let fields: Vec<_> = fields
                .iter()
                .map(|(key, value)| (key.as_str(), value))
                .collect();
            let borrowed = identity::CanonicalValue::from_object(&fields, LIMITS).unwrap();
            assert_eq!(borrowed.as_bytes(), encoded.as_bytes());
            assert_eq!(borrowed.content_id(domain).unwrap(), vector["content_id"]);
        }
    }
}

#[test]
fn canonical_comparison_preserves_complete_encoder_errors_after_mismatch() {
    let values = [
        Value::Null,
        object!([]),
        object!({}),
        object!({"\u{e000}": [null, {"\u{10000}": "é\n"}], "\u{10000}": -17}),
        object!([true, {"late": 1.5}]),
        object!({"a": "valid prefix", "z": 9007199254740992_u64}),
    ];
    for value in values {
        let mut candidates = vec![Vec::new(), b"not JSON".to_vec(), vec![0; 100]];
        if let Ok(bytes) = identity::canonical(&value, LIMITS) {
            candidates.push(bytes.clone());
            candidates.push(bytes[..bytes.len() - 1].to_vec());
            let mut extended = bytes.clone();
            extended.push(b' ');
            candidates.push(extended);
            let mut changed = bytes;
            changed[0] ^= 1;
            candidates.push(changed);
        }
        for expected in candidates {
            for bytes in [0, 1, 8, 32, 128] {
                for nodes in [0, 1, 2, 8, 32] {
                    for depth in [0, 1, 2, 64, 65] {
                        let limits = Limits {
                            bytes,
                            nodes,
                            depth,
                            ..LIMITS
                        };
                        assert_eq!(
                            identity::canonical_matches(&value, &expected, limits),
                            identity::canonical(&value, limits).map(|actual| actual == expected),
                            "value: {value:?}, expected: {expected:?}, limits: {limits:?}"
                        );
                    }
                }
            }
            assert_eq!(
                identity::canonical_matches(
                    &value,
                    &expected,
                    Limits {
                        integer_digits: 0,
                        ..LIMITS
                    }
                ),
                identity::canonical(
                    &value,
                    Limits {
                        integer_digits: 0,
                        ..LIMITS
                    }
                )
                .map(|actual| actual == expected)
            );
        }
    }
}

#[test]
fn canonical_size_matches_materialized_encoding_and_error_order() {
    let mut corpus = vec![
        Value::Null,
        object!(false),
        object!(true),
        object!([]),
        object!({}),
        object!(""),
        object!("\"\\\n\r\t\u{0000}\u{001f}é😀e\u{301}"),
        object!(0),
        object!(-17),
        object!(9007199254740991_u64),
        object!(-9007199254740991_i64),
        object!(9007199254740992_u64),
        object!(-9007199254740992_i64),
        object!(u64::MAX),
        object!(i64::MIN),
        object!(1.5),
        object!(1.0),
        object!(-0.0),
        object!({"\u{e000}": [null, {"\u{10000}": "é"}], "\u{10000}": -17}),
    ];
    // Deterministic nested mutations exercise both UTF-16 ordering and errors
    // encountered after punctuation, keys and earlier valid members are written.
    for index in 0..16 {
        let mut value = object!({"a": [null, true, index], "z": {"é": "\\\n"}});
        value["z"]["é"] = corpus[index].clone();
        corpus.push(value);
    }
    for value in corpus {
        assert_eq!(
            identity::canonical_size(&value, LIMITS),
            identity::canonical(&value, LIMITS).map(|bytes| bytes.len()),
            "value: {value:?}"
        );
        for bytes in 0..=80 {
            for nodes in 0..=10 {
                for depth in 0..=4 {
                    let limits = Limits {
                        bytes,
                        nodes,
                        depth,
                        ..LIMITS
                    };
                    assert_eq!(
                        identity::canonical_size(&value, limits),
                        identity::canonical(&value, limits).map(|bytes| bytes.len()),
                        "value: {value:?}, limits: {limits:?}"
                    );
                }
            }
        }
        for limits in [
            Limits {
                integer_digits: 0,
                ..LIMITS
            },
            Limits {
                depth: 65,
                ..LIMITS
            },
            Limits {
                bytes: 0,
                depth: 65,
                ..LIMITS
            },
        ] {
            assert_eq!(
                identity::canonical_size(&value, limits),
                identity::canonical(&value, limits).map(|bytes| bytes.len())
            );
        }
    }
    let value = object!({"n": [null, "\\\"\n"]});
    let bytes = identity::canonical(&value, LIMITS).unwrap().len();
    let exact = Limits {
        bytes,
        nodes: 4,
        depth: 2,
        ..LIMITS
    };
    assert_eq!(identity::canonical_size(&value, exact), Ok(bytes));
    for short in [
        Limits {
            bytes: bytes - 1,
            ..exact
        },
        Limits { nodes: 3, ..exact },
        Limits { depth: 1, ..exact },
    ] {
        assert_eq!(
            identity::canonical_size(&value, short),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            identity::canonical_size(&value, short),
            identity::canonical(&value, short).map(|bytes| bytes.len())
        );
    }
}

#[test]
fn canonical_size_replays_original_utf16_and_array_error_order() {
    // UTF-8 map iteration visits E000 first, whereas the original UTF-16 sort
    // visits 10000 first. A fast string/quota refusal must not hide its number.
    let value = object!({"\u{e000}": "long text".repeat(1024), "\u{10000}": 1.5});
    for (value, bytes) in [(value, 32), (object!([1.5]), 1)] {
        let limits = Limits { bytes, ..LIMITS };
        assert_eq!(
            identity::canonical(&value, limits),
            Err(Error("INVALID_STRUCTURAL_NUMBER"))
        );
        assert_eq!(
            identity::canonical_size(&value, limits),
            Err(Error("INVALID_STRUCTURAL_NUMBER"))
        );
    }
}

#[test]
fn canonical_size_long_text_and_keys_keep_exact_and_short_quotas() {
    for text in [
        "ordinary ASCII".repeat(4096),
        "é😀e\u{301}".repeat(4096),
        "\"\\\n\r\t\u{0000}\u{001f}".repeat(4096),
    ] {
        for value in [object!(&text), object!({text.clone(): [text.clone()]})] {
            let bytes = identity::canonical(&value, LIMITS).unwrap().len();
            for quota in [1, 8, text.len(), bytes - 1, bytes, bytes + 1] {
                let limits = Limits {
                    bytes: quota,
                    ..LIMITS
                };
                assert_eq!(
                    identity::canonical_size(&value, limits),
                    identity::canonical(&value, limits).map(|bytes| bytes.len()),
                    "text length {}, quota {quota}",
                    text.len()
                );
            }
        }
    }
}

#[test]
fn canonical_value_keeps_exact_structural_limits_and_domain_separation() {
    let mut payload = object!({"n":[null,"\\\"\n"]});
    let bytes = identity::canonical(&payload, LIMITS).unwrap();
    let limits = Limits {
        bytes: bytes.len(),
        nodes: 4,
        depth: 2,
        ..LIMITS
    };
    let encoded = identity::CanonicalValue::new(&payload, limits).unwrap();
    assert_eq!(encoded.as_bytes(), bytes);
    let id = identity::content_id("result", &payload, limits).unwrap();
    assert_eq!(encoded.content_id("result").unwrap(), id);
    assert_ne!(encoded.content_id("definition").unwrap(), id);
    assert_eq!(
        encoded.content_id("unregistered"),
        Err(Error("UNKNOWN_IDENTITY_DOMAIN"))
    );
    for bounded in [
        Limits {
            bytes: bytes.len() - 1,
            ..limits
        },
        Limits { nodes: 3, ..limits },
        Limits { depth: 1, ..limits },
    ] {
        assert_eq!(
            identity::CanonicalValue::new(&payload, bounded).map(|_| ()),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
    // It is an owned encoding snapshot, not an authority over a mutable Value.
    payload["n"] = true.into();
    assert_eq!(encoded.content_id("result").unwrap(), id);
    assert_eq!(encoded.as_bytes(), bytes);
    for invalid in [object!(1.5), object!(9007199254740992_u64)] {
        assert_eq!(
            identity::CanonicalValue::new(&invalid, LIMITS).map(|_| ()),
            Err(Error("INVALID_STRUCTURAL_NUMBER"))
        );
    }
}

#[test]
fn domains_match_imported_contract() {
    let domains: Value =
        serde_json::from_str(include_str!("../../../schemas/record-domains.json")).unwrap();
    assert_eq!(
        object!(identity::CONTENT_DOMAINS),
        domains["content_domains"]
    );
    assert_eq!(object!(identity::EVENT_DOMAINS), domains["event_domains"]);
    assert_eq!(
        identity::content_id("unregistered", &Value::Null, LIMITS),
        Err(Error("UNKNOWN_IDENTITY_DOMAIN"))
    );
    assert_eq!(
        identity::content_id("unregistered", &object!(1.5), Limits { bytes: 0, ..LIMITS }),
        Err(Error("UNKNOWN_IDENTITY_DOMAIN"))
    );
}

#[test]
fn borrowed_object_encoding_matches_owned_bytes_limits_and_rejects_duplicate_names() {
    let mut value = object!({"n":[null,"\\\"\n"],"\u{10000}":true,"\u{e000}":-17});
    let expected = identity::canonical(&value, LIMITS).unwrap();
    let fields: Vec<_> = value
        .as_object()
        .unwrap()
        .iter()
        .rev()
        .map(|(name, value)| (name.as_str(), value))
        .collect();
    let limits = Limits {
        bytes: expected.len(),
        nodes: 6,
        depth: 2,
        ..LIMITS
    };
    let encoded = identity::CanonicalValue::from_object(&fields, limits).unwrap();
    assert_eq!(encoded.as_bytes(), expected);
    for short in [
        Limits {
            bytes: expected.len() - 1,
            ..limits
        },
        Limits { nodes: 5, ..limits },
        Limits { depth: 1, ..limits },
    ] {
        assert_eq!(
            identity::CanonicalValue::from_object(&fields, short).map(drop),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
    assert_eq!(
        identity::CanonicalValue::from_object(&[("n", &value["n"]), ("n", &Value::Null)], LIMITS)
            .map(drop),
        Err(Error("INVALID_CANONICAL_OBJECT"))
    );
    assert_eq!(
        identity::CanonicalValue::from_object(&[("x", &object!(1.5))], LIMITS).map(drop),
        Err(Error("INVALID_STRUCTURAL_NUMBER"))
    );
    drop(fields);
    value["n"] = Value::Null;
    assert_eq!(encoded.as_bytes(), expected);
}

#[test]
fn full_result_hash_excludes_own_id_and_includes_codec() {
    let record: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/contracts/result-record.valid.json"
    ))
    .unwrap();
    assert_eq!(
        identity::content_id("result", &record["payload"], LIMITS).unwrap(),
        record["record_id"]
    );
    let mut changed = record["payload"].clone();
    changed["codec_version"] = Value::String("2".into());
    assert_ne!(
        identity::content_id("result", &changed, LIMITS).unwrap(),
        record["record_id"]
    );
}

#[test]
fn scalar_and_container_budgets_are_inclusive() {
    let limits = Limits {
        bytes: 2,
        nodes: 1,
        ..LIMITS
    };
    assert_eq!(json::parse(b"[]", limits).unwrap(), object!([]));
    assert_eq!(identity::canonical(&object!([]), limits).unwrap(), b"[]");
    assert_eq!(json::parse(b"[0]", limits), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(
        json::parse(b"[0]", Limits { bytes: 3, ..limits }),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        json::parse(
            b"[0]",
            Limits {
                bytes: 3,
                nodes: 2,
                ..limits
            }
        )
        .unwrap(),
        object!([0])
    );
    assert_eq!(
        identity::canonical(&object!("\n"), Limits { bytes: 3, ..LIMITS }),
        Err(Error("RESOURCE_LIMIT"))
    );
}

#[test]
fn coercions_duplicates_and_trailing_data_reject() {
    for raw in [
        b"1.0".as_slice(),
        b"9007199254740992",
        b"-9007199254740992",
        b"-0",
        b"true false",
        b"{\"a\":0,\"a\":1}",
        b"\"\\ud800\"",
    ] {
        assert!(json::parse(raw, LIMITS).is_err(), "{raw:?}");
    }
}

#[test]
fn typed_maps_preserve_data_text_and_reject_coercion() {
    let composed = object!({"tag":"text", "value":"é"});
    let decomposed = object!({"tag":"text", "value":"e\u{301}"});
    assert_ne!(
        identity::content_id("result", &composed, LIMITS).unwrap(),
        identity::content_id("result", &decomposed, LIMITS).unwrap()
    );
    assert!(value::validate(&object!({"tag":"int", "decimal":"1e2"}), LIMITS).is_err());
    assert!(value::validate(&object!({"tag":"f64", "bits":"7ff8000000000000"}), LIMITS).is_err());
    assert!(
        value::validate(
            &object!({"tag":"map", "entries":{"é": composed, "e\u{301}":decomposed}}),
            LIMITS
        )
        .is_ok()
    );
}

#[test]
fn malformed_nested_definition_cannot_hide_behind_a_digest() {
    let record = object!({"schema_version":1, "record_type":"definition", "record_id":format!("definition:sha256:{}", "0".repeat(64)),
        "payload":{"dag_id":"test", "tasks":[{"path":"x", "unexpected":true}], "edges":[],
        "component_lock_ids":[], "construction_observation_ids":[], "parameters":{"tag":"null"},
        "schedule_id":null, "partition_policy_ids":[], "required_outputs":[], "operational_policy_id":format!("policy:sha256:{}", "1".repeat(64))}});
    assert!(definition::validate(&record, LIMITS).is_err());
}
