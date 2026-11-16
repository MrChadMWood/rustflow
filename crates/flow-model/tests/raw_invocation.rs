use flow_model::{Error, Limits, identity, json, runtime_context, value, worker::Binding};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 4_194_304,
        depth: 64,
        nodes: 200_000,
        integer_digits: 4096,
    }
}

fn raw(value: &Value) -> Vec<u8> {
    identity::canonical(value, limits()).unwrap()
}

fn values() -> Vec<Value> {
    let mut values = vec![
        json!(null),
        json!(true),
        json!([]),
        json!({}),
        json!({"tag":"unknown"}),
        json!({"tag":"null"}),
        json!({"tag":"null","value":null}),
        json!({"tag":"bool","value":true}),
        json!({"tag":"bool","value":false}),
        json!({"tag":"text","value":"λ😀\0\n\\\""}),
        json!({"tag":"list","items":[]}),
        json!({"tag":"map","entries":{}}),
        json!({"tag":"list","items":[{"tag":"null"},{"tag":"text","value":"x"}]}),
        json!({"tag":"map","entries":{"😀":{"tag":"null"},"\u{e000}":{"tag":"bool","value":false}}}),
    ];
    for decimal in [
        "0", "1", "-1", "1234", "-1234", "", "-0", "00", "+1", "01", "-01", "1.0", "1e0", "１２",
    ] {
        values.push(json!({"tag":"int","decimal":decimal}));
    }
    for bits in [
        "0000000000000000",
        "8000000000000000",
        "3ff0000000000000",
        "7fefffffffffffff",
        "7ff0000000000000",
        "fff0000000000000",
        "7ff8000000000000",
        "7FF0000000000000",
        "0000",
        "g000000000000000",
    ] {
        values.push(json!({"tag":"f64","bits":bits}));
    }
    for bytes in [
        "", "AA", "AQ", "AAA", "AAE", "AAAA", "_-8", "_w", "A", "AB", "AAB", "AA=", "AA+", "AA/",
        "λ",
    ] {
        values.push(json!({"tag":"bytes","base64url":bytes}));
    }
    for (tag, field) in [
        ("bool", "value"),
        ("text", "value"),
        ("int", "decimal"),
        ("f64", "bits"),
        ("bytes", "base64url"),
        ("list", "items"),
        ("map", "entries"),
    ] {
        for item in [
            Value::Null,
            json!(0),
            json!(true),
            json!("x"),
            json!([]),
            json!({}),
        ] {
            let mut candidate = json!({"tag":tag});
            values.push(candidate.clone());
            candidate[field] = item;
            values.push(candidate.clone());
            candidate["extra"] = Value::Null;
            values.push(candidate);
        }
    }
    values
}

#[test]
fn tagged_raw_acceptance_matches_owned_closed_grammar_and_bounds() {
    let mut candidates = values();
    let mut nested = json!({"tag":"null"});
    let mut nested_map = nested.clone();
    for _ in 0..24 {
        nested = json!({"tag":"list","items":[nested]});
        candidates.push(nested.clone());
        nested_map = json!({"tag":"map","entries":{"λ":nested_map}});
        candidates.push(nested_map.clone());
    }
    candidates.push(json!({"tag":"list","items":vec![json!({"tag":"null"}); 1000]}));
    candidates.push(json!({"tag":"map","entries":(0..1000).map(|n| (n.to_string(), json!({"tag":"null"}))).collect::<serde_json::Map<_,_>>()}));
    for candidate in candidates {
        let bytes = raw(&candidate);
        let stats = json::inspect(&bytes, limits()).unwrap();
        for selected in [
            limits(),
            Limits {
                bytes: bytes.len(),
                ..limits()
            },
            Limits {
                bytes: bytes.len().saturating_sub(1).max(1),
                ..limits()
            },
            Limits {
                nodes: 1,
                ..limits()
            },
            Limits {
                nodes: 3,
                ..limits()
            },
            Limits {
                nodes: 3001,
                ..limits()
            },
            Limits {
                depth: 1,
                ..limits()
            },
            Limits {
                depth: 8,
                ..limits()
            },
            Limits {
                integer_digits: 1,
                ..limits()
            },
            Limits {
                integer_digits: 3,
                ..limits()
            },
            Limits {
                integer_digits: 4,
                ..limits()
            },
            Limits {
                bytes: bytes.len(),
                nodes: stats.nodes(),
                depth: stats.max_depth().max(1),
                ..limits()
            },
            Limits {
                nodes: stats.nodes().saturating_sub(1).max(1),
                ..limits()
            },
            Limits {
                depth: stats.max_depth().saturating_sub(1).max(1),
                ..limits()
            },
        ] {
            assert_eq!(
                value::validate_canonical(&bytes, selected).is_ok(),
                value::validate(&candidate, selected).is_ok(),
                "{selected:?} {candidate}"
            );
        }
    }
}

#[test]
fn tagged_byte_mutations_match_canonical_owned_oracle() {
    for candidate in values()
        .into_iter()
        .filter(|v| value::validate(v, limits()).is_ok())
    {
        let bytes = raw(&candidate);
        for index in 0..bytes.len() {
            let mut altered = bytes.clone();
            altered[index] = b' ';
            let accepted = json::parse(&altered, limits())
                .is_ok_and(|v| value::validate(&v, limits()).is_ok() && raw(&v) == altered);
            assert_eq!(
                value::validate_canonical(&altered, limits()).is_ok(),
                accepted
            );
        }
    }
    for selected in [
        Limits {
            nodes: 0,
            ..limits()
        },
        Limits {
            depth: 0,
            ..limits()
        },
        Limits {
            depth: 65,
            ..limits()
        },
        Limits {
            bytes: 0,
            ..limits()
        },
        Limits {
            integer_digits: 0,
            ..limits()
        },
    ] {
        assert!(value::validate_canonical(b"{\"tag\":\"null\"}", selected).is_err());
    }
}

#[test]
fn array_callbacks_require_complete_canonical_admission_and_preserve_failure() {
    for bytes in [
        b"[0,{\"a\":0,\"a\":1}]".as_slice(),
        b"[0,{\"z\":0,\"a\":1}]",
        b"[0,]",
        b"[0,1.0]",
        b"[0,\"\\u0061\"]",
        b"[0] ",
        b"{}",
    ] {
        let mut called = 0;
        assert!(
            json::visit_canonical_array_elements(bytes, limits(), &mut |_, _| {
                called += 1;
                Ok(())
            })
            .is_err()
        );
        assert_eq!(called, 0);
    }
    for selected in [
        Limits {
            nodes: 2,
            ..limits()
        },
        Limits {
            depth: 1,
            ..limits()
        },
        Limits {
            bytes: 5,
            ..limits()
        },
    ] {
        let mut called = false;
        assert!(
            json::visit_canonical_array_elements(b"[0,[1]]", selected, &mut |_, _| {
                called = true;
                Ok(())
            })
            .is_err()
        );
        assert!(!called);
    }
    let bytes = "[null,{\"λ\":[0]},true,[]]".as_bytes();
    let mut selected = Vec::new();
    json::visit_canonical_array_elements(bytes, limits(), &mut |index, range| {
        selected.push((index, &bytes[range]));
        Ok(())
    })
    .unwrap();
    assert_eq!(
        selected,
        vec![
            (0, b"null".as_slice()),
            (1, "{\"λ\":[0]}".as_bytes()),
            (2, b"true"),
            (3, b"[]")
        ]
    );
    let mut called = Vec::new();
    assert_eq!(
        json::visit_canonical_array_elements(bytes, limits(), &mut |index, _| {
            called.push(index);
            if index == 1 {
                Err(Error("CALLBACK_FAILURE"))
            } else {
                Ok(())
            }
        }),
        Err(Error("CALLBACK_FAILURE"))
    );
    assert_eq!(called, [0, 1]);
    json::visit_canonical_array_elements(b"[]", limits(), &mut |_, _| panic!("empty array"))
        .unwrap();
}

fn binding() -> Binding {
    let event = |domain| format!("{domain}:r128:{}", "1".repeat(32));
    Binding {
        channel_id: event("channel"),
        incarnation: event("incarnation"),
        owner_generation: 7,
        run_id: event("run"),
        attempt_id: event("attempt"),
        segment_id: event("segment"),
        task_path: "group/task".into(),
    }
}

fn metadata(bound: &Binding, configuration: &Value) -> Value {
    let binding = json!({"channel_id":bound.channel_id,"incarnation":bound.incarnation,"owner_generation":"7","run_id":bound.run_id,"attempt_id":bound.attempt_id,"segment_id":bound.segment_id,"task_path":bound.task_path});
    runtime_context::manual(&binding, configuration, limits()).unwrap()
}

fn assert_metadata_parity(
    bound: &Binding,
    configuration: &Value,
    candidate: &Value,
    selected: Limits,
) {
    let candidate_raw = raw(candidate);
    let configuration_raw = raw(configuration);
    let old =
        runtime_context::verify_invocation_metadata(bound, configuration, candidate, selected);
    let new = runtime_context::verify_invocation_metadata_canonical(
        bound,
        &configuration_raw,
        &candidate_raw,
        selected,
    );
    assert_eq!(new.is_ok(), old.is_ok(), "{selected:?} {candidate}");
    if let (Ok(new), Ok(old)) = (new, old) {
        assert_eq!(new.map(|bytes| bytes.to_vec()), old.map(raw));
        if let Some(key) = new {
            assert!(key.as_ptr() >= candidate_raw.as_ptr());
            assert!(key.as_ptr_range().end <= candidate_raw.as_ptr_range().end);
        }
    }
}

#[test]
fn raw_metadata_matches_owned_presence_fields_bound_text_and_untyped_key() {
    let bound = binding();
    let configuration = json!({"tag":"map","entries":{"x":{"tag":"int","decimal":"-123"}}});
    let candidate = metadata(&bound, &configuration);
    let mut candidates = vec![candidate.clone(), Value::Null, json!({})];
    for name in candidate.as_object().unwrap().keys() {
        let mut missing = candidate.clone();
        missing.as_object_mut().unwrap().remove(name);
        candidates.push(missing);
        for replacement in [
            Value::Null,
            json!({}),
            json!({"presence":"PRESENT"}),
            json!({"presence":"PRESENT","value":null}),
            json!({"presence":"ABSENT","value":null}),
            json!({"presence":"ABSENT"}),
            json!({"presence":null}),
            json!({"presence":"PRESENT","value":{"tag":"text","value":"wrong"}}),
        ] {
            let mut changed = candidate.clone();
            changed[name] = replacement;
            candidates.push(changed);
        }
    }
    for name in [
        "run_id",
        "attempt_id",
        "segment_id",
        "task_path",
        "invocation_kind",
    ] {
        for replacement in [
            Value::Null,
            json!(true),
            json!({"tag":"text"}),
            json!({"tag":"text","value":null}),
            json!({"tag":"text","value":"MANUAL","extra":null}),
            json!({"tag":"bool","value":true}),
        ] {
            let mut changed = candidate.clone();
            changed[name]["value"] = replacement;
            candidates.push(changed);
        }
    }
    let mut extra = candidate.clone();
    extra["extra"] = Value::Null;
    candidates.push(extra);
    for key in [
        Value::Null,
        json!(false),
        json!("anything"),
        json!([{}, 1]),
        json!({"tag":"not-a-partition","extra":[null]}),
    ] {
        let mut changed = candidate.clone();
        changed["partition_key"] = json!({"presence":"PRESENT","value":key});
        assert!(
            runtime_context::verify_invocation_metadata(&bound, &configuration, &changed, limits())
                .unwrap()
                .is_some()
        );
        candidates.push(changed);
    }
    for changed in candidates {
        for selected in [
            limits(),
            Limits {
                nodes: 10,
                ..limits()
            },
            Limits {
                depth: 3,
                ..limits()
            },
            Limits {
                integer_digits: 2,
                ..limits()
            },
        ] {
            assert_metadata_parity(&bound, &configuration, &changed, selected);
        }
    }
    for configuration in values() {
        assert_metadata_parity(&bound, &configuration, &candidate, limits());
        if value::validate(&configuration, limits()).is_ok() {
            let matching = metadata(&bound, &configuration);
            let bytes = raw(&matching);
            let stats = json::inspect(&bytes, limits()).unwrap();
            for selected in [
                limits(),
                Limits {
                    bytes: bytes.len(),
                    nodes: stats.nodes(),
                    depth: stats.max_depth(),
                    ..limits()
                },
                Limits {
                    bytes: bytes.len() - 1,
                    ..limits()
                },
                Limits {
                    nodes: stats.nodes() - 1,
                    ..limits()
                },
                Limits {
                    depth: stats.max_depth() - 1,
                    ..limits()
                },
            ] {
                assert_metadata_parity(&bound, &configuration, &matching, selected);
            }
        }
    }
    let mut invalid_bound = bound.clone();
    invalid_bound.run_id = "invalid".into();
    assert_eq!(
        runtime_context::verify_invocation_metadata_canonical(
            &invalid_bound,
            b"bad",
            b"bad",
            limits()
        ),
        Err(Error("INVALID_CHANNEL_BINDING"))
    );
}

#[test]
fn raw_metadata_rejects_large_untagged_configuration_and_late_encoding_errors() {
    let bound = binding();
    let configuration = json!({"tag":"null"});
    let mut candidate = metadata(&bound, &configuration);
    let invalid = json!({"tag":"list","items":vec![json!({"":0}); 20_000]});
    candidate["configuration"]["value"] = invalid.clone();
    assert_metadata_parity(&bound, &configuration, &candidate, limits());
    assert_metadata_parity(&bound, &invalid, &candidate, limits());
    assert!(value::validate_canonical(&raw(&invalid), limits()).is_err());
    let candidate = raw(&metadata(&bound, &configuration));
    let configuration = raw(&configuration);
    for suffix in [b" ".as_slice(), b"true", b"{"] {
        let mut bad = candidate.clone();
        bad.extend_from_slice(suffix);
        assert!(
            runtime_context::verify_invocation_metadata_canonical(
                &bound,
                &configuration,
                &bad,
                limits()
            )
            .is_err()
        );
    }
    let mut duplicate = candidate;
    duplicate.pop();
    duplicate.extend_from_slice(b",\"task_path\":null}");
    assert!(
        runtime_context::verify_invocation_metadata_canonical(
            &bound,
            &configuration,
            &duplicate,
            limits()
        )
        .is_err()
    );
}
