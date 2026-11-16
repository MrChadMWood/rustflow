use flow_model::{
    Error, Limits, identity, json,
    task_context::{self, RunIntentRead},
};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 1_048_576,
        nodes: 200_000,
        depth: 64,
        integer_digits: 4096,
    }
}

fn event(domain: &str) -> String {
    format!("{domain}:r128:{}", "a".repeat(32))
}
fn content(domain: &str) -> String {
    format!("{domain}:sha256:{}", "b".repeat(64))
}
fn command() -> Value {
    json!({"schema_version":1,"command_id":event("command"),"workspace":event("workspace"),
        "operation":"run","profile_id":content("profile"),"trust_grants":[],
        "expected_incarnation":event("incarnation"),"arguments":{
            "construction_id":event("command"),"construction_request_digest":format!("sha256:{}", "c".repeat(64)),
            "task_path":"λ/é/😀"}})
}
fn result() -> Value {
    json!({"producer_command_id":event("command"),"output_name":"e\u{301}","result_id":content("result")})
}
fn collection() -> Value {
    json!({"kind":"WORKFLOW_EXPANSION_COLLECTION:1","producer_command_id":event("command"),
        "output_name":"é","seal_id":content("expansion"),"family_sequence":"1",
        "family_digest":format!("sha256:{}", "d".repeat(64))})
}
fn partition() -> Value {
    json!({"space_revision_id":content("partition_space"),"member_index":0,
        "time_axis_binding_id":content("partition_time_axis")})
}
fn parity(value: &Value, limits: Limits) {
    // Canonicalize with generous limits so reduced-limit cases reach both APIs.
    let raw = identity::canonical(value, self::limits()).unwrap();
    let expected = task_context::validate_run_intent(value, limits).is_ok();
    let actual = RunIntentRead::parse(&raw, limits);
    assert_eq!(actual.is_ok(), expected, "{value} {limits:?}");
    if let Ok(read) = actual {
        assert_eq!(read.raw(), raw);
        assert_eq!(read.command_id(), value["command_id"].as_str().unwrap());
    }
}

fn variants() -> Vec<Value> {
    let base = command();
    let mut full = base.clone();
    full["arguments"]["workflow_id"] = event("command").into();
    full["arguments"]["input_results"] = json!({"e\u{301}":result()});
    full["arguments"]["input_collections"] = json!({"items":collection()});
    full["arguments"]["partition"] = partition();
    let mut cleanup = base.clone();
    cleanup["arguments"]["cleanup_scope_id"] = content("contract").into();
    let mut timeless = full.clone();
    timeless["arguments"]["partition"]
        .as_object_mut()
        .unwrap()
        .remove("time_axis_binding_id");
    vec![base, full, cleanup, timeless]
}

#[test]
fn raw_run_intent_matches_valid_variants_and_presence_type_mutations() {
    let mutations = [
        Value::Null,
        json!(true),
        json!(false),
        json!(0),
        json!(-1),
        json!(""),
        json!([]),
        json!({}),
        json!([{"":0}]),
        json!({"nested":[{"":0}]}),
    ];
    for original in variants() {
        assert!(task_context::validate_run_intent(&original, limits()).is_ok());
        parity(&original, limits());
        let mut paths: Vec<String> = original
            .as_object()
            .unwrap()
            .keys()
            .map(|k| format!("/{k}"))
            .collect();
        for key in original["arguments"].as_object().unwrap().keys() {
            paths.push(format!("/arguments/{key}"));
        }
        for (key, nested) in original["arguments"].as_object().unwrap() {
            if let Some(fields) = nested.as_object() {
                for (name, reference) in fields {
                    let path = format!("/arguments/{key}/{name}");
                    paths.push(path.clone());
                    if let Some(fields) = reference.as_object() {
                        paths.extend(fields.keys().map(|field| format!("{path}/{field}")));
                    }
                }
            }
        }
        for path in paths {
            for mutation in &mutations {
                let mut changed = original.clone();
                *changed.pointer_mut(&path).unwrap() = mutation.clone();
                parity(&changed, limits());
            }
            let (parent, name) = path.rsplit_once('/').unwrap();
            let mut changed = original.clone();
            changed
                .pointer_mut(parent)
                .unwrap()
                .as_object_mut()
                .unwrap()
                .remove(name);
            parity(&changed, limits());
        }
        for parent in [
            "",
            "/arguments",
            "/arguments/input_results/é",
            "/arguments/input_collections/items",
            "/arguments/partition",
        ] {
            let mut changed = original.clone();
            if let Some(fields) = changed.pointer_mut(parent).and_then(Value::as_object_mut) {
                fields.insert("unknown".into(), json!([{"":0}]));
                parity(&changed, limits());
            }
        }
    }
}

#[test]
fn raw_run_intent_preserves_normalization_numeric_and_scope_quirks() {
    let original = variants()[1].clone();
    for name in [
        "é", "e\u{301}", "😀", "", ".", "..", "a/b", "a\\b", "a\n", "\u{0344}",
    ] {
        for path in [
            "/arguments/task_path",
            "/arguments/input_results/é/output_name",
            "/arguments/input_collections/items/output_name",
        ] {
            let mut changed = original.clone();
            *changed.pointer_mut(path).unwrap() = name.into();
            parity(&changed, limits());
        }
        for field in ["input_results", "input_collections"] {
            let mut changed = original.clone();
            changed["arguments"][field] =
                json!({name: if field == "input_results" {result()} else {collection()}});
            parity(&changed, limits());
        }
    }
    for sequence in [
        "0",
        "00",
        "01",
        "+1",
        "-1",
        "1",
        "9223372036854775807",
        "9223372036854775808",
        "18446744073709551616",
    ] {
        let mut changed = original.clone();
        changed["arguments"]["input_collections"]["items"]["family_sequence"] = sequence.into();
        parity(&changed, limits());
    }
    for member in [0, 1, 9_007_199_254_740_991u64] {
        let mut changed = original.clone();
        changed["arguments"]["partition"]["member_index"] = member.into();
        parity(&changed, limits());
    }
    let mut collision = original.clone();
    collision["arguments"]["input_results"]["items"] = result();
    parity(&collision, limits());
    for field in ["workflow_id", "partition"] {
        let mut changed = original.clone();
        changed["arguments"].as_object_mut().unwrap().remove(field);
        parity(&changed, limits());
    }
    let mut changed = original;
    changed["arguments"]["cleanup_scope_id"] = content("contract").into();
    parity(&changed, limits());
}

#[test]
fn raw_run_intent_matches_limits_and_rejects_noncanonical_bytes() {
    for value in variants() {
        let raw = identity::canonical(&value, limits()).unwrap();
        for nodes in [1, 10, 30, 40, 60, 200_000] {
            for depth in [1, 2, 3, 4, 5, 64] {
                for bytes in [1, raw.len() - 1, raw.len(), raw.len() + 1] {
                    parity(
                        &value,
                        Limits {
                            bytes,
                            nodes,
                            depth,
                            ..limits()
                        },
                    );
                }
            }
        }
        for invalid in [
            format!(" {}", String::from_utf8_lossy(&raw)),
            format!("{} ", String::from_utf8_lossy(&raw)),
            serde_json::to_string_pretty(&value).unwrap(),
        ] {
            assert!(RunIntentRead::parse(invalid.as_bytes(), limits()).is_err());
        }
    }
    for invalid in [
        Limits {
            bytes: 0,
            ..limits()
        },
        Limits {
            nodes: 0,
            ..limits()
        },
        Limits {
            depth: 0,
            ..limits()
        },
        Limits {
            integer_digits: 0,
            ..limits()
        },
    ] {
        parity(&command(), invalid);
    }
}

#[test]
fn raw_run_intent_screens_wide_known_invalid_fields_without_tree_parse() {
    let wide = format!("[{}]", vec!["{\"\":0}"; 99_900].join(","));
    for path in [
        "/trust_grants",
        "/arguments/input_results",
        "/arguments/input_collections",
        "/arguments/partition",
        "/arguments/input_results/é/output_name",
        "/arguments/input_results/é/result_id",
        "/arguments/input_collections/items/output_name",
        "/arguments/input_collections/items/family_sequence",
        "/arguments/partition/member_index",
        "/arguments/partition/time_axis_binding_id",
    ] {
        let mut value = variants()[1].clone();
        *value.pointer_mut(path).unwrap() = "WIDE_PLACEHOLDER".into();
        let raw = String::from_utf8(identity::canonical(&value, limits()).unwrap())
            .unwrap()
            .replace("\"WIDE_PLACEHOLDER\"", &wide);
        assert!(RunIntentRead::parse(raw.as_bytes(), limits()).is_err());
        let parsed = json::parse(raw.as_bytes(), limits()).unwrap();
        assert!(task_context::validate_run_intent(&parsed, limits()).is_err());
    }
}

#[test]
fn dynamic_members_validate_complete_input_before_callbacks() {
    for invalid in [
        b"{\"a\":0,\"z\":[}".as_slice(),
        b"{\"a\":0} ",
        b"{\"a\":0,\"a\":1}",
    ] {
        let mut calls = 0;
        assert!(
            json::visit_canonical_object_members(invalid, limits(), &mut |_, _| {
                calls += 1;
                Err(Error("CALLBACK"))
            })
            .is_err()
        );
        assert_eq!(calls, 0);
    }
    let raw = "{\"a\":{\"nested\":[0]},\"λ\":\"😀\"}".as_bytes();
    let mut selected = Vec::new();
    json::visit_canonical_object_members(raw, limits(), &mut |name, range| {
        selected.push((name.to_owned(), raw[range].to_vec()));
        Ok(())
    })
    .unwrap();
    assert_eq!(
        selected,
        vec![
            ("a".into(), b"{\"nested\":[0]}".to_vec()),
            ("λ".into(), "\"😀\"".as_bytes().to_vec())
        ]
    );
    let mut calls = 0;
    assert_eq!(
        json::visit_canonical_object_members(raw, limits(), &mut |_, _| {
            calls += 1;
            Err(Error("CALLBACK"))
        }),
        Err(Error("CALLBACK"))
    );
    assert_eq!(calls, 1);
    let mut calls = 0;
    assert_eq!(
        json::visit_canonical_object_members(
            raw,
            Limits {
                nodes: 2,
                ..limits()
            },
            &mut |_, _| {
                calls += 1;
                Err(Error("CALLBACK"))
            }
        ),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(calls, 0);
}
