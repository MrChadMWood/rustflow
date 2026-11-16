//! Proposal-leaf differentials against independent retained owned implementations.
#[path = "completion_proposal_wire/oracle.rs"]
mod oracle;

use flow_model::{
    Error, Limits, identity,
    json::FieldRead,
    value,
    worker::{self, Binding, Sender},
};
use serde_json::{Value, json};

const SOURCE: Limits = Limits {
    bytes: 4 * 1024 * 1024,
    depth: 64,
    nodes: 300_000,
    integer_digits: 256,
};

fn binding() -> Binding {
    Binding {
        channel_id: format!("channel:r128:{}", "1".repeat(32)),
        incarnation: format!("incarnation:r128:{}", "2".repeat(32)),
        owner_generation: 1,
        run_id: format!("run:r128:{}", "3".repeat(32)),
        attempt_id: format!("attempt:r128:{}", "4".repeat(32)),
        segment_id: format!("segment:r128:{}", "5".repeat(32)),
        task_path: "group/task".into(),
    }
}

fn vectors() -> Vec<Value> {
    serde_json::from_str::<Value>(include_str!("../../../contracts/worker-vectors.json"))
        .unwrap()["vectors"]
        .as_array()
        .unwrap()
        .clone()
}

fn sender(vector: &Value) -> Sender {
    if vector["sender"] == "WORKER" {
        Sender::Worker
    } else {
        Sender::Parent
    }
}

fn limits() -> Vec<Limits> {
    let mut result = vec![SOURCE];
    for bytes in [0, 1, 64, 128, 256, 512, 1024] {
        result.push(Limits { bytes, ..SOURCE });
    }
    for nodes in [0, 1, 4, 8, 16, 32] {
        result.push(Limits { nodes, ..SOURCE });
    }
    for depth in [0, 1, 2, 3, 4, 65] {
        result.push(Limits { depth, ..SOURCE });
    }
    for integer_digits in [0, 1, 2, 16] {
        result.push(Limits {
            integer_digits,
            ..SOURCE
        });
    }
    result
}

fn value_differential(candidate: &Value, current: Limits) {
    let expected = oracle::value(candidate, current);
    assert_eq!(
        value::canonical_bytes(candidate, current),
        expected,
        "owned bytes {candidate:?} {current:?}"
    );
    let expected = expected.map(|_| ());
    assert_eq!(value::validate(candidate, current), expected);
    assert_eq!(
        value::validate_read(FieldRead::Value(candidate), current),
        expected
    );
    if let Ok(raw) = identity::canonical(candidate, SOURCE) {
        let read = FieldRead::canonical(&raw, SOURCE).unwrap();
        assert!(read.as_value().is_none());
        assert_eq!(
            value::validate_read(read, current),
            expected,
            "raw {candidate:?} {current:?}"
        );
        if expected.is_ok() {
            assert_eq!(value::validate_canonical(&raw, current), Ok(()));
        }
    }
}

#[test]
fn tagged_values_match_old_owned_oracle_including_late_errors_and_current_limits() {
    let mut candidates = vec![
        Value::Null,
        json!(false),
        json!(1.5),
        json!([]),
        json!({}),
        json!({"tag":null}),
        json!({"tag":"unknown","extra":0}),
        json!({"tag":"null"}),
        json!({"tag":"null","extra":null}),
        json!({"tag":"bool","value":true}),
        json!({"tag":"bool","value":1}),
        json!({"tag":"text","value":"é\n𐀀"}),
        json!({"tag":"text","value":1.5}),
        json!({"tag":"text"}),
        json!({"tag":"text","value":null}),
        json!({"tag":"list","items":{}}),
        json!({"tag":"map","entries":[]}),
        json!({"tag":"list","items":[{"tag":"null","extra":0},{"tag":"bad"}]}),
        json!({"tag":"list","items":[{"tag":"null"},{"tag":"null"},{"tag":"int","decimal":"01"}]}),
        json!({"tag":"map","entries":{"\u{e000}":{"tag":"bad"},"\u{10000}":{"tag":"null","extra":0}}}),
        json!({"tag":"map","entries":{"\u{e000}":{"tag":"null","extra":0},"\u{10000}":{"tag":"bad"}}}),
        json!({"tag":"text","value":"x".repeat(2048)}),
    ];
    for decimal in [
        "0",
        "-1",
        "1",
        "",
        "-0",
        "01",
        "+1",
        "1.0",
        "1e1",
        "１２",
        "123456789012345678901234567890",
    ] {
        candidates.push(json!({"tag":"int","decimal":decimal}));
    }
    for bits in [
        "0000000000000000",
        "8000000000000000",
        "3ff0000000000000",
        "7ff0000000000000",
        "fff0000000000000",
        "7ff8000000000000",
        "3FF0000000000000",
        "0",
        "zzzzzzzzzzzzzzzz",
    ] {
        candidates.push(json!({"tag":"f64","bits":bits}));
    }
    for base64 in [
        "", "AA", "AAA", "AAAA", "_w", "__8", "A", "AB", "AAB", "AA==", "+/", "é",
    ] {
        candidates.push(json!({"tag":"bytes","base64url":base64}));
    }
    for candidate in candidates {
        for current in limits() {
            value_differential(&candidate, current);
        }
    }
}

#[test]
fn semantic_map_order_and_first_list_error_are_not_canonical_order() {
    let candidate = json!({"tag":"map","entries":{
        "\u{e000}":{"tag":"null","extra":0},
        "\u{10000}":{"tag":"bad"}
    }});
    let raw = identity::canonical(&candidate, SOURCE).unwrap();
    let read = FieldRead::canonical(&raw, SOURCE).unwrap();
    assert_eq!(
        oracle::value(&candidate, SOURCE),
        Err(Error("INVALID_FIELDS"))
    );
    assert_eq!(
        value::validate_read(read, SOURCE),
        Err(Error("INVALID_FIELDS"))
    );
    let first_error = json!({"tag":"list","items":[{"tag":"null","extra":0},{"tag":"bad"}]});
    let raw = identity::canonical(&first_error, SOURCE).unwrap();
    assert_eq!(
        value::validate_read(FieldRead::canonical(&raw, SOURCE).unwrap(), SOURCE),
        Err(Error("INVALID_FIELDS"))
    );
}

#[test]
fn tagged_error_precedes_current_encoder_but_raw_wrapper_remains_encoding_first() {
    let candidate = json!({"tag":"list","items":[{"tag":"text","value":"x".repeat(1024)},{"tag":"int","decimal":"01"}]});
    let raw = identity::canonical(&candidate, SOURCE).unwrap();
    let current = Limits {
        bytes: 128,
        ..SOURCE
    };
    assert_eq!(
        oracle::value(&candidate, current),
        Err(Error("INVALID_VALUE"))
    );
    assert_eq!(
        value::validate_read(FieldRead::canonical(&raw, SOURCE).unwrap(), current),
        Err(Error("INVALID_VALUE"))
    );
    assert_eq!(
        value::validate_canonical(&raw, current),
        Err(Error("RESOURCE_LIMIT"))
    );
}

fn worker_differential(
    candidate: &Value,
    binding: &Binding,
    sender: Sender,
    sequence: u64,
    current: Limits,
) {
    let expected = oracle::worker(candidate, binding, sender, sequence, current);
    let owned = worker::validate(candidate.clone(), binding, sender, sequence, current);
    match owned {
        Ok(message) => {
            assert_eq!(&message.envelope, candidate);
            assert_eq!(Ok(message.canonical_digest), expected);
        }
        Err(error) => assert_eq!(Err(error), expected),
    }
    let read_result = worker::validate_read(
        FieldRead::Value(candidate),
        binding,
        sender,
        sequence,
        current,
    )
    .map(|metadata| {
        assert_eq!(metadata.kind, candidate["type"].as_str().unwrap());
        metadata.canonical_digest
    });
    assert_eq!(read_result, expected, "Value {current:?} {candidate:?}");
    // Nonstructural owned floats have no canonical-source counterpart. Keep
    // their owned differential above rather than changing the input domain.
    let Ok(raw) = identity::canonical(candidate, SOURCE) else {
        return;
    };
    let read = FieldRead::canonical(&raw, SOURCE).unwrap();
    assert!(read.as_value().is_none());
    let raw_result =
        worker::validate_read(read, binding, sender, sequence, current).map(|metadata| {
            assert_eq!(metadata.kind, candidate["type"].as_str().unwrap());
            metadata.canonical_digest
        });
    assert_eq!(raw_result, expected, "raw {current:?} {candidate:?}");
}

#[test]
fn all_wire_vectors_digest_and_multifault_envelope_order_match_old_oracle() {
    for vector in vectors() {
        let envelope = &vector["envelope"];
        let sender = sender(&vector);
        let mut candidates = vec![envelope.clone(), Value::Null, json!([])];
        for (name, replacement) in [
            ("major", json!(2)),
            ("minor", json!(1)),
            ("major", json!(1.0)),
            ("channel_id", Value::Null),
            ("incarnation", json!("bad")),
            ("run_id", json!("bad")),
            ("attempt_id", json!(false)),
            ("segment_id", json!([])),
            ("task_path", json!("wrong")),
            ("owner_generation", json!("0")),
            ("owner_generation", json!(1)),
            ("owner_generation", json!("01")),
            ("sequence", json!("1")),
            ("sequence", json!("18446744073709551616")),
            ("sequence", Value::Null),
            ("message_id", Value::Null),
            ("type", json!(false)),
            ("type", json!("UNSUPPORTED")),
            ("payload", json!({"tag":"int","decimal":"01"})),
        ] {
            let mut changed = envelope.clone();
            changed[name] = replacement;
            candidates.push(changed);
        }
        for name in envelope.as_object().unwrap().keys() {
            let mut missing = envelope.clone();
            missing.as_object_mut().unwrap().remove(name);
            candidates.push(missing);
        }
        let mut extra = envelope.clone();
        extra["extra"] = Value::Null;
        candidates.push(extra);
        for candidate in candidates {
            for current in limits() {
                worker_differential(&candidate, &binding(), sender, 0, current);
            }
        }
        worker_differential(envelope, &binding(), sender, 1, SOURCE);
        let mut bad_binding = binding();
        bad_binding.owner_generation = 0;
        worker_differential(&json!([]), &bad_binding, sender, 0, SOURCE);
    }
}

fn payload_differential(kind: &str, sender: Sender, payload: &Value, current: Limits) {
    let expected = oracle::payload(kind, sender, payload, current);
    assert_eq!(
        worker::validate_payload(kind, sender, payload, current),
        expected
    );
    let raw = identity::canonical(payload, SOURCE).unwrap();
    assert_eq!(
        worker::validate_payload_read(
            kind,
            sender,
            FieldRead::canonical(&raw, SOURCE).unwrap(),
            current
        ),
        expected,
        "{kind} {payload:?} {current:?}"
    );
}

#[test]
fn catalogue_required_optional_recursive_list_and_public_id_semantics_match() {
    for vector in vectors() {
        let envelope = &vector["envelope"];
        let kind = envelope["type"].as_str().unwrap();
        let sender = sender(&vector);
        let payload = &envelope["payload"];
        let mut candidates = vec![payload.clone(), json!({"tag":"null"})];
        for name in payload["entries"].as_object().unwrap().keys() {
            let mut missing = payload.clone();
            missing["entries"].as_object_mut().unwrap().remove(name);
            candidates.push(missing);
            for replacement in [
                Value::Null,
                json!({"tag":"null"}),
                json!({"tag":"bool","value":true}),
                json!({"tag":"text","value":"invalid-id"}),
                json!({"tag":"text","value":format!("result:sha256:{}", "0".repeat(64))}),
                json!({"tag":"int","decimal":"-1"}),
                json!({"tag":"int","decimal":"18446744073709551616"}),
                json!({"tag":"list","items":[{"tag":"null"}]}),
                json!({"tag":"list","items":[{"tag":"map","entries":{}}]}),
            ] {
                let mut changed = payload.clone();
                changed["entries"][name] = replacement;
                candidates.push(changed);
            }
        }
        let mut extra = payload.clone();
        extra["entries"]["extra"] = json!({"tag":"null"});
        candidates.push(extra);
        if kind == "COMPLETION_PROPOSED" {
            for failure in [
                Value::Null,
                json!({"tag":"null"}),
                json!({"tag":"map","entries":{}}),
            ] {
                let mut changed = payload.clone();
                changed["entries"]["failure"] = failure;
                candidates.push(changed);
            }
        }
        for candidate in candidates {
            for current in [
                SOURCE,
                Limits {
                    bytes: 128,
                    ..SOURCE
                },
                Limits { nodes: 8, ..SOURCE },
                Limits { depth: 1, ..SOURCE },
                Limits {
                    integer_digits: 1,
                    ..SOURCE
                },
            ] {
                payload_differential(kind, sender, &candidate, current);
            }
        }
        payload_differential(
            kind,
            if sender == Sender::Worker {
                Sender::Parent
            } else {
                Sender::Worker
            },
            payload,
            SOURCE,
        );
        payload_differential("UNSUPPORTED", sender, payload, SOURCE);
    }
}

#[test]
fn worker_metadata_precedes_payload_and_frame_encoding_at_original_positions() {
    let vector = vectors()
        .into_iter()
        .find(|vector| vector["envelope"]["type"] == "COMPLETION_PROPOSED")
        .unwrap();
    let mut envelope = vector["envelope"].clone();
    envelope["payload"] = json!({"tag":"map","entries":{
        "a":{"tag":"text","value":"x".repeat(2048)},
        "z":{"tag":"int","decimal":"01"}
    }});
    let current = Limits {
        bytes: 256,
        ..SOURCE
    };
    let raw = identity::canonical(&envelope, SOURCE).unwrap();
    assert_eq!(
        oracle::worker(&envelope, &binding(), Sender::Worker, 0, current),
        Err(Error("INVALID_VALUE"))
    );
    assert_eq!(
        worker::validate_read(
            FieldRead::canonical(&raw, SOURCE).unwrap(),
            &binding(),
            Sender::Worker,
            0,
            current
        )
        .unwrap_err(),
        Error("INVALID_VALUE")
    );
    envelope["major"] = json!(2);
    let raw = identity::canonical(&envelope, SOURCE).unwrap();
    assert_eq!(
        worker::validate_read(
            FieldRead::canonical(&raw, SOURCE).unwrap(),
            &binding(),
            Sender::Worker,
            0,
            current
        )
        .unwrap_err(),
        Error("UNSUPPORTED_PROTOCOL")
    );

    let shutdown = vectors()
        .into_iter()
        .find(|vector| vector["envelope"]["type"] == "SHUTDOWN")
        .unwrap();
    let envelope = &shutdown["envelope"];
    let payload_size = identity::canonical(&envelope["payload"], SOURCE)
        .unwrap()
        .len();
    let current = Limits {
        bytes: payload_size.max(128),
        ..SOURCE
    };
    assert!(identity::canonical(envelope, current).is_err());
    assert_eq!(
        oracle::worker(envelope, &binding(), Sender::Parent, 0, current),
        Err(Error("RESOURCE_LIMIT"))
    );
    worker_differential(envelope, &binding(), Sender::Parent, 0, current);
}

#[test]
fn wide_raw_array_and_late_tagged_payload_reject_without_candidate_value() {
    // Deliberately construct bytes, not a candidate tree. The parent's exact
    // counter10 history control separately establishes native-stack attainment.
    let raw = format!("[{}{{}}]", "{},".repeat(25_000)).into_bytes();
    let read = FieldRead::canonical(&raw, SOURCE).unwrap();
    assert!(read.as_value().is_none());
    assert_eq!(
        worker::validate_read(read, &binding(), Sender::Worker, 0, SOURCE).unwrap_err(),
        Error("INVALID_FRAME")
    );

    let vector = vectors()
        .into_iter()
        .find(|vector| vector["envelope"]["type"] == "COMPLETION_PROPOSED")
        .unwrap();
    let mut envelope = vector["envelope"].clone();
    envelope["payload"] = Value::Null;
    let skeleton = String::from_utf8(identity::canonical(&envelope, SOURCE).unwrap()).unwrap();
    let payload = format!(
        "{{\"items\":[{}{{\"decimal\":\"01\",\"tag\":\"int\"}}],\"tag\":\"list\"}}",
        "{\"tag\":\"null\"},".repeat(25_000)
    );
    let raw = skeleton
        .replacen("\"payload\":null", &format!("\"payload\":{payload}"), 1)
        .into_bytes();
    let read = FieldRead::canonical(&raw, SOURCE).unwrap();
    assert!(read.as_value().is_none());
    assert_eq!(
        worker::validate_read(read, &binding(), Sender::Worker, 0, SOURCE).unwrap_err(),
        Error("INVALID_VALUE")
    );
}
