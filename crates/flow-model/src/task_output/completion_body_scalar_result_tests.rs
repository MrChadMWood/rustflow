//! Selected Result construction against the independent pre-change constructor.
use crate::{
    Error, Limits, definition, identity,
    json::FieldRead,
    scalar_output,
    task_output::{DeclaredOutputSet, OutputSlot, OutputSlotSet},
};
use serde_json::{Value, json};

const SOURCE: Limits = Limits {
    bytes: 4 * 1024 * 1024,
    depth: 64,
    nodes: 300_000,
    integer_digits: 4096,
};

fn port(name: &str, codec: &str) -> Value {
    json!({"name":name,"optional":true,"codec":codec,"codec_version":"1","schema_id":null,"managed":true})
}

fn slot(name: &str, codec: &str, presence: &str, scalar: Option<Value>) -> Value {
    let mut entries = json!({"output_name":{"tag":"text","value":name},"presence":{"tag":"text","value":presence},
        "codec":{"tag":"text","value":codec},"codec_version":{"tag":"text","value":"1"},"schema_id":{"tag":"null"}});
    if let Some(scalar) = scalar {
        entries["value"] = scalar;
    }
    json!({"tag":"map","entries":entries})
}

fn completion(outcome: &str, slots: Vec<Value>) -> Value {
    json!({"outcome":{"tag":"text","value":outcome},"output_slots":{"tag":"list","items":slots},
        "effect_intent_ids":{"tag":"list","items":[]},"diagnostic_id":{"tag":"null"}})
}

// Retained from task_output.rs inline_result at proposal-22, not a call through
// either new wrapper. Public observations substitute for its private map access.
fn old_result(
    slots: &OutputSlotSet<'_>,
    name: &str,
    limits: Limits,
) -> Result<Option<Value>, Error> {
    if !slots.succeeded() {
        return Err(Error("FAILED_TASK_OUTPUT"));
    }
    let value = match slots.slot(name).ok_or(Error("UNKNOWN_OUTPUT_REFERENCE"))? {
        OutputSlot::Absent => return Ok(None),
        OutputSlot::FilePending => return Err(Error("FILE_OUTPUT_VERIFICATION_REQUIRED")),
        OutputSlot::Scalar(value) => value,
    };
    old_scalar_result(value, limits)
}

// Independent serde_json builders retain both pre-change serialization copies.
fn old_scalar_result(value: &Value, limits: Limits) -> Result<Option<Value>, Error> {
    let count = identity::canonical(value, limits)?.len();
    let payload = json!({"codec":"json","codec_version":"1","schema_id":null,"value":value,"blob_digest":null,"byte_count":count.to_string()});
    let record = json!({"schema_version":1,"record_type":"result","record_id":identity::content_id("result",&payload,limits)?,"payload":payload});
    definition::validate_shape(&record, "result", limits)?;
    Ok(Some(record))
}

fn current_limits() -> Vec<Limits> {
    let mut limits = vec![SOURCE];
    for bytes in [0, 1, 14, 64, 128, 256, 512, 1024] {
        limits.push(Limits { bytes, ..SOURCE });
    }
    for nodes in [0, 1, 3, 8, 16, 32] {
        limits.push(Limits { nodes, ..SOURCE });
    }
    for depth in [0, 1, 2, 3, 4, 65] {
        limits.push(Limits { depth, ..SOURCE });
    }
    for integer_digits in [0, 1, 2] {
        limits.push(Limits {
            integer_digits,
            ..SOURCE
        });
    }
    limits
}

#[test]
fn selected_scalar_records_match_old_constructor_and_wire_at_current_gates() {
    let declarations = json!([port("result", "json")]);
    let declared = DeclaredOutputSet::parse(&declarations, 1, SOURCE).unwrap();
    for scalar in [
        json!({"tag":"null"}),
        json!({"tag":"bool","value":true}),
        json!({"tag":"int","decimal":"123456789"}),
        json!({"tag":"text","value":"λ😀\n\""}),
        json!({"tag":"bytes","base64url":"AA"}),
        json!({"tag":"f64","bits":"3ff0000000000000"}),
        json!({"tag":"list","items":[{"tag":"null"},{"tag":"map","entries":{"😀":{"tag":"text","value":"x"},"\u{e000}":{"tag":"int","decimal":"7"}}}]}),
    ] {
        let fields = completion(
            "SUCCEEDED",
            vec![slot("result", "json", "PRESENT", Some(scalar))],
        );
        let raw = identity::canonical(&fields, SOURCE).unwrap();
        let old_slots = declared.propose(&fields, SOURCE, SOURCE.bytes).unwrap();
        for read in [
            FieldRead::Value(&fields),
            FieldRead::canonical(&raw, SOURCE).unwrap(),
        ] {
            let slots = declared.propose_read(read, SOURCE, SOURCE.bytes).unwrap();
            for limits in current_limits() {
                let expected = old_result(&old_slots, "result", limits);
                assert_eq!(
                    slots.inline_result("result", limits),
                    expected,
                    "{limits:?}"
                );
                assert_eq!(old_slots.inline_result("result", limits), expected);
                let encoded = slots.inline_result_encoding("result", limits);
                if let Ok(Some(ref encoded)) = encoded {
                    let record = expected.as_ref().unwrap().as_ref().unwrap();
                    assert_eq!(
                        encoded.as_bytes(),
                        identity::canonical(record, SOURCE).unwrap()
                    );
                    assert!(encoded.source_read().unwrap().equals_value(record).unwrap());
                }
                assert_eq!(
                    encoded.and_then(|result| result.map(|result| result.into_owned()).transpose()),
                    expected,
                    "encoded {limits:?}"
                );
                if let Ok(Some(record)) = expected {
                    definition::validate_shape(&record, "result", limits).unwrap();
                    for actual in [
                        slots.inline_result("result", limits).unwrap().unwrap(),
                        old_slots.inline_result("result", limits).unwrap().unwrap(),
                    ] {
                        assert_eq!(
                            serde_json::to_vec(&actual).unwrap(),
                            serde_json::to_vec(&record).unwrap()
                        );
                        assert_eq!(
                            identity::canonical(&actual, SOURCE),
                            identity::canonical(&record, SOURCE)
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn malformed_selected_scalars_retain_full_record_validation_and_error_order() {
    // Proposal admission normally rejects these first. Exercise the private
    // factory directly so removing its final Definition check is observable.
    for scalar in [
        Value::Null,
        json!({}),
        json!({"tag":"unknown"}),
        json!({"tag":"null","value":null}),
        json!({"tag":"text","value":7}),
        json!({"tag":"int","decimal":"01"}),
        json!({"tag":"list","items":[{"tag":"null"},{}]}),
    ] {
        let before = serde_json::to_vec(&scalar).unwrap();
        let raw = identity::canonical(&scalar, SOURCE).unwrap();
        // The shared Result schema permits literal null (also used by files).
        // Scalar proposal admission rejects it earlier; the private constructor
        // must preserve that original schema acceptance, not add a new refusal.
        assert_eq!(old_scalar_result(&scalar, SOURCE).is_ok(), scalar.is_null());
        for limits in current_limits() {
            let expected = old_scalar_result(&scalar, limits);
            for read in [
                FieldRead::Value(&scalar),
                FieldRead::canonical(&raw, SOURCE).unwrap(),
            ] {
                assert_eq!(
                    super::result_from_scalar(read, limits),
                    expected,
                    "{limits:?}"
                );
                assert_eq!(
                    super::encoded_result_from_scalar(read, limits)
                        .and_then(|result| result.into_owned())
                        .map(Some),
                    expected,
                    "encoded malformed {limits:?}"
                );
            }
        }
        assert_eq!(serde_json::to_vec(&scalar).unwrap(), before);
    }
}

#[test]
fn golden_ids_counts_and_non_bmp_map_order_are_unchanged() {
    let declarations = json!([port("result", "json")]);
    let declared = DeclaredOutputSet::parse(&declarations, 1, SOURCE).unwrap();
    for (scalar, count, id) in [
        (
            json!({"tag":"null"}),
            "14",
            "result:sha256:0421e24b67e69edaa8b7e626f39851acf578075b45973472e33399c66c637cbe",
        ),
        (
            json!({"tag":"map","entries":{"😀":{"tag":"text","value":"nonBMP"},"\u{e000}":{"tag":"int","decimal":"7"}}}),
            "98",
            "result:sha256:cc648488cce3dea21026f96e6440d28e128a67bd24bae0f8d2f49231f31dc164",
        ),
    ] {
        let fields = completion(
            "SUCCEEDED",
            vec![slot("result", "json", "PRESENT", Some(scalar.clone()))],
        );
        let raw = identity::canonical(&fields, SOURCE).unwrap();
        for read in [
            FieldRead::Value(&fields),
            FieldRead::canonical(&raw, SOURCE).unwrap(),
        ] {
            let record = declared
                .propose_read(read, SOURCE, SOURCE.bytes)
                .unwrap()
                .inline_result("result", SOURCE)
                .unwrap()
                .unwrap();
            assert_eq!(record["record_id"], id);
            assert_eq!(record["payload"]["byte_count"], count);
            assert_eq!(record["payload"]["value"], scalar);
            definition::validate_shape(&record, "result", SOURCE).unwrap();
        }
    }
}

#[test]
fn failed_unknown_absent_and_file_precede_invalid_current_limits() {
    let declarations = json!([port("absent", "json"), port("file", "file")]);
    let declared = DeclaredOutputSet::parse(&declarations, 2, SOURCE).unwrap();
    for fields in [
        completion(
            "SUCCEEDED",
            vec![
                slot("file", "file", "PRESENT", None),
                slot("absent", "json", "ABSENT", None),
            ],
        ),
        completion("FAILED", vec![]),
    ] {
        let raw = identity::canonical(&fields, SOURCE).unwrap();
        let old_slots = declared.propose(&fields, SOURCE, SOURCE.bytes).unwrap();
        for read in [
            FieldRead::Value(&fields),
            FieldRead::canonical(&raw, SOURCE).unwrap(),
        ] {
            let slots = declared.propose_read(read, SOURCE, SOURCE.bytes).unwrap();
            for name in ["absent", "file", "unknown"] {
                for limits in current_limits() {
                    assert_eq!(
                        slots.inline_result(name, limits),
                        old_result(&old_slots, name, limits)
                    );
                    assert_eq!(
                        slots
                            .inline_result_encoding(name, limits)
                            .and_then(|result| result
                                .map(|result| result.into_owned())
                                .transpose()),
                        old_result(&old_slots, name, limits)
                    );
                }
            }
            let invalid = Limits { bytes: 0, ..SOURCE };
            assert_eq!(
                slots.inline_result("unknown", invalid),
                Err(Error(if slots.succeeded() {
                    "UNKNOWN_OUTPUT_REFERENCE"
                } else {
                    "FAILED_TASK_OUTPUT"
                }))
            );
            if slots.succeeded() {
                assert_eq!(slots.inline_result("absent", invalid), Ok(None));
                assert_eq!(
                    slots.inline_result("file", invalid),
                    Err(Error("FILE_OUTPUT_VERIFICATION_REQUIRED"))
                );
            }
        }
    }
}

#[test]
fn source_large_proposal_only_owns_selected_scalar_and_retains_current_encoder() {
    let declarations = json!([port("small", "json"), port("large", "json")]);
    let declared = DeclaredOutputSet::parse(&declarations, 2, SOURCE).unwrap();
    let fields = completion(
        "SUCCEEDED",
        vec![
            slot("small", "json", "PRESENT", Some(json!({"tag":"null"}))),
            slot(
                "large",
                "json",
                "PRESENT",
                Some(json!({"tag":"text","value":"x".repeat(4096)})),
            ),
        ],
    );
    let raw = identity::canonical(&fields, SOURCE).unwrap();
    let current = Limits {
        bytes: 1024,
        ..SOURCE
    };
    assert!(raw.len() > current.bytes);
    let slots = declared
        .propose_read(
            FieldRead::canonical(&raw, SOURCE).unwrap(),
            SOURCE,
            SOURCE.bytes,
        )
        .unwrap();
    let old_slots = declared.propose(&fields, SOURCE, SOURCE.bytes).unwrap();
    assert_eq!(
        slots.inline_result("small", current),
        old_result(&old_slots, "small", current)
    );
    assert!(slots.inline_result("small", current).unwrap().is_some());
    assert_eq!(
        slots.inline_result("large", current),
        Err(Error("RESOURCE_LIMIT"))
    );
    // A selected scalar can pass its encoder and still fail payload/record gates.
    let scalar_only = Limits {
        bytes: 14,
        ..SOURCE
    };
    assert_eq!(
        identity::canonical(&json!({"tag":"null"}), scalar_only)
            .unwrap()
            .len(),
        14
    );
    assert_eq!(
        slots.inline_result("small", scalar_only),
        old_result(&old_slots, "small", scalar_only)
    );
    assert_eq!(
        slots.inline_result("small", scalar_only),
        Err(Error("RESOURCE_LIMIT"))
    );
}

#[test]
fn owning_scalar_adapter_keeps_undecorated_validation_only_and_decorated_results() {
    let ignored = json!({"not":"a contract"});
    for outcome in ["SUCCEEDED", "FAILED"] {
        let fields = completion(outcome, vec![]);
        assert_eq!(
            scalar_output::proposal_result(&fields, &ignored, false, SOURCE, SOURCE.bytes),
            Ok(None)
        );
    }
    let declarations = json!([port("result", "json")]);
    let declared = DeclaredOutputSet::parse(&declarations, 1, SOURCE).unwrap();
    for fields in [
        completion(
            "SUCCEEDED",
            vec![slot(
                "result",
                "json",
                "PRESENT",
                Some(json!({"tag":"null"})),
            )],
        ),
        completion("SUCCEEDED", vec![slot("result", "json", "ABSENT", None)]),
    ] {
        let old_slots = declared.propose(&fields, SOURCE, SOURCE.bytes).unwrap();
        assert_eq!(
            scalar_output::proposal_result(&fields, &declarations, true, SOURCE, SOURCE.bytes),
            old_result(&old_slots, "result", SOURCE)
        );
    }
    assert_eq!(
        scalar_output::proposal_result(
            &completion("FAILED", vec![]),
            &declarations,
            true,
            SOURCE,
            SOURCE.bytes
        ),
        Ok(None)
    );
}

#[test]
fn encoded_source_envelope_does_not_add_a_current_whole_record_gate() {
    let declarations = json!([port("result", "json")]);
    let declared = DeclaredOutputSet::parse(&declarations, 1, SOURCE).unwrap();
    let scalar = json!({"tag":"list","items":[{"tag":"text","value":"λ😀\n\""}]});
    let fields = completion(
        "SUCCEEDED",
        vec![slot("result", "json", "PRESENT", Some(scalar))],
    );
    let raw = identity::canonical(&fields, SOURCE).unwrap();
    let slots = declared
        .propose_read(
            FieldRead::canonical(&raw, SOURCE).unwrap(),
            SOURCE,
            SOURCE.bytes,
        )
        .unwrap();
    let record = slots.inline_result("result", SOURCE).unwrap().unwrap();
    let payload_bytes = identity::canonical(&record["payload"], SOURCE)
        .unwrap()
        .len();
    for current in [
        Limits {
            bytes: payload_bytes,
            ..SOURCE
        },
        // Scalar depth 3; payload depth 4; whole Result depth 5.
        Limits { depth: 4, ..SOURCE },
    ] {
        let expected = slots.inline_result("result", current).unwrap().unwrap();
        let encoded = slots
            .inline_result_encoding("result", current)
            .unwrap()
            .unwrap();
        assert_eq!(
            encoded.source_read().unwrap().canonical_bytes(current),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            identity::canonical(&expected, current),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(encoded.into_owned().unwrap(), expected);
    }
    for current in [
        Limits {
            bytes: payload_bytes - 1,
            ..SOURCE
        },
        Limits { depth: 3, ..SOURCE },
        Limits { nodes: 8, ..SOURCE },
    ] {
        assert_eq!(
            slots.inline_result("result", current),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(
            slots.inline_result_encoding("result", current).err(),
            Some(Error("RESOURCE_LIMIT"))
        );
    }
    // Huge valid maxima must not fail merely because a compositional addition
    // would overflow; SOURCE byte capacity uses the actual encoded envelope.
    let maximal = Limits {
        bytes: usize::MAX,
        nodes: usize::MAX,
        ..SOURCE
    };
    assert_eq!(
        slots
            .inline_result_encoding("result", maximal)
            .unwrap()
            .unwrap()
            .into_owned()
            .unwrap(),
        record
    );
}

#[test]
fn admitted_completion_keeps_source_depth_headroom_for_result_envelope() {
    let declarations = json!([port("result", "json")]);
    let declared = DeclaredOutputSet::parse(&declarations, 1, SOURCE).unwrap();
    let mut scalar = json!({"tag":"null"});
    for _ in 0..29 {
        scalar = json!({"tag":"list","items":[scalar]});
    }
    let fields = completion(
        "SUCCEEDED",
        vec![slot("result", "json", "PRESENT", Some(scalar))],
    );
    // The selected scalar starts at completion depth 5; its deepest tag is 59
    // levels below it. This reaches the supported SOURCE ceiling exactly.
    let raw = identity::canonical(&fields, SOURCE).unwrap();
    for read in [
        FieldRead::Value(&fields),
        FieldRead::canonical(&raw, SOURCE).unwrap(),
    ] {
        let slots = declared.propose_read(read, SOURCE, SOURCE.bytes).unwrap();
        let expected = slots.inline_result("result", SOURCE).unwrap();
        assert_eq!(
            slots
                .inline_result_encoding("result", SOURCE)
                .unwrap()
                .map(|result| result.into_owned().unwrap()),
            expected
        );
    }
}
