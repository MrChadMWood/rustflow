//! Full output-set admission must precede per-port identity or persistence.
use flow_model::{
    Error, Limits, identity,
    task_output::{DeclaredOutputSet, OutputSlot},
};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        depth: 32,
        nodes: 4096,
        integer_digits: 4096,
    }
}
fn port(name: &str, codec: &str, optional: bool) -> Value {
    json!({"name":name,"optional":optional,"codec":codec,"codec_version":"1","schema_id":null,"managed":true})
}
fn slot(name: &str, codec: &str, presence: &str, value: Option<Value>) -> Value {
    let mut entries = json!({"output_name":{"tag":"text","value":name},"presence":{"tag":"text","value":presence},
        "codec":{"tag":"text","value":codec},"codec_version":{"tag":"text","value":"1"},"schema_id":{"tag":"null"}});
    if let Some(value) = value {
        entries["value"] = value;
    }
    json!({"tag":"map","entries":entries})
}
fn completion(outcome: &str, slots: Vec<Value>) -> Value {
    json!({"outcome":{"tag":"text","value":outcome},"output_slots":{"tag":"list","items":slots},
        "effect_intent_ids":{"tag":"list","items":[]},"diagnostic_id":{"tag":"null"}})
}

#[test]
fn mixed_slots_preserve_absence_null_and_file_candidate_as_distinct_states() {
    let declarations = json!([
        port("null", "json", false),
        port("maybe", "json", true),
        port("file", "file", false),
        port("optional_file", "file", true)
    ]);
    let declared = DeclaredOutputSet::parse(&declarations, 4, limits()).unwrap();
    let fields = completion(
        "SUCCEEDED",
        vec![
            slot("file", "file", "PRESENT", None),
            slot("maybe", "json", "ABSENT", None),
            slot("optional_file", "file", "ABSENT", None),
            slot("null", "json", "PRESENT", Some(json!({"tag":"null"}))),
        ],
    );
    let validated = declared.propose(&fields, limits(), 4096).unwrap();
    assert!(validated.succeeded());
    assert_eq!(validated.slot("maybe"), Some(OutputSlot::Absent));
    assert_eq!(validated.slot("optional_file"), Some(OutputSlot::Absent));
    assert_eq!(validated.slot("file"), Some(OutputSlot::FilePending));
    assert_eq!(
        validated.slot("null"),
        Some(OutputSlot::Scalar(&json!({"tag":"null"})))
    );
    let null = validated.inline_result("null", limits()).unwrap().unwrap();
    let empty_file =
        flow_model::task_output::file_result(&identity::blob_digest(b""), 0, limits()).unwrap();
    assert_ne!(null["record_id"], empty_file["record_id"]);
    assert_eq!(validated.inline_result("maybe", limits()), Ok(None));
    assert_eq!(
        validated.inline_result("file", limits()),
        Err(Error("FILE_OUTPUT_VERIFICATION_REQUIRED"))
    );
    assert_eq!(
        validated.names().collect::<Vec<_>>(),
        vec!["file", "maybe", "null", "optional_file"]
    );
}

#[test]
fn equal_scalar_content_retains_independent_port_keys_without_changing_result_identity() {
    let declarations = json!([port("right", "json", false), port("left", "json", false)]);
    let declared = DeclaredOutputSet::parse(&declarations, 2, limits()).unwrap();
    let fields = completion(
        "SUCCEEDED",
        vec![
            slot(
                "left",
                "json",
                "PRESENT",
                Some(json!({"tag":"int","decimal":"7"})),
            ),
            slot(
                "right",
                "json",
                "PRESENT",
                Some(json!({"tag":"int","decimal":"7"})),
            ),
        ],
    );
    let validated = declared.propose(&fields, limits(), 4096).unwrap();
    assert_eq!(validated.names().collect::<Vec<_>>(), vec!["left", "right"]);
    assert_eq!(
        validated.inline_result("left", limits()).unwrap(),
        validated.inline_result("right", limits()).unwrap()
    );
    assert_eq!(
        validated.inline_result("result", limits()),
        Err(Error("UNKNOWN_OUTPUT_REFERENCE"))
    );
}

#[test]
fn missing_optional_is_not_absence_and_failed_is_not_a_successful_empty_set() {
    let declarations = json!([port("maybe", "json", true)]);
    let declared = DeclaredOutputSet::parse(&declarations, 1, limits()).unwrap();
    assert_eq!(
        declared
            .propose(&completion("SUCCEEDED", vec![]), limits(), 4096)
            .unwrap_err(),
        Error("MISSING_REQUIRED_OUTPUT")
    );
    let failed_fields = completion("FAILED", vec![]);
    let failed = declared.propose(&failed_fields, limits(), 4096).unwrap();
    assert!(!failed.succeeded());
    assert_eq!(failed.slot("maybe"), None);
    assert_eq!(
        failed.inline_result("maybe", limits()),
        Err(Error("FAILED_TASK_OUTPUT"))
    );
    let invalid = completion("FAILED", vec![slot("maybe", "json", "ABSENT", None)]);
    assert!(declared.propose(&invalid, limits(), 4096).is_err());
    let empty = json!([]);
    let effects = DeclaredOutputSet::parse(&empty, 0, limits()).unwrap();
    assert!(
        effects
            .propose(&completion("SUCCEEDED", vec![]), limits(), 0)
            .unwrap()
            .succeeded()
    );
    let mut missing = completion("SUCCEEDED", vec![]);
    missing.as_object_mut().unwrap().remove("output_slots");
    assert!(effects.propose(&missing, limits(), 0).is_err());
}

#[test]
fn malformed_later_slot_refuses_the_entire_set_before_any_result_view_exists() {
    let declarations = json!([port("first", "json", false), port("last", "file", true)]);
    let declared = DeclaredOutputSet::parse(&declarations, 2, limits()).unwrap();
    let first = slot(
        "first",
        "json",
        "PRESENT",
        Some(json!({"tag":"int","decimal":"7"})),
    );
    for invalid in [
        slot("unknown", "file", "ABSENT", None),
        slot("first", "json", "ABSENT", None),
        slot(
            "last",
            "file",
            "PRESENT",
            Some(json!({"tag":"text","value":"/not/native/authority"})),
        ),
        slot("last", "json", "PRESENT", Some(json!({"tag":"null"}))),
    ] {
        assert!(
            declared
                .propose(
                    &completion("SUCCEEDED", vec![first.clone(), invalid]),
                    limits(),
                    4096
                )
                .is_err()
        );
    }
    for field in [
        "result_id",
        "producer_command_id",
        "owner_generation",
        "stage_path",
        "blob_digest",
    ] {
        let mut forged = slot("last", "file", "PRESENT", None);
        forged["entries"][field] = json!({"tag":"text","value":"forged"});
        assert!(
            declared
                .propose(
                    &completion("SUCCEEDED", vec![first.clone(), forged]),
                    limits(),
                    4096
                )
                .is_err()
        );
    }
}

#[test]
fn aggregate_inline_and_slot_bounds_cannot_be_restarted_per_port() {
    let declarations = json!([port("a", "json", false), port("b", "json", false)]);
    assert!(DeclaredOutputSet::parse(&declarations, 1, limits()).is_err());
    let declared = DeclaredOutputSet::parse(&declarations, 2, limits()).unwrap();
    let scalar = json!({"tag":"text","value":"same"});
    let bytes = identity::canonical(&scalar, limits()).unwrap().len();
    let fields = completion(
        "SUCCEEDED",
        vec![
            slot("a", "json", "PRESENT", Some(scalar.clone())),
            slot("b", "json", "PRESENT", Some(scalar)),
        ],
    );
    assert!(declared.propose(&fields, limits(), bytes * 2).is_ok());
    assert_eq!(
        declared
            .propose(&fields, limits(), bytes * 2 - 1)
            .unwrap_err(),
        Error("RESOURCE_LIMIT")
    );
}

#[test]
fn duplicate_declarations_unknown_schema_and_ambiguous_presence_are_refused() {
    for declarations in [
        json!([port("a", "json", false), port("a", "file", true)]),
        json!([port("../a", "json", false)]),
        json!([port("a", "unknown", false)]),
    ] {
        assert!(DeclaredOutputSet::parse(&declarations, 2, limits()).is_err());
    }
    let declarations = json!([port("a", "json", true)]);
    let declared = DeclaredOutputSet::parse(&declarations, 1, limits()).unwrap();
    for mut entry in [
        slot("a", "json", "ABSENT", Some(json!({"tag":"null"}))),
        slot("a", "json", "PRESENT", None),
    ] {
        assert!(
            declared
                .propose(
                    &completion("SUCCEEDED", vec![entry.clone()]),
                    limits(),
                    4096
                )
                .is_err()
        );
        entry["entries"]["schema_id"] = json!({"tag":"text","value":"unrun-schema"});
        assert!(
            declared
                .propose(&completion("SUCCEEDED", vec![entry]), limits(), 4096)
                .is_err()
        );
    }
    let mut unknown = declarations;
    unknown[0]["schema_id"] = "unrun-schema".into();
    assert!(DeclaredOutputSet::parse(&unknown, 1, limits()).is_err());
}

#[test]
fn otherwise_valid_proposal_cannot_substitute_an_unrun_schema() {
    for codec in ["json", "file"] {
        let declarations = json!([port("a", codec, true)]);
        let declared = DeclaredOutputSet::parse(&declarations, 1, limits()).unwrap();
        for presence in ["PRESENT", "ABSENT"] {
            let value = if codec == "json" && presence == "PRESENT" {
                Some(json!({"tag":"null"}))
            } else {
                None
            };
            let mut fields = completion("SUCCEEDED", vec![slot("a", codec, presence, value)]);
            assert!(declared.propose(&fields, limits(), 4096).is_ok());
            fields["output_slots"]["items"][0]["entries"]["schema_id"] =
                json!({"tag":"text","value":"unrun-schema"});
            assert_eq!(
                declared.propose(&fields, limits(), 4096).unwrap_err(),
                Error("OUTPUT_SLOT_CONTRACT_MISMATCH")
            );
        }
    }
}

#[test]
fn complete_proposal_structure_has_one_shared_byte_node_and_depth_budget() {
    let declarations = json!([port("a", "json", false), port("b", "json", false)]);
    let declared = DeclaredOutputSet::parse(&declarations, 2, limits()).unwrap();
    let fields = completion(
        "SUCCEEDED",
        vec![
            slot("a", "json", "PRESENT", Some(json!({"tag":"null"}))),
            slot("b", "json", "PRESENT", Some(json!({"tag":"null"}))),
        ],
    );
    let bytes = identity::canonical(&fields, limits()).unwrap().len();
    // Independent fixture census: 50 JSON value nodes and maximum depth 6.
    let exact = Limits {
        bytes,
        nodes: 50,
        depth: 6,
        ..limits()
    };
    assert!(declared.propose(&fields, exact, 4096).is_ok());
    for exhausted in [
        Limits {
            bytes: bytes - 1,
            ..exact
        },
        Limits { nodes: 49, ..exact },
        Limits { depth: 5, ..exact },
    ] {
        for item in fields["output_slots"]["items"].as_array().unwrap() {
            assert!(identity::canonical(item, exhausted).is_ok());
        }
        assert_eq!(
            declared.propose(&fields, exhausted, 4096).unwrap_err(),
            Error("RESOURCE_LIMIT")
        );
    }
}

#[test]
fn existing_undecorated_proposal_adapter_preserves_its_public_rejection_vocabulary() {
    let declarations = json!([port("result", "json", false)]);
    for outcome in ["SUCCEEDED", "FAILED"] {
        let fields = completion(
            outcome,
            vec![slot(
                "result",
                "json",
                "PRESENT",
                Some(json!({"tag":"null"})),
            )],
        );
        assert_eq!(
            flow_model::scalar_output::proposal_result(
                &fields,
                &declarations,
                false,
                limits(),
                4096
            ),
            Err(Error("UNSUPPORTED_TASK_COMPLETION"))
        );
    }
}
