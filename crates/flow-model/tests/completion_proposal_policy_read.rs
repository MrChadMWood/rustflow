//! Owned/canonical proposal-policy parity, with explicit legacy error witnesses.
use flow_model::{
    Error, Limits, credential_driver, identity,
    json::FieldRead,
    scalar_output,
    task_failure::TaskFailureDiagnostic,
    task_output::{self, DeclaredOutputSet, ReadOutputSlot},
};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        depth: 32,
        nodes: 4096,
        integer_digits: 128,
    }
}
fn port(name: &str, codec: &str, optional: bool) -> Value {
    json!({"name":name,"optional":optional,"codec":codec,"codec_version":"1","schema_id":null,"managed":true})
}
fn slot(name: &str, codec: &str, presence: &str, scalar: Option<Value>) -> Value {
    let mut entries = json!({"output_name":{"tag":"text","value":name},"presence":{"tag":"text","value":presence},
        "codec":{"tag":"text","value":codec},"codec_version":{"tag":"text","value":"1"},"schema_id":{"tag":"null"}});
    if let Some(scalar) = scalar {
        entries["value"] = scalar;
    }
    json!({"tag":"map","entries":entries})
}
fn fields(outcome: &str, slots: Vec<Value>) -> Value {
    json!({"outcome":{"tag":"text","value":outcome},"output_slots":{"tag":"list","items":slots},
        "effect_intent_ids":{"tag":"list","items":[]},"diagnostic_id":{"tag":"null"}})
}
fn envelope(fields: Value) -> Value {
    json!({"type":"COMPLETION_PROPOSED","payload":{"tag":"map","entries":fields}})
}
fn failure(kind: &str) -> Value {
    let user = kind == "USER_EXCEPTION";
    json!({"tag":"map","entries":{"kind":{"tag":"text","value":kind},
        "exception_type":if user { json!({"tag":"text","value":"ValueError"}) } else { json!({"tag":"null"}) },
        "captured_source_id":if user { json!({"tag":"text","value":format!("source_snapshot:sha256:{}", "a".repeat(64))}) } else { json!({"tag":"null"}) },
        "source_line":if user { json!({"tag":"int","decimal":"7"}) } else { json!({"tag":"null"}) }}})
}
fn proposal_case(
    candidate: &Value,
    outputs: &Value,
    decorated: bool,
    current: Limits,
    inline: usize,
    expected: Result<(), Error>,
) {
    let raw = identity::canonical(candidate, limits()).unwrap();
    assert_eq!(
        task_output::validate_proposal(candidate, outputs, decorated, current, inline),
        expected
    );
    assert_eq!(
        task_output::validate_proposal_read(
            FieldRead::canonical(&raw, limits()).unwrap(),
            outputs,
            decorated,
            current,
            inline
        ),
        expected
    );
}

#[test]
fn borrowed_mixed_slots_preserve_names_null_absence_and_file_state() {
    let outputs = json!([
        port("scalar", "json", false),
        port("optional", "json", true),
        port("file", "file", false)
    ]);
    let candidate = fields(
        "SUCCEEDED",
        vec![
            slot("scalar", "json", "PRESENT", Some(json!({"tag":"null"}))),
            slot("optional", "json", "ABSENT", None),
            slot("file", "file", "PRESENT", None),
        ],
    );
    let declared = DeclaredOutputSet::parse(&outputs, 3, limits()).unwrap();
    let raw = identity::canonical(&candidate, limits()).unwrap();
    for read in [
        FieldRead::Value(&candidate),
        FieldRead::canonical(&raw, limits()).unwrap(),
    ] {
        let slots = declared.propose_read(read, limits(), 65536).unwrap();
        assert!(slots.succeeded());
        assert_eq!(
            slots.names().collect::<Vec<_>>(),
            ["file", "optional", "scalar"]
        );
        assert!(matches!(
            slots.slot("file"),
            Some(ReadOutputSlot::FilePending)
        ));
        assert!(matches!(
            slots.slot("optional"),
            Some(ReadOutputSlot::Absent)
        ));
        let Some(ReadOutputSlot::Scalar(value)) = slots.slot("scalar") else {
            panic!("present null scalar");
        };
        assert!(value.equals_value(&json!({"tag":"null"})).unwrap());
        assert!(slots.slot("missing").is_none());
    }
    proposal_case(&candidate, &outputs, true, limits(), 65536, Ok(()));
}

#[test]
fn missing_null_closure_cardinality_duplicate_and_tag_errors_keep_their_gates() {
    let outputs = json!([port("result", "json", true)]);
    let good = fields(
        "SUCCEEDED",
        vec![slot(
            "result",
            "json",
            "PRESENT",
            Some(json!({"tag":"null"})),
        )],
    );
    let mut cases = vec![
        (json!(null), "INVALID_TASK_COMPLETION"),
        (fields("SUCCEEDED", vec![]), "MISSING_REQUIRED_OUTPUT"),
        (
            fields("FAILED", vec![slot("result", "json", "ABSENT", None)]),
            "FAILED_TASK_OUTPUT",
        ),
    ];
    let mut missing = good.clone();
    missing.as_object_mut().unwrap().remove("output_slots");
    cases.push((missing, "INVALID_FIELDS"));
    let mut null = good.clone();
    null["output_slots"] = Value::Null;
    cases.push((null, "INVALID_OUTPUT_SLOT"));
    let mut failure_null = good.clone();
    failure_null["failure"] = Value::Null;
    cases.push((failure_null, "INVALID_TASK_FAILURE"));
    let mut extra = good.clone();
    extra["unexpected"] = json!(true);
    cases.push((extra, "INVALID_FIELDS"));
    let mut literal = good.clone();
    literal["output_slots"]["items"][0]["entries"]["codec"]["extra"] = json!(true);
    cases.push((literal, "OUTPUT_SLOT_CONTRACT_MISMATCH"));
    let mut invalid = good.clone();
    invalid["output_slots"]["items"][0]["entries"]["value"] = json!({"tag":"invalid"});
    // The exact tagged error is shared with the existing Value validator.
    let expected = task_output::validate_proposal(&invalid, &outputs, true, limits(), 65536);
    assert!(expected.is_err());
    proposal_case(&invalid, &outputs, true, limits(), 65536, expected);
    for (candidate, error) in cases {
        proposal_case(
            &candidate,
            &outputs,
            true,
            limits(),
            65536,
            Err(Error(error)),
        );
    }
    let two = json!([port("a", "json", false), port("b", "json", false)]);
    let duplicate = fields(
        "SUCCEEDED",
        vec![
            slot("a", "json", "PRESENT", Some(json!({"tag":"null"}))),
            slot("a", "json", "ABSENT", None),
        ],
    );
    proposal_case(
        &duplicate,
        &two,
        true,
        limits(),
        65536,
        Err(Error("DUPLICATE_OUTPUT_SLOT")),
    );
}

#[test]
fn source_selection_does_not_move_current_canonical_before_failure_parsing() {
    let mut candidate = fields("SUCCEEDED", vec![]);
    candidate["failure"] = Value::Null;
    candidate["wide"] = json!("x".repeat(8192));
    let current = Limits {
        bytes: 128,
        ..limits()
    };
    proposal_case(
        &candidate,
        &json!([]),
        true,
        current,
        128,
        Err(Error("INVALID_TASK_FAILURE")),
    );
    candidate.as_object_mut().unwrap().remove("failure");
    proposal_case(
        &candidate,
        &json!([]),
        true,
        current,
        128,
        Err(Error("RESOURCE_LIMIT")),
    );
}

#[test]
fn legacy_single_file_adapter_preserves_its_error_mapping() {
    let outputs = json!([port("result", "file", false)]);
    let candidate = fields("SUCCEEDED", vec![slot("wrong", "file", "PRESENT", None)]);
    proposal_case(
        &candidate,
        &outputs,
        true,
        limits(),
        65536,
        Err(Error("INVALID_OUTPUT_SLOT")),
    );
    proposal_case(
        &fields("invalid", vec![]),
        &outputs,
        true,
        limits(),
        65536,
        Err(Error("INVALID_TASK_COMPLETION")),
    );
    let mut wide = candidate;
    wide["extra"] = json!("x".repeat(8192));
    proposal_case(
        &wide,
        &outputs,
        true,
        Limits {
            bytes: 512,
            ..limits()
        },
        65536,
        Err(Error("RESOURCE_LIMIT")),
    );
}

#[test]
fn inline_scalar_limit_and_aggregate_are_not_renewed_per_slot() {
    let scalar = json!({"tag":"text","value":"harmless ordinary SDK result"});
    let bytes = identity::canonical(&scalar, limits()).unwrap().len();
    let outputs = json!([port("a", "json", false), port("b", "json", false)]);
    let candidate = fields(
        "SUCCEEDED",
        vec![
            slot("a", "json", "PRESENT", Some(scalar.clone())),
            slot("b", "json", "PRESENT", Some(scalar)),
        ],
    );
    proposal_case(&candidate, &outputs, true, limits(), bytes * 2, Ok(()));
    proposal_case(
        &candidate,
        &outputs,
        true,
        limits(),
        bytes * 2 - 1,
        Err(Error("RESOURCE_LIMIT")),
    );
    proposal_case(
        &candidate,
        &outputs,
        true,
        limits(),
        bytes - 1,
        Err(Error("RESOURCE_LIMIT")),
    );
}

#[test]
fn undecorated_ignores_declared_schema_and_retains_unsupported_mapping() {
    let ignored = json!([{"schema_id":"invalid ignored schema"}]);
    let good = fields("SUCCEEDED", vec![]);
    proposal_case(&good, &ignored, false, limits(), 65536, Ok(()));
    assert_eq!(
        scalar_output::proposal_result(&good, &ignored, false, limits(), 65536),
        Ok(None)
    );
    let raw = identity::canonical(&good, limits()).unwrap();
    assert!(
        scalar_output::proposal_result_read(
            FieldRead::canonical(&raw, limits()).unwrap(),
            &ignored,
            false,
            limits(),
            65536
        )
        .unwrap()
        .is_none()
    );
    let invalid = fields("FAILED", vec![json!(null)]);
    proposal_case(
        &invalid,
        &ignored,
        false,
        limits(),
        65536,
        Err(Error("UNSUPPORTED_TASK_COMPLETION")),
    );
}

#[test]
fn failure_projection_and_provider_private_source_priority_are_shared() {
    let mut candidate = fields("FAILED", vec![]);
    candidate["failure"] = failure("USER_EXCEPTION");
    let raw = identity::canonical(&candidate, limits()).unwrap();
    let read = FieldRead::canonical(&raw, limits()).unwrap();
    let owned = TaskFailureDiagnostic::parse(&candidate)
        .unwrap()
        .unwrap()
        .projection("module");
    assert_eq!(
        TaskFailureDiagnostic::parse_read(read)
            .unwrap()
            .unwrap()
            .projection("module"),
        owned
    );
    for (private, provider, expected) in [
        (true, true, "UNSUPPORTED_TASK_FAILURE"),
        (true, false, "PRIVATE_TASK_FAILURE_REFUSED"),
        (false, false, "TASK_FAILURE_SOURCE_MISMATCH"),
    ] {
        assert_eq!(
            TaskFailureDiagnostic::validate_context_read(read, "wrong", private, provider),
            Err(Error(expected))
        );
        assert_eq!(
            TaskFailureDiagnostic::validate_context(&candidate, "wrong", private, provider),
            Err(Error(expected))
        );
    }
}

#[test]
fn restrictive_policy_keeps_contract_gate_private_failure_and_exact_payload() {
    let outputs = json!([port("result", "json", false)]);
    let mut private = fields("FAILED", vec![]);
    private["failure"] = failure("PRIVATE_EXCEPTION_SUPPRESSED");
    let mut user = private.clone();
    user["failure"] = failure("USER_EXCEPTION");
    let mut null = private.clone();
    null["failure"] = Value::Null;
    let mut extra = private.clone();
    extra["extra"] = json!({"tag":"null"});
    let success = fields(
        "SUCCEEDED",
        vec![slot(
            "result",
            "json",
            "PRESENT",
            Some(json!({"tag":"null"})),
        )],
    );
    let harmless = fields(
        "SUCCEEDED",
        vec![slot(
            "result",
            "json",
            "PRESENT",
            Some(json!({"tag":"text","value":"harmless"})),
        )],
    );
    for (candidate, expected) in [
        (private, Ok(())),
        (success, Ok(())),
        (user, Err(Error("SECRET_OUTPUT_REFUSED"))),
        (null, Err(Error("INVALID_TASK_FAILURE"))),
        (extra, Err(Error("SECRET_OUTPUT_REFUSED"))),
        (harmless, Err(Error("SECRET_OUTPUT_REFUSED"))),
    ] {
        let proposal = envelope(candidate);
        let raw = identity::canonical(&proposal, limits()).unwrap();
        assert_eq!(
            task_output::validate_restrictive_secret_completion(&proposal, &outputs),
            expected
        );
        assert_eq!(
            task_output::validate_restrictive_secret_completion_read(
                FieldRead::canonical(&raw, limits()).unwrap(),
                &outputs
            ),
            expected
        );
    }
    assert_eq!(
        task_output::validate_restrictive_secret_completion_read(
            FieldRead::Value(&Value::Null),
            &json!([])
        ),
        Err(Error("SECRET_OUTPUT_REFUSED"))
    );
    // The same harmless output is accepted outside restrictive mode.
    proposal_case(&harmless_fields(), &outputs, true, limits(), 65536, Ok(()));
}

fn harmless_fields() -> Value {
    fields(
        "SUCCEEDED",
        vec![slot(
            "result",
            "json",
            "PRESENT",
            Some(json!({"tag":"text","value":"harmless"})),
        )],
    )
}

#[test]
fn driver_failed_completion_stops_before_descriptor_but_inner_errors_are_refused() {
    let outputs = json!([port("result", "json", false)]);
    for (proposal, expected) in [
        (envelope(fields("FAILED", vec![])), Ok(())),
        (
            envelope(harmless_fields()),
            Err(Error("CREDENTIAL_REPORT_REFUSED")),
        ),
        (
            json!({"type":"wrong"}),
            Err(Error("CREDENTIAL_REPORT_REFUSED")),
        ),
    ] {
        let raw = identity::canonical(&proposal, limits()).unwrap();
        assert_eq!(
            credential_driver::validate_completion(
                &proposal,
                &Value::Null,
                &outputs,
                limits(),
                65536
            ),
            expected
        );
        assert_eq!(
            credential_driver::validate_completion_read(
                FieldRead::canonical(&raw, limits()).unwrap(),
                &Value::Null,
                &outputs,
                limits(),
                65536
            ),
            expected
        );
    }
}

#[test]
fn driver_success_decodes_only_the_selected_report_at_the_existing_gate() {
    let semantic = json!({"schema_version":1,"semantic_revision":1,"provider_id":"fixture.provider","operation":"observe","capability":"EXTERNAL_OBSERVATION",
        "input_fields":["account_scope","resource_scope","subject_id"],"credential_inputs":[],"report_outputs":[{"name":"metrics","kind":"METRICS","metric_names":["rows"]}]});
    let artifact = json!({"schema_version":1,"artifact_path":"builtin:fixture.py","artifact_digest":identity::blob_digest(b"original implementation"),
        "artifact_size_bytes":"23","entrypoint":"observe","executor_abi":flow_model::provider_operation::EXECUTOR_ABI});
    let descriptor =
        flow_model::provider_operation::seal_descriptor(semantic, artifact, limits()).unwrap();
    // Existing independently derived descriptor golden, not candidate authority.
    assert_eq!(
        descriptor["contract"]["contract_id"],
        "contract:sha256:05752ecc47a9a4fefe2a22d64b92f9e8059abd66279f1b72b82582d3b7068902"
    );
    let request = json!({"driver_id":"fixture.provider","operation":"observe","account_scope":"account-a","resource_scope":"warehouse.table","subject_id":"orders"});
    let body = credential_driver::contract(&request, &descriptor, None, None).unwrap();
    let authorization = json!({"credential_use":body,"descriptor":descriptor});
    let outputs = json!([port("metrics", "json", false)]);
    let metadata = json!({"tag":"map","entries":{"subject_id":{"tag":"text","value":"orders"},"values":{"tag":"map","entries":{"rows":{"tag":"text","value":"2"}}}}});
    let proposal = envelope(fields(
        "SUCCEEDED",
        vec![slot("metrics", "json", "PRESENT", Some(metadata))],
    ));
    let raw = identity::canonical(&proposal, limits()).unwrap();
    assert_eq!(
        credential_driver::validate_completion(
            &proposal,
            &authorization,
            &outputs,
            limits(),
            65536
        ),
        Ok(())
    );
    assert_eq!(
        credential_driver::validate_completion_read(
            FieldRead::canonical(&raw, limits()).unwrap(),
            &authorization,
            &outputs,
            limits(),
            65536
        ),
        Ok(())
    );
    let mut malformed = proposal;
    malformed["payload"]["entries"]["output_slots"]["items"][0]["entries"]["value"]["entries"]["values"]
        ["entries"]["rows"] = json!({"tag":"null"});
    let raw = identity::canonical(&malformed, limits()).unwrap();
    assert_eq!(
        credential_driver::validate_completion_read(
            FieldRead::canonical(&raw, limits()).unwrap(),
            &authorization,
            &outputs,
            limits(),
            65536
        ),
        Err(Error("CREDENTIAL_REPORT_REFUSED"))
    );
}
