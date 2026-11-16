//! Syntax/semantic controls, not native admission/completion authority.
//! Independent original helpers below are frozen to the root base in the note.
use super::*;

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

fn fixture() -> (Value, Value) {
    let p = profile();
    let b = Binding {
        channel_id: format!("channel:r128:{}", "1".repeat(32)),
        incarnation: format!("incarnation:r128:{}", "2".repeat(32)),
        owner_generation: 1,
        run_id: format!("run:r128:{}", "3".repeat(32)),
        attempt_id: format!("attempt:r128:{}", "4".repeat(32)),
        segment_id: format!("segment:r128:{}", "5".repeat(32)),
        task_path: "private".into(),
    };
    let admission = object!({"binding":{"channel_id":b.channel_id,"incarnation":b.incarnation,
        "owner_generation":"1","run_id":b.run_id,"attempt_id":b.attempt_id,
        "segment_id":b.segment_id,"task_path":b.task_path},
        "context":{"source_id":format!("source_snapshot:sha256:{}","a".repeat(64)),
            "driver_authorization":null,"secret_bindings":{"credential":{}},
            "result_reporting":"RESTRICTIVE_V1",
            "callable":{"module":"rustflow_captured","qualname":"private.__wrapped__"},
            "declared_outputs":[{"name":"result","optional":false,"codec":"json",
                "codec_version":"1","schema_id":null,"managed":true}]}});
    let proposal = object!({"major":1,"minor":0,"type":"COMPLETION_PROPOSED",
        "channel_id":b.channel_id,"incarnation":b.incarnation,"owner_generation":"1",
        "run_id":b.run_id,"attempt_id":b.attempt_id,"segment_id":b.segment_id,"task_path":b.task_path,
        "message_id":worker::message_id(&b.channel_id,Sender::Worker,1,p.limits).unwrap(),"sequence":"1",
        "payload":{"tag":"map","entries":{"outcome":{"tag":"text","value":"FAILED"},
            "output_slots":{"tag":"list","items":[]},"effect_intent_ids":{"tag":"list","items":[]},
            "diagnostic_id":{"tag":"null"},"failure":{"tag":"map","entries":{
                "kind":{"tag":"text","value":"PRIVATE_EXCEPTION_SUPPRESSED"},
                "exception_type":{"tag":"null"},"captured_source_id":{"tag":"null"},
                "source_line":{"tag":"null"}}}}}});
    (admission, proposal)
}

fn check(admission: &Value, proposal: &Value, current: &OperationalProfile) {
    let source = profile().limits;
    let bytes = identity::canonical(admission, source).unwrap();
    // Completely SOURCE-validate the full candidate, including unknown fields.
    let canonical = identity::CanonicalValue::from_canonical_bytes(bytes, source).unwrap();
    let raw = CompletionRead::new(JsonRead::Canonical {
        raw: canonical.as_bytes(),
        limits: source,
    })
    .unwrap();
    assert_eq!(
        raw.decorated(),
        Ok(flow_model::task_context::uses_sdk(
            &admission["context"]["callable"]
        ))
    );
    let expected = original_validate_proposal(admission, proposal, current);
    assert_eq!(
        super::super::validate_proposal(admission, proposal, current),
        expected
    );
    assert_eq!(
        super::super::validate_proposal_read(
            raw,
            flow_model::json::FieldRead::Value(proposal),
            current
        ),
        expected
    );
    let proposal_bytes = identity::canonical(proposal, source).unwrap();
    let borrowed_proposal =
        flow_model::json::FieldRead::canonical(&proposal_bytes, source).unwrap();
    assert_eq!(
        super::super::validate_proposal_read(raw, borrowed_proposal, current),
        expected,
        "borrowed proposal must retain pre-worker policy and CURRENT gate order"
    );
    let files = serde_json::Map::new();
    assert_eq!(
        super::super::output_results_read(raw, proposal, current, &files),
        original_output_results(admission, proposal, current, &files)
    );
    for outcome in ["SUCCEEDED", "FAILED", "other"] {
        let managed = flow_model::task_context::uses_sdk(&admission["context"]["callable"])
            || admission["context"]["declared_outputs"] == object!([]);
        assert_eq!(
            raw.output_committed(outcome),
            Ok(outcome == "SUCCEEDED" && managed)
        );
        assert_eq!(
            raw.output_status(outcome),
            Ok(if managed {
                if outcome == "SUCCEEDED" {
                    "COMPLETE"
                } else {
                    "MISSING"
                }
            } else {
                "NOT_RUN"
            })
        );
    }
    assert_eq!(
        raw.provider_observation(9),
        Ok(original_provider_observation(admission, 9))
    );
}

#[test]
fn callable_classification_preserves_large_source_quota_and_late_parse_errors() {
    let p = profile();
    // Retain the existing 543613-byte adversarial shape as unselected DATA.
    // Build only bytes, never an expected whole callable/admission Value tree.
    // It exceeds this unchanged profile's 100000-node limit. Keep that refusal,
    // not a giant success premise or a smaller replacement positive.
    let chain = format!("{}0{}", r#"{"":"#.repeat(60), "}".repeat(60));
    let forest = format!(r#"{{"payload":[{}]}}"#, vec![chain; 1_800].join(","));
    assert_eq!(forest.len(), 543_613);
    for qualname in ["plain", "task.__wrapped__"] {
        // Keep payload directly on the callable, so the full enclosing source
        // still fits depth64; do not shrink the retained adversarial forest.
        let callable = format!(
            r#"{},"qualname":"{qualname}"}}"#,
            &forest[..forest.len() - 1]
        );
        let raw = format!(r#"{{"context":{{"callable":{callable}}}}}"#);
        let selected = CompletionRead::new(JsonRead::Canonical {
            raw: raw.as_bytes(),
            limits: p.limits,
        });
        assert!(matches!(selected, Err(Error("RESOURCE_LIMIT"))));
        assert_eq!(
            flow_model::task_context::uses_sdk_from_bytes(callable.as_bytes(), p.limits),
            Err(Error("RESOURCE_LIMIT"))
        );
    }
    // The shared predicate does not return early on provider kind before the
    // original full structural parse/limits/trailing-data gate has completed.
    for raw in [
        br#"{"kind":"provider_operation","z":[1.0]}"#.as_slice(),
        br#"{"kind":"provider_operation","z":{"a":0,"a":1}}"#,
        br#"{"kind":"provider_operation"} trailing"#,
    ] {
        let original =
            json::parse(raw, p.limits).map(|value| flow_model::task_context::uses_sdk(&value));
        assert_eq!(
            flow_model::task_context::uses_sdk_from_bytes(raw, p.limits),
            original
        );
    }
}

#[test]
fn original_order_failure_reporting_binding_and_current_limits() {
    let p = profile();
    let (admission, proposal) = fixture();
    assert!(original_validate_proposal(&admission, &proposal, &p).is_ok());
    check(&admission, &proposal, &p);
    let mut bad_failure = proposal.clone();
    bad_failure["payload"]["entries"]["failure"]["entries"] = object!({
        "kind":{"tag":"text","value":"USER_EXCEPTION"},
        "exception_type":{"tag":"text","value":"ValueError"},
        "captured_source_id":{"tag":"text","value":admission["context"]["source_id"]},
        "source_line":{"tag":"int","decimal":"7"}});
    bad_failure["message_id"] = "wrong".into();
    let mut bad_binding = admission.clone();
    bad_binding["binding"]["owner_generation"] = "01".into();
    assert_eq!(
        original_validate_proposal(&bad_binding, &bad_failure, &p),
        Err(Error("PRIVATE_TASK_FAILURE_REFUSED"))
    );
    check(&bad_binding, &bad_failure, &p);
    let mut no_failure = proposal.clone();
    no_failure["payload"]["entries"]
        .as_object_mut()
        .unwrap()
        .remove("failure");
    no_failure["message_id"] = "wrong".into();
    assert_eq!(
        original_validate_proposal(&bad_binding, &no_failure, &p),
        Err(Error("INVALID_COUNTER"))
    );
    check(&bad_binding, &no_failure, &p);
    bad_binding["binding"]
        .as_object_mut()
        .unwrap()
        .remove("channel_id");
    assert_eq!(
        original_validate_proposal(&bad_binding, &no_failure, &p),
        Err(Error("CORRUPT_STORE"))
    );
    check(&bad_binding, &no_failure, &p);
    for field in [
        "driver_authorization",
        "secret_bindings",
        "result_reporting",
        "source_id",
        "callable",
        "declared_outputs",
    ] {
        for replacement in [
            None,
            Some(Value::Null),
            Some(object!([])),
            Some(object!({})),
            Some(object!("wrong")),
            Some(object!({"late":"x".repeat(8192)})),
        ] {
            let mut candidate = admission.clone();
            match replacement {
                None => {
                    candidate["context"].as_object_mut().unwrap().remove(field);
                }
                Some(value) => {
                    candidate["context"][field] = value;
                }
            }
            check(&candidate, &proposal, &p);
            check(&candidate, &no_failure, &p);
        }
    }
    let mut missing = admission.clone();
    missing["context"]
        .as_object_mut()
        .unwrap()
        .remove("result_reporting");
    let mut null = missing.clone();
    null["context"]["result_reporting"] = Value::Null;
    assert_eq!(
        original_validate_proposal(&null, &no_failure, &p),
        Err(Error("UNSUPPORTED_RESULT_REPORTING"))
    );
    assert_ne!(
        original_validate_proposal(&missing, &no_failure, &p),
        original_validate_proposal(&null, &no_failure, &p)
    );
    for which in 0..4 {
        let mut current = profile();
        match which {
            0 => current.limits.bytes = 128,
            1 => current.limits.nodes = 1,
            2 => current.limits.depth = 1,
            _ => current.limits.integer_digits = 1,
        }
        check(&admission, &proposal, &current);
    }
}

#[test]
fn selected_fragments_observation_and_no_schema_on_undecorated_empty_outputs() {
    let p = profile();
    let (mut admission, proposal) = fixture();
    admission["context"]["callable"] = object!({"qualname":"plain","unselected":"x".repeat(8192)});
    admission["context"]["declared_outputs"] =
        object!([{"codec":"wrong","schema":{"late":[{},{}]}}]);
    check(&admission, &proposal, &p);
    admission["context"]["driver_authorization"] = object!({
        "descriptor":{"contract":{"capability":"EXTERNAL_OBSERVATION","provider_id":"p",
            "operation":"o","contract_id":"c","ignored":"x".repeat(8192)},
            "implementation":{"implementation_id":"i","ignored":[{},{}]}},
        "credential_use":{"account_scope":null,"resource_scope":{"tag":"scope"}},
        "ignored":"x".repeat(8192)});
    admission["context"]["callable"]["resource_ref"] = object!({"ref":"r"});
    check(&admission, &proposal, &p);
}

#[test]
fn borrowed_proposal_keeps_policy_and_binding_priority_over_late_containers() {
    let p = profile();
    let (mut admission, proposal) = fixture();
    admission["context"]["secret_bindings"] = object!({});
    admission["context"]["declared_outputs"] = object!([]);
    admission["context"]["callable"]["qualname"] = "plain".into();
    let mut no_failure = proposal.clone();
    no_failure["payload"]["entries"]
        .as_object_mut()
        .unwrap()
        .remove("failure");
    check(&admission, &no_failure, &p);

    let wide = Value::Array(vec![object!({"late":[{},{}]}); 4096]);
    for candidate in [Value::Null, object!({}), wide.clone()] {
        check(&admission, &candidate, &p);
    }
    let mut envelope = no_failure.clone();
    envelope["payload"] = wide;
    check(&admission, &envelope, &p);
    envelope["major"] = 2.into();
    let mut current = p.clone();
    current.limits.bytes = 32;
    assert_eq!(
        original_validate_proposal(&admission, &envelope, &current),
        Err(Error("UNSUPPORTED_PROTOCOL"))
    );
    check(&admission, &envelope, &current);

    // Policy still precedes worker Binding, even for a malformed proposal.
    admission["binding"]["owner_generation"] = "01".into();
    admission["context"]["driver_authorization"] = object!({});
    assert_eq!(
        original_validate_proposal(&admission, &object!([]), &p),
        Err(Error("CREDENTIAL_REPORT_REFUSED"))
    );
    check(&admission, &object!([]), &p);
    admission["context"]["driver_authorization"] = Value::Null;
    admission["context"]["secret_bindings"] = object!({"credential":{}});
    assert_eq!(
        original_validate_proposal(&admission, &object!([]), &p),
        Err(Error("SECRET_OUTPUT_REFUSED"))
    );
    check(&admission, &object!([]), &p);
}

#[test]
fn borrowed_file_results_remain_data_until_native_slot_admission() {
    use super::super::{FileCandidates, OutputCandidate, output_candidates_read};
    use flow_model::json::FieldRead;
    let p = profile();
    let (mut admission, mut proposal) = fixture();
    admission["context"]["declared_outputs"][0]["codec"] = "file".into();
    let fields = &mut proposal["payload"]["entries"];
    fields.as_object_mut().unwrap().remove("failure");
    fields["outcome"] = object!({"tag":"text","value":"SUCCEEDED"});
    fields["output_slots"] = object!({"tag":"list","items":[{"tag":"map","entries":{
        "output_name":{"tag":"text","value":"result"},"presence":{"tag":"text","value":"PRESENT"},
        "codec":{"tag":"text","value":"file"},"codec_version":{"tag":"text","value":"1"},"schema_id":{"tag":"null"}}}]});
    let admission = CompletionRead::new(JsonRead::Value(&admission)).unwrap();
    let proposal_bytes = identity::canonical(&proposal, p.limits).unwrap();
    let proposal = FieldRead::canonical(&proposal_bytes, p.limits).unwrap();
    // The output helper must not turn a malformed file Result into an owned
    // tree, nor validate it ahead of the native slot/projection proofs.
    for value in [
        Value::Null,
        object!([]),
        Value::Array(vec![object!({"late":0}); 4096]),
    ] {
        let bytes = identity::canonical(&value, p.limits).unwrap();
        let file = FieldRead::canonical(&bytes, p.limits).unwrap();
        let files = std::collections::BTreeMap::from([("result".to_owned(), Some(file))]);
        let result =
            output_candidates_read(admission, proposal, &p, FileCandidates::Borrowed(&files))
                .unwrap();
        match result["result"].1.as_ref().unwrap() {
            OutputCandidate::File(Some(candidate)) => {
                assert!(candidate.as_value().is_none());
                assert_eq!(candidate.equals_value(&value), Ok(true));
            }
            _ => panic!("file candidate was not retained as borrowed DATA"),
        }
    }
    let files = std::collections::BTreeMap::from([("result".to_owned(), None)]);
    let result =
        output_candidates_read(admission, proposal, &p, FileCandidates::Borrowed(&files)).unwrap();
    assert!(matches!(
        result["result"].1,
        Some(OutputCandidate::File(None))
    ));
    assert_eq!(
        output_slots::events_read(
            "file",
            result["result"]
                .1
                .as_ref()
                .map(OutputCandidate::read)
                .transpose()
                .unwrap()
        ),
        2
    );
    let missing = std::collections::BTreeMap::new();
    assert!(matches!(
        output_candidates_read(admission, proposal, &p, FileCandidates::Borrowed(&missing)),
        Err(Error("INSTALLED_BLOB_REQUIRED"))
    ));
}

#[test]
fn canonical_scalar_candidates_keep_encoding_until_the_explicit_owned_boundary() {
    use super::super::{FileCandidates, OutputCandidate, output_candidates_read};
    use flow_model::json::FieldRead;
    let p = profile();
    let (admission, mut proposal) = fixture();
    let empty_files = serde_json::Map::new();
    let borrowed_files = std::collections::BTreeMap::new();
    for scalar in [
        object!({"tag":"null"}),
        object!({"tag":"bool","value":true}),
        object!({"tag":"int","decimal":"-123"}),
        object!({"tag":"text","value":"escaped\nλ😀"}),
        object!({"tag":"list","items":[{"tag":"null"},{"tag":"text","value":"x"}]}),
        object!({"tag":"map","entries":{"a":{"tag":"null"},"λ":{"tag":"int","decimal":"7"}}}),
    ] {
        let fields = &mut proposal["payload"]["entries"];
        fields.as_object_mut().unwrap().remove("failure");
        fields["outcome"] = object!({"tag":"text","value":"SUCCEEDED"});
        fields["output_slots"] = object!({"tag":"list","items":[{"tag":"map","entries":{
            "output_name":{"tag":"text","value":"result"},"presence":{"tag":"text","value":"PRESENT"},
            "codec":{"tag":"text","value":"json"},"codec_version":{"tag":"text","value":"1"},
            "schema_id":{"tag":"null"},"value":scalar}}]});
        let expected = original_output_results(&admission, &proposal, &p, &empty_files).unwrap();
        // The old owned API remains owned. The native reader's SOURCE encoding
        // chooses representation only, not different Model/domain semantics.
        let owned = super::super::output_results(&admission, &proposal, &p, &empty_files).unwrap();
        assert_eq!(owned, expected);
        let raw = identity::canonical(&proposal, p.limits).unwrap();
        let mut candidates = output_candidates_read(
            CompletionRead::new(JsonRead::Value(&admission)).unwrap(),
            FieldRead::canonical(&raw, p.limits).unwrap(),
            &p,
            FileCandidates::Borrowed(&borrowed_files),
        )
        .unwrap();
        let (codec, candidate) = candidates.remove("result").unwrap();
        assert_eq!(codec, "json");
        let Some(OutputCandidate::EncodedScalar(candidate)) = candidate else {
            panic!("canonical scalar was expanded before native proofs");
        };
        let read = candidate.source_read().unwrap();
        assert!(read.as_value().is_none());
        assert!(
            read.equals_value(expected["result"].1.as_ref().unwrap())
                .unwrap()
        );
        assert_eq!(
            candidate.into_owned().unwrap(),
            *expected["result"].1.as_ref().unwrap()
        );
    }
}

#[test]
fn encoded_output_views_match_owned_views_without_hydrating_results() {
    use super::super::{
        FileCandidates, OutputCandidate, ReconstructedOutput, output_candidates_read,
        reconstructed_outputs_match,
    };
    use flow_model::json::FieldRead;
    let p = profile();
    let (admission, mut proposal) = fixture();
    let files = std::collections::BTreeMap::new();
    for scalar in [
        object!({"tag":"null"}),
        object!({"tag":"text","value":"escaped\nλ😀"}),
        object!({"tag":"list","items":[{"tag":"null"},{"tag":"bool","value":true}]}),
        object!({"tag":"map","entries":{"λ":{"tag":"null"},"a":{"tag":"int","decimal":"7"}}}),
    ] {
        let fields = &mut proposal["payload"]["entries"];
        fields.as_object_mut().unwrap().remove("failure");
        fields["outcome"] = object!({"tag":"text","value":"SUCCEEDED"});
        fields["output_slots"] = object!({"tag":"list","items":[{"tag":"map","entries":{
            "output_name":{"tag":"text","value":"result"},"presence":{"tag":"text","value":"PRESENT"},
            "codec":{"tag":"text","value":"json"},"codec_version":{"tag":"text","value":"1"},
            "schema_id":{"tag":"null"},"value":scalar}}]});
        let expected_result =
            original_output_results(&admission, &proposal, &p, &serde_json::Map::new())
                .unwrap()
                .remove("result")
                .unwrap()
                .1
                .unwrap();
        let raw = identity::canonical(&proposal, p.limits).unwrap();
        let mut candidates = output_candidates_read(
            CompletionRead::new(JsonRead::Value(&admission)).unwrap(),
            FieldRead::canonical(&raw, p.limits).unwrap(),
            &p,
            FileCandidates::Borrowed(&files),
        )
        .unwrap();
        let Some(OutputCandidate::EncodedScalar(result)) = candidates.remove("result").unwrap().1
        else {
            panic!("expected SOURCE-encoded scalar candidate");
        };
        assert!(result.source_read().unwrap().as_value().is_none());
        let outputs = std::collections::BTreeMap::from([
            (
                "result".to_owned(),
                ReconstructedOutput::EncodedScalar {
                    result,
                    sequence: "17".into(),
                },
            ),
            (
                "absent".to_owned(),
                ReconstructedOutput::Owned(object!({
                "presence":"ABSENT","result":null,"committed_sequence":"16"})),
            ),
        ]);
        assert!(outputs["result"].present());
        assert!(!outputs["absent"].present());
        assert_eq!(outputs["result"].sequence(), Some("17"));
        let expected = object!({"result":{"presence":"PRESENT","result":expected_result,
            "committed_sequence":"17"},"absent":{"presence":"ABSENT","result":null,
            "committed_sequence":"16"}});
        let mut cases = vec![expected.clone(), Value::Null, object!([]), object!({})];
        for field in ["presence", "result", "committed_sequence"] {
            let mut missing = expected.clone();
            missing["result"].as_object_mut().unwrap().remove(field);
            cases.push(missing);
            let mut null = expected.clone();
            null["result"][field] = Value::Null;
            cases.push(null);
        }
        let mut extra = expected.clone();
        extra["result"]["extra"] = true.into();
        cases.push(extra);
        let mut wrong = expected.clone();
        wrong["result"]["presence"] = "ABSENT".into();
        cases.push(wrong);
        let mut wrong = expected.clone();
        wrong["result"]["committed_sequence"] = "18".into();
        cases.push(wrong);
        let mut wrong = expected.clone();
        wrong["result"]["result"]["record_id"] = "different".into();
        cases.push(wrong);
        let mut wrong = expected.clone();
        wrong["absent"]["result"] = false.into();
        cases.push(wrong);
        assert!(!reconstructed_outputs_match(None, &outputs).unwrap());
        for actual in cases {
            let raw = identity::canonical(&actual, p.limits).unwrap();
            for read in [
                FieldRead::Value(&actual),
                FieldRead::canonical(&raw, p.limits).unwrap(),
            ] {
                assert_eq!(
                    reconstructed_outputs_match(Some(read), &outputs),
                    read.equals_value(&expected)
                );
            }
        }
    }
    let empty = std::collections::BTreeMap::new();
    assert!(reconstructed_outputs_match(Some(FieldRead::Value(&object!({}))), &empty).unwrap());
    assert!(!reconstructed_outputs_match(None, &empty).unwrap());
}

#[test]
fn optional_sql_text_and_process_index_comparisons_match_old_value_access() {
    use flow_model::json::FieldRead;
    let p = profile();
    let c = Connection::open_in_memory().unwrap();
    let values = [
        Value::Null,
        object!(false),
        object!(0),
        object!([]),
        object!({"late":[{},{}]}),
        object!("escaped\nλ"),
    ];
    for value in &values {
        let bytes = identity::canonical(value, p.limits).unwrap();
        let raw = FieldRead::canonical(&bytes, p.limits).unwrap();
        for selected in [None, Some(FieldRead::Value(value)), Some(raw)] {
            let expected = selected.and_then(|_| value.as_str());
            let actual = super::super::sql_text(selected);
            assert_eq!(actual.as_deref(), expected);
            let is_null: bool = c
                .query_row("SELECT ?1 IS NULL", [actual.as_deref()], |row| row.get(0))
                .unwrap();
            assert_eq!(is_null, expected.is_none());
        }
        let expected = JsonRead::Canonical {
            raw: &bytes,
            limits: p.limits,
        };
        for other in &values {
            assert_eq!(
                super::super::process_matches(Some(expected), Some(FieldRead::Value(other))),
                Ok(value == other)
            );
        }
        assert_eq!(
            super::super::process_matches(Some(expected), None),
            Ok(value.is_null())
        );
        assert_eq!(
            super::super::process_matches(None, Some(raw)),
            Ok(value.is_null())
        );
    }
}

// ORIGINAL root helpers, not calls to the newly shared oracle. Only helper
// names, layout and inlining the unchanged decorated predicate differ. Keep
// these local; syntax comparisons do not replace public/native controls.
fn original_binding(admission: &Value) -> Result<Binding, Error> {
    let b = &admission["binding"];
    let text = |key: &str| {
        b[key]
            .as_str()
            .map(str::to_owned)
            .ok_or(Error("CORRUPT_STORE"))
    };
    Ok(Binding {
        channel_id: text("channel_id")?,
        incarnation: text("incarnation")?,
        owner_generation: worker::unsigned(&text("owner_generation")?)?,
        run_id: text("run_id")?,
        attempt_id: text("attempt_id")?,
        segment_id: text("segment_id")?,
        task_path: text("task_path")?,
    })
}

fn original_validate_proposal(
    admission: &Value,
    proposal: &Value,
    profile: &OperationalProfile,
) -> Result<(String, String), Error> {
    let fields = &proposal["payload"]["entries"];
    if fields.get("failure").is_some() {
        flow_model::task_failure::TaskFailureDiagnostic::validate_context(
            fields,
            admission["context"]["source_id"].as_str().unwrap_or(""),
            admission["context"]["secret_bindings"]
                .as_object()
                .is_some_and(|items| !items.is_empty()),
            !admission["context"]["driver_authorization"].is_null(),
        )?;
    }
    if !admission["context"]["driver_authorization"].is_null() {
        flow_model::credential_driver::validate_completion(
            proposal,
            &admission["context"]["driver_authorization"],
            &admission["context"]["declared_outputs"],
            profile.limits,
            profile.limit("inline_value_bytes")?,
        )?;
    } else if admission["context"]["secret_bindings"]
        .as_object()
        .is_some_and(|values| !values.is_empty())
        && flow_model::result_reporting::ResultReporting::parse(
            admission["context"].get("result_reporting"),
        )? == flow_model::result_reporting::ResultReporting::Restrictive
    {
        flow_model::task_output::validate_restrictive_secret_completion(
            proposal,
            &admission["context"]["declared_outputs"],
        )?;
    }
    let message = worker::validate(
        proposal.clone(),
        &original_binding(admission)?,
        Sender::Worker,
        1,
        profile.limits,
    )?;
    if message.envelope["type"] != "COMPLETION_PROPOSED" {
        return Err(Error("INVALID_TASK_COMPLETION"));
    }
    let fields = &proposal["payload"]["entries"];
    flow_model::task_output::validate_proposal(
        fields,
        &admission["context"]["declared_outputs"],
        flow_model::task_context::uses_sdk(&admission["context"]["callable"]),
        profile.limits,
        profile.limit("inline_value_bytes")?,
    )?;
    let outcome = fields["outcome"]["value"]
        .as_str()
        .ok_or(Error("INVALID_TASK_COMPLETION"))?;
    if !["SUCCEEDED", "FAILED"].contains(&outcome) {
        return Err(Error("INVALID_TASK_COMPLETION"));
    }
    Ok((outcome.to_owned(), message.canonical_digest))
}

fn original_output_results(
    admission: &Value,
    proposal: &Value,
    profile: &OperationalProfile,
    files: &serde_json::Map<String, Value>,
) -> Result<OutputResults, Error> {
    use flow_model::task_output::{DeclaredOutputSet, OutputSlot};
    let empty = object!([]);
    let outputs = if flow_model::task_context::uses_sdk(&admission["context"]["callable"]) {
        &admission["context"]["declared_outputs"]
    } else {
        &empty
    };
    let declared = DeclaredOutputSet::parse(outputs, profile.limits.nodes, profile.limits)?;
    let slots = declared.propose(
        &proposal["payload"]["entries"],
        profile.limits,
        profile.limit("inline_value_bytes")?,
    )?;
    let mut results = OutputResults::new();
    let mut selected_files = std::collections::BTreeSet::new();
    for name in slots.names() {
        let codec = declared.codec(name).ok_or(Error("CORRUPT_STORE"))?;
        let result = match slots.slot(name).ok_or(Error("CORRUPT_STORE"))? {
            OutputSlot::Absent => None,
            OutputSlot::Scalar(_) => slots.inline_result(name, profile.limits)?,
            OutputSlot::FilePending => {
                selected_files.insert(name);
                Some(
                    files
                        .get(name)
                        .ok_or(Error("INSTALLED_BLOB_REQUIRED"))?
                        .clone(),
                )
            }
        };
        results.insert(name.to_owned(), (codec.to_owned(), result));
    }
    if selected_files.len() != files.len()
        || files
            .keys()
            .any(|name| !selected_files.contains(name.as_str()))
    {
        return Err(Error("UNEXPECTED_INSTALLED_BLOB"));
    }
    Ok(results)
}

fn original_provider_observation(admission: &Value, sequence: i64) -> Value {
    let authorization = &admission["context"]["driver_authorization"];
    if authorization.is_null() {
        return Value::Null;
    }
    let semantic = &authorization["descriptor"]["contract"];
    object!({"schema_version":1,"classification":if semantic["capability"]=="EXTERNAL_OBSERVATION"{"PROVIDER_CLAIM"}else{"IMPLEMENTATION_REPORTED_METRICS"},
        "provider_id":semantic["provider_id"],"operation":semantic["operation"],"contract_id":semantic["contract_id"],
        "implementation_id":authorization["descriptor"]["implementation"]["implementation_id"],"resource_ref":admission["context"]["callable"]["resource_ref"],
        "account_scope":authorization["credential_use"]["account_scope"],"resource_scope":authorization["credential_use"]["resource_scope"],
        "producer_binding":admission["binding"],"native_committed_cut":sequence.to_string(),"reference_strength":"OPAQUE_PROVIDER_TOKEN",
        "external_availability":"UNVERIFIED","metric_authority":"IMPLEMENTATION_REPORTED","check_authority":"PROVIDER_REPORTED_NOT_NATIVE_EVIDENCE",
        "native_required_checks":"NOT_RUN","publication_authority":false})
}
