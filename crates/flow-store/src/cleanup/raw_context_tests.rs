//! Selector/proof-payload controls, not native positive cleanup authority.
use super::*;

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap()
}

fn legacy(command: &Value) -> TaskCommand<'_> {
    TaskCommand::Legacy(runtime_admissions::CommandView::Raw(command))
}

fn original_proof(proof: Option<&Value>, context: &Value) -> Result<(), Error> {
    if proof != context.get("cleanup_scope") {
        return Err(Error("CORRUPT_STORE"));
    }
    if let Some(proof) = proof {
        let cut = context["read_cut"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        for field in [
            "scope_sequence",
            "workflow_terminal_sequence",
            "setup_completion_sequence",
        ] {
            if proof[field]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .is_none_or(|sequence| sequence > cut)
            {
                return Err(Error("CORRUPT_STORE"));
            }
        }
    }
    Ok(())
}

#[test]
fn raw_cleanup_proof_selection_preserves_presence_and_sequence_bounds() {
    let p = profile();
    let valid = object!({"scope_sequence":"2", "workflow_terminal_sequence":"3",
        "setup_completion_sequence":"4", "ownership_observation":{"handle":"λ"}});
    let mut proofs = vec![None, Some(Value::Null), Some(valid.clone())];
    for field in [
        "scope_sequence",
        "workflow_terminal_sequence",
        "setup_completion_sequence",
    ] {
        for value in [Value::Null, object!(4), object!("bad"), object!("6")] {
            let mut proof = valid.clone();
            proof[field] = value;
            proofs.push(Some(proof));
        }
        let mut proof = valid.clone();
        proof.as_object_mut().unwrap().remove(field);
        proofs.push(Some(proof));
    }
    for proof in &proofs {
        let mut contexts = vec![
            object!({}),
            object!({"cleanup_scope":null}),
            object!({"cleanup_scope":{}, "read_cut":"5"}),
            Value::Null,
            object!([]),
        ];
        if let Some(proof) = proof {
            for cut in [
                Value::Null,
                object!(5),
                object!("bad"),
                object!("3"),
                object!("4"),
                object!("5"),
            ] {
                contexts.push(object!({"cleanup_scope":proof, "read_cut":cut}));
            }
            contexts.push(object!({"cleanup_scope":proof}));
        }
        for context in contexts {
            let expected = original_proof(proof.as_ref(), &context);
            assert_eq!(
                verify_historical_proof(proof.as_ref(), JsonRead::Value(&context)),
                expected
            );
            let bytes = canonical(&context, &p).unwrap();
            assert_eq!(
                verify_historical_proof(
                    proof.as_ref(),
                    JsonRead::Canonical {
                        raw: &bytes,
                        limits: p.limits,
                    }
                ),
                expected
            );
        }
    }
    // No native proof means no cut decoding, but present null is not absence.
    assert_eq!(
        verify_historical_proof(None, JsonRead::Value(&object!({"read_cut":[]}))),
        Ok(())
    );
    assert_eq!(
        verify_historical_proof(None, JsonRead::Value(&object!({"cleanup_scope":null}))),
        Err(Error("CORRUPT_STORE"))
    );
}

#[test]
fn cleanup_proof_equality_does_not_encode_native_expectation() {
    let p = profile();
    let context = b"{\"cleanup_scope\":null,\"read_cut\":[]}";
    let proof = object!({"ownership_observation":[1.5]});
    // Candidate is canonical; the native expectation is not encoder-compatible.
    assert_eq!(
        verify_historical_proof(
            Some(&proof),
            JsonRead::Canonical {
                raw: context,
                limits: p.limits,
            }
        ),
        Err(Error("CORRUPT_STORE"))
    );
}

#[test]
fn legacy_cleanup_keeps_path_then_role_encoder_before_native_read() {
    let mut p = profile();
    let c = Connection::open_in_memory().unwrap();
    for construction in [Value::Null, object!({"arbitrary":[1,2]}), object!(1.5)] {
        let command = object!({"arguments":{"construction_id":construction}});
        assert_eq!(
            check_task_reservation(&c, &p, &command, None),
            Err(Error("INVALID_TASK_PATH"))
        );
        let command = object!({"arguments":{"construction_id":construction, "task_path":"down"}});
        let expected = role_key(&construction, "down", &p).and_then(|key| read(&c, &p, &key));
        assert_eq!(check_task_reservation(&c, &p, &command, None), expected);
        assert_eq!(
            check_task_reservation_with_selectors(&c, &p, legacy(&command), Some(1)),
            expected
        );
    }
    p.limits.bytes = 1;
    let command = object!({"arguments":{"task_path":"down", "construction_id":"construction"}});
    let expected = role_key(&command["arguments"]["construction_id"], "down", &p).unwrap_err();
    assert_eq!(
        check_task_reservation(&c, &p, &command, None),
        Err(expected)
    );
    // Historical payload mismatch must not overtake the original role encoder.
    assert_eq!(
        verify_historical_admission_with_selectors(
            &c,
            &p,
            legacy(&command),
            JsonRead::Canonical {
                raw: b"{\"cleanup_scope\":null}",
                limits: profile().limits,
            },
            1
        ),
        Err(expected)
    );
}

#[test]
fn unreserved_cleanup_keeps_present_null_command_and_context_distinct() {
    let p = profile();
    let c = Connection::open_in_memory().unwrap();
    // Empty native lookup tables only; no manufactured lifecycle evidence.
    c.execute_batch("CREATE TABLE facts(entity_id TEXT, kind TEXT, sequence INTEGER);
        CREATE TABLE read_projection_versions(projection_name TEXT, projection_version TEXT, entity_key TEXT);").unwrap();
    let command = object!({"arguments":{"task_path":"down"}});
    assert_eq!(review_task(&c, &p, &command), Ok(None));
    for context in [
        object!({"read_cut":[]}),
        object!({"cleanup_scope":null}),
        object!({"cleanup_scope":{}}),
    ] {
        let bytes = canonical(&context, &p).unwrap();
        assert_eq!(
            verify_historical_admission_with_selectors(
                &c,
                &p,
                legacy(&command),
                JsonRead::Canonical {
                    raw: &bytes,
                    limits: p.limits,
                },
                1
            ),
            verify_historical_admission(&c, &p, &command, &context, 1)
        );
    }
    let mut present_null = command;
    present_null["arguments"]["cleanup_scope_id"] = Value::Null;
    assert_eq!(
        review_task(&c, &p, &present_null),
        Err(Error("CLEANUP_SCOPE_MISMATCH"))
    );
    assert_eq!(
        verify_historical_admission_with_selectors(
            &c,
            &p,
            legacy(&present_null),
            JsonRead::Canonical {
                raw: b"{}",
                limits: p.limits,
            },
            1
        ),
        Err(Error("CLEANUP_SCOPE_MISMATCH"))
    );
}
