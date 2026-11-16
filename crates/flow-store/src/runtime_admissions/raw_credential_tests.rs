//! Representation and independent Definition rejection, not native authority.
use super::*;

#[test]
fn raw_task_key_keeps_encoded_limits_fallback_errors_and_exact_work() {
    let p = profile();
    let body = candidate(&p, false);
    let bytes = canonical(&body, &p).unwrap();
    let raw = RawCommandEncoding {
        candidate: raw_binding::Candidate::read(&bytes, p.limits).unwrap(),
        digest: body["request_digest"].as_str().unwrap().to_owned(),
        limits: p.limits,
    };
    let encoded = CommandEncoding {
        command: &body["command"],
        digest: &raw.digest,
        limits: p.limits,
    };
    let mut profiles = vec![p.clone()];
    for field in ["bytes", "nodes", "depth", "digits"] {
        for short in [false, true] {
            let mut other = p.clone();
            match field {
                "bytes" => other.limits.bytes = if short { 1 } else { p.limits.bytes + 1 },
                "nodes" => other.limits.nodes = if short { 1 } else { p.limits.nodes + 1 },
                "depth" => other.limits.depth = if short { 0 } else { p.limits.depth - 1 },
                _ => {
                    other.limits.integer_digits = if short {
                        0
                    } else {
                        p.limits.integer_digits - 1
                    }
                }
            }
            profiles.push(other);
        }
    }
    let c = Connection::open_in_memory().unwrap();
    for other in profiles {
        let old_op =
            read_operation::Operation::begin(&c, &other, std::time::Instant::now()).unwrap();
        expansion_children::take_command_key_probe();
        let before = read_operation::remaining_work(&c);
        let old = expansion_children::task_cache_key(
            &c,
            &other,
            CommandView::Encoded(&encoded),
            "definition:toy/λ",
        );
        let old_work = before - read_operation::remaining_work(&c);
        let old_probe = expansion_children::take_command_key_probe();
        let old = old_op.finish(&c, old);

        let new_op =
            read_operation::Operation::begin(&c, &other, std::time::Instant::now()).unwrap();
        let before = read_operation::remaining_work(&c);
        let new = expansion_children::task_cache_key_for_raw_command(
            &c,
            &other,
            &raw,
            "definition:toy/λ",
        );
        let new_work = before - read_operation::remaining_work(&c);
        let new_probe = expansion_children::take_command_key_probe();
        let new = new_op.finish(&c, new);
        assert_eq!(new, old);
        assert_eq!(new_work, old_work);
        assert_eq!(new_probe, old_probe);
    }
}

#[test]
fn raw_task_resolution_still_rejects_independent_malformed_definitions() {
    let p = profile();
    let body = candidate(&p, false);
    let bytes = canonical(&body, &p).unwrap();
    let raw = RawCommandEncoding {
        candidate: raw_binding::Candidate::read(&bytes, p.limits).unwrap(),
        digest: body["request_digest"].as_str().unwrap().to_owned(),
        limits: p.limits,
    };
    let c = Connection::open_in_memory().unwrap();
    for definition in [
        Value::Null,
        object!({}),
        object!({"schema_version":1,"record_type":"definition","record_id":"definition:forged","payload":{}}),
        object!({"payload":{"number":1.5}}),
    ] {
        let old_op = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        let old = expansion_children::task_view_for_command_view(
            &c,
            &p,
            CommandView::Raw(&body["command"]),
            &definition,
        )
        .map(|_| ());
        let old = old_op.finish(&c, old);
        assert!(old.is_err());
        let new_op = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        let new =
            expansion_children::task_view_for_raw_command(&c, &p, &raw, &definition).map(|_| ());
        assert_eq!(new_op.finish(&c, new), old);
    }
}

#[test]
fn raw_credential_closure_and_binding_errors_keep_original_priority_at_zero_work() {
    let p = profile();
    let mut body = candidate(&p, false);
    let mut context = Value::Object(
        crate::workspace::task_context::CONTEXT_REQUIRED_FIELDS
            .iter()
            .map(|field| ((*field).into(), Value::Null))
            .collect(),
    );
    context["definition_id"] = "definition:negative-only".into();
    context["construction_id"] = body["command"]["arguments"]["construction_id"].clone();
    context["task_path"] = body["command"]["arguments"]["task_path"].clone();
    context["result_reporting"] = "RESTRICTIVE_V1".into();
    // Deliberately invalid native reporting and Definition. Every targeted
    // negative must return before any task proof/SQL; no positive authority.
    let construction_value = object!({
        "request_digest":body["command"]["arguments"]["construction_request_digest"],
        "definition":{"record_id":"definition:negative-only"},
        "command":{"arguments":{"result_reporting":1}}
    });
    let size = canonical(&construction_value, &p).unwrap().len();
    let construction = read_operation::ReadValue::with_size_bound(construction_value, size);
    let c = Connection::open_in_memory().unwrap();
    for fault in [
        "missing-context-field",
        "context-binding",
        "native-reporting",
    ] {
        let mut changed = context.clone();
        let expected = match fault {
            "missing-context-field" => {
                changed.as_object_mut().unwrap().remove("status");
                changed["definition_id"] = "wrong".into();
                "CORRUPT_STORE"
            }
            "context-binding" => {
                changed["definition_id"] = "wrong".into();
                "CREDENTIAL_DRIVER_BINDING_MISMATCH"
            }
            _ => "UNSUPPORTED_RESULT_REPORTING",
        };
        body["context"] = changed.clone();
        let bytes = canonical(&body, &p).unwrap();
        let raw = RawCommandEncoding {
            candidate: raw_binding::Candidate::read(&bytes, p.limits).unwrap(),
            digest: body["request_digest"].as_str().unwrap().to_owned(),
            limits: p.limits,
        };
        for canonical in [false, true] {
            let operation =
                read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
            let available = read_operation::remaining_work(&c);
            read_operation::step(&c, available).unwrap();
            let changes = c.total_changes();
            let result = if canonical {
                credential_reports::derive_with_raw_construction(&c, &p, &raw, &construction)
            } else {
                credential_reports::derive_with_construction(
                    &c,
                    &p,
                    CommandView::Raw(&body["command"]),
                    &changed,
                    &construction,
                )
            };
            assert_eq!(
                result,
                Err(Error(expected)),
                "{fault}, canonical={canonical}"
            );
            assert_eq!(
                read_operation::step(&c, 0),
                Ok(()),
                "ordinary errors do not latch"
            );
            assert_eq!(operation.finish(&c, result), Err(Error(expected)));
            assert_eq!(c.total_changes(), changes);
        }
    }
}
