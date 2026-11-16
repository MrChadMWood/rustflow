//! Selector/error-order controls, not a fabricated workflow or allocation proof.
use super::*;

#[test]
fn raw_scope_keeps_presence_and_native_lookup_order_before_scope_semantics() {
    let p = profile();
    for workflow in [
        None,
        Some(object!("command:r128:99999999999999999999999999999999")),
    ] {
        for scope in [
            Value::Null,
            object!({}),
            object!([]),
            object!({"execution_segment":null}),
        ] {
            let mut body = candidate(&p, false);
            match &workflow {
                Some(value) => body["command"]["arguments"]["workflow_id"] = value.clone(),
                None => {
                    body["command"]["arguments"]
                        .as_object_mut()
                        .unwrap()
                        .remove("workflow_id");
                }
            }
            // Malformed scope must not overtake native initial lookup. The raw
            // command itself satisfies its earlier RunIntent grammar; arbitrary
            // malformed command scalars are not reachable through this carrier.
            body["request_digest"] =
                identity::blob_digest(&canonical(&body["command"], &p).unwrap()).into();
            body["context"]["workflow_scope"] = scope;
            let bytes = canonical(&body, &p).unwrap();
            let raw = RawCommandEncoding {
                candidate: raw_binding::Candidate::read(&bytes, p.limits).unwrap(),
                digest: body["request_digest"].as_str().unwrap().into(),
                limits: p.limits,
            };
            let mut results = Vec::new();
            for canonical in [false, true] {
                let c = Connection::open_in_memory().unwrap();
                let operation =
                    read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
                let before = read_operation::remaining_work(&c);
                let result = if canonical {
                    workflows::verify_task_scope_with_raw_command(&c, &p, &raw, None)
                } else {
                    workflows::verify_task_scope_with_command_view(
                        &c,
                        &p,
                        CommandView::Raw(&body["command"]),
                        &body["context"],
                        None,
                    )
                };
                let spent = before - read_operation::remaining_work(&c);
                let latched = read_operation::step(&c, 0).is_err();
                assert_eq!(c.total_changes(), 0);
                results.push((operation.finish(&c, result), spent, latched));
            }
            assert_eq!(results[0], results[1]);
            if workflow.as_ref().is_some_and(Value::is_string) {
                assert_eq!(results[1].0, Err(Error("STORAGE_IO")));
            } else if workflow.is_some() {
                assert_eq!(results[1].0, Err(Error("CORRUPT_STORE")));
            }
        }
    }
}

#[test]
fn raw_cleanup_command_keeps_role_encoding_and_shared_work_before_context_proof() {
    let p = profile();
    for scope in [None, Some(Value::Null), Some(object!({}))] {
        let mut body = candidate(&p, false);
        if let Some(scope) = scope {
            body["context"]["cleanup_scope"] = scope;
        }
        let bytes = canonical(&body, &p).unwrap();
        let raw = RawCommandEncoding {
            candidate: raw_binding::Candidate::read(&bytes, p.limits).unwrap(),
            digest: body["request_digest"].as_str().unwrap().into(),
            limits: p.limits,
        };
        for short_limits in [false, true] {
            let mut current = p.clone();
            if short_limits {
                current.limits.bytes = 1;
            }
            for zero_work in [false, true] {
                let mut results = Vec::new();
                for canonical in [false, true] {
                    let c = Connection::open_in_memory().unwrap();
                    // Empty lookup tables, no positive lifecycle proof factory.
                    c.execute_batch("CREATE TABLE facts(entity_id TEXT, kind TEXT, sequence INTEGER);
                        CREATE TABLE read_projection_versions(projection_name TEXT, projection_version TEXT, entity_key TEXT);").unwrap();
                    let operation =
                        read_operation::Operation::begin(&c, &current, std::time::Instant::now())
                            .unwrap();
                    if zero_work {
                        read_operation::step(&c, read_operation::remaining_work(&c)).unwrap();
                    }
                    let before = read_operation::remaining_work(&c);
                    let changes = c.total_changes();
                    let result = if canonical {
                        cleanup::verify_historical_admission_with_selectors(
                            &c,
                            &current,
                            task_command::TaskCommand::Canonical(&raw),
                            json_read::JsonRead::Canonical {
                                raw: raw.context_raw().unwrap(),
                                limits: raw.source_limits(),
                            },
                            7,
                        )
                    } else {
                        cleanup::verify_historical_admission(
                            &c,
                            &current,
                            &body["command"],
                            &body["context"],
                            7,
                        )
                    };
                    let spent = before - read_operation::remaining_work(&c);
                    let latched = read_operation::step(&c, 0).is_err();
                    assert_eq!(c.total_changes(), changes);
                    results.push((operation.finish(&c, result), spent, latched));
                }
                assert_eq!(results[0], results[1]);
                if short_limits {
                    assert_eq!(results[1].0, Err(Error("RESOURCE_LIMIT")));
                }
            }
        }
    }
}
