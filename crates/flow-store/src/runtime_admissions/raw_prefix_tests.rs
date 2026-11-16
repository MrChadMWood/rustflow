use super::*;

#[path = "raw_credential_tests.rs"]
mod credential;
#[path = "raw_prefix_native_tests.rs"]
mod native;
#[path = "raw_partition_tests.rs"]
mod partition;
#[path = "raw_scope_tests.rs"]
mod scope;
#[path = "raw_workflow_bundle_tests.rs"]
mod workflow_bundle;

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap()
}

fn candidate(p: &OperationalProfile, shared: bool) -> Value {
    let id = format!("command:r128:{}", "1".repeat(32));
    let command = object!({"schema_version":1,"command_id":id,
        "workspace":format!("workspace:r128:{}", "2".repeat(32)),"operation":"run",
        "arguments":{"construction_id":format!("command:r128:{}", "3".repeat(32)),
            "construction_request_digest":format!("sha256:{}", "4".repeat(64)),"task_path":"rows"},
        "profile_id":p.profile_id,"trust_grants":[],
        "expected_incarnation":format!("incarnation:r128:{}", "5".repeat(32))});
    let mut body = Value::Object(
        FIELDS
            .iter()
            .map(|field| ((*field).into(), Value::Null))
            .collect(),
    );
    body["intent_id"] = id.clone().into();
    body["command_id"] = id.into();
    body["request_digest"] = identity::blob_digest(&canonical(&command, p).unwrap()).into();
    body["command"] = command;
    body["state"] = "ADMITTED".into();
    body["resource_reservation_committed"] = true.into();
    body["gate_released"] = false.into();
    body["execution_authorized"] = false.into();
    body["profile_id"] = p.profile_id.clone().into();
    body["committed_sequence"] = "7".into();
    if shared {
        body["context"] = object!({"workflow_scope":{
            "extra":{"retained":[{},null,"é"]},
            "expiry_policy":{"record_id":"policy\"é","payload":{"ignored":[{},{}]}},
            "plan":{"record_id":"plan","payload":{"retained":"metadata"}},
            "run":{"record_id":"run","payload":null}}});
        for &field in SHARED_WORKFLOW_RECORDS {
            body[field] =
                object!({"record_id":body["context"]["workflow_scope"][field]["record_id"]});
        }
    }
    body
}

// Exact old candidate prefix through compact encoding, before SQL copies. This
// independent tree oracle deliberately keeps its old encoder and field checks.
fn original(
    bytes: &[u8],
    p: &OperationalProfile,
    id: &str,
    sequence: i64,
    mut charge: impl FnMut(usize) -> Result<(), Error>,
) -> Result<Vec<u8>, Error> {
    let mut body = json::parse(bytes, p.limits).map_err(|_| Error("CORRUPT_STORE"))?;
    exact_fields(body.as_object().ok_or(Error("CORRUPT_STORE"))?, FIELDS)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    task_context::validate_run_intent(&body["command"], p.limits)
        .map_err(|_| Error("CORRUPT_STORE"))?;
    if canonical(&body, p)? != bytes
        || body["intent_id"] != id
        || body["command_id"] != id
        || body["command"]["command_id"] != id
        || body["request_digest"] != identity::blob_digest(&canonical(&body["command"], p)?)
        || body["state"] != "ADMITTED"
        || body["resource_reservation_committed"] != true
        || body["gate_released"] != false
        || body["execution_authorized"] != false
        || body["profile_id"] != p.profile_id
        || body["committed_sequence"].as_str() != Some(sequence.to_string().as_str())
    {
        return Err(Error("CORRUPT_STORE"));
    }
    validate_shared_records(&body)?;
    if !body["context"]["workflow_scope"].is_null() {
        let mut work = 0usize;
        for &field in SHARED_WORKFLOW_RECORDS {
            let id = body["context"]["workflow_scope"][field]["record_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?;
            work = work
                .checked_add(id.len() + 16)
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        charge(work)?;
        for &field in SHARED_WORKFLOW_RECORDS {
            body["context"]["workflow_scope"][field] =
                object!({"record_id":body["context"]["workflow_scope"][field]["record_id"]});
        }
    }
    canonical(&body, p)
}

fn compare(bytes: &[u8], p: &OperationalProfile, id: &str) {
    for exhausted in [false, true] {
        let mut old_work = Vec::new();
        let mut new_work = Vec::new();
        let old = original(bytes, p, id, 7, |n| {
            old_work.push(n);
            if exhausted {
                Err(Error("RESOURCE_LIMIT"))
            } else {
                Ok(())
            }
        });
        let new = json::inspect(bytes, p.limits)
            .map_err(|_| Error("CORRUPT_STORE"))
            .and_then(|_| {
                raw_prefix::compact_candidate(bytes, p, id, 7, |n| {
                    new_work.push(n);
                    if exhausted {
                        Err(Error("RESOURCE_LIMIT"))
                    } else {
                        Ok(())
                    }
                })
            });
        assert_eq!(new, old, "input: {}", String::from_utf8_lossy(bytes));
        assert_eq!(new_work, old_work);
    }
}

#[test]
fn raw_prefix_preserves_complete_results_compact_bytes_and_work_priority() {
    let p = profile();
    for shared in [false, true] {
        let base = candidate(&p, shared);
        let id = base["command_id"].as_str().unwrap();
        compare(&canonical(&base, &p).unwrap(), &p, id);
        let mut mutations = Vec::new();
        for &field in FIELDS {
            let mut absent = base.clone();
            absent.as_object_mut().unwrap().remove(field);
            mutations.push(absent);
            for value in [
                Value::Null,
                object!([]),
                object!({}),
                object!([{}, {}]),
                object!(13),
            ] {
                let mut mutated = base.clone();
                mutated[field] = value;
                mutations.push(mutated);
            }
        }
        for context in [
            Value::Null,
            object!([]),
            object!({}),
            object!({"workflow_scope":null}),
            object!({"workflow_scope":[]}),
            object!({"workflow_scope":{}}),
        ] {
            let mut mutated = base.clone();
            mutated["context"] = context;
            mutations.push(mutated);
        }
        if shared {
            for &field in SHARED_WORKFLOW_RECORDS {
                for value in [
                    Value::Null,
                    object!([]),
                    object!({}),
                    object!({"record_id":null}),
                    object!({"record_id":13}),
                    object!({"record_id":"wrong"}),
                ] {
                    let mut mutated = base.clone();
                    mutated["context"]["workflow_scope"][field] = value;
                    mutations.push(mutated);
                }
            }
            // Later binding/unknown context defects must not overtake the
            // compact-scope callback. They are not prefix schema requirements.
            let mut mutated = base.clone();
            mutated["binding"] = object!([{}, {}]);
            mutated["context"]["unknown"] = object!([{}, {}]);
            mutations.push(mutated);
        }
        for mutated in mutations {
            compare(&canonical(&mutated, &p).unwrap(), &p, id);
        }
        let canonical = canonical(&base, &p).unwrap();
        let mut whitespace = vec![b' '];
        whitespace.extend_from_slice(&canonical);
        compare(&whitespace, &p, id);
        let mut trailing = canonical.clone();
        trailing.extend_from_slice(b"null");
        compare(&trailing, &p, id);
        for bytes in [1, canonical.len() - 1, canonical.len()] {
            let mut limited = profile();
            limited.limits.bytes = bytes;
            compare(&canonical, &limited, id);
        }
        for nodes in [1, 4, 64] {
            let mut limited = profile();
            limited.limits.nodes = nodes;
            compare(&canonical, &limited, id);
        }
    }
}

#[test]
fn raw_prefix_keeps_nested_existing_metadata_raw() {
    let p = profile();
    let mut body = candidate(&p, true);
    body["context"]["configuration"] = Value::Array((0..20_000).map(|_| object!({"":0})).collect());
    let bytes = canonical(&body, &p).unwrap();
    let id = body["command_id"].as_str().unwrap();
    compare(&bytes, &p, id);
    let compact = raw_prefix::compact_candidate(&bytes, &p, id, 7, |_| Ok(())).unwrap();
    let decoded = json::parse(&compact, p.limits).unwrap();
    assert_eq!(
        decoded["context"]["configuration"],
        body["context"]["configuration"]
    );
}

#[test]
fn raw_prefix_preserves_lexical_and_inclusive_limit_results() {
    let p = profile();
    let mut body = candidate(&p, false);
    body["context"] = object!({"\u{10000}": "\0\u{1f}\u{7f}\u{2028}\u{2029}é😀", "\u{e000}": []});
    let bytes = canonical(&body, &p).unwrap();
    let id = body["command_id"].as_str().unwrap().to_owned();
    compare(&bytes, &p, &id);
    let stats = json::inspect(&bytes, p.limits).unwrap();
    for exact in [false, true] {
        let mut limited = profile();
        limited.limits.bytes = bytes.len() - usize::from(!exact);
        compare(&bytes, &limited, &id);
        limited = profile();
        limited.limits.nodes = stats.nodes() - usize::from(!exact);
        compare(&bytes, &limited, &id);
        limited = profile();
        limited.limits.depth = stats.max_depth() - usize::from(!exact);
        compare(&bytes, &limited, &id);
    }
    let canonical_text = String::from_utf8(bytes.clone()).unwrap();
    compare(
        &canonical_text
            .replace("ADMITTED", "\\u0041DMITTED")
            .into_bytes(),
        &p,
        &id,
    );
    let mut duplicate = bytes[..bytes.len() - 1].to_vec();
    duplicate.extend_from_slice(b",\"state\":\"ADMITTED\"}");
    compare(&duplicate, &p, &id);
    compare(&bytes[..bytes.len() - 1], &p, &id);

    body["context"] = Value::Null;
    let canonical_text = String::from_utf8(canonical(&body, &p).unwrap()).unwrap();
    for number in ["-0", "1.0", "1e0", "9007199254740992", "01"] {
        let malformed =
            canonical_text.replace("\"context\":null", &format!("\"context\":{number}"));
        compare(malformed.as_bytes(), &p, &id);
    }
}
