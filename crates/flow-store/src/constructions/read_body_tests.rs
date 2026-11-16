//! Prefix/export oracles only. These synthetic bodies are not native receipts.
use super::*;
use serde_json::json;

fn limits() -> flow_model::Limits {
    flow_model::Limits {
        bytes: 1_048_576,
        nodes: 200_000,
        depth: 64,
        integer_digits: 4096,
    }
}

fn fixture(committed: bool) -> Value {
    let required = if committed { FIELDS } else { INITIAL_FIELDS };
    let mut result = serde_json::Map::new();
    for name in required {
        result.insert((*name).into(), Value::Null);
    }
    let mut body = Value::Object(result);
    body["state"] = Value::from(if committed { "COMMITTED" } else { "INTENDED" });
    body["intent_id"] = Value::from(format!("command:r128:{}", "1".repeat(32)));
    body["profile_id"] = Value::from(format!("profile:sha256:{}", "2".repeat(64)));
    body["command"] = json!({"λ":"😀\n\"", "n":-17, "":[]});
    body["request_digest"] = Value::from(identity::blob_digest(
        &identity::canonical(&body["command"], limits()).unwrap(),
    ));
    body["committed_sequence"] = Value::from(if committed { "20" } else { "10" });
    body["bindings"] = json!({
        "source_id":format!("source_snapshot:sha256:{}", "3".repeat(64)),
        "environment_id":format!("environment:sha256:{}", "4".repeat(64)),
        "policy_id":format!("policy:sha256:{}", "5".repeat(64)),
        "approval_id":format!("approval:r128:{}", "6".repeat(32)),
        "launch_id":format!("command:r128:{}", "7".repeat(32)),
        "launch_request_digest":format!("sha256:{}", "8".repeat(64)),
    });
    if committed {
        body["definition"] = json!({"record_id":"definition-prefix-fixture", "payload":{}});
        body["source_map"] = json!({"record_id":"source-map-prefix-fixture", "payload":{}});
    }
    body
}

fn candidate(bytes: &[u8], limits: flow_model::Limits) -> Result<RootCandidate<'_>, Error> {
    let root = StructuralRoot::inspect(bytes, limits)?;
    let committed = root.committed()?;
    root.close(committed)?.canonical()
}

// The original owned prefix, kept as a small independent representation oracle.
// The native SQL version check remains between state and closure in production.
fn owned_prefix(bytes: &[u8], limits: flow_model::Limits) -> Result<bool, Error> {
    let body = json::parse(bytes, limits).map_err(|_| CORRUPT)?;
    let committed = body["state"] == "COMMITTED";
    if !committed && body["state"] != "INTENDED" {
        return Err(CORRUPT);
    }
    let mut fields = if committed {
        FIELDS.to_vec()
    } else {
        INITIAL_FIELDS.to_vec()
    };
    if committed && body.get("configuration_resolutions").is_some() {
        fields.push("configuration_resolutions");
    }
    exact_fields(body.as_object().ok_or(CORRUPT)?, &fields).map_err(|_| CORRUPT)?;
    validate_bindings(&body["bindings"]).map_err(|_| CORRUPT)?;
    if identity::canonical(&body, limits)? != bytes {
        return Err(CORRUPT);
    }
    Ok(committed)
}

#[test]
fn construction_prefix_matches_owned_presence_shape_binding_and_canonical_errors() {
    let mut cases = vec![b"null".to_vec(), b"{}".to_vec(), b"[]".to_vec()];
    for committed in [false, true] {
        let body = fixture(committed);
        cases.push(identity::canonical(&body, limits()).unwrap());
        cases.push(serde_json::to_vec_pretty(&body).unwrap());
        for field in ["state", "bindings", "command", "owner_generation"] {
            for replacement in [None, Some(Value::Null), Some(json!([])), Some(json!({}))] {
                let mut changed = body.clone();
                if let Some(value) = replacement {
                    changed[field] = value;
                } else {
                    changed.as_object_mut().unwrap().remove(field);
                }
                cases.push(identity::canonical(&changed, limits()).unwrap());
            }
        }
        for binding in BINDING_FIELDS {
            for replacement in [
                None,
                Some(Value::Null),
                Some(json!("")),
                Some(json!("wrong")),
            ] {
                let mut changed = body.clone();
                if let Some(value) = replacement {
                    changed["bindings"][binding] = value;
                } else {
                    changed["bindings"].as_object_mut().unwrap().remove(binding);
                }
                cases.push(identity::canonical(&changed, limits()).unwrap());
            }
        }
        for configuration in [Value::Null, json!({}), json!([])] {
            let mut changed = body.clone();
            changed["configuration_resolutions"] = configuration;
            cases.push(identity::canonical(&changed, limits()).unwrap());
        }
        let mut changed = body;
        changed["extra"] = true.into();
        cases.push(identity::canonical(&changed, limits()).unwrap());
    }
    cases.extend([
        br#"{"state":"COMMITTED","bad":1.5}"#.to_vec(),
        br#"{"state":"COMMITTED","bad":9007199254740992}"#.to_vec(),
        br#"{"state":"INTENDED","\u0073tate":"COMMITTED"}"#.to_vec(),
        br#"{"state":"INVALID","late":{"a":0,"b":0,"a":1}}"#.to_vec(),
        br#"{"state":"INVALID"} trailing"#.to_vec(),
    ]);
    for bytes in cases {
        for current in [
            limits(),
            flow_model::Limits {
                nodes: 10,
                ..limits()
            },
            flow_model::Limits {
                depth: 1,
                ..limits()
            },
            flow_model::Limits {
                bytes: bytes.len().saturating_sub(1),
                ..limits()
            },
        ] {
            assert_eq!(
                candidate(&bytes, current).map(|candidate| candidate.committed),
                owned_prefix(&bytes, current),
                "{current:?} {}",
                String::from_utf8_lossy(&bytes),
            );
        }
    }
}

#[test]
fn construction_raw_exports_match_complete_owned_compact_and_initial_bytes() {
    for committed in [false, true] {
        for configuration in [
            None,
            Some(Value::Null),
            Some(json!({"λ":{"raw":[null,1,true]}})),
        ] {
            if !committed && configuration.is_some() {
                continue;
            }
            let mut body = fixture(committed);
            if let Some(configuration) = configuration {
                body["configuration_resolutions"] = configuration;
            }
            let bytes = identity::canonical(&body, limits()).unwrap();
            let candidate = candidate(&bytes, limits()).unwrap();
            let compact = if committed {
                compact_outcome(&body).unwrap()
            } else {
                body.clone()
            };
            assert_eq!(
                candidate.compact_bytes().unwrap().as_ref(),
                identity::canonical(&compact, limits()).unwrap()
            );
            let mut initial = serde_json::Map::new();
            for field in INITIAL_FIELDS {
                initial.insert((*field).to_owned(), body[*field].clone());
            }
            initial.insert("state".into(), "INTENDED".into());
            initial.insert("committed_sequence".into(), "10".into());
            assert_eq!(
                candidate.initial_bytes(10).unwrap(),
                identity::canonical(&Value::Object(initial), limits()).unwrap()
            );
            for name in names() {
                assert_eq!(
                    candidate.text(name).unwrap().as_deref(),
                    body[name].as_str()
                );
                assert!(candidate.matches(name, &body[name]).unwrap());
            }
        }
    }
}

#[test]
fn construction_shape_capture_matches_owned_walk_without_another_body_parse() {
    for committed in [false, true] {
        let mut body = fixture(committed);
        body["command"] = json!({"nested":[{},[],null,true,-17,"😀",{"k":[0,1]}]});
        body["request_digest"] =
            identity::blob_digest(&identity::canonical(&body["command"], limits()).unwrap()).into();
        let bytes = identity::canonical(&body, limits()).unwrap();
        let parses = OWNED_BODY_PARSES.with(|count| count.get());
        let root = StructuralRoot::inspect(&bytes, limits()).unwrap();
        let shape = root.shape();
        root.close(committed).unwrap().canonical().unwrap();
        assert_eq!(OWNED_BODY_PARSES.with(|count| count.get()), parses);
        let walked =
            workflows::logical_bounds(&body, None, bytes.len(), limits(), &mut |_| Ok(())).unwrap();
        assert_eq!(shape, walked);
        let exact = flow_model::Limits {
            nodes: shape.nodes,
            depth: shape.depth,
            bytes: bytes.len(),
            ..limits()
        };
        assert_eq!(
            StructuralRoot::inspect(&bytes, exact).unwrap().shape(),
            shape
        );
        for current in [
            flow_model::Limits {
                nodes: shape.nodes - 1,
                ..exact
            },
            flow_model::Limits {
                depth: shape.depth - 1,
                ..exact
            },
            flow_model::Limits {
                bytes: bytes.len() - 1,
                ..exact
            },
        ] {
            assert!(StructuralRoot::inspect(&bytes, current).is_err());
        }
        // integer_digits is validated, not a JSON integer digit cap. Neither
        // the original structural parser nor the logical walk imposes one.
        assert_eq!(
            StructuralRoot::inspect(
                &bytes,
                flow_model::Limits {
                    integer_digits: 1,
                    ..exact
                },
            )
            .unwrap()
            .shape(),
            shape,
        );
    }
}

#[test]
fn construction_large_unselected_tree_refuses_at_state_without_owned_hydration() {
    let chain = format!("{}0{}", r#"{"":"#.repeat(60), "}".repeat(60));
    let bytes = format!(r#"{{"payload":[{}]}}"#, vec![chain; 1_800].join(","));
    assert_eq!(bytes.len(), 543_613);
    let before = OWNED_BODY_PARSES.with(|count| count.get());
    let root = StructuralRoot::inspect(bytes.as_bytes(), limits()).unwrap();
    assert_eq!(root.committed(), Err(CORRUPT));
    assert_eq!(OWNED_BODY_PARSES.with(|count| count.get()), before);
}

// A private SQL-reader fixture, not a public initializer or writer-produced
// giant receipt. Every query used by the INTENDED reader is represented here.
fn pending_sql_fixture(command: &[u8]) -> (Connection, OperationalProfile, String, Value, Vec<u8>) {
    let p = flow_model::profile::parse(
        include_bytes!("../../../../profiles/candidates/builder-linux-dx008.json"),
        true,
    )
    .unwrap();
    let id = format!("command:r128:{}", "1".repeat(32));
    let incarnation = format!("incarnation:r128:{}", "2".repeat(32));
    let digest = identity::blob_digest(command);
    let header = json!({
        "intent_id":id, "request_digest":digest, "state":"INTENDED",
        "profile_id":p.profile_id, "incarnation":incarnation,
        "owner_generation":"1", "committed_sequence":"3",
        "bindings":fixture(false)["bindings"],
    });
    let mut fields = BTreeMap::new();
    for (name, value) in header.as_object().unwrap() {
        fields.insert(
            name.as_str(),
            Cow::Owned(identity::canonical(value, p.limits).unwrap()),
        );
    }
    fields.insert("command", Cow::Borrowed(command));
    let bytes = encode_object(fields, p.limits).unwrap();
    let hash = identity::blob_digest(&bytes);
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(
        "CREATE TABLE workspace_header(singleton INTEGER PRIMARY KEY,incarnation TEXT,generation INTEGER,last_sequence INTEGER);
         CREATE TABLE constructions(intent_id TEXT PRIMARY KEY,request_digest TEXT,state TEXT,body BLOB,body_digest TEXT,last_sequence INTEGER);
         CREATE TABLE facts(sequence INTEGER PRIMARY KEY,entity_id TEXT,kind TEXT,incarnation TEXT,owner_generation INTEGER,canonical_body BLOB,body_digest TEXT);
         CREATE TABLE read_projection_versions(projection_name TEXT,projection_version TEXT,entity_key TEXT,valid_from INTEGER,valid_to INTEGER,tombstone INTEGER,body BLOB,body_digest TEXT);"
    ).unwrap();
    c.execute(
        "INSERT INTO workspace_header VALUES(1,?1,1,3)",
        [&incarnation],
    )
    .unwrap();
    c.execute(
        "INSERT INTO constructions VALUES(?1,?2,'INTENDED',?3,?4,3)",
        params![id, digest, bytes, hash],
    )
    .unwrap();
    c.execute(
        "INSERT INTO facts VALUES(3,?1,'CONSTRUCTION_INTENDED',?2,1,?3,?4)",
        params![id, incarnation, bytes, hash],
    )
    .unwrap();
    c.execute(
        "INSERT INTO read_projection_versions VALUES('metadata','1',?1,3,NULL,0,?2,?3)",
        params![id, bytes, hash],
    )
    .unwrap();
    let expected = json!({
        "command":{"arguments":{"construction_request_digest":digest}},
        "profile_id":p.profile_id, "incarnation":incarnation,
    });
    (c, p, id, expected, bytes)
}

fn pending_rejection(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    expected: &Value,
) -> Result<(), Error> {
    read_for_workflow_initial(c, p, id, |pending| {
        workflows::verify_initial_construction_header(pending, expected, 10, 1)?;
        require_workflow_committed(pending, &mut |n| read_operation::step(c, n))
    })
    .map(|_| ())
}

#[test]
fn pending_workflow_refusal_matches_original_native_work_and_preserves_pending_readers() {
    let (c, p, id, expected, bytes) = pending_sql_fixture(br#"{"pending":true}"#);
    let before = c.total_changes();
    let owned = read(&c, &p, &id).unwrap().unwrap();
    let expected_body = json::parse(&bytes, p.limits).unwrap();
    assert_eq!(owned, expected_body);
    assert_eq!(
        read_for_persistence(&c, &p, &id).unwrap().unwrap(),
        expected_body
    );
    let operation = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
    let initial = read_operation::remaining_work(&c);
    let owned = read(&c, &p, &id).unwrap().unwrap();
    workflows::verify_initial_construction_header(json::FieldRead::Value(&owned), &expected, 10, 1)
        .unwrap();
    assert_eq!(
        workflow_reference(&owned, &mut |n| read_operation::step(&c, n)),
        Err(Error("CORRUPT_STORE"))
    );
    let original_cost = initial - read_operation::remaining_work(&c);
    operation.finish(&c, Ok(())).unwrap();
    assert!(original_cost > 1);
    let parses = OWNED_BODY_PARSES.with(|count| count.get());
    let operation = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
    let initial = read_operation::remaining_work(&c);
    assert_eq!(
        pending_rejection(&c, &p, &id, &expected),
        Err(Error("CORRUPT_STORE"))
    );
    assert_eq!(initial - read_operation::remaining_work(&c), original_cost);
    operation.finish(&c, Ok(())).unwrap();
    assert_eq!(OWNED_BODY_PARSES.with(|count| count.get()), parses);
    for allowed in [original_cost - 1, 0] {
        let operation =
            read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        let initial = read_operation::remaining_work(&c);
        read_operation::step(&c, initial - allowed).unwrap();
        assert_eq!(
            pending_rejection(&c, &p, &id, &expected),
            Err(Error("RESOURCE_LIMIT"))
        );
        assert_eq!(operation.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
    }
    let mut wrong_digest = expected.clone();
    wrong_digest["command"]["arguments"]["construction_request_digest"] = "wrong".into();
    let operation = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
    let initial = read_operation::remaining_work(&c);
    read_operation::step(&c, initial - (original_cost - 1)).unwrap();
    assert_eq!(
        pending_rejection(&c, &p, &id, &wrong_digest),
        Err(Error("CORRUPT_STORE"))
    );
    assert_eq!(read_operation::remaining_work(&c), 0);
    operation.finish(&c, Ok(())).unwrap();
    assert_eq!(c.total_changes(), before);
}

#[test]
fn pending_workflow_handoff_checks_inherited_deadline_before_caller_refusal() {
    let (c, p, id, expected, _) = pending_sql_fixture(br#"{"pending":true}"#);
    let operation = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
    read_operation::expire_after_native_phase(&c, 1);
    let parses = OWNED_BODY_PARSES.with(|count| count.get());
    assert_eq!(
        read_for_workflow_initial(&c, &p, &id, |_| panic!("expired handoff reached caller")),
        Err(Error("ARTIFACT_DEADLINE")),
    );
    assert_eq!(
        pending_rejection(&c, &p, &id, &expected),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(
        operation.finish(&c, Ok(())),
        Err(Error("ARTIFACT_DEADLINE"))
    );
    assert_eq!(OWNED_BODY_PARSES.with(|count| count.get()), parses);
    // An earlier original native error is still returned before the handoff
    // phase and must not be replaced by that phase's injected expiry.
    c.execute("UPDATE read_projection_versions SET tombstone=1", [])
        .unwrap();
    let operation = read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
    read_operation::expire_after_native_phase(&c, 1);
    assert_eq!(
        pending_rejection(&c, &p, &id, &expected),
        Err(Error("CORRUPT_STORE"))
    );
    operation.finish(&c, Ok(())).unwrap();
}

#[test]
fn native_authenticated_pending_generic_command_never_hydrates_for_workflow_refusal() {
    let chain = format!("{}0{}", r#"{"":"#.repeat(60), "}".repeat(60));
    let command = format!(r#"{{"payload":[{}]}}"#, vec![chain; 1_800].join(","));
    assert_eq!(command.len(), 543_613);
    let (c, p, id, expected, bytes) = pending_sql_fixture(command.as_bytes());
    assert!(bytes.len() > command.len());
    let changes = c.total_changes();
    let parses = OWNED_BODY_PARSES.with(|count| count.get());
    let mut reached = 0;
    assert_eq!(
        read_for_workflow_initial(&c, &p, &id, |pending| {
            reached += 1;
            workflows::verify_initial_construction_header(pending, &expected, 10, 1)?;
            require_workflow_committed(pending, &mut |n| read_operation::step(&c, n))
        }),
        Err(Error("CORRUPT_STORE"))
    );
    assert_eq!(reached, 1);
    assert_eq!(OWNED_BODY_PARSES.with(|count| count.get()), parses);
    assert_eq!(c.total_changes(), changes);
    // This is coherent private reader SQL, not publication through the selected
    // writer's 65536-byte transaction gate. Do not run the old giant hydration.
}
