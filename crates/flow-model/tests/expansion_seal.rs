use flow_model::{
    Limits,
    expansion_seal::{self, WorkflowExpansionContract, WorkflowExpansionRecord},
    identity,
};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        depth: 32,
        nodes: 4096,
        integer_digits: 20,
    }
}
fn event(domain: &str, n: u64) -> String {
    format!("{domain}:r128:{n:032x}")
}
fn content(domain: &str, n: u8) -> String {
    format!("{domain}:sha256:{}", format!("{n:x}").repeat(64))
}
fn fixture() -> Value {
    let templates = ["group/a","group/b"].into_iter().enumerate().map(|(index,path)| json!({
        "task_path":path,"command_id":event("command",10+index as u64),"template_contract_id":content("contract",1),"binding_contract_id":content("contract",2),
        "discovery_intent":event("command",30),"discovery_id":content("discovery",3),"discovery_sequence":"4","candidate_count":"2",
        "candidates_digest":format!("sha256:{}","4".repeat(64)),"known_inputs_digest":format!("sha256:{}","5".repeat(64)),
        "fixed_bindings_digest":format!("sha256:{}","6".repeat(64)),"input_provenance_digest":format!("sha256:{}","7".repeat(64)),"deferred_bindings_digest":format!("sha256:{}","8".repeat(64))
    })).collect::<Vec<_>>();
    json!({"format_version":1,"kind":"WORKFLOW_KEYED_EXPANSION",
        "workflow":{"workflow_id":event("command",3),"run_id":event("run",3),"plan_id":content("plan",1),"committed_sequence":"3","workspace_id":event("workspace",1),"incarnation":event("incarnation",1),"owner_generation":"1","profile_id":content("profile",2)},
        "construction":{"intent_id":event("command",2),"request_digest":format!("sha256:{}","1".repeat(64)),"committed_sequence":"2","definition_id":content("definition",1),"source_map_id":content("source_map",1)},
        "environment_id":content("environment",1),"templates":templates,"graph_envelope":{"nodes":"7","edges":"12"},
        "candidate_policy":expansion_seal::CANDIDATE_POLICY,"graph_policy":expansion_seal::GRAPH_POLICY,"dispatch_policy":expansion_seal::DISPATCH_POLICY,"resource_policy":expansion_seal::RESOURCE_POLICY,"binding_policy":expansion_seal::BINDING_POLICY})
}

fn cohort_fixture() -> Value {
    let mut payload = fixture();
    payload["format_version"] = json!(2);
    payload["kind"] = json!(expansion_seal::COHORT_KIND);
    payload["graph_policy"] = json!(expansion_seal::CUMULATIVE_GRAPH_POLICY);
    payload["generation"] = json!({
        "plan_digest":format!("sha256:{}", "9".repeat(64)), "index":"1",
        "prior_seals":[{"index":"0", "seal_id":content("expansion", 9),
            "seal_intent":event("command", 40), "binding_sequence":"5"}]
    });
    payload["aggregate"] = json!({"candidate_count":"4", "row_bytes":"250"});
    payload
}

fn record_fixture(payload: Value) -> Value {
    let record_id = identity::content_id("expansion", &payload, limits()).unwrap();
    json!({"schema_version":1, "record_type":"expansion", "record_id":record_id,
        "payload":payload})
}

#[test]
fn canonical_payload_preserves_wire_contract_identity_and_complete_bounds() {
    use expansion_seal::CanonicalExpansionError;
    for payload in [fixture(), cohort_fixture()] {
        let body = identity::canonical(&payload, limits()).unwrap();
        let original = record_fixture(payload);
        let id = original["record_id"].as_str().unwrap();
        let (record, contract, bytes) =
            WorkflowExpansionRecord::from_canonical_payload(&body, id, limits()).unwrap();
        let (_, reference) =
            WorkflowExpansionRecord::parse_with_contract(&original, limits()).unwrap();
        assert_eq!(record.record(), &original);
        assert_eq!(contract.payload(), reference.payload());
        assert_eq!(contract.contract_id(), reference.contract_id());
        assert_eq!(
            bytes,
            identity::canonical(&original, limits()).unwrap().len()
        );
        WorkflowExpansionRecord::from_canonical_payload(&body, id, Limits { bytes, ..limits() })
            .unwrap();
        assert!(matches!(
            WorkflowExpansionRecord::from_canonical_payload(
                &body,
                id,
                Limits {
                    bytes: bytes - 1,
                    ..limits()
                }
            ),
            Err(CanonicalExpansionError::Record(flow_model::Error(
                "RESOURCE_LIMIT"
            )))
        ));
        assert!(matches!(
            WorkflowExpansionRecord::from_canonical_payload(
                &body,
                id,
                Limits {
                    bytes: body.len() - 1,
                    ..limits()
                }
            ),
            Err(CanonicalExpansionError::Payload(flow_model::Error(
                "RESOURCE_LIMIT"
            )))
        ));
        let mut whitespace = body.clone();
        whitespace.push(b' ');
        assert!(
            WorkflowExpansionRecord::from_canonical_payload(&whitespace, id, limits()).is_err()
        );
        let duplicate = [b"{\"kind\":null,".as_slice(), &body[1..]].concat();
        assert!(WorkflowExpansionRecord::from_canonical_payload(&duplicate, id, limits()).is_err());
        assert!(
            WorkflowExpansionRecord::from_canonical_payload(
                &body,
                &content("expansion", 1),
                limits()
            )
            .is_err()
        );
        let mut forged = original["payload"].clone();
        forged["construction"]["definition_id"] = json!(content("definition", 9));
        let forged_body = identity::canonical(&forged, limits()).unwrap();
        assert!(
            WorkflowExpansionRecord::from_canonical_payload(&forged_body, id, limits()).is_err()
        );
        for variant in [json!(null), json!([]), json!(7)] {
            let body = identity::canonical(&variant, limits()).unwrap();
            let id = identity::content_id("expansion", &variant, limits()).unwrap();
            assert!(WorkflowExpansionRecord::from_canonical_payload(&body, &id, limits()).is_err());
        }
        for mode in 0..3 {
            let mut malformed = original["payload"].clone();
            match mode {
                0 => {
                    malformed.as_object_mut().unwrap().remove("environment_id");
                }
                1 => {
                    malformed["environment_id"] = Value::Null;
                }
                _ => {
                    malformed["unknown"] = json!(true);
                }
            }
            let body = identity::canonical(&malformed, limits()).unwrap();
            let id = identity::content_id("expansion", &malformed, limits()).unwrap();
            assert!(WorkflowExpansionRecord::from_canonical_payload(&body, &id, limits()).is_err());
        }
    }
}

fn assert_record_error_parity(record: Value, limits: Limits) {
    let before = record.clone();
    let borrowed = WorkflowExpansionRecord::parse_with_contract(&record, limits)
        .err()
        .expect("borrowed parser must reject this fixture");
    assert_eq!(record, before);
    let owned = WorkflowExpansionRecord::parse_owned_with_contract(record, limits)
        .err()
        .expect("owned parser must reject this fixture");
    assert_eq!(owned.0, borrowed.0);
}

#[test]
fn owned_record_preserves_allocations_and_borrowed_contract_meaning_for_both_versions() {
    for payload in [fixture(), cohort_fixture()] {
        let record = record_fixture(payload);
        let before = record.clone();
        let (borrowed, borrowed_contract) =
            WorkflowExpansionRecord::parse_with_contract(&record, limits()).unwrap();
        assert_eq!(record, before);
        let string_storage = record["record_id"].as_str().unwrap().as_ptr();
        let array_storage = record["payload"]["templates"].as_array().unwrap().as_ptr();
        let (owned, owned_contract) =
            WorkflowExpansionRecord::parse_owned_with_contract(record, limits()).unwrap();
        assert_eq!(owned.record(), borrowed.record());
        assert_eq!(owned.version(), borrowed.version());
        assert_eq!(owned_contract.version(), borrowed_contract.version());
        assert_eq!(owned_contract.payload(), borrowed_contract.payload());
        assert_eq!(
            owned_contract.contract_id(),
            borrowed_contract.contract_id()
        );
        match (owned_contract.generation(), borrowed_contract.generation()) {
            (Some(owned), Some(borrowed)) => {
                assert_eq!(owned.plan_digest(), borrowed.plan_digest());
                assert_eq!(owned.index(), borrowed.index());
                assert_eq!(owned.prior_seals().len(), borrowed.prior_seals().len());
                for (owned, borrowed) in owned.prior_seals().iter().zip(borrowed.prior_seals()) {
                    assert_eq!(owned.index(), borrowed.index());
                    assert_eq!(owned.seal_id(), borrowed.seal_id());
                    assert_eq!(owned.seal_intent(), borrowed.seal_intent());
                    assert_eq!(owned.binding_sequence(), borrowed.binding_sequence());
                }
            }
            (None, None) => {}
            _ => panic!("generation presence differs"),
        }
        match (owned_contract.aggregate(), borrowed_contract.aggregate()) {
            (Some(owned), Some(borrowed)) => {
                assert_eq!(owned.candidate_count(), borrowed.candidate_count());
                assert_eq!(owned.row_bytes(), borrowed.row_bytes());
            }
            (None, None) => {}
            _ => panic!("aggregate presence differs"),
        }
        // The contract remains an independent owner, not a view into the record.
        assert_ne!(
            owned_contract.payload()["templates"]
                .as_array()
                .unwrap()
                .as_ptr(),
            array_storage
        );
        let returned = owned.into_record();
        assert_eq!(returned, before);
        assert_eq!(
            returned["record_id"].as_str().unwrap().as_ptr(),
            string_storage
        );
        assert_eq!(
            returned["payload"]["templates"]
                .as_array()
                .unwrap()
                .as_ptr(),
            array_storage
        );
    }
}

#[test]
fn owned_record_rejection_and_exact_document_limits_match_borrowed_validation() {
    for payload in [fixture(), cohort_fixture()] {
        let original = record_fixture(payload);
        let mut cases = vec![json!(null), json!(7), json!([])];
        for (pointer, value) in [
            ("/schema_version", json!(2)),
            ("/record_type", json!("contract")),
            ("/record_id", json!(content("contract", 1))),
            ("/record_id", json!("expansion:sha256:bad")),
            ("/payload", json!(null)),
            ("/payload/workflow/run_id", json!(event("command", 3))),
            ("/payload/graph_envelope/edges", json!("13")),
            ("/payload/graph_envelope/edges", json!(1.5)),
        ] {
            let mut changed = original.clone();
            *changed.pointer_mut(pointer).unwrap() = value;
            cases.push(changed);
        }
        let mut missing = original.clone();
        missing.as_object_mut().unwrap().remove("record_id");
        cases.push(missing);
        let mut extra = original.clone();
        extra["extra"] = json!(true);
        cases.push(extra);
        if original["payload"].get("generation").is_some() {
            let mut self_reference = original.clone();
            self_reference["record_id"] =
                self_reference["payload"]["generation"]["prior_seals"][0]["seal_id"].clone();
            // Identity validation still precedes the self-reference gate.
            assert_eq!(
                WorkflowExpansionRecord::parse_with_contract(&self_reference, limits())
                    .err()
                    .unwrap()
                    .0,
                "IDENTITY_MISMATCH"
            );
            cases.push(self_reference);
        }
        for case in cases {
            assert_record_error_parity(case, limits());
        }
        let bytes = identity::canonical(&original, limits()).unwrap().len();
        let exact = Limits { bytes, ..limits() };
        let (borrowed, _) = WorkflowExpansionRecord::parse_with_contract(&original, exact).unwrap();
        let (owned, _) =
            WorkflowExpansionRecord::parse_owned_with_contract(original.clone(), exact).unwrap();
        assert_eq!(owned.into_record(), *borrowed.record());
        assert_record_error_parity(
            original,
            Limits {
                bytes: bytes - 1,
                ..limits()
            },
        );
    }
}

#[test]
fn exact_contract_binds_every_declared_meaning_and_preserves_inputs() {
    let payload = fixture();
    let before = payload.clone();
    let contract = WorkflowExpansionContract::parse(&payload, limits()).unwrap();
    assert_eq!(contract.payload(), &payload);
    assert_eq!(
        contract.contract_id(),
        identity::content_id("contract", &payload, limits()).unwrap()
    );
    for pointer in [
        "/templates/0/candidates_digest",
        "/templates/0/known_inputs_digest",
        "/templates/0/fixed_bindings_digest",
        "/templates/0/input_provenance_digest",
        "/templates/0/deferred_bindings_digest",
    ] {
        let mut changed = payload.clone();
        *changed.pointer_mut(pointer).unwrap() = json!(format!("sha256:{}", "a".repeat(64)));
        assert_ne!(
            WorkflowExpansionContract::parse(&changed, limits())
                .unwrap()
                .contract_id(),
            contract.contract_id()
        );
    }
    let mut empty = payload.clone();
    empty["templates"] = json!([]);
    empty["graph_envelope"] = json!({"nodes":"1","edges":"0"});
    WorkflowExpansionContract::parse(&empty, limits()).unwrap();
    let mut zero_rows = payload.clone();
    for member in zero_rows["templates"].as_array_mut().unwrap() {
        member["candidate_count"] = json!("0");
    }
    zero_rows["graph_envelope"] = json!({"nodes":"2","edges":"0"});
    WorkflowExpansionContract::parse(&zero_rows, limits()).unwrap();
    assert_eq!(payload, before);
}

#[test]
fn invalid_nested_fields_versions_ids_sequences_order_and_counts_refuse_atomically() {
    let original = fixture();
    let mut cases = vec![json!(null), json!(7), json!([])];
    for (pointer, value) in [
        ("/format_version", json!(2)),
        ("/dispatch_policy", json!("DISJOINT_BY_SCOPE:1")),
        ("/binding_policy", json!("RESOLVE_SECRETS:1")),
        ("/workflow/run_id", json!(event("command", 3))),
        ("/workflow/committed_sequence", json!("2")),
        ("/workflow/owner_generation", json!("0")),
        ("/construction/request_digest", json!("sha256:bad")),
        ("/construction/committed_sequence", json!("3")),
        ("/environment_id", json!(null)),
        ("/templates/0", json!(7)),
        ("/templates/0/discovery_sequence", json!("3")),
        ("/templates/0/discovery_id", json!(content("result", 1))),
        ("/templates/0/candidate_count", json!("02")),
        (
            "/templates/0/candidate_count",
            json!("18446744073709551616"),
        ),
        ("/templates/0/task_path", json!("group//a")),
        ("/templates/0/task_path", json!("group/e\u{301}")),
        ("/templates/1/command_id", json!(event("command", 10))),
        ("/templates/0/command_id", json!(event("command", 3))),
        ("/templates/0/command_id", json!(event("command", 30))),
        ("/graph_envelope/nodes", json!("5")),
        ("/graph_envelope/edges", json!(null)),
    ] {
        let mut changed = original.clone();
        *changed.pointer_mut(pointer).unwrap() = value;
        cases.push(changed);
    }
    let mut reversed = original.clone();
    reversed["templates"].as_array_mut().unwrap().reverse();
    cases.push(reversed);
    let mut missing = original.clone();
    missing["templates"][0]
        .as_object_mut()
        .unwrap()
        .remove("fixed_bindings_digest");
    cases.push(missing);
    let mut extra = original.clone();
    extra["templates"][0]["secret_bytes"] = json!("not-an-allowed-field");
    cases.push(extra);
    for case in cases {
        let before = case.clone();
        assert!(
            WorkflowExpansionContract::parse(&case, limits()).is_err(),
            "{case}"
        );
        assert_eq!(case, before);
    }
}

#[test]
fn contract_document_limits_and_checked_aggregate_cardinality_apply() {
    let payload = fixture();
    let bytes = identity::canonical(&payload, limits()).unwrap().len();
    WorkflowExpansionContract::parse(&payload, Limits { bytes, ..limits() }).unwrap();
    assert_eq!(
        WorkflowExpansionContract::parse(
            &payload,
            Limits {
                bytes: bytes - 1,
                ..limits()
            }
        )
        .err()
        .map(|e| e.0),
        Some("RESOURCE_LIMIT")
    );
    let mut overflow = payload;
    for member in overflow["templates"].as_array_mut().unwrap() {
        member["candidate_count"] = json!(u64::MAX.to_string());
    }
    assert_eq!(
        WorkflowExpansionContract::parse(&overflow, limits())
            .err()
            .map(|e| e.0),
        Some("RESOURCE_LIMIT")
    );
}

#[test]
fn shared_discovery_receipts_and_cross_intent_cardinality_must_agree() {
    let original = fixture();
    for (field, value) in [
        ("discovery_id", json!(content("discovery", 9))),
        ("discovery_sequence", json!("5")),
        ("candidate_count", json!("1")),
    ] {
        let mut changed = original.clone();
        changed["templates"][1][field] = value;
        let before = changed.clone();
        assert!(
            WorkflowExpansionContract::parse(&changed, limits()).is_err(),
            "{field}"
        );
        assert_eq!(changed, before);
    }
    let mut republished = original;
    republished["templates"][1]["discovery_intent"] = json!(event("command", 31));
    republished["templates"][1]["discovery_sequence"] = json!("5");
    WorkflowExpansionContract::parse(&republished, limits()).unwrap();
    republished["templates"][1]["candidate_count"] = json!("1");
    assert!(WorkflowExpansionContract::parse(&republished, limits()).is_err());
}

#[test]
fn workspace_record_identity_is_separate_from_contract_and_legacy_declarations() {
    use flow_model::expansion_seal::WorkflowExpansionRecord;
    let contract = WorkflowExpansionContract::parse(&fixture(), limits()).unwrap();
    let record = WorkflowExpansionRecord::new(&contract, limits()).unwrap();
    assert_eq!(
        record.record()["record_id"],
        identity::content_id("expansion", contract.payload(), limits()).unwrap()
    );
    assert_ne!(record.record()["record_id"], contract.contract_id());
    assert_eq!(
        WorkflowExpansionRecord::parse(record.record(), limits())
            .unwrap()
            .record(),
        record.record()
    );
    let mut stale = record.record().clone();
    stale["payload"]["graph_envelope"]["edges"] = json!("13");
    assert_eq!(
        WorkflowExpansionRecord::parse(&stale, limits())
            .err()
            .map(|e| e.0),
        Some("IDENTITY_MISMATCH")
    );
    let legacy = json!({"schema_version":1,"record_type":"expansion","record_id":content("expansion",1),"payload":{"task_path":"work","kind":"KEYED","construction_id":event("command",2),"observation_ids":[],"cardinality":"0","rows_blob":format!("sha256:{}","1".repeat(64)),"order_digest":format!("sha256:{}","1".repeat(64)),"key_set_digest":format!("sha256:{}","1".repeat(64)),"validated":true}});
    assert!(WorkflowExpansionRecord::parse(&legacy, limits()).is_err());
    for invalid in [json!(null), json!(7), json!([])] {
        assert!(WorkflowExpansionRecord::parse(&invalid, limits()).is_err());
    }
}
