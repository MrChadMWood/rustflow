//! Public portable claims only: no native generation/inventory authority.
use flow_model::{
    Limits,
    expansion_seal::{
        self as seal, WorkflowExpansionContract as Contract, WorkflowExpansionRecord as Record,
        WorkflowExpansionVersion as Version,
    },
    identity,
};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        nodes: 8192,
        depth: 32,
        integer_digits: 20,
    }
}
fn event(domain: &str, n: u64) -> String {
    format!("{domain}:r128:{n:032x}")
}
fn content(domain: &str, n: u8) -> String {
    format!("{domain}:sha256:{n:064x}")
}
fn digest(n: u8) -> String {
    format!("sha256:{n:064x}")
}
fn fixture() -> Value {
    let templates=[("lane/alpha",2u64),("lane/omega",3u64)].into_iter().enumerate().map(|(i,(path,count))|json!({
        "task_path":path,"command_id":event("command",40+i as u64),"template_contract_id":content("contract",5),
        "binding_contract_id":content("contract",6),"discovery_intent":event("command",70+i as u64),
        "discovery_id":content("discovery",10+i as u8),"discovery_sequence":"12","candidate_count":count.to_string(),
        "candidates_digest":digest(20),"known_inputs_digest":digest(21),"fixed_bindings_digest":digest(22),
        "input_provenance_digest":digest(23),"deferred_bindings_digest":digest(24)})).collect::<Vec<_>>();
    let refs = (0..3u64)
        .map(|i| {
            json!({"index":i.to_string(),"seal_id":content("expansion",30+i as u8),
        "seal_intent":event("command",90+i),"binding_sequence":(20+i).to_string()})
        })
        .collect::<Vec<_>>();
    json!({"format_version":2,"kind":"WORKFLOW_KEYED_EXPANSION_COHORT:2",
        "workflow":{"workflow_id":event("command",4),"run_id":event("run",4),"plan_id":content("plan",1),
            "committed_sequence":"11","workspace_id":event("workspace",2),"incarnation":event("incarnation",3),"owner_generation":"2","profile_id":content("profile",4)},
        "construction":{"intent_id":event("command",3),"request_digest":digest(1),"committed_sequence":"9","definition_id":content("definition",2),"source_map_id":content("source_map",3)},
        "environment_id":content("environment",4),"templates":templates,"graph_envelope":{"nodes":"15","edges":"9"},
        "candidate_policy":"COMPLETE_TASKDEF_NFC_PATH:1","graph_policy":"CONSERVATIVE_CUMULATIVE_ORIGINAL_CANDIDATE_FAMILIES:2",
        "dispatch_policy":"DECLARED_PURE_OR_WORKFLOW_EXCLUSIVE:1","resource_policy":"NATIVE_ACTIVE_RESERVATIONS:1","binding_policy":"DEFER_CONTEXT_AND_SECRET:1",
        "generation":{"plan_digest":digest(7),"index":"3","prior_seals":refs},"aggregate":{"candidate_count":"13","row_bytes":"250"}})
}
fn v1(mut p: Value) -> Value {
    p["format_version"] = 1.into();
    p["kind"] = "WORKFLOW_KEYED_EXPANSION".into();
    p["graph_policy"] = seal::GRAPH_POLICY.into();
    p.as_object_mut().unwrap().remove("generation");
    p.as_object_mut().unwrap().remove("aggregate");
    p
}
fn reject(p: &Value, code: Option<&str>) {
    let before = serde_json::to_vec(p).unwrap();
    let result = Contract::parse(p, limits()).err();
    assert!(result.is_some(), "{p}");
    if let Some(expected) = code {
        assert_eq!(result.map(|e| e.0), Some(expected), "{p}");
    }
    assert_eq!(serde_json::to_vec(p).unwrap(), before);
}
fn change(pointer: &str, value: Value) -> Value {
    let mut p = fixture();
    *p.pointer_mut(pointer).unwrap() = value;
    p
}

#[test]
fn independent_closed_v2_claims_and_all_getters_roundtrip() {
    let p = fixture();
    let c = Contract::parse(&p, limits()).unwrap();
    assert_eq!(c.version(), Version::CohortV2);
    assert_eq!(c.payload(), &p);
    assert_eq!(
        c.contract_id(),
        identity::content_id("contract", &p, limits()).unwrap()
    );
    let g = c.generation().unwrap();
    assert_eq!(g.index(), 3);
    assert_eq!(g.plan_digest(), digest(7));
    assert_eq!(g.prior_seals().len(), 3);
    for (i, r) in g.prior_seals().iter().enumerate() {
        assert_eq!(r.index(), i as u64);
        assert_eq!(r.seal_id(), content("expansion", 30 + i as u8));
        assert_eq!(r.seal_intent(), event("command", 90 + i as u64));
        assert_eq!(r.binding_sequence(), 20 + i as u64);
    }
    assert_eq!(c.aggregate().unwrap().candidate_count(), 13);
    assert_eq!(c.aggregate().unwrap().row_bytes(), 250);
    let record = Record::new(&c, limits()).unwrap();
    assert_eq!(record.version(), Version::CohortV2);
    let expected = json!({"schema_version":1,"record_type":"expansion","record_id":identity::content_id("expansion",&p,limits()).unwrap(),"payload":p});
    assert_eq!(record.record(), &expected);
    assert_eq!(
        Record::parse(&expected, limits()).unwrap().record(),
        &expected
    );
    if let Ok(folder) = std::env::var("COHORT_MODEL_FIXTURES") {
        let folder = std::path::Path::new(&folder);
        std::fs::create_dir_all(folder).unwrap();
        std::fs::write(
            folder.join("workspace-v2.json"),
            serde_json::to_vec_pretty(&expected).unwrap(),
        )
        .unwrap();
        let old = Contract::parse(&v1(fixture()), limits()).unwrap();
        let old = Record::new(&old, limits()).unwrap();
        std::fs::write(
            folder.join("workspace-v1.json"),
            serde_json::to_vec_pretty(old.record()).unwrap(),
        )
        .unwrap();
    }
}

#[test]
fn refs_must_match_real_array_length_order_domains_and_positive_sequences() {
    for (pointer, value) in [
        ("/generation/index", json!("2")),
        ("/generation/index", json!(u64::MAX.to_string())),
        ("/generation/prior_seals/2/index", json!("1")),
        ("/generation/prior_seals/2/index", json!("03")),
        ("/generation/prior_seals/2/binding_sequence", json!("0")),
        ("/generation/prior_seals/2/binding_sequence", json!("01")),
        (
            "/generation/prior_seals/2/binding_sequence",
            json!("18446744073709551616"),
        ),
        (
            "/generation/prior_seals/2/seal_id",
            json!(content("result", 30)),
        ),
        (
            "/generation/prior_seals/2/seal_intent",
            json!(event("run", 90)),
        ),
        (
            "/generation/prior_seals/2/seal_id",
            json!(content("expansion", 30)),
        ),
        (
            "/generation/prior_seals/2/seal_intent",
            json!(event("command", 90)),
        ),
        ("/generation/plan_digest", json!("sha256:bad")),
    ] {
        reject(&change(pointer, value), None);
    }
    let mut p = fixture();
    p["generation"]["prior_seals"]
        .as_array_mut()
        .unwrap()
        .reverse();
    reject(&p, Some("INVALID_EXPANSION_CONTRACT"));
    let mut p = fixture();
    p["generation"]["prior_seals"][2]["extra"] = true.into();
    reject(&p, Some("INVALID_FIELDS"));
    let mut p = fixture();
    p["generation"]["prior_seals"][2]
        .as_object_mut()
        .unwrap()
        .remove("binding_sequence");
    reject(&p, Some("INVALID_FIELDS"));
}

#[test]
fn late_aggregate_template_and_primitive_errors_are_atomic() {
    for pointer in [
        "/generation",
        "/aggregate",
        "/generation/prior_seals/2",
        "/templates/1",
    ] {
        for value in [Value::Null, json!(false), json!(3), json!("no"), json!([])] {
            reject(&change(pointer, value), None);
        }
    }
    for pointer in [
        "/generation/index",
        "/generation/prior_seals/2/index",
        "/generation/prior_seals/2/binding_sequence",
        "/aggregate/candidate_count",
        "/aggregate/row_bytes",
    ] {
        for value in [
            Value::Null,
            json!(true),
            json!(3),
            json!(3.0),
            json!("-1"),
            json!("00"),
            json!("18446744073709551616"),
        ] {
            reject(&change(pointer, value), None);
        }
    }
    for pointer in [
        "/templates/1/discovery_id",
        "/templates/1/candidates_digest",
        "/templates/1/command_id",
    ] {
        reject(&change(pointer, Value::Null), None);
    }
    let mut p = fixture();
    p["aggregate"]["unchecked_total"] = 0.into();
    reject(&p, Some("INVALID_FIELDS"));
    let mut p = fixture();
    p["templates"][1]["command_id"] = p["templates"][0]["command_id"].clone();
    reject(&p, Some("INVALID_EXPANSION_CONTRACT"));
}

#[test]
fn mixed_versions_and_closed_policies_never_fall_back_to_v1() {
    for v in [
        Value::Null,
        json!(true),
        json!(2.0),
        json!("2"),
        json!(1),
        json!(3),
    ] {
        reject(&change("/format_version", v), None);
    }
    for (pointer, value) in [
        ("/kind", json!("WORKFLOW_KEYED_EXPANSION")),
        ("/graph_policy", json!(seal::GRAPH_POLICY)),
        ("/binding_policy", json!("TRUST_CALLER")),
        ("/dispatch_policy", json!("TRUST_CALLER")),
    ] {
        reject(&change(pointer, value), None);
    }
    let mut p = fixture();
    p.as_object_mut().unwrap().remove("generation");
    reject(&p, Some("INVALID_FIELDS"));
    let mut legacy = v1(fixture());
    legacy["format_version"] = 2.into();
    reject(&legacy, Some("INVALID_EXPANSION_CONTRACT"));
}

#[test]
fn occurrence_counts_and_both_current_and_cumulative_graph_additions_are_checked() {
    reject(
        &change("/aggregate/candidate_count", json!("4")),
        Some("INVALID_EXPANSION_CONTRACT"),
    );
    reject(
        &change("/graph_envelope/nodes", json!("14")),
        Some("INVALID_EXPANSION_CONTRACT"),
    );
    let mut p = fixture();
    p["aggregate"]["candidate_count"] = u64::MAX.to_string().into();
    p["graph_envelope"]["nodes"] = u64::MAX.to_string().into();
    reject(&p, Some("RESOURCE_LIMIT"));
    let mut p = fixture();
    for row in p["templates"].as_array_mut().unwrap() {
        row["candidate_count"] = u64::MAX.to_string().into();
    }
    reject(&p, Some("RESOURCE_LIMIT"));
    let mut p = fixture();
    p["templates"][0]["candidate_count"] = (u64::MAX - 1).to_string().into();
    p["templates"][1]["candidate_count"] = "0".into();
    p["graph_envelope"]["nodes"] = u64::MAX.to_string().into();
    reject(&p, Some("RESOURCE_LIMIT"));
}

#[test]
fn shared_discovery_counts_each_template_and_zero_rows_remain_real_members() {
    let mut p = fixture();
    p["templates"][1]["discovery_intent"] = p["templates"][0]["discovery_intent"].clone();
    p["templates"][1]["discovery_id"] = p["templates"][0]["discovery_id"].clone();
    p["templates"][1]["candidate_count"] = "2".into();
    p["aggregate"]["candidate_count"] = "2".into();
    reject(&p, Some("INVALID_EXPANSION_CONTRACT"));
    p["aggregate"]["candidate_count"] = "4".into();
    Contract::parse(&p, limits()).unwrap();
    for row in p["templates"].as_array_mut().unwrap() {
        row["candidate_count"] = "0".into();
    }
    p["generation"]["index"] = "0".into();
    p["generation"]["prior_seals"] = json!([]);
    p["aggregate"] = json!({"candidate_count":"0","row_bytes":"0"});
    p["graph_envelope"] = json!({"nodes":"2","edges":"0"});
    let c = Contract::parse(&p, limits()).unwrap();
    assert_eq!(c.aggregate().unwrap().row_bytes(), 0);
    p["templates"] = json!([]);
    reject(&p, Some("INVALID_EXPANSION_CONTRACT"));
}

#[test]
fn totals_are_bounded_claims_not_derivations_of_unknown_prior_evidence() {
    let mut p = fixture();
    p["aggregate"]["row_bytes"] = u64::MAX.to_string().into();
    let c = Contract::parse(&p, limits()).unwrap();
    assert_eq!(c.aggregate().unwrap().row_bytes(), u64::MAX);
    p["generation"]["prior_seals"][2]["binding_sequence"] = "1".into();
    Contract::parse(&p, limits()).unwrap(); // Positive, not authenticated chronology.
}

#[test]
fn record_identity_and_headers_refuse_without_mutating_inputs() {
    let c = Contract::parse(&fixture(), limits()).unwrap();
    let record = Record::new(&c, limits()).unwrap();
    for pointer in ["/record_id", "/schema_version", "/record_type"] {
        let mut bad = record.record().clone();
        *bad.pointer_mut(pointer).unwrap() = Value::Null;
        let before = bad.clone();
        assert!(Record::parse(&bad, limits()).is_err());
        assert_eq!(bad, before);
    }
    let mut stale = record.record().clone();
    stale["payload"]["aggregate"]["row_bytes"] = "251".into();
    assert_eq!(
        Record::parse(&stale, limits()).err().map(|e| e.0),
        Some("IDENTITY_MISMATCH")
    );
    let mut self_ref = record.record().clone();
    self_ref["payload"]["generation"]["prior_seals"][2]["seal_id"] =
        record.record()["record_id"].clone();
    assert_eq!(
        Record::parse(&self_ref, limits()).err().map(|e| e.0),
        Some("IDENTITY_MISMATCH")
    ); // Not a self-hash fixed point.
}

#[test]
fn record_new_revalidates_supplied_limits_instead_of_trusting_old_contract() {
    let p = fixture();
    let c = Contract::parse(&p, limits()).unwrap();
    let payload_bytes = identity::canonical(&p, limits()).unwrap().len();
    assert_eq!(
        Record::new(
            &c,
            Limits {
                bytes: payload_bytes,
                ..limits()
            }
        )
        .err()
        .map(|e| e.0),
        Some("RESOURCE_LIMIT")
    );
    assert_eq!(c.payload(), &p);
    let r = Record::new(&c, limits()).unwrap();
    let bytes = identity::canonical(r.record(), limits()).unwrap().len();
    assert_eq!(
        Record::new(&c, Limits { bytes, ..limits() })
            .unwrap()
            .record(),
        r.record()
    );
}

fn nodes_depth(v: &Value) -> (usize, usize) {
    match v {
        Value::Array(a) => a.iter().fold((1, 0), |(n, d), v| {
            let (k, h) = nodes_depth(v);
            (n + k, d.max(h + 1))
        }),
        Value::Object(a) => a.values().fold((1, 0), |(n, d), v| {
            let (k, h) = nodes_depth(v);
            (n + k, d.max(h + 1))
        }),
        _ => (1, 0),
    }
}
#[test]
fn exact_short_zero_limits_cover_contract_and_record_without_work_budget_claims() {
    let p = fixture();
    let c = Contract::parse(&p, limits()).unwrap();
    let r = Record::new(&c, limits()).unwrap();
    for (value, is_record) in [(&p, false), (r.record(), true)] {
        let (nodes, depth) = nodes_depth(value);
        let bytes = identity::canonical(value, limits()).unwrap().len();
        for kind in ["bytes", "nodes", "depth"] {
            let exact = match kind {
                "bytes" => bytes,
                "nodes" => nodes,
                _ => depth,
            };
            for amount in [exact, exact - 1, 0] {
                let mut l = limits();
                match kind {
                    "bytes" => l.bytes = amount,
                    "nodes" => l.nodes = amount,
                    _ => l.depth = amount,
                };
                let result = if is_record {
                    Record::parse(value, l).map(|_| ())
                } else {
                    Contract::parse(value, l).map(|_| ())
                };
                if amount == exact {
                    result.unwrap();
                } else {
                    assert!(result.is_err(), "{kind}/{amount}");
                }
            }
        }
    }
    let mut p = fixture();
    p["aggregate"]["row_bytes"] = "12345".into();
    Contract::parse(
        &p,
        Limits {
            integer_digits: 5,
            ..limits()
        },
    )
    .unwrap();
    assert_eq!(
        Contract::parse(
            &p,
            Limits {
                integer_digits: 4,
                ..limits()
            }
        )
        .err()
        .map(|e| e.0),
        Some("RESOURCE_LIMIT")
    );
    assert!(
        Contract::parse(
            &p,
            Limits {
                integer_digits: 0,
                ..limits()
            }
        )
        .is_err()
    );
}

#[test]
fn v1_bytes_getters_empty_templates_and_refusal_order_are_unchanged() {
    let p = v1(fixture());
    let bytes = identity::canonical(&p, limits()).unwrap();
    let c = Contract::parse(&p, limits()).unwrap();
    assert_eq!(c.version(), Version::CompleteBatchV1);
    assert!(c.generation().is_none());
    assert!(c.aggregate().is_none());
    assert_eq!(identity::canonical(c.payload(), limits()).unwrap(), bytes);
    let r = Record::new(&c, limits()).unwrap();
    assert_eq!(r.version(), Version::CompleteBatchV1);
    let mut p = p;
    p["templates"] = json!([]);
    p["graph_envelope"] = json!({"nodes":"1","edges":"0"});
    Contract::parse(&p, limits()).unwrap();
    p["format_version"] = 2.into();
    reject(&p, Some("INVALID_EXPANSION_CONTRACT"));
}
