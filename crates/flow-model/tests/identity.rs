use flow_model::{Error, Limits, definition, identity, json, value};
use serde_json::{Value, json as object};

const LIMITS: Limits = Limits {
    bytes: 1_048_576,
    depth: 64,
    nodes: 10_000,
    integer_digits: 4096,
};

#[test]
fn independent_retained_golden_corpus() {
    let corpus: Value =
        serde_json::from_str(include_str!("../../../contracts/identity-vectors.json")).unwrap();
    for vector in corpus["vectors"].as_array().unwrap() {
        let payload = &vector["input"];
        let domain = vector["domain"].as_str().unwrap();
        assert_eq!(
            identity::hex(&identity::canonical(payload, LIMITS).unwrap()),
            vector["canonical_utf8_hex"]
        );
        assert_eq!(
            identity::content_id(domain, payload, LIMITS).unwrap(),
            vector["content_id"]
        );
    }
}

#[test]
fn domains_match_imported_contract() {
    let domains: Value =
        serde_json::from_str(include_str!("../../../schemas/record-domains.json")).unwrap();
    assert_eq!(
        object!(identity::CONTENT_DOMAINS),
        domains["content_domains"]
    );
    assert_eq!(object!(identity::EVENT_DOMAINS), domains["event_domains"]);
    assert_eq!(
        identity::content_id("unregistered", &Value::Null, LIMITS),
        Err(Error("UNKNOWN_IDENTITY_DOMAIN"))
    );
}

#[test]
fn full_result_hash_excludes_own_id_and_includes_codec() {
    let record: Value = serde_json::from_str(include_str!(
        "../../../docs/baseline/examples/result-record.valid.json"
    ))
    .unwrap();
    assert_eq!(
        identity::content_id("result", &record["payload"], LIMITS).unwrap(),
        record["record_id"]
    );
    let mut changed = record["payload"].clone();
    changed["codec_version"] = Value::String("2".into());
    assert_ne!(
        identity::content_id("result", &changed, LIMITS).unwrap(),
        record["record_id"]
    );
}

#[test]
fn scalar_and_container_budgets_are_inclusive() {
    let limits = Limits {
        bytes: 2,
        nodes: 1,
        ..LIMITS
    };
    assert_eq!(json::parse(b"[]", limits).unwrap(), object!([]));
    assert_eq!(identity::canonical(&object!([]), limits).unwrap(), b"[]");
    assert_eq!(json::parse(b"[0]", limits), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(
        json::parse(b"[0]", Limits { bytes: 3, ..limits }),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        json::parse(
            b"[0]",
            Limits {
                bytes: 3,
                nodes: 2,
                ..limits
            }
        )
        .unwrap(),
        object!([0])
    );
    assert_eq!(
        identity::canonical(&object!("\n"), Limits { bytes: 3, ..LIMITS }),
        Err(Error("RESOURCE_LIMIT"))
    );
}

#[test]
fn coercions_duplicates_and_trailing_data_reject() {
    for raw in [
        b"1.0".as_slice(),
        b"9007199254740992",
        b"-9007199254740992",
        b"-0",
        b"true false",
        b"{\"a\":0,\"a\":1}",
        b"\"\\ud800\"",
    ] {
        assert!(json::parse(raw, LIMITS).is_err(), "{raw:?}");
    }
}

#[test]
fn typed_maps_preserve_data_text_and_reject_coercion() {
    let composed = object!({"tag":"text", "value":"é"});
    let decomposed = object!({"tag":"text", "value":"e\u{301}"});
    assert_ne!(
        identity::content_id("result", &composed, LIMITS).unwrap(),
        identity::content_id("result", &decomposed, LIMITS).unwrap()
    );
    assert!(value::validate(&object!({"tag":"int", "decimal":"1e2"}), LIMITS).is_err());
    assert!(value::validate(&object!({"tag":"f64", "bits":"7ff8000000000000"}), LIMITS).is_err());
    assert!(
        value::validate(
            &object!({"tag":"map", "entries":{"é": composed, "e\u{301}":decomposed}}),
            LIMITS
        )
        .is_ok()
    );
}

#[test]
fn malformed_nested_definition_cannot_hide_behind_a_digest() {
    let record = object!({"schema_version":1, "record_type":"definition", "record_id":format!("definition:sha256:{}", "0".repeat(64)),
        "payload":{"dag_id":"test", "tasks":[{"path":"x", "unexpected":true}], "edges":[],
        "component_lock_ids":[], "construction_observation_ids":[], "parameters":{"tag":"null"},
        "schedule_id":null, "partition_policy_ids":[], "required_outputs":[], "operational_policy_id":format!("policy:sha256:{}", "1".repeat(64))}});
    assert!(definition::validate(&record, LIMITS).is_err());
}
