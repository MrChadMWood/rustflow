use flow_model::{Limits, discovery::KeyedDiscovery, identity};
use serde_json::{Value, json};

fn limits() -> Limits {
    Limits {
        bytes: 65536,
        depth: 16,
        nodes: 4096,
        integer_digits: 32,
    }
}
fn producer() -> Value {
    json!({"transport":"rustflow-keyed-rows-jsonl:1","command_id":"command:r128:11111111111111111111111111111111",
        "output_name":"rows","result_id":format!("result:{}",identity::blob_digest(b"result")),
        "blob_digest":identity::blob_digest(b"bytes"),"byte_count":"5","completion_sequence":"7",
        "incarnation":"incarnation:r128:22222222222222222222222222222222","owner_generation":"1",
        "profile_id":format!("profile:{}",identity::blob_digest(b"profile"))})
}

#[test]
fn discovery_binds_producer_named_inputs_and_independent_validation_digests() {
    let digest = identity::blob_digest(b"rows");
    let record = KeyedDiscovery::new(
        &producer(),
        &["z".into(), "a".into()],
        2,
        [&digest, &digest, &digest],
        limits(),
    )
    .unwrap();
    assert_eq!(record.record()["payload"]["input_names"], json!(["a", "z"]));
    assert_eq!(
        KeyedDiscovery::parse(record.record(), limits())
            .unwrap()
            .record(),
        record.record()
    );
    let original = record.record().clone();
    for field in [
        "producer",
        "input_names",
        "cardinality",
        "key_set_digest",
        "order_digest",
        "rows_digest",
    ] {
        let mut bad = original.clone();
        bad["payload"].as_object_mut().unwrap().remove(field);
        assert!(KeyedDiscovery::parse(&bad, limits()).is_err());
        assert_eq!(record.record(), &original);
    }
    let mut bad = original.clone();
    bad["record_id"] = format!("discovery:{}", identity::blob_digest(b"wrong")).into();
    assert_eq!(
        KeyedDiscovery::parse(&bad, limits()).err().map(|e| e.0),
        Some("IDENTITY_MISMATCH")
    );
}

#[test]
fn discovery_rejects_unbound_claims_noncanonical_counts_and_duplicate_inputs() {
    let digest = identity::blob_digest(b"rows");
    for (key, value) in [
        ("transport", json!("unversioned")),
        ("completion_sequence", json!("0")),
        ("byte_count", json!("05")),
        ("command_id", Value::Null),
        ("blob_digest", json!("bad")),
    ] {
        let mut bad = producer();
        bad[key] = value;
        assert!(KeyedDiscovery::new(&bad, &[], 0, [&digest, &digest, &digest], limits()).is_err());
    }
    assert!(
        KeyedDiscovery::new(
            &producer(),
            &["same".into(), "same".into()],
            0,
            [&digest, &digest, &digest],
            limits()
        )
        .is_err()
    );
    let primitive = json!(3);
    assert!(KeyedDiscovery::parse(&primitive, limits()).is_err());
}
