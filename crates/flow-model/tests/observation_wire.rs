use flow_model::{
    Error, identity, json,
    observation::{self as o, Budget, CompletedList, Registration},
    profile,
};
use serde_json::{Value, json as object};

fn profile() -> profile::OperationalProfile {
    profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}
fn registration() -> Registration {
    Registration::parse(&object!({"schema_version":1,"source_id":"s","channel_id":"c","scope_revision":"1","producer_registration_id":"p1","producer_id":"p","generation_id":"g","wire":o::WIRE,"event_schema_bundle_digest":o::bundle_digest(),"capture_policy":o::POLICY,"event_key_contract":"rf-exact-event-key/1","producer_order_contract":null,"required_facets":[],"retry_policy":"immutable-once-per-scan/1"}),profile().limits).unwrap()
}
const EVENT: &[u8] = br#"{"eventType":"COMPLETE","eventTime":"2026-11-17T00:00:00Z","run":{"runId":"00000000-0000-0000-0000-000000000001"},"job":{"namespace":"n","name":"j"},"producer":"urn:p","schemaURL":"urn:rustflow:openlineage:run-event-dev:1"}"#;
const GOLDEN: &[u8] = br#"{"document_id":"contract:sha256:52290d6596193e8e37581103626f146918669dc324336669289993f1c37fb4b5","payload":{"event_schema_bundle_digest":"sha256:93b2ca06f92bb76504476c5528dafa1688f9281f38cd54e09504f90c2ea05c70","generation_id":"g","kind":"FILES_COMPAT_COMPLETED_LIST_V1","objects":[{"byte_count":"223","event_id":null,"frame_count":"1","immutable_version":"ca978112ca1bbdcafac231b39a23dc4d","locator":"a.json","producer_order":null,"source_digest":"sha256:3b50be3a6c03badeb8afca01ccf33e1c816f94b1e6bc2e6f95059f8dd68d3c9b"}],"producer_id":"p","profile":"FILES_COMPAT/1","seal":true,"source_id":"s"},"schema_version":1,"wire":"rf-local-files-single-event-dev/1"}"#;
fn seal(v: &mut Value) -> Vec<u8> {
    v["document_id"] =
        object!(identity::content_id("contract", &v["payload"], profile().limits).unwrap());
    identity::canonical(v, profile().limits).unwrap()
}

#[test]
fn independent_python_d03_seal_and_exact_raw_integrity_golden() {
    let p = profile();
    let mut budget = Budget::new(&p).unwrap();
    let list = CompletedList::parse(GOLDEN, &registration(), &mut budget).unwrap();
    assert_eq!(
        list.entries()[0]["source_digest"],
        identity::blob_digest(EVENT)
    );
    assert_eq!(EVENT.len(), 223);
    o::event::validate(EVENT, &mut budget).unwrap();
    let mut changed = GOLDEN.to_vec();
    changed.push(b'\n');
    assert!(
        CompletedList::parse(&changed, &registration(), &mut Budget::new(&p).unwrap()).is_err()
    );
}

#[test]
fn complete_marker_is_not_storage_seal_and_missing_null_types_are_distinct() {
    let p = profile();
    assert!(CompletedList::parse(EVENT, &registration(), &mut Budget::new(&p).unwrap()).is_err());
    let original = json::parse(GOLDEN, p.limits).unwrap();
    for key in [
        "event_id",
        "producer_order",
        "byte_count",
        "frame_count",
        "immutable_version",
        "locator",
        "source_digest",
    ] {
        let mut v = original.clone();
        v["payload"]["objects"][0]
            .as_object_mut()
            .unwrap()
            .remove(key);
        let raw = seal(&mut v);
        assert!(
            CompletedList::parse(&raw, &registration(), &mut Budget::new(&p).unwrap()).is_err(),
            "missing {key}"
        );
    }
    for (key, value) in [
        ("seal", object!(false)),
        ("seal", object!(1)),
        ("profile", object!("INDEXED_BATCHES/1")),
        ("source_id", object!("foreign")),
        ("event_schema_bundle_digest", Value::Null),
    ] {
        let mut v = original.clone();
        v["payload"][key] = value;
        let raw = seal(&mut v);
        assert!(
            CompletedList::parse(&raw, &registration(), &mut Budget::new(&p).unwrap()).is_err(),
            "{key}"
        );
    }
    for invalid in [
        object!(0),
        object!(null),
        object!("0"),
        object!("01"),
        object!("18446744073709551616"),
    ] {
        let mut v = original.clone();
        v["payload"]["objects"][0]["byte_count"] = invalid;
        let raw = seal(&mut v);
        assert!(
            CompletedList::parse(&raw, &registration(), &mut Budget::new(&p).unwrap()).is_err()
        );
    }
}

#[test]
fn optional_opaque_facets_preserve_numeric_syntax_without_rounding_or_native_refs() {
    let p = profile();
    for token in [
        "0.125",
        "-0.0",
        "1e9999999",
        "90071992547409931234567890123456789",
        "null",
        "\"result:sha256:not-a-reference\"",
    ] {
        let raw=String::from_utf8(EVENT.to_vec()).unwrap().replace("\"job\":",&format!("\"inputs\":[{{\"namespace\":\"n\",\"name\":\"d\",\"facets\":{{\"custom\":{{\"_producer\":\"urn:p\",\"_schemaURL\":\"https://unfetched.invalid/schema\",\"data\":{token}}}}}}}],\"job\":"));
        o::event::validate(raw.as_bytes(), &mut Budget::new(&p).unwrap()).unwrap();
        if token.starts_with('1') || token.contains('.') || token.starts_with('9') {
            assert!(json::parse(raw.as_bytes(), p.limits).is_err());
        }
    }
    for token in [
        "NaN",
        "Infinity",
        "01",
        "1.",
        "1e",
        "+1",
        "[1,]",
        "{\"a\":1,\"a\":2}",
        "\"\\ud800\"",
    ] {
        let raw=String::from_utf8(EVENT.to_vec()).unwrap().replace("\"job\":",&format!("\"inputs\":[{{\"namespace\":\"n\",\"name\":\"d\",\"facets\":{{\"custom\":{{\"_producer\":\"urn:p\",\"_schemaURL\":\"urn:x\",\"data\":{token}}}}}}}],\"job\":"));
        assert!(
            o::event::validate(raw.as_bytes(), &mut Budget::new(&p).unwrap()).is_err(),
            "{token}"
        );
    }
}

#[test]
fn event_schema_unknown_required_and_hostile_containers_reject_at_typed_gate() {
    let p = profile();
    for (from, to) in [
        ("2026-11-17T00:00:00Z", "2026-02-30T00:00:00Z"),
        ("2026-11-17T00:00:00Z", "2026-11-17T25:00:00Z"),
        (
            "urn:rustflow:openlineage:run-event-dev:1",
            "https://unfetched.invalid/schema",
        ),
        ("\"run\":{", "\"run\":null,\"fake\":{"),
        ("\"namespace\":\"n\"", "\"namespace\":null"),
    ] {
        let raw = String::from_utf8(EVENT.to_vec()).unwrap().replace(from, to);
        assert!(o::event::validate(raw.as_bytes(), &mut Budget::new(&p).unwrap()).is_err());
    }
    let mut raw = EVENT.to_vec();
    raw.extend(EVENT);
    assert!(o::event::validate(&raw, &mut Budget::new(&p).unwrap()).is_err());
    let mut r = registration().value().clone();
    r["required_facets"] = object!(["unknown"]);
    assert!(matches!(
        Registration::parse(&r, p.limits),
        Err(Error("UNSUPPORTED_REQUIRED_OBSERVATION"))
    ));
}

#[test]
fn aggregate_budget_latches_and_empty_lists_do_not_assert_directory_absence() {
    let p = profile();
    let mut v = json::parse(GOLDEN, p.limits).unwrap();
    v["payload"]["objects"] = object!([]);
    CompletedList::parse(
        &seal(&mut v),
        &registration(),
        &mut Budget::new(&p).unwrap(),
    )
    .unwrap();
    let mut budget = Budget::new(&p).unwrap();
    assert_eq!(budget.work(1025), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(budget.work(1), Err(Error("RESOURCE_LIMIT")));
}
