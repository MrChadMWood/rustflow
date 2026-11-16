use flow_model::{Error, profile};
use flow_store::expansion_spool::KeyedRowsDraft;
use serde_json::json;

fn profile() -> profile::OperationalProfile {
    profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

fn row(key: &str, value: i64) -> serde_json::Value {
    json!({"key":key,"inputs":{"value":{"tag":"int","decimal":value.to_string()}}})
}

#[test]
fn final_page_duplicates_and_normalization_collisions_poison_the_draft() {
    let p = profile();
    for (first, last) in [("a", "a"), ("é", "e\u{301}")] {
        let mut draft = KeyedRowsDraft::new(&p, &["value".into()]).unwrap();
        draft
            .append_page(&[row(first, 1), row("other", 2)])
            .unwrap();
        let page = vec![row(last, 3)];
        let original = page.clone();
        assert_eq!(
            draft.append_page(&page),
            Err(Error("DUPLICATE_EXPANSION_KEY"))
        );
        assert_eq!(draft.accepted_rows(), 2);
        assert_eq!(page, original);
        assert_eq!(draft.finish().err(), Some(Error("INVALID_EXPANSION_DRAFT")));
    }
}

#[test]
fn late_invalid_page_rolls_back_its_prefix_and_cannot_be_ignored() {
    let p = profile();
    let mut draft = KeyedRowsDraft::new(&p, &["value".into()]).unwrap();
    draft.append_page(&[row("first", 1)]).unwrap();
    assert!(
        draft
            .append_page(&[
                row("second", 2),
                json!({"key":"bad","inputs":{"value":null}})
            ])
            .is_err()
    );
    assert_eq!(draft.accepted_rows(), 1);
    assert_eq!(
        draft.append_page(&[row("correction", 3)]),
        Err(Error("INVALID_EXPANSION_DRAFT"))
    );
    assert_eq!(draft.finish().err(), Some(Error("INVALID_EXPANSION_DRAFT")));
}

#[test]
fn validated_rows_page_in_source_order_with_separate_key_set_identity() {
    let p = profile();
    let mut first = KeyedRowsDraft::new(&p, &["value".into()]).unwrap();
    first.append_page(&[row("b", 2)]).unwrap();
    first.append_page(&[row("a", 1)]).unwrap();
    let first = first.finish().unwrap();
    assert_eq!(first.summary().rows, 2);
    let page = first.page(0, 1).unwrap();
    assert_eq!(page[0].source_ordinal(), 0);
    assert_eq!(page[0].canonical_key(), b"b");
    assert_eq!(page[0].value(), &row("b", 2));
    assert_eq!(first.page(1, 1).unwrap()[0].value(), &row("a", 1));
    assert!(first.page(2, 1).unwrap().is_empty());
    assert_eq!(
        first.page(0, 0).err(),
        Some(Error("INVALID_EXPANSION_PAGE"))
    );
    let mut second = KeyedRowsDraft::new(&p, &["value".into()]).unwrap();
    second.append_page(&[row("a", 1), row("b", 2)]).unwrap();
    let second = second.finish().unwrap();
    assert_eq!(
        first.summary().key_set_digest,
        second.summary().key_set_digest
    );
    assert_ne!(first.summary().order_digest, second.summary().order_digest);
    assert_ne!(first.summary().rows_digest, second.summary().rows_digest);
}

#[test]
fn empty_validation_is_retained_as_empty_not_as_produced_data() {
    let p = profile();
    let empty = KeyedRowsDraft::new(&p, &[]).unwrap().finish().unwrap();
    assert_eq!(empty.summary().rows, 0);
    assert!(empty.page(0, 1).unwrap().is_empty());
    assert_ne!(empty.summary().order_digest, empty.summary().key_set_digest);
    assert_eq!(
        empty.page(1, 1).err(),
        Some(Error("EXPANSION_POSITION_OUT_OF_RANGE"))
    );
}

#[test]
fn inline_value_exact_bound_and_one_byte_over_are_separate_from_row_limit() {
    let base = profile();
    let exact = json!({"tag":"text","value":"ok"});
    let size = flow_model::identity::canonical(&exact, base.limits)
        .unwrap()
        .len();
    let mut payload = base.payload.clone();
    payload["limits"]["inline_value_bytes"] = json!(size.to_string());
    let id = flow_model::identity::content_id(
        "profile",
        &payload,
        flow_model::Limits {
            bytes: 65536,
            depth: 16,
            nodes: 2048,
            integer_digits: 20,
        },
    )
    .unwrap();
    payload["profile_id"] = json!(id);
    let p = profile::parse(&serde_json::to_vec(&payload).unwrap(), true).unwrap();
    assert!(size < p.limits.bytes);
    let mut draft = KeyedRowsDraft::new(&p, &["value".into()]).unwrap();
    draft
        .append_page(&[json!({"key":"first","inputs":{"value":exact}})])
        .unwrap();
    assert_eq!(
        draft.append_page(&[
            json!({"key":"second","inputs":{"value":{"tag":"text","value":"ok"}}}),
            json!({"key":"late","inputs":{"value":{"tag":"text","value":"bad"}}}),
        ]),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(draft.accepted_rows(), 1);
    assert_eq!(
        draft.finish().err().map(|e| e.0),
        Some("INVALID_EXPANSION_DRAFT")
    );
}

fn expected_digest(domain: &[u8], values: &[&[u8]]) -> String {
    // Independent byte-vector framing oracle, not the spool's streaming helper.
    let mut bytes = domain.to_vec();
    bytes.extend_from_slice(&(values.len() as u64).to_be_bytes());
    for value in values {
        bytes.extend_from_slice(&(value.len() as u64).to_be_bytes());
        bytes.extend_from_slice(value);
    }
    flow_model::identity::blob_digest(&bytes)
}

#[test]
fn summary_digests_match_independent_domain_count_and_length_frames() {
    let p = profile();
    let empty = KeyedRowsDraft::new(&p, &[]).unwrap().finish().unwrap();
    assert_eq!(
        empty.summary().key_set_digest,
        expected_digest(b"rustflow-expansion-key-set-v1\0", &[])
    );
    assert_eq!(
        empty.summary().order_digest,
        expected_digest(b"rustflow-expansion-order-v1\0", &[])
    );
    assert_eq!(
        empty.summary().rows_digest,
        expected_digest(b"rustflow-expansion-rows-v1\0", &[])
    );
    let mut draft = KeyedRowsDraft::new(&p, &[]).unwrap();
    draft
        .append_page(&[
            json!({"key":"b","inputs":{}}),
            json!({"key":"a","inputs":{}}),
        ])
        .unwrap();
    let valid = draft.finish().unwrap();
    assert_eq!(
        valid.summary().key_set_digest,
        expected_digest(b"rustflow-expansion-key-set-v1\0", &[b"a", b"b"])
    );
    assert_eq!(
        valid.summary().order_digest,
        expected_digest(b"rustflow-expansion-order-v1\0", &[b"b", b"a"])
    );
    assert_eq!(
        valid.summary().rows_digest,
        expected_digest(
            b"rustflow-expansion-rows-v1\0",
            &[br#"{"inputs":{},"key":"b"}"#, br#"{"inputs":{},"key":"a"}"#]
        )
    );
    assert_ne!(
        expected_digest(b"rustflow-expansion-order-v1\0", &[b"ab", b"c"]),
        expected_digest(b"rustflow-expansion-order-v1\0", &[b"a", b"bc"])
    );
    let mut changed = KeyedRowsDraft::new(&p, &["value".into()]).unwrap();
    changed.append_page(&[row("b", 99), row("a", 98)]).unwrap();
    let changed = changed.finish().unwrap();
    assert_eq!(
        valid.summary().key_set_digest,
        changed.summary().key_set_digest
    );
    assert_eq!(valid.summary().order_digest, changed.summary().order_digest);
    assert_ne!(valid.summary().rows_digest, changed.summary().rows_digest);
}

#[test]
fn aggregate_spool_limit_includes_values_even_when_keys_are_short() {
    let p = profile();
    let mut draft = KeyedRowsDraft::new(&p, &["value".into()]).unwrap();
    let large = json!({"key":"a","inputs":{"value":{"tag":"text","value":"x".repeat(1024)}}});
    assert_eq!(draft.append_page(&[large]), Err(Error("RESOURCE_LIMIT")));
    assert_eq!(draft.accepted_rows(), 0);
    assert_eq!(
        draft.finish().err().map(|e| e.0),
        Some("INVALID_EXPANSION_DRAFT")
    );
}
