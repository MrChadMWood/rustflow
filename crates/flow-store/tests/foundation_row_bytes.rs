//! Independent accessor controls. No native producer/seal/launch authority claim.
use flow_model::{Error, expansion::KeyedRowContract, profile};
use flow_store::expansion_spool::{KeyedRowsDraft, KeyedRowsSummary};
use serde_json::{Value, json};

fn profile() -> profile::OperationalProfile {
    profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

fn row(key: Value, number: &str) -> Value {
    json!({"key":key,"inputs":{"n":{"tag":"int","decimal":number}}})
}

fn expected(rows: &[Value]) -> usize {
    let p = profile();
    let contract =
        KeyedRowContract::new(&["n".into()], p.limit("map_key_bytes").unwrap(), p.limits).unwrap();
    rows.iter()
        .map(|row| {
            let prepared = contract.prepare(row, &mut |_| Ok(())).unwrap();
            prepared.canonical_key().len() + prepared.canonical_row().len()
        })
        .sum()
}

#[test]
fn foundation_empty_finished_total_is_zero_with_old_summary_fields() {
    let rows = KeyedRowsDraft::new(&profile(), &[])
        .unwrap()
        .finish()
        .unwrap();
    assert_eq!(rows.canonical_row_bytes(), 0);
    // Exact old public struct construction remains legal; it cannot mint a
    // ValidatedKeyedRows or replace its private committed total.
    let s = rows.summary();
    let old_shape = KeyedRowsSummary {
        rows: 0,
        key_set_digest: s.key_set_digest.clone(),
        order_digest: s.order_digest.clone(),
        rows_digest: s.rows_digest.clone(),
    };
    assert_eq!(old_shape.rows, 0);
    assert!(rows.page(0, 1).unwrap().is_empty());
    assert_eq!(rows.canonical_row_bytes(), 0);
}

#[test]
fn foundation_multi_page_total_counts_utf8_normalized_keys_and_original_rows() {
    let p = profile();
    let data = [
        row(json!(17), "1"),
        row(json!("17"), "1"),
        row(json!("e\u{301}"), "-170"),
        row(json!("line\n\"\\界"), "901"),
    ];
    // Numeric discovery keys are deliberately not legal JSON strings.
    let mut invalid = KeyedRowsDraft::new(&p, &["n".into()]).unwrap();
    assert_eq!(
        invalid.append_page(&data[..1]),
        Err(Error("INVALID_EXPANSION_KEY"))
    );
    assert_eq!(
        invalid.finish().err(),
        Some(Error("INVALID_EXPANSION_DRAFT"))
    );
    let data = &data[1..];
    let mut draft = KeyedRowsDraft::new(&p, &["n".into()]).unwrap();
    for item in data {
        draft.append_page(std::slice::from_ref(item)).unwrap();
    }
    let rows = draft.finish().unwrap();
    assert_eq!(rows.summary().rows, data.len());
    assert_eq!(rows.canonical_row_bytes(), expected(data));
    let pages = rows.page(1, 2).unwrap();
    assert_eq!(pages[0].canonical_key(), "é".as_bytes());
    assert_eq!(pages[0].value()["key"], "e\u{301}");
    assert_eq!(rows.canonical_row_bytes(), expected(data));
}

#[test]
fn foundation_raw_whitespace_escapes_and_number_values_are_not_transport_bytes() {
    let p = profile();
    let raw = br#" { "key" : "\u754c", "inputs" : {"n":{"decimal":"42","tag":"int"}} } "#;
    let a = flow_model::json::parse(raw, p.limits).unwrap();
    let b = row(json!("界"), "42");
    assert_eq!(a, b);
    let mut first = KeyedRowsDraft::new(&p, &["n".into()]).unwrap();
    let mut second = KeyedRowsDraft::new(&p, &["n".into()]).unwrap();
    first.append_page(std::slice::from_ref(&a)).unwrap();
    second.append_page(&[b]).unwrap();
    let first = first.finish().unwrap();
    let second = second.finish().unwrap();
    assert_eq!(first.canonical_row_bytes(), expected(&[a]));
    assert_eq!(first.canonical_row_bytes(), second.canonical_row_bytes());
    assert_ne!(first.canonical_row_bytes(), raw.len());
    assert_eq!(first.summary().rows_digest, second.summary().rows_digest);
}

#[test]
fn foundation_late_invalid_duplicate_and_oversize_never_mint_a_finished_total() {
    let p = profile();
    let first = row(json!("first"), "1");
    for late in [
        row(json!("first"), "2"),
        row(Value::Null, "2"),
        json!({"key":"huge","inputs":{"n":{"tag":"text","value":"x".repeat(1024)}}}),
    ] {
        let mut draft = KeyedRowsDraft::new(&p, &["n".into()]).unwrap();
        draft.append_page(std::slice::from_ref(&first)).unwrap();
        let input = vec![row(json!("new"), "3"), late];
        let before = input.clone();
        assert!(draft.append_page(&input).is_err());
        assert_eq!(input, before);
        assert_eq!(draft.accepted_rows(), 1);
        assert_eq!(
            draft.append_page(&[row(json!("repair"), "4")]),
            Err(Error("INVALID_EXPANSION_DRAFT"))
        );
        assert_eq!(draft.finish().err(), Some(Error("INVALID_EXPANSION_DRAFT")));
    }
}

#[test]
fn foundation_order_changes_digest_not_occurrence_total() {
    let p = profile();
    let data = vec![row(json!("z"), "-9"), row(json!("a"), "19")];
    let mut a = KeyedRowsDraft::new(&p, &["n".into()]).unwrap();
    a.append_page(&data).unwrap();
    let a = a.finish().unwrap();
    let mut b = KeyedRowsDraft::new(&p, &["n".into()]).unwrap();
    b.append_page(&[data[1].clone(), data[0].clone()]).unwrap();
    let b = b.finish().unwrap();
    assert_eq!(a.canonical_row_bytes(), expected(&data));
    assert_eq!(a.canonical_row_bytes(), b.canonical_row_bytes());
    assert_ne!(a.summary().rows_digest, b.summary().rows_digest);
    assert_ne!(a.summary().order_digest, b.summary().order_digest);
    assert_eq!(a.summary().key_set_digest, b.summary().key_set_digest);
}
