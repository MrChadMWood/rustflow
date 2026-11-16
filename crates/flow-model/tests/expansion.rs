use flow_model::{Error, Limits, expansion::KeyedRowContract};
use serde_json::json;

fn limits() -> Limits {
    Limits {
        bytes: 1024,
        depth: 16,
        nodes: 128,
        integer_digits: 32,
    }
}

#[test]
fn text_key_identity_normalizes_without_rewriting_row_data() {
    let contract = KeyedRowContract::new(&["value".into()], 64, limits()).unwrap();
    let row = json!({"key":"e\u{301}/chunk","inputs":{"value":{"tag":"text","value":"e\u{301}"}}});
    let original = row.clone();
    let prepared = contract.prepare(&row, &mut |_| Ok(())).unwrap();
    assert_eq!(prepared.canonical_key(), "é/chunk".as_bytes());
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(prepared.canonical_row()).unwrap(),
        original
    );
    assert_eq!(row, original);
}

#[test]
fn row_fields_and_declared_bindings_are_exact_and_transactional() {
    let contract = KeyedRowContract::new(&["value".into()], 64, limits()).unwrap();
    for row in [
        json!({"key":"a"}),
        json!({"key":null,"inputs":{"value":{"tag":"null"}}}),
        json!({"key":"a","inputs":null}),
        json!({"key":"a","inputs":{}}),
        json!({"key":"a","inputs":{"other":{"tag":"null"}}}),
        json!({"key":"a","inputs":{"value":null}}),
        json!({"key":"a","inputs":{"value":{"tag":"null"}},"effects":[]}),
    ] {
        let original = row.clone();
        assert!(contract.prepare(&row, &mut |_| Ok(())).is_err());
        assert_eq!(row, original);
    }
    assert!(
        contract
            .prepare(
                &json!({"key":"","inputs":{"value":{"tag":"null"}}}),
                &mut |_| Ok(())
            )
            .is_ok()
    );
}

#[test]
fn normalized_expansion_and_work_exhaustion_are_bounded() {
    let contract = KeyedRowContract::new(&[], 2, limits()).unwrap();
    // U+0344 expands to two combining scalars in NFC: raw2 bytes, normalized4.
    assert_eq!(
        contract
            .prepare(&json!({"key":"\u{344}","inputs":{}}), &mut |_| Ok(()))
            .err(),
        Some(Error("RESOURCE_LIMIT"))
    );
    let row = json!({"key":"a","inputs":{}});
    assert_eq!(
        contract
            .prepare(&row, &mut |_| Err(Error("RESOURCE_LIMIT")))
            .err(),
        Some(Error("RESOURCE_LIMIT"))
    );
    assert!(KeyedRowContract::new(&["same".into(), "same".into()], 64, limits()).is_err());
}
