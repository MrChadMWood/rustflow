//! Integration tests link the stock library, without its unit-test decoder.
use flow_model::Error;
use flow_store::storage_format;

#[test]
fn stock_library_refuses_required_mapped_attachment_marker() {
    let stock = storage_format::manifest().unwrap();
    storage_format::validate_manifest(&stock).unwrap();
    let mut candidate = stock.clone();
    let marker = "test-workflow-mapped-selection";
    assert!(stock["required_contracts"].get(marker).is_none());
    candidate["required_contracts"][marker] = serde_json::json!(1);
    assert_eq!(
        storage_format::validate_manifest(&candidate),
        Err(Error("UNSUPPORTED_STORE_CONTRACT"))
    );
}
