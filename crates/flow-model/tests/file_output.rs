use flow_model::{Limits, file_output};
use serde_json::json;

const LIMITS: Limits = Limits {
    bytes: 16384,
    depth: 16,
    nodes: 1024,
    integer_digits: 20,
};
fn request() -> serde_json::Value {
    json!({"intent_id":format!("command:r128:{}","1".repeat(32)),"launch_id":format!("command:r128:{}","2".repeat(32)),
        "launch_request_digest":format!("sha256:{}","3".repeat(64)),"output_name":"result","codec":"opaque.bytes","codec_version":"1",
        "schema_id":null,"expected_digest":format!("sha256:{}","4".repeat(64)),"expected_bytes":"3"})
}
#[test]
fn full_result_identity_includes_codec_version_and_exact_content_contract() {
    let mut request = request();
    let digest = request["expected_digest"].as_str().unwrap().to_owned();
    let first = file_output::result(&request, &digest, 3, LIMITS).unwrap();
    request["codec_version"] = json!("2");
    let second = file_output::result(&request, &digest, 3, LIMITS).unwrap();
    assert_ne!(first["record_id"], second["record_id"]);
    assert_eq!(
        first["payload"]["blob_digest"],
        second["payload"]["blob_digest"]
    );
    assert!(file_output::result(&request, &digest, 4, LIMITS).is_err());
}
#[test]
fn unsupported_schema_semantics_and_malformed_requests_do_not_gain_authority() {
    for (field, value) in [
        ("codec", json!("json")),
        ("codec_version", json!("01")),
        ("expected_bytes", json!(true)),
        (
            "schema_id",
            json!(format!("schema:sha256:{}", "0".repeat(64))),
        ),
        ("extra", json!(true)),
    ] {
        let mut altered = request();
        altered[field] = value;
        assert!(file_output::validate(&altered, LIMITS).is_err());
    }
}
