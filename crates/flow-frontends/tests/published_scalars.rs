//! Exact independent raw scalar expectations against the actual product API.
use flow_frontends::typed_scalar::{Budget, Scalar, normalize};
use serde_json::Value;

#[test]
fn published_raw_scalar_corpus_uses_original_per_scalar_budgets() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/yaml/public-scalars-v1.json"
    ))
    .unwrap();
    for case in fixture["scalars"].as_array().unwrap() {
        let limit = |name: &str, default| {
            case["limits"][name]
                .as_u64()
                .map(|n| n as usize)
                .unwrap_or(default)
        };
        let mut budget = Budget {
            remaining: limit("work", 100000),
            bytes: limit("bytes", 1048576),
            integer_digits: limit("integer_digits", 4096),
        };
        assert!(case["raw"].as_str().unwrap().len() <= limit("input_bytes", 4096));
        let result = normalize(
            case["style"].as_str().unwrap(),
            case["raw"].as_str().unwrap(),
            &mut budget,
        );
        if let Some(error) = case["error"].as_str() {
            assert_eq!(result.unwrap_err(), error, "{}", case["name"]);
            continue;
        }
        let (tag, payload) = match result.unwrap() {
            Scalar::Null => ("null", String::new()),
            Scalar::Bool(value) => ("bool", value.to_string()),
            Scalar::Int(value) => ("int", value),
            Scalar::Float(bits) => ("f64", format!("{bits:016x}")),
            Scalar::Text(value) => ("text", flow_model::identity::hex(value.as_bytes())),
        };
        assert_eq!(tag, case["tag"].as_str().unwrap(), "{}", case["name"]);
        assert_eq!(
            payload,
            case["payload"].as_str().unwrap(),
            "{}",
            case["name"]
        );
    }
}
