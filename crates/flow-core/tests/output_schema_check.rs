use flow_core::output_schema_check::evaluate;
use flow_model::{
    Error, Limits,
    check::{Verdict, validate_result},
    identity,
    publication_policy::output_schema_check::{Declaration, KIND, validate_record},
};
use serde_json::{Value, json};

const LIMITS: Limits = Limits {
    bytes: 8192,
    depth: 32,
    nodes: 1024,
    integer_digits: 20,
};

fn payload(fields: Value) -> Value {
    json!({"kind":KIND,"revision":"r1","subjects":["data"],"predicate":{
        "kind":"REQUIRED_TYPED_FIELDS","subject":"data","fields":fields}})
}

fn record(domain: &str, value: &Value) -> Value {
    json!({"schema_version":1,"record_type":domain,
        "record_id":identity::content_id(domain, value, LIMITS).unwrap(),"payload":value})
}

fn result(codec: &str) -> Value {
    let value = json!({"tag":"map","entries":{"count":{"tag":"int","decimal":"42"}}});
    record(
        "result",
        &json!({"codec":codec,"codec_version":"1","schema_id":null,
        "value":value,"blob_digest":null,"byte_count":identity::canonical(&value, LIMITS).unwrap().len().to_string()}),
    )
}

#[test]
fn invalid_wire_has_no_admitted_schema_to_evaluate_or_seal() {
    let mut wrong_subject = payload(json!({"count":"int"}));
    wrong_subject["subjects"] = json!(["other"]);
    let mut wrong_revision = payload(json!({"count":"int"}));
    wrong_revision["revision"] = json!("bad/revision");
    let fields = (0..33).map(|i| (format!("f{i}"), json!("int"))).collect();
    for (invalid, code) in [
        (payload(json!({})), "INVALID_CHECK_CONTRACT"),
        (payload(Value::Object(fields)), "RESOURCE_LIMIT"),
        (payload(json!({"界".repeat(43):"int"})), "RESOURCE_LIMIT"),
        (wrong_subject, "INVALID_CHECK_SUBJECTS"),
        (wrong_revision, "INVALID_IDENTIFIER"),
    ] {
        assert_eq!(
            Declaration::parse(&invalid, LIMITS).err(),
            Some(Error(code))
        );
        assert_eq!(
            validate_record(&record("contract", &invalid), LIMITS),
            Err(Error(code))
        );
    }
}

#[test]
fn admitted_schema_seals_and_passes_but_valid_unsupported_result_is_error() {
    let wire = payload(json!({"count":"int"}));
    let declaration = Declaration::parse(&wire, LIMITS).unwrap();
    assert_eq!(
        declaration.record(LIMITS).unwrap(),
        record("contract", &wire)
    );
    let Declaration::OutputSchema(schema) = declaration else {
        panic!("expected V3")
    };
    assert_eq!(
        evaluate(&schema, &result("json"), LIMITS),
        Ok(Verdict::Pass)
    );
    let unsupported = result("unknown-codec");
    assert_eq!(validate_result(&unsupported, LIMITS), Ok(()));
    assert_eq!(evaluate(&schema, &unsupported, LIMITS), Ok(Verdict::Error));
    let mut corrupt = unsupported;
    corrupt["payload"]["byte_count"] = json!("0");
    assert_eq!(
        evaluate(&schema, &corrupt, LIMITS),
        Err(Error("IDENTITY_MISMATCH"))
    );
}

#[test]
fn tighter_caller_limits_reject_the_contract_even_when_the_result_fits() {
    let mut wire = payload(json!({"count":"int"}));
    wire["revision"] = json!("r".repeat(512));
    let declaration = Declaration::parse(&wire, LIMITS).unwrap();
    let result = result("json");
    let exact_payload_bytes = identity::canonical(&wire, LIMITS).unwrap().len();
    let tight = Limits {
        bytes: exact_payload_bytes - 1,
        ..LIMITS
    };
    assert_eq!(validate_result(&result, tight), Ok(()));
    assert_eq!(declaration.record(tight), Err(Error("RESOURCE_LIMIT")));
    let Declaration::OutputSchema(schema) = declaration else {
        panic!("expected V3")
    };
    assert_eq!(
        evaluate(&schema, &result, tight),
        Err(Error("RESOURCE_LIMIT"))
    );
    assert_eq!(
        evaluate(
            &schema,
            &result,
            Limits {
                bytes: exact_payload_bytes,
                ..LIMITS
            }
        ),
        Ok(Verdict::Pass)
    );
}
