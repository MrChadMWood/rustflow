//! Pure bounded structural check over an admitted inline JSON Result.
use flow_model::{
    Error, Limits,
    check::{self, Verdict},
    identity,
    publication_policy::output_schema_check::OutputSchema,
};
use serde_json::{Value, json};

/// The opted-in evaluator set contains both the unchanged legacy predicates
/// and the schema predicate. A publication validation binds the whole set.
pub fn implementation_id(limits: Limits) -> Result<String, Error> {
    identity::content_id(
        "fingerprint",
        &json!({"kind":"native-output-schema-check-v1",
            "legacy":crate::check::implementation_id(limits)?,
            "evaluator":identity::blob_digest(include_bytes!("output_schema_check.rs")),
            "contract":identity::blob_digest(include_bytes!("../../flow-model/src/output_schema_check.rs"))}),
        limits,
    )
}

pub fn evaluate(schema: &OutputSchema, result: &Value, limits: Limits) -> Result<Verdict, Error> {
    schema.validate_limits(limits)?;
    check::validate_result(result, limits)?;
    let payload = &result["payload"];
    if payload["codec"] != "json"
        || payload["codec_version"] != "1"
        || !payload["blob_digest"].is_null()
        || !payload["schema_id"].is_null()
    {
        return Ok(Verdict::Error);
    }
    let value = &payload["value"];
    // The full typed value has already been validated. Only inspect the named
    // top-level entries: absence can never match even the explicit null tag.
    let matches = value["tag"] == "map"
        && schema.fields().iter().all(|(name, field_type)| {
            value["entries"]
                .get(name)
                .is_some_and(|entry| entry["tag"] == field_type.tag())
        });
    Ok(if matches {
        Verdict::Pass
    } else {
        Verdict::Fail
    })
}
