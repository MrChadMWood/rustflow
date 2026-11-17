//! Blueprint portable configuration validation using the existing offline schema engine.
use flow_model::{Error, identity, profile::OperationalProfile};
use serde_json::{Value, json};

pub fn validate_config(
    schema: &Value,
    config: &Value,
    profile: &OperationalProfile,
    work: usize,
    parser_work: usize,
) -> Result<(), Error> {
    let request = identity::canonical(&json!({"schema":schema,"instance":config}), profile.limits)?;
    let source = std::str::from_utf8(&request).map_err(|_| Error("INVALID_UTF8"))?;
    let parser = crate::Limits {
        bytes: profile.limits.bytes,
        depth: profile.limits.depth,
        events: profile.limits.nodes,
        key_bytes: profile.limits.bytes,
        scalar_bytes: profile.limits.bytes,
        work: parser_work,
    };
    let (root, mut budget, _) = crate::document::construct_admitted(
        source,
        parser,
        profile.limits.integer_digits,
        profile.limits.bytes,
        profile.limits.nodes,
    )
    .map_err(|error| Error(error.code))?;
    budget.remaining = budget.remaining.min(work);
    crate::schema::validate_request(&root, &mut budget, profile.limits.depth)
        .map_err(|error| Error(error.code))?;
    Ok(())
}
