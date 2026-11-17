//! Declared non-secret source retention contract. No secret detector or execution authority.
use crate::{Error, identity, profile::OperationalProfile, value::exact_fields};
use serde_json::{Value, json};
pub const KIND: &str = "NONSECRET_UTF8_SOURCE_CAPTURE_V1";
pub(crate) fn payload(profile: &OperationalProfile) -> Result<Value, Error> {
    let maximum = profile.limit("source_bytes")?;
    if maximum == 0
        || maximum > profile.limit("staging_bytes")?
        || maximum > profile.limit("parser_memory_bytes")? / 8
    {
        return Err(Error("UNSUPPORTED_CAPTURE_POLICY_PROFILE"));
    }
    Ok(
        json!({"kind":KIND,"profile_id":profile.profile_id,"encoding":"UTF-8","max_source_bytes":maximum.to_string(),
        "retention":"EXACT_UNREDACTED","requires_explicit_source":true,"requires_nonsecret_declaration":true,
        "secret_detection":"NOT_IMPLEMENTED","execution_authority":false}),
    )
}
pub fn record(profile: &OperationalProfile) -> Result<Value, Error> {
    let payload = payload(profile)?;
    let record = json!({"schema_version":1,"record_type":"policy","record_id":identity::content_id("policy",&payload,profile.limits)?,"payload":payload});
    identity::canonical(&record, profile.limits)?;
    Ok(record)
}
pub fn validate(record: &Value, profile: &OperationalProfile) -> Result<(), Error> {
    identity::canonical(record, profile.limits)?;
    exact_fields(
        record.as_object().ok_or(Error("INVALID_CAPTURE_POLICY"))?,
        &["schema_version", "record_type", "record_id", "payload"],
    )?;
    if record["schema_version"] != 1 {
        return Err(Error("UNSUPPORTED_FORMAT"));
    }
    if record["record_type"] != "policy" || record["payload"]["kind"] != KIND {
        return Err(Error("UNSUPPORTED_POLICY_ROLE"));
    }
    if record["record_id"] != identity::content_id("policy", &record["payload"], profile.limits)? {
        return Err(Error("IDENTITY_MISMATCH"));
    }
    if record["payload"] != payload(profile)? {
        return Err(Error("CAPTURE_POLICY_PROFILE_MISMATCH"));
    }
    Ok(())
}
