//! Finite candidate policy semantics. Matching policy is not run authorization.
use crate::{Error, identity, profile::OperationalProfile, value::exact_fields};
use serde_json::{Value, json};

pub const KIND: &str = "FRESH_TASK_EXECUTION_V1";
pub(crate) fn payload(profile: &OperationalProfile) -> Result<Value, Error> {
    let deadline = profile.limit("task_deadline_ms")?;
    let invocation = profile.limit("invocation_deadline_ms")?;
    let grace = profile.limit("grace_stop_ms")?;
    let reap = profile.limit("force_reap_ms")?;
    if deadline == 0
        || invocation == 0
        || grace == 0
        || reap == 0
        || deadline > invocation
        || profile.limit("worker_count")? == 0
        || profile.limit("retry_count")? != 0
        || profile.limit("cpu_units")? == 0
        || profile.limit("memory_reservation_bytes")? == 0
        || profile.limit("log_memory_bytes")? == 0
        || profile.limit("log_spool_bytes")? == 0
    {
        return Err(Error("UNSUPPORTED_EXECUTION_POLICY_PROFILE"));
    }
    Ok(
        json!({"kind":KIND,"profile_id":profile.profile_id,"worker_mode":"FRESH",
        "task_deadline_ms":deadline.to_string(),"invocation_deadline_ms":invocation.to_string(),
        "grace_stop_ms":grace.to_string(),"force_reap_ms":reap.to_string(),"retry_count":"0",
        "log_overflow":"FAIL_CLOSED","requires_explicit_run":true,"requires_retained_source":true,
        "publication_authority":false,"resource_capacities":{
            "workers":profile.limit("worker_count")?.to_string(),"cpu_units":profile.limit("cpu_units")?.to_string(),
            "memory_bytes":profile.limit("memory_reservation_bytes")?.to_string(),"staging_bytes":profile.limit("staging_bytes")?.to_string(),
            "log_memory_bytes":profile.limit("log_memory_bytes")?.to_string(),"log_spool_bytes":profile.limit("log_spool_bytes")?.to_string(),
            "external":profile.payload["limits"]["external_resource_units"]}}),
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
        record
            .as_object()
            .ok_or(Error("INVALID_EXECUTION_POLICY"))?,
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
        return Err(Error("EXECUTION_POLICY_PROFILE_MISMATCH"));
    }
    Ok(())
}
