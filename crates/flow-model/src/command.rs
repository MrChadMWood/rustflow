//! Operation outcomes never overwrite domain facts returned by inspection.
use crate::{Error, value::exact_fields};
use serde_json::{Value, json};

pub fn no_domain_outcomes() -> Value {
    json!({"execution":"NOT_APPLICABLE", "required_outputs":"NOT_APPLICABLE", "checks":"NOT_APPLICABLE",
           "publication":"NOT_APPLICABLE", "shutdown":"NOT_APPLICABLE"})
}

pub fn validate_outcomes(outcomes: &Value) -> Result<(), Error> {
    let map = outcomes.as_object().ok_or(Error("INVALID_OUTCOMES"))?;
    exact_fields(
        map,
        &[
            "execution",
            "required_outputs",
            "checks",
            "publication",
            "shutdown",
        ],
    )?;
    for (name, allowed) in [
        (
            "execution",
            &[
                "NOT_APPLICABLE",
                "NOT_RUN",
                "RUNNING",
                "SUCCEEDED",
                "FAILED",
                "BLOCKED",
                "CANCELED",
                "UNCERTAIN",
            ][..],
        ),
        (
            "required_outputs",
            &[
                "NOT_APPLICABLE",
                "NOT_RUN",
                "COMPLETE",
                "MISSING",
                "UNKNOWN",
            ][..],
        ),
        (
            "checks",
            &["NOT_APPLICABLE", "NOT_RUN", "PASS", "FAIL", "ERROR"][..],
        ),
        (
            "publication",
            &[
                "NOT_APPLICABLE",
                "NOT_RUN",
                "NOT_PUBLISHED",
                "PUBLISHED",
                "BLOCKED",
                "CONFLICT",
                "UNCERTAIN",
            ][..],
        ),
        (
            "shutdown",
            &[
                "NOT_APPLICABLE",
                "NOT_RUN",
                "QUIESCENT",
                "PENDING",
                "SHUTDOWN_UNRESOLVED",
            ][..],
        ),
    ] {
        if !allowed.contains(&map[name].as_str().ok_or(Error("INVALID_OUTCOMES"))?) {
            return Err(Error("INVALID_OUTCOMES"));
        }
    }
    Ok(())
}

pub fn category(error: Error) -> (&'static str, u8) {
    match error.0 {
        "EFFECT_UNCERTAIN"
        | "SHUTDOWN_UNRESOLVED"
        | "EXCLUSION_RELEASE_UNKNOWN_CHECK_HISTORY"
        | "DELIBERATE_REPEAT_UNKNOWN_CHECK_HISTORY" => ("UNCERTAIN", 6),
        "READ_FAILED" | "WRITE_FAILED" | "ENCODE_FAILED" | "ENTROPY_FAILED" | "STORAGE_IO" => {
            ("IO", 10)
        }
        "CORRUPT_STORE" | "IDENTITY_COLLISION" | "CORRUPT_ARTIFACT" | "CORRUPT_SOURCE_BYTES" => {
            ("CORRUPT", 10)
        }
        "RESOURCE_LIMIT" => ("RESOURCE_LIMIT", 8),
        "CANCELED" | "DEADLINE_EXCEEDED" => ("CANCELED", 9),
        "STALE_PARENT_ACCEPTANCE"
        | "STALE_CURSOR"
        | "STALE_PLAN"
        | "INTENT_COLLISION"
        | "WORKSPACE_BUSY"
        | "WORKSPACE_EXISTS"
        | "PROFILE_CONFLICT"
        | "STALE_OWNER"
        | "ORDERED_SCOPE_ALREADY_INITIAL"
        | "ORDERED_PREDECESSOR_MISSING"
        | "ORDERED_BATCH_OUT_OF_ORDER"
        | "ORDERED_CONTRACT_MISMATCH"
        | "ORDERED_SELECTION_MISMATCH"
        | "ORDERED_DECLARATION_REFUSED"
        | "INBOX_MEMBER_ALREADY_CONSUMED"
        | "HANDOFF_ALREADY_CLAIMED" => ("CONFLICT", 7),
        "PREREQUISITE_BLOCKED"
        | "APPROVAL_REQUIRED"
        | "WAIT"
        | "INCOMPLETE_WORKSPACE"
        | "SOURCE_RECOVERY_REQUIRED"
        | "SOURCE_COMMAND_INCOMPLETE"
        | "WORKFLOW_RECOVERY_REQUIRED"
        | "UNFINISHED_ADMISSION"
        | "UNFINISHED_LAUNCH"
        | "UNAVAILABLE_CONTEXT_FIELD"
        | "RUNTIME_CONTEXT_REQUIRED"
        | "SECRET_NOT_AUTHORIZED"
        | "SECRET_UNAVAILABLE"
        | "TRUST_REQUIRED" => ("BLOCKED", 4),
        "PUBLICATION_POLICY_REQUIRED" => ("BLOCKED", 4),
        "EXECUTION_FAILED" | "CHECK_FAILED" | "REQUIRED_CHECK_NOT_PASS" => ("FAILED", 5),
        code if code.starts_with("UNSUPPORTED_")
            || code == "UNKNOWN_IDENTITY_DOMAIN"
            || code == "UNVERIFIED_SQLITE_BUILD"
            || code == "UNREVIEWED_INTERPRETER"
            || code == "INTERPRETER_LOCATION_MISMATCH" =>
        {
            ("UNSUPPORTED", 3)
        }
        _ => ("INVALID", 2),
    }
}

pub fn exit_code(issues: &[Error]) -> u8 {
    [2, 3, 6, 10, 8, 9, 7, 4, 5]
        .into_iter()
        .find(|code| issues.iter().any(|issue| category(*issue).1 == *code))
        .unwrap_or(0)
}

pub fn envelope(
    command_id: Option<&str>,
    operation: &str,
    data: Value,
    outcomes: Value,
    error: Option<Error>,
) -> Value {
    let status = error.map(|error| category(error).0).unwrap_or("OK");
    let diagnostic = error.map(|error| {
        json!({"code":error.0, "category":category(error).0,
        "message":error.0, "source_spans":[], "entity_ids":[], "retry_advice":"NO_AUTOMATIC_RETRY",
        "cause_codes":[], "incident_id":null})
    });
    json!({"schema_version":1, "command_id":command_id, "operation":operation, "operation_status":status,
           "error":diagnostic, "outcomes":outcomes, "data":data})
}
