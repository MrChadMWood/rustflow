//! Passive archive capability labels derived from retained capture inventory.
//! These labels confer no execution authority or independent correctness oracle.
use crate::Error;
use serde_json::{Value, json};

mod portable;
pub use portable::validate as validate_portable;

/// Closed archive subset, applied after ordinary Definition/request validation.
/// This predicate supplies no native store or execution authority.
pub fn validate_scope(
    command: &Value,
    definition: &Value,
    reused: bool,
    expanded: bool,
) -> Result<(), Error> {
    let args = command["arguments"]
        .as_object()
        .ok_or(Error("INVALID_ARCHIVE"))?;
    if reused
        || expanded
        || args.keys().any(|key| {
            !matches!(
                key.as_str(),
                "construction_id" | "construction_request_digest" | "targets"
            )
        })
    {
        return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"));
    }
    let payload = definition["payload"]
        .as_object()
        .ok_or(Error("INVALID_ARCHIVE"))?;
    if payload.keys().any(|key| {
        !matches!(
            key.as_str(),
            "dag_id"
                | "tasks"
                | "edges"
                | "component_lock_ids"
                | "construction_observation_ids"
                | "parameters"
                | "schedule_id"
                | "partition_policy_ids"
                | "required_outputs"
                | "operational_policy_id"
        )
    }) {
        return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"));
    }
    for key in [
        "component_lock_ids",
        "construction_observation_ids",
        "partition_policy_ids",
    ] {
        if payload.get(key) != Some(&json!([])) {
            return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"));
        }
    }
    if payload.get("schedule_id") != Some(&Value::Null) {
        return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"));
    }
    for task in payload
        .get("tasks")
        .and_then(Value::as_array)
        .ok_or(Error("INVALID_ARCHIVE"))?
    {
        if task["control_rule"] != "all_success"
            || task["implementation"]["kind"] != "python"
            || !matches!(
                task["effect_contract"]["kind"].as_str(),
                Some("PURE" | "OPAQUE")
            )
            || task["required_validator_ids"] != json!([])
        {
            return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"));
        }
        for key in [
            "mapping_id",
            "partition_policy_id",
            "branch_contract_id",
            "continuation_contract_id",
        ] {
            if task.get(key) != Some(&Value::Null) {
                return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"));
            }
        }
        for binding in task["bindings"]
            .as_object()
            .ok_or(Error("INVALID_ARCHIVE"))?
            .values()
        {
            if !matches!(
                binding["kind"].as_str(),
                Some("literal" | "output" | "parameter")
            ) {
                return Err(Error("UNSUPPORTED_ARCHIVE_SCOPE"));
            }
        }
    }
    Ok(())
}

pub fn capabilities(view: &Value) -> Result<Value, Error> {
    capabilities_with_meter(view, &mut |_| Ok(()))
}

/// Passive projection using the same invocation gate as archive validation.
pub fn capabilities_with_meter(
    view: &Value,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Value, Error> {
    let payloads = view["payloads"]
        .as_array()
        .ok_or(Error("INVALID_ARCHIVE"))?;
    let label = |yes| if yes { "AVAILABLE" } else { "UNAVAILABLE" };
    let mut inputs = "AVAILABLE";
    for task in view["tasks"]
        .as_object()
        .ok_or(Error("INVALID_ARCHIVE"))?
        .values()
    {
        charge(1)?;
        for input in task["command"]["arguments"]["input_results"]
            .as_object()
            .ok_or(Error("INVALID_ARCHIVE"))?
            .values()
        {
            charge(1)?;
            let id = input["result_id"]
                .as_str()
                .ok_or(Error("INVALID_ARCHIVE"))?;
            let record = &view["records"][id];
            if record.is_null() {
                return Err(Error("ARCHIVE_REFERENCE_UNAVAILABLE"));
            }
            if record["payload"]["codec"] == "file" {
                let mut found = false;
                for payload in payloads {
                    charge(80)?;
                    if payload["role"] == "output"
                        && payload["digest"] == record["payload"]["blob_digest"]
                        && payload["included"] == true
                    {
                        found = true;
                        break;
                    }
                }
                if !found {
                    inputs = "UNAVAILABLE";
                }
            }
        }
    }
    if inputs == "AVAILABLE" && view["terminal"]["execution"] != "SUCCEEDED" {
        inputs = "UNKNOWN";
    }
    let mut available = |role: &str| -> Result<bool, Error> {
        for payload in payloads {
            charge(1)?;
            if payload["role"] == role
                && !payload["included"]
                    .as_bool()
                    .ok_or(Error("INVALID_ARCHIVE"))?
            {
                return Ok(false);
            }
        }
        Ok(true)
    };
    let sources = available("source")?;
    let outputs = available("output")?;
    charge(1024)?;
    Ok(json!({
        "metadata_inspection":"AVAILABLE", "report_regeneration":"AVAILABLE",
        "logical_replay":"UNAVAILABLE", "environment_reconstruction":"UNAVAILABLE",
        "numerical_repeatability":"UNKNOWN", "statistical_reproduction":"UNKNOWN",
        "captured_sources":label(sources),
        "captured_output_payloads":label(outputs),
        "input_completeness":inputs
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn source_input_environment_and_reproduction_are_independent() {
        let mut view = json!({"terminal":{"execution":"SUCCEEDED"},
            "tasks":{"consumer":{"command":{"arguments":{"input_results":{"x":{"result_id":"result:fixture"}}}}}},
            "records":{"result:fixture":{"payload":{"codec":"file","blob_digest":"sha256:fixture"}}},
            "payloads":[{"role":"source","included":false},{"role":"output","digest":"sha256:fixture","included":false}]});
        let missing = capabilities(&view).unwrap();
        assert_eq!(missing["input_completeness"], "UNAVAILABLE");
        assert_eq!(missing["captured_sources"], "UNAVAILABLE");
        assert_eq!(missing["metadata_inspection"], "AVAILABLE");
        view["payloads"][1]["included"] = true.into();
        let inputs = capabilities(&view).unwrap();
        assert_eq!(inputs["input_completeness"], "AVAILABLE");
        assert_eq!(inputs["captured_sources"], "UNAVAILABLE");
        view["payloads"][0]["included"] = true.into();
        let source = capabilities(&view).unwrap();
        assert_eq!(source["captured_sources"], "AVAILABLE");
        assert_eq!(source["environment_reconstruction"], "UNAVAILABLE");
        assert_eq!(source["logical_replay"], "UNAVAILABLE");
        assert_eq!(source["numerical_repeatability"], "UNKNOWN");
        view["terminal"] = Value::Null;
        assert_eq!(
            capabilities(&view).unwrap()["input_completeness"],
            "UNKNOWN"
        );
    }
}
