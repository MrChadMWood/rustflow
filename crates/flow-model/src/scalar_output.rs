//! Fixed builtin inline json/v1 proposals. A worker never supplies Result identity.
use crate::{Error, Limits, task_output::DeclaredOutputSet};
use crate::{json::FieldRead, task_output::ReadOutputSlotSet};
use serde_json::{Value, json};

pub fn validate_contract(outputs: &Value) -> Result<(), Error> {
    crate::task_output::single_scalar_contract(outputs)
}

pub fn is_optional(outputs: &Value) -> bool {
    validate_contract(outputs).is_ok() && outputs[0]["optional"] == true
}

pub fn proposal_result(
    fields: &Value,
    outputs: &Value,
    decorated: bool,
    budget: Limits,
    inline_bytes: usize,
) -> Result<Option<Value>, Error> {
    let Some(slots) = proposal_result_read(
        FieldRead::Value(fields),
        outputs,
        decorated,
        budget,
        inline_bytes,
    )?
    else {
        return Ok(None);
    };
    slots.inline_result(
        outputs[0]["name"]
            .as_str()
            .ok_or(Error("UNSUPPORTED_OUTPUT_CONTRACT"))?,
        budget,
    )
}

/// Validation-only view: no Result identities or owned candidate subtrees.
pub fn proposal_result_read<'p>(
    fields: FieldRead<'p>,
    outputs: &Value,
    decorated: bool,
    budget: Limits,
    inline_bytes: usize,
) -> Result<Option<ReadOutputSlotSet<'p>>, Error> {
    if decorated {
        validate_contract(outputs)?;
    }
    let no_outputs = json!([]);
    let declared =
        DeclaredOutputSet::parse(if decorated { outputs } else { &no_outputs }, 1, budget)?;
    let slots = declared
        .propose_read(fields, budget, inline_bytes)
        .map_err(|error| {
            // Literal undecorated workers have no managed-output reporting contract.
            // Preserve that public adapter error while sharing whole-set admission.
            if !decorated
                && matches!(
                    error,
                    Error("INVALID_OUTPUT_SLOT") | Error("FAILED_TASK_OUTPUT")
                )
            {
                Error("UNSUPPORTED_TASK_COMPLETION")
            } else {
                error
            }
        })?;
    if !decorated || !slots.succeeded() {
        return Ok(None);
    }
    Ok(Some(slots))
}
#[cfg(test)]
mod tests {
    use super::*;
    fn limits() -> Limits {
        Limits {
            bytes: 65536,
            depth: 32,
            nodes: 4096,
            integer_digits: 4096,
        }
    }
    fn contract(optional: bool) -> Value {
        json!([{"name":"result","optional":optional,"codec":"json","codec_version":"1","schema_id":null,"managed":true}])
    }
    fn fields(presence: &str) -> Value {
        json!({"effect_intent_ids":{"tag":"list","items":[]},"diagnostic_id":{"tag":"null"},"outcome":{"tag":"text","value":"SUCCEEDED"},
            "output_slots":{"tag":"list","items":[{"tag":"map","entries":{"output_name":{"tag":"text","value":"result"},"presence":{"tag":"text","value":presence},"codec":{"tag":"text","value":"json"},"codec_version":{"tag":"text","value":"1"},"schema_id":{"tag":"null"}}}]}})
    }
    #[test]
    fn optional_absence_is_explicit_and_required_absence_cannot_be_resealed_as_success() {
        let absent = fields("ABSENT");
        assert_eq!(
            proposal_result(&absent, &contract(true), true, limits(), 65536),
            Ok(None)
        );
        assert_eq!(
            proposal_result(&absent, &contract(false), true, limits(), 65536),
            Err(Error("MISSING_REQUIRED_OUTPUT"))
        );
        let mut missing = absent.clone();
        missing["output_slots"]["items"] = json!([]);
        assert_eq!(
            proposal_result(&missing, &contract(true), true, limits(), 65536),
            Err(Error("MISSING_REQUIRED_OUTPUT"))
        );
        let mut ambiguous = absent;
        ambiguous["output_slots"]["items"][0]["entries"]["value"] = json!({"tag":"null"});
        assert!(proposal_result(&ambiguous, &contract(true), true, limits(), 65536).is_err());
    }
    #[test]
    fn optional_null_is_a_present_result_and_failed_task_does_not_produce_absence() {
        let mut present = fields("PRESENT");
        present["output_slots"]["items"][0]["entries"]["value"] = json!({"tag":"null"});
        let result = proposal_result(&present, &contract(true), true, limits(), 65536)
            .unwrap()
            .unwrap();
        assert_eq!(result["payload"]["value"], json!({"tag":"null"}));
        assert_eq!(result["payload"]["codec"], "json");
        present["outcome"]["value"] = "FAILED".into();
        assert!(proposal_result(&present, &contract(true), true, limits(), 65536).is_err());
        present["output_slots"]["items"] = json!([]);
        assert_eq!(
            proposal_result(&present, &contract(true), true, limits(), 65536),
            Ok(None)
        );
    }
}
