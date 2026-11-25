//! Durable whole-group replacement contract under WORKFLOW_INTENDED. Original
//! TASK_COMPLETED/Result provenance is verified, never copied into current rows.
use super::*;

fn key(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    construction: &Value,
) -> Result<Option<Value>, Error> {
    if !construction["definition"]["payload"]["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
        .iter()
        .any(|task| task["dependency_contract"]["mode"] == "DECLARED_TRUSTED")
    {
        return Ok(None);
    }
    flow_core::reuse::key(command, construction, p, &mut |n| {
        read_operation::step(c, n)
    })
}

fn full_outputs(c: &Connection, origin: &Value, p: &OperationalProfile) -> Result<bool, Error> {
    let cap = p.limit("inline_value_bytes")?;
    if origin["execution"] != "SUCCEEDED" || origin["required_outputs"] != "COMPLETE" {
        return Ok(false);
    }
    for task in origin["tasks"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?
        .values()
    {
        if task["kind"] == expansion_families::KIND
            || task["execution"] != "SUCCEEDED"
            || task["output_commit"] != "COMMITTED"
            || task["resolution"].as_str() == Some("REUSED")
        {
            return Ok(false);
        }
        for slot in task["outputs"]
            .as_object()
            .ok_or(Error("CORRUPT_STORE"))?
            .values()
        {
            read_operation::step(c, 32)?;
            if slot["presence"] != "PRESENT" || slot["result"]["payload"]["codec"] != "json" {
                return Ok(false);
            }
            if slot["result"]["payload"]["byte_count"]
                .as_str()
                .and_then(|n| n.parse::<usize>().ok())
                .is_none_or(|n| n > cap)
            {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

pub(super) fn origin_proof(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    cut: i64,
) -> Result<read_operation::ReadValue, Error> {
    let value = workflows::outcome_shared(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
    // The outcome's content is immutable; cut admissibility is not. Check it on
    // every call, including warm reuse at a different caller cut.
    let sequence: i64 = c
        .query_row(
            "SELECT terminal_sequence FROM workflows WHERE command_id=?1",
            [id],
            |row| row.get(0),
        )
        .map_err(db_error)?;
    if value["committed_sequence"].as_str() != Some(sequence.to_string().as_str()) {
        return Err(Error("CORRUPT_STORE"));
    }
    if sequence > cut {
        return Err(Error("CONTEXT_NOT_AT_CUT"));
    }
    Ok(value)
}

pub(super) fn decide(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    construction: &Value,
    cut: i64,
) -> Result<Option<Value>, Error> {
    let requested = command["arguments"].get("reuse_eligible") == Some(&Value::Bool(true));
    if command["arguments"]["partition"]
        .get("time_axis_binding_id")
        .is_some()
    {
        return Ok(Some(
            object!({"action":"EXECUTE","reason":"TIME_BINDING_NONREUSABLE","key":null,"origin_workflow_id":null}),
        ));
    }
    let Some(key) = key(c, p, command, construction)? else {
        return Ok(requested.then(||object!({"action":"EXECUTE","reason":"GROUP_NOT_ELIGIBLE","key":null,"origin_workflow_id":null})));
    };
    let mut decision = object!({"action":"EXECUTE","reason":if requested {"NO_QUALIFYING_EXECUTION"} else {"REUSE_NOT_REQUESTED"},"key":key,"origin_workflow_id":null});
    if !requested {
        return Ok(Some(decision));
    }
    let origin:Option<String>=c.query_row("SELECT f.entity_id FROM facts f JOIN workflows w ON w.command_id=f.entity_id JOIN facts t ON t.sequence=w.terminal_sequence WHERE f.kind='WORKFLOW_INTENDED' AND f.sequence<=?1 AND t.sequence<=?1 AND json_extract(CAST(f.canonical_body AS TEXT),'$.reuse.key.key_id')=?2 AND json_extract(CAST(f.canonical_body AS TEXT),'$.reuse.action')='EXECUTE' AND json_extract(CAST(t.canonical_body AS TEXT),'$.execution')='SUCCEEDED' ORDER BY f.sequence DESC LIMIT 1",params![cut,decision["key"]["key_id"].as_str()],|r|r.get(0)).optional().map_err(db_error)?;
    if let Some(id) = origin {
        let initial = match workflows::initial(c, p, &id) {
            Ok(Some(value)) => value,
            Err(error @ Error("RESOURCE_LIMIT" | "ARTIFACT_DEADLINE")) => return Err(error),
            _ => {
                decision["reason"] = "ORIGIN_NOT_REUSABLE".into();
                return Ok(Some(decision));
            }
        };
        let result = origin_proof(c, p, &id, cut);
        match result {
            Ok(value)
                if initial["reuse"]["key"] == decision["key"] && full_outputs(c, &value, p)? =>
            {
                decision["action"] = "REUSE".into();
                decision["reason"] = "EXACT_PURE_JSON_GROUP".into();
                decision["origin_workflow_id"] = id.into();
            }
            Err(error @ Error("RESOURCE_LIMIT" | "ARTIFACT_DEADLINE")) => return Err(error),
            _ => {
                decision["reason"] = "ORIGIN_NOT_REUSABLE".into();
            }
        }
    }
    Ok(Some(decision))
}

/// Rebuild the key and verify an explicitly selected original execution. No
/// origin chaining, no later/latest substitution, and no current task admission.
#[cfg(test)]
pub(super) fn verify(
    c: &Connection,
    p: &OperationalProfile,
    value: &workflows::WorkflowInitialView,
    sequence: i64,
) -> Result<Option<read_operation::ReadValue>, Error> {
    verify_parts(
        c,
        p,
        &value["command"],
        &value["construction"],
        value.get("reuse").map(json::FieldRead::Value),
        json::FieldRead::Value(&value["task_commands"]),
        sequence,
    )
}

/// The request and construction retain their existing independent validation;
/// candidate decision/task DATA stays borrowed until the original checks finish.
pub(super) fn verify_parts(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    construction: &Value,
    decision: Option<json::FieldRead<'_>>,
    task_commands: json::FieldRead<'_>,
    sequence: i64,
) -> Result<Option<read_operation::ReadValue>, Error> {
    let computed = key(c, p, command, construction)?;
    let requested = command["arguments"].get("reuse_eligible") == Some(&Value::Bool(true));
    let Some(decision) = decision else {
        if requested || computed.is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(None);
    };
    decision
        .exact_fields(&["action", "reason", "key", "origin_workflow_id"])
        .map_err(|_| Error("CORRUPT_STORE"))?;
    if command["arguments"]["partition"]
        .get("time_axis_binding_id")
        .is_some()
    {
        if !decision.equals_value(
            &object!({"action":"EXECUTE","reason":"TIME_BINDING_NONREUSABLE","key":null,"origin_workflow_id":null}))?
        {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(None);
    }
    let (_, [action, reason, selected_key, origin_id]) =
        decision.members(["action", "reason", "key", "origin_workflow_id"])?;
    // Exact membership above established presence, not nullability or authority.
    let action = action.ok_or(Error("CORRUPT_STORE"))?;
    let reason = reason.ok_or(Error("CORRUPT_STORE"))?;
    let selected_key = selected_key.ok_or(Error("CORRUPT_STORE"))?;
    let origin_id = origin_id.ok_or(Error("CORRUPT_STORE"))?;
    if !selected_key.equals_value(&computed.unwrap_or(Value::Null))? {
        return Err(Error("CORRUPT_STORE"));
    }
    if action.equals_value(&object!("EXECUTE"))? {
        if !origin_id.is_null()
            || !reason.is_string()
            || !matches!(
                reason.text(Error("CORRUPT_STORE"))?.as_ref(),
                "NO_QUALIFYING_EXECUTION"
                    | "REUSE_NOT_REQUESTED"
                    | "GROUP_NOT_ELIGIBLE"
                    | "ORIGIN_NOT_REUSABLE"
            )
        {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(None);
    }
    if !requested
        || !action.equals_value(&object!("REUSE"))?
        || selected_key.is_null()
        || !reason.equals_value(&object!("EXACT_PURE_JSON_GROUP"))?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let id = origin_id.text(Error("CORRUPT_STORE"))?;
    let id = id.as_ref();
    valid_intent(id)?;
    if command["command_id"] == id {
        return Err(Error("CORRUPT_STORE"));
    }
    let terminal: Option<i64> = c
        .query_row(
            "SELECT terminal_sequence FROM workflows WHERE command_id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()
        .map_err(db_error)?
        .flatten();
    if terminal.is_none_or(|seq| seq >= sequence) {
        return Err(Error("CORRUPT_STORE"));
    }
    let initial = workflows::initial(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
    if initial["reuse"]["action"] != "EXECUTE"
        || !selected_key.equals_value(&initial["reuse"]["key"])?
    {
        return Err(Error("CORRUPT_STORE"));
    }
    let origin = origin_proof(c, p, id, sequence)?;
    if !full_outputs(c, &origin, p)? {
        return Err(Error("REUSE_OUTPUT_UNAVAILABLE"));
    }
    reject_current_execution(c, task_commands)?;
    Ok(Some(origin))
}

fn reject_current_execution(
    c: &Connection,
    task_commands: json::FieldRead<'_>,
) -> Result<(), Error> {
    task_commands.object_len()?.ok_or(Error("CORRUPT_STORE"))?;
    task_commands.visit_object(&mut |_, command| {
        let command = command.text(Error("CORRUPT_STORE"))?;
        let exists:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM runtime_admissions WHERE command_id=?1) OR EXISTS(SELECT 1 FROM task_completions WHERE command_id=?1)",[command.as_ref()],|r|r.get(0)).map_err(db_error)?;
        if exists {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(())
    })
}

pub(super) fn tasks(
    c: &Connection,
    p: &OperationalProfile,
    value: &workflows::WorkflowInitialView,
) -> Result<Option<serde_json::Map<String, Value>>, Error> {
    let seq = value["committed_sequence"]
        .as_str()
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    if value["reuse"]["action"] != "REUSE" {
        return Ok(None);
    }
    // The only caller receives this immutable tree from workflows::initial,
    // which has already verified the replacement contract. Reconstructing its
    // key and original Plan again here would repeat that proportional proof.
    // Current physical activity is checked afresh, independently of that data.
    reject_current_execution(c, json::FieldRead::Value(&value["task_commands"]))?;
    let origin = origin_proof(
        c,
        p,
        value["reuse"]["origin_workflow_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
        seq,
    )?;
    let mut tasks = serde_json::Map::new();
    for (path, id) in value["task_commands"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?
    {
        let old = &origin["tasks"][path];
        read_operation::step(c, path.len() + 1024)?;
        let mut view = object!({"resolution":"REUSED","execution":"REUSED","required_outputs":"COMPLETE","output_commit":"HISTORICAL_PINNED",
            "resolution_command_id":id,"origin_workflow_id":value["reuse"]["origin_workflow_id"],"origin_command_id":old["command_id"],
            "origin_run_id":old["run_id"],"origin_attempt_id":old["attempt_id"],"origin_completion_sequence":old["committed_sequence"],
            "reuse_decision_sequence":value["committed_sequence"],"committed_sequence":value["committed_sequence"],"physical_execution":"NOT_STARTED"});
        read_operation::step(
            c,
            canonical(&old["outputs"], p)?
                .len()
                .checked_mul(2)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        view["outputs"] = old["outputs"].clone();
        tasks.insert(path.clone(), view);
    }
    Ok(Some(tasks))
}
