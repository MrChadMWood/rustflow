//! Terminal-handler execution fencing and existing native non-execution evidence.
//! No new durable status, observation receiver or scheduler lives here.
use super::*;

pub(super) fn enabled(c: &Connection, p: &OperationalProfile) -> Result<bool, Error> {
    expansion_families::capability(c, p, crate::storage_format::TERMINAL_HANDLERS)
}

pub(super) fn require_definition(
    c: &Connection,
    p: &OperationalProfile,
    definition: &Value,
) -> Result<(), Error> {
    declared_expansions::require_definition(c, p, definition)?;
    workflow_branches::require_definition(c, p, definition)?;
    for task in definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
    {
        read_operation::step(c, 1)?;
        if task["control_rule"] != "all_success" && !enabled(c, p)? {
            return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
        }
        if task["control_rule"] == "all_done_min_one_success"
            && !expansion_families::capability(
                c,
                p,
                crate::storage_format::ALL_DONE_MIN_ONE_SUCCESS,
            )?
        {
            return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
        }
        if task["control_rule"] == "one_failed"
            && !expansion_families::capability(c, p, crate::storage_format::ONE_FAILED)?
        {
            return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
        }
        if matches!(
            task["control_rule"].as_str(),
            Some("one_success" | "one_done")
        ) && !expansion_families::capability(
            c,
            p,
            crate::storage_format::EARLY_COMPLETION_JOINS,
        )? {
            return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
        }
    }
    Ok(())
}

pub(super) fn classifications(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    canceled: &BTreeMap<String, Value>,
) -> Result<Vec<(String, workflow::NonExecutionState)>, Error> {
    let mut states = Vec::new();
    for path in canceled.keys() {
        read_operation::step(c, path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        states.push((path.clone(), workflow::NonExecutionState::Canceled));
    }
    let terminal_handlers = enabled(c, p)?;
    if !terminal_handlers
        && !expansion_families::capability(c, p, crate::storage_format::EXTERNAL_EFFECTS)?
    {
        return Ok(states);
    }
    for (path, state) in workflow_branches::classifications(c, p, initial, canceled)? {
        if canceled.contains_key(&path) {
            if state != workflow::NonExecutionState::Waiting {
                return Err(Error("CORRUPT_STORE"));
            }
        } else {
            states.push((path, state));
        }
    }
    let cut = publication::cut(c)?;
    for (path, id) in initial["task_commands"]
        .as_object()
        .ok_or(Error("CORRUPT_STORE"))?
    {
        read_operation::step(c, path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
        let id = id.as_str().ok_or(Error("CORRUPT_STORE"))?;
        let external_uncertain = effects::quiescent_uncertain(c, p, id, cut)?;
        if external_uncertain
            || (terminal_handlers && task_unknown::read(c, p, initial, path, id, cut)?.is_some())
        {
            if canceled.contains_key(path)
                || states.iter().any(|(name, state)| {
                    name == path && *state == workflow::NonExecutionState::Skipped
                })
            {
                return Err(Error("CORRUPT_STORE"));
            }
            states.retain(|(name, state)| {
                name != path || *state != workflow::NonExecutionState::Waiting
            });
            states.push((path.clone(), workflow::NonExecutionState::Uncertain));
        }
    }
    Ok(states)
}

pub(super) fn require_resolved(
    states: &[(String, workflow::NonExecutionState)],
) -> Result<(), Error> {
    if states
        .iter()
        .any(|(_, state)| *state == workflow::NonExecutionState::Uncertain)
    {
        return Err(Error("WORKFLOW_TASK_UNCERTAIN"));
    }
    Ok(())
}
