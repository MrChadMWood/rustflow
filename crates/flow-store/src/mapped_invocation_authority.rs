//! Separate successor publication authority from immutable original seal identity.
use super::*;

pub(super) fn require(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    let genesis = invocation_budgets::contracts(c, p)?;
    if genesis["record_contracts"]["required_contracts"]
        .get(crate::storage_format::INVOCATION_MAPPED_RECOVERY)
        != Some(&object!(1))
    {
        return Err(Error("INVOCATION_EXPANSION_AUTHORITY_REQUIRED"));
    }
    Ok(())
}

pub(super) fn current(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    owner: &OwnerStamp,
) -> Result<(), Error> {
    invocation_segments::require_owner(c, p, initial, owner)?;
    if initial["owner_generation"].as_str() != Some(owner.generation.to_string().as_str()) {
        require(c, p)?;
    }
    Ok(())
}

pub(super) fn decorate(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    body: &mut Value,
    sequence: i64,
) -> Result<(), Error> {
    if initial["command"]["arguments"]
        .get("invocation_policy")
        .is_none()
    {
        return Ok(());
    }
    let segment = invocation_segments::at_cut(
        c,
        p,
        initial,
        sequence.checked_sub(1).ok_or(Error("CORRUPT_STORE"))?,
    )?;
    if segment.index > 1 {
        require(c, p)?;
        body["owner_generation"] = segment.generation.to_string().into();
        body["execution_segment"] = segment.reference;
    }
    Ok(())
}

pub(super) fn verify(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    body: &Value,
    sequence: i64,
) -> Result<(), Error> {
    let expected = expected(c, p, initial, sequence)?;
    if body["owner_generation"] != expected["owner_generation"]
        || body.get("execution_segment") != expected.get("execution_segment")
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

// Expected receipt data only. Computing it retains the same native segment and
// capability checks; comparing it never substitutes for producer authority.
pub(super) fn expected(
    c: &Connection,
    p: &OperationalProfile,
    initial: &WorkflowInitialView,
    sequence: i64,
) -> Result<Value, Error> {
    let mut expected = object!({"owner_generation":initial["owner_generation"]});
    decorate(c, p, initial, &mut expected, sequence)?;
    Ok(expected)
}

pub(super) fn for_workflow(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &Value,
    body: &Value,
    sequence: i64,
) -> Result<(), Error> {
    let initial = workflows::initial(
        c,
        p,
        workflow["workflow_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?
    .ok_or(Error("CORRUPT_STORE"))?;
    if initial["incarnation"] != workflow["incarnation"]
        || initial["owner_generation"] != workflow["owner_generation"]
    {
        return Err(Error("CORRUPT_STORE"));
    }
    verify(c, p, &initial, body, sequence)
}

pub(super) fn decorate_for_workflow(
    c: &Connection,
    p: &OperationalProfile,
    workflow: &Value,
    body: &mut Value,
    sequence: i64,
) -> Result<(), Error> {
    let initial = workflows::initial(
        c,
        p,
        workflow["workflow_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?
    .ok_or(Error("CORRUPT_STORE"))?;
    if initial["incarnation"] != workflow["incarnation"]
        || initial["owner_generation"] != workflow["owner_generation"]
    {
        return Err(Error("CORRUPT_STORE"));
    }
    decorate(c, p, &initial, body, sequence)
}
