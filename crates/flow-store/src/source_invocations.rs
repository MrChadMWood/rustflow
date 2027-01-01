//! Original-owner SOURCE budgets, inherited rather than renewed by workflow start.
use super::*;
use flow_model::invocation_budget::ClockObservation;

fn require(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    let contracts = invocation_budgets::contracts(c, p)?;
    if contracts["record_contracts"]["required_contracts"]
        .get(crate::storage_format::SOURCE_INVOCATION_EXECUTION)
        != Some(&object!(1))
    {
        return Err(Error("UNSUPPORTED_STORE_CONTRACT"));
    }
    invocation_budgets::require_execution(c, p)
}

const MEMBER: &str = "SOURCE_INVOCATION_MEMBER";

pub(super) fn enabled(c: &Connection, p: &OperationalProfile) -> Result<bool, Error> {
    Ok(
        invocation_budgets::contracts(c, p)?["record_contracts"]["required_contracts"]
            .get(crate::storage_format::SOURCE_INVOCATION_EXECUTION)
            == Some(&object!(1)),
    )
}

pub(super) fn members(
    start: &Value,
    p: &OperationalProfile,
) -> Result<Vec<(String, Value)>, Error> {
    if start.get("invocation_budget").is_none() {
        return Ok(Vec::new());
    }
    let base = flow_model::worker::unsigned(
        start["committed_sequence"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )?;
    ["launch","approval"].iter().enumerate().map(|(index,role)| {
        let sequence=base.checked_add(index as u64+1).ok_or(Error("RESOURCE_LIMIT"))?;
        let child=start["children"][*role].as_str().ok_or(Error("CORRUPT_STORE"))?.to_owned();
        let body=object!({"kind":MEMBER,"source_command_id":start["command"]["command_id"],"source_sequence":start["committed_sequence"],
            "source_request_digest":start["request_digest"],"budget_digest":identity::blob_digest(&canonical(&start["invocation_budget"],p)?),
            "role":role,"child_command_id":child,"incarnation":start["incarnation"],"owner_generation":start["owner_generation"],
            "profile_id":p.profile_id,"committed_sequence":sequence.to_string()});
        Ok((child,body))
    }).collect()
}

fn member(c: &Connection, p: &OperationalProfile, child: &str) -> Result<Option<Value>, Error> {
    let mut query = c
        .prepare("SELECT sequence FROM facts WHERE entity_id=?1 AND kind=?2 LIMIT 2")
        .map_err(db_error)?;
    let rows = query
        .query_map(params![child, MEMBER], |r| r.get::<_, i64>(0))
        .map_err(db_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(db_error)?;
    match rows.as_slice() {
        [] => Ok(None),
        [sequence] => {
            let body = file_outputs::read_fact(c, p, *sequence, MEMBER, child)?;
            if body["committed_sequence"].as_str() != Some(sequence.to_string().as_str()) {
                return Err(Error("CORRUPT_STORE"));
            }
            Ok(Some(body))
        }
        _ => Err(Error("CORRUPT_STORE")),
    }
}

pub(super) const ORIGIN_FIELDS: [&str; 5] = [
    "kind",
    "source_command_id",
    "role",
    "committed_sequence",
    "digest",
];

fn reference(body: &Value, p: &OperationalProfile) -> Result<Value, Error> {
    let values = [
        object!("SOURCE_INVOCATION_MEMBER:1"),
        body["source_command_id"].clone(),
        body["role"].clone(),
        body["committed_sequence"].clone(),
        object!(identity::blob_digest(&canonical(body, p)?)),
    ];
    Ok(Value::Object(
        ORIGIN_FIELDS
            .into_iter()
            .zip(values)
            .map(|(name, value)| (name.to_owned(), value))
            .collect(),
    ))
}

/// Null is an explicit unrelated invocation; missing does not mean an older record in a
/// capability-declared history. Exact members use the existing entity index.
pub(super) fn child_origin(
    c: &Connection,
    p: &OperationalProfile,
    child: &str,
    role: &str,
) -> Result<Value, Error> {
    let Some(body) = member(c, p, child)? else {
        return Ok(Value::Null);
    };
    require(c, p)?;
    let parent = body["source_command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let start = source_commands::initial(c, p, parent)?.ok_or(Error("CORRUPT_STORE"))?;
    if body["role"] != role
        || start["children"][role] != child
        || !members(&start, p)?
            .iter()
            .any(|(id, expected)| id == child && expected == &body)
    {
        return Err(Error("CORRUPT_STORE"));
    }
    reference(&body, p)
}

pub(super) fn verify_child_origin(
    c: &Connection,
    p: &OperationalProfile,
    child: &str,
    role: &str,
    origin: Option<&Value>,
) -> Result<(), Error> {
    verify_child_origin_by(c, p, child, role, origin.is_some(), |expected| {
        origin == Some(expected)
    })
    .map(|_| ())
}

/// Compare candidate DATA only AFTER the original independent native lookup.
/// The returned expected DATA avoids another decode; it is not a permission or
/// an origin transfer. Disabled absence differs from enabled explicit null.
pub(super) fn verify_child_origin_by(
    c: &Connection,
    p: &OperationalProfile,
    child: &str,
    role: &str,
    present: bool,
    matches: impl FnOnce(&Value) -> bool,
) -> Result<Option<Value>, Error> {
    if enabled(c, p)? {
        let expected = child_origin(c, p, child, role)?;
        if !matches(&expected) {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(Some(expected))
    } else if present {
        Err(Error("CORRUPT_STORE"))
    } else {
        Ok(None)
    }
}

pub(super) fn validate(command: &Value, p: &OperationalProfile) -> Result<(), Error> {
    if let Some(policy) = invocation_budgets::policy_for_command(command, p)?
        && (command["operation"] != "run_source" || !policy.permits_recovery())
    {
        return Err(Error("UNSUPPORTED_INVOCATION_BUDGET"));
    }
    Ok(())
}

pub(super) fn prepare(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
) -> Result<Option<Value>, Error> {
    if command["arguments"].get("invocation_policy").is_none() {
        return Ok(None);
    }
    require(c, p)?;
    invocation_budgets::prepare(c, p, command)
}

pub(super) fn verify(c: &Connection, p: &OperationalProfile, start: &Value) -> Result<(), Error> {
    let Some(policy) = invocation_budgets::policy_for_command(&start["command"], p)? else {
        if enabled(c, p)? {
            for role in ["launch", "approval"] {
                let child = start["children"][role]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?;
                if member(c, p, child)?.is_some() {
                    return Err(Error("CORRUPT_STORE"));
                }
            }
        }
        return Ok(());
    };
    require(c, p)?;
    let anchor = ClockObservation::parse(&start["invocation_budget"]["anchor"], p)?;
    if policy.intend(&anchor)? != start["invocation_budget"] {
        return Err(Error("CORRUPT_STORE"));
    }
    for (child, expected) in members(start, p)? {
        if member(c, p, &child)?.as_ref() != Some(&expected) {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(())
}

/// Exact native parent, never a budget supplied by the child request.
pub(super) fn inherited(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
) -> Result<Option<(Value, Value)>, Error> {
    // Parent verification already requires exact optional policy equality. Older
    // children cannot inherit a budget and need no new SOURCE history walk.
    if command["arguments"].get("invocation_policy").is_none() {
        return Ok(None);
    }
    let Some(construction) = command["arguments"]["construction_id"].as_str() else {
        return Ok(None);
    };
    let parent: Option<String> = c
        .query_row(
            "SELECT source_command_id FROM source_construction_links WHERE construction_id=?1",
            [construction],
            |r| r.get(0),
        )
        .optional()
        .map_err(db_error)?;
    let Some(parent) = parent else {
        return Ok(None);
    };
    let start = source_commands::initial(c, p, &parent)?.ok_or(Error("CORRUPT_STORE"))?;
    let Some(budget) = start.get("invocation_budget") else {
        return Ok(None);
    };
    // A different workflow is an independently authorized invocation; the
    // existing parent verifier requires complete SOURCE closure for that route.
    if command["command_id"] != start["children"]["workflow"] {
        return Ok(None);
    }
    if command["arguments"].get("invocation_policy")
        != start["command"]["arguments"].get("invocation_policy")
    {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    read_operation::copy_value(c, p, budget, 0)?;
    let reference = object!({"kind":"SOURCE_INVOCATION_ORIGIN:1","source_command_id":parent,"source_sequence":start["committed_sequence"],
        "source_request_digest":start["request_digest"],"producer_owner_generation":start["owner_generation"],"budget_digest":identity::blob_digest(&canonical(budget,p)?)});
    Ok(Some((budget.clone(), reference)))
}

fn monitor(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    owner: &OwnerStamp,
) -> Result<Option<invocation_budgets::InvocationDeadline>, Error> {
    let Some(budget) = start.get("invocation_budget") else {
        return Ok(None);
    };
    if start["incarnation"] != owner.incarnation
        || start["owner_generation"].as_str() != Some(owner.generation.to_string().as_str())
    {
        return Err(Error("STALE_OWNER"));
    }
    let monitor = invocation_budgets::InvocationDeadline::from_initial_budget(p, budget)?;
    read_operation::native_phase(c, || monitor.check())?;
    Ok(Some(monitor))
}

pub(super) fn launch_monitor(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    owner: &OwnerStamp,
) -> Result<Option<invocation_budgets::InvocationDeadline>, Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = (|| {
        let origin = launch::source_invocation_origin(c, p, id)?;
        let origin = origin.as_ref();
        verify_child_origin(c, p, id, "launch", origin)?;
        let Some(parent) = origin.and_then(|origin| origin["source_command_id"].as_str()) else {
            return Ok(None);
        };
        let start = source_commands::initial(c, p, parent)?.ok_or(Error("CORRUPT_STORE"))?;
        monitor(c, p, &start, owner)
    })();
    operation.finish(c, result)
}

pub(super) fn compile_monitor(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
    owner: &OwnerStamp,
) -> Result<Option<invocation_budgets::InvocationDeadline>, Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = (|| {
        let sequence: Option<i64> = c
            .query_row(
                "SELECT created_sequence FROM records WHERE record_id=?1 AND domain='approval'",
                [id],
                |r| r.get(0),
            )
            .optional()
            .map_err(db_error)?;
        let Some(sequence) = sequence else {
            return Ok(None);
        };
        let approval = file_outputs::read_fact(c, p, sequence, "TRUSTED_COMPILE_APPROVED", id)?;
        if approval["record_id"] != id {
            return Err(Error("CORRUPT_STORE"));
        }
        let child = approval["intent_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let origin = approval.get("source_invocation_origin");
        verify_child_origin(c, p, child, "approval", origin)?;
        let Some(parent) = origin.and_then(|origin| origin["source_command_id"].as_str()) else {
            return Ok(None);
        };
        let start = source_commands::initial(c, p, parent)?.ok_or(Error("CORRUPT_STORE"))?;
        monitor(c, p, &start, owner)
    })();
    operation.finish(c, result)
}
