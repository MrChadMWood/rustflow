//! Durable source-command composition; children retain their own authorities.
use super::*;
#[path = "source_birth.rs"]
mod birth;
#[path = "source_execution.rs"]
mod execution;
pub(super) use birth::{SourceBirthAuthority, verify_recovered_birth};
#[path = "source_recovery.rs"]
mod recovery;
pub(super) use execution::{SourceWorkflowScope, recovered_workflow_review};
const ROLES: &[&str] = &[
    "capture_policy",
    "execution_policy",
    "capture",
    "environment",
    "approval",
    "construction",
    "launch",
    "workflow",
];

#[cfg(test)]
pub(super) fn mark_rejection_capacity_phase(c: &Connection, phase: &'static str) {
    authorization_tests::mark_rejection_capacity_phase(c, phase);
}

#[cfg(test)]
enum BeginPreparationProbe {
    Capture,
    Reached(usize),
    Delay(std::time::Duration),
}
#[cfg(test)]
thread_local! {
    static BEGIN_PREPARATION_PROBE: std::cell::RefCell<Option<BeginPreparationProbe>> = const { std::cell::RefCell::new(None) };
}
#[cfg(test)]
pub(super) fn arm_begin_preparation_probe() {
    BEGIN_PREPARATION_PROBE
        .with(|probe| *probe.borrow_mut() = Some(BeginPreparationProbe::Capture));
}
#[cfg(test)]
pub(super) fn take_begin_preparation_remaining() -> Option<usize> {
    BEGIN_PREPARATION_PROBE.with(|probe| match probe.borrow_mut().take() {
        Some(BeginPreparationProbe::Reached(remaining)) => Some(remaining),
        _ => None,
    })
}
#[cfg(test)]
pub(super) fn delay_begin_preparation(duration: std::time::Duration) {
    BEGIN_PREPARATION_PROBE
        .with(|probe| *probe.borrow_mut() = Some(BeginPreparationProbe::Delay(duration)));
}

#[cfg(test)]
fn begin_preparation_probe(c: &Connection) -> Result<(), Error> {
    let action = BEGIN_PREPARATION_PROBE.with(|probe| probe.borrow_mut().take());
    match action {
        Some(BeginPreparationProbe::Capture) => {
            let remaining = read_operation::remaining_work(c);
            BEGIN_PREPARATION_PROBE.with(|probe| {
                *probe.borrow_mut() = Some(BeginPreparationProbe::Reached(remaining))
            });
            Err(Error("SOURCE_BEGIN_PREPARATION_PROBE"))
        }
        Some(BeginPreparationProbe::Delay(duration)) => {
            std::thread::sleep(duration);
            let remaining = read_operation::remaining_work(c);
            BEGIN_PREPARATION_PROBE.with(|probe| {
                *probe.borrow_mut() = Some(BeginPreparationProbe::Reached(remaining))
            });
            Ok(())
        }
        _ => Ok(()),
    }
}

fn validate(command: &Value, p: &OperationalProfile) -> Result<(), Error> {
    exact_fields(
        command.as_object().ok_or(Error("INVALID_COMMAND_INTENT"))?,
        &[
            "schema_version",
            "command_id",
            "workspace",
            "operation",
            "arguments",
            "profile_id",
            "trust_grants",
            "expected_incarnation",
        ],
    )?;
    if command["schema_version"] != 1
        || ![Some("run_source"), Some("compile_source")].contains(&command["operation"].as_str())
        || command["profile_id"] != p.profile_id
        || command["trust_grants"] != object!([])
    {
        return Err(Error("INVALID_COMMAND_INTENT"));
    }
    for (key, domain) in [
        ("command_id", "command"),
        ("workspace", "workspace"),
        ("expected_incarnation", "incarnation"),
    ] {
        if !command[key]
            .as_str()
            .is_some_and(|s| identity::is_event_id(domain, s))
        {
            return Err(Error("INVALID_COMMAND_INTENT"));
        }
    }
    let mut argument_fields = vec!["source", "interpreter", "cwd", "trust_project"];
    if let Some(mode) = command["arguments"].get("plan_preparation") {
        argument_fields.push("plan_preparation");
        if command["operation"] != "compile_source" || mode != "BOUND_PLAN_V1" {
            return Err(Error("INVALID_COMMAND_INTENT"));
        }
    }
    if command["arguments"].get("invocation_policy").is_some() {
        argument_fields.push("invocation_policy");
        source_invocations::validate(command, p)?;
    }
    if let Some(reuse) = command["arguments"].get("reuse_eligible") {
        if reuse != true || command["operation"] != "run_source" {
            return Err(Error("INVALID_COMMAND_INTENT"));
        }
        argument_fields.push("reuse_eligible");
    }
    if let Some(targets) = command["arguments"].get("targets") {
        argument_fields.push("targets");
        if command["operation"] != "run_source" {
            return Err(Error("INVALID_COMMAND_INTENT"));
        }
        flow_model::workflow_selection::Targets::parse(targets, p.limits, p.limit("parser_work")?)?;
    }
    if let Some(partition) = command["arguments"].get("partition") {
        argument_fields.push("partition");
        flow_model::partition::PartitionSelection::parse(partition, p.limits)?;
        if command["operation"] != "run_source" {
            return Err(Error("INVALID_COMMAND_INTENT"));
        }
    }
    if let Some(assignments) = command["arguments"].get("task_partitions") {
        if command["operation"] != "run_source" {
            return Err(Error("INVALID_COMMAND_INTENT"));
        }
        argument_fields.push("task_partitions");
        let mut work = p.limit("parser_work")?;
        flow_model::workflow::partitions::TaskPartitionAssignments::validate_unbound(
            assignments,
            p.limits,
            &mut |n| {
                work = work.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                Ok(())
            },
        )?;
    }
    if let Some(prepared) = command["arguments"].get("prepared_project") {
        argument_fields.push("prepared_project");
        if prepared != true {
            return Err(Error("INVALID_COMMAND_INTENT"));
        }
    }
    if let Some(policy) = command["arguments"].get("result_reporting") {
        argument_fields.push("result_reporting");
        flow_model::result_reporting::ResultReporting::parse(Some(policy))?;
        if command["operation"] != "run_source"
            && command["arguments"]["plan_preparation"] != "BOUND_PLAN_V1"
        {
            return Err(Error("INVALID_COMMAND_INTENT"));
        }
    }
    if let Some(resources) = command["arguments"].get("driver_resources") {
        argument_fields.push("driver_resources");
        flow_model::credential_driver::validate_resources(resources, p.limits)?;
    }
    if let Some(grants) = command["arguments"].get("secret_grants") {
        argument_fields.push("secret_grants");
        if command["operation"] != "run_source"
            && command["arguments"]["plan_preparation"] != "BOUND_PLAN_V1"
        {
            return Err(Error("INVALID_SECRET_GRANT"));
        }
        let mut seen = std::collections::BTreeSet::new();
        for grant in grants.as_array().ok_or(Error("INVALID_SECRET_GRANT"))? {
            exact_fields(
                grant.as_object().ok_or(Error("INVALID_SECRET_GRANT"))?,
                &["reference_id", "capability_scope", "environment_name"],
            )?;
            for key in ["reference_id", "capability_scope", "environment_name"] {
                if grant[key].as_str().is_none_or(str::is_empty) {
                    return Err(Error("INVALID_SECRET_GRANT"));
                }
            }
            if !seen.insert((
                grant["reference_id"].as_str(),
                grant["capability_scope"].as_str(),
            )) {
                return Err(Error("INVALID_SECRET_GRANT"));
            }
        }
    }
    exact_fields(
        command["arguments"]
            .as_object()
            .ok_or(Error("INVALID_COMMAND_INTENT"))?,
        &argument_fields,
    )?;
    if command["arguments"]["trust_project"] != true {
        return Err(Error("TRUST_REQUIRED"));
    }
    for name in ["source", "interpreter", "cwd"] {
        if command["arguments"][name]
            .as_str()
            .is_none_or(|s| !Path::new(s).is_absolute() || s.contains('\0'))
        {
            return Err(Error("INVALID_COMMAND_INTENT"));
        }
    }
    canonical(command, p)?;
    Ok(())
}
pub(super) fn initial(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<Option<read_operation::ReadValue>, Error> {
    valid_intent(id)?;
    // The authenticated intended record is immutable. Terminal/activity state is
    // deliberately not retained here and remains independently queried.
    read_operation::memo_prepared(c, &format!("source-initial:{}:{id}", p.profile_id), || {
        initial_uncached(c, p, id)
    })
}

fn initial_uncached(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<Option<read_operation::ReadValue>, Error> {
    valid_intent(id)?;
    let seq: Option<i64> = c
        .query_row(
            "SELECT intended_sequence FROM source_commands WHERE command_id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()
        .map_err(db_error)?;
    let fact_seq: Option<i64> = c
        .query_row(
            "SELECT sequence FROM facts WHERE kind='SOURCE_COMMAND_INTENDED' AND entity_id=?1",
            [id],
            |r| r.get(0),
        )
        .optional()
        .map_err(db_error)?;
    let Some(seq) = seq else {
        if fact_seq.is_some() {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(None);
    };
    if fact_seq != Some(seq) {
        return Err(Error("CORRUPT_STORE"));
    }
    let value = file_outputs::read_fact(c, p, seq, "SOURCE_COMMAND_INTENDED", id)?;
    let mut fields = vec![
        "command",
        "request_digest",
        "children",
        "source_id",
        "environment_id",
        "profile_id",
        "incarnation",
        "owner_generation",
        "committed_sequence",
    ];
    if value["command"]["arguments"]
        .get("invocation_policy")
        .is_some()
    {
        fields.push("invocation_budget");
    }
    exact_fields(value.as_object().ok_or(Error("CORRUPT_STORE"))?, &fields)?;
    validate(&value["command"], p).map_err(|_| Error("CORRUPT_STORE"))?;
    source_invocations::verify(c, p, &value)?;
    exact_fields(
        value["children"]
            .as_object()
            .ok_or(Error("CORRUPT_STORE"))?,
        ROLES,
    )?;
    let mut names = std::collections::BTreeSet::new();
    names.insert(id);
    for role in ROLES {
        let child = value["children"][role]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        if !identity::is_event_id("command", child) || !names.insert(child) {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    let bytes = canonical(&value, p)?;
    let matches:bool=c.query_row("SELECT operation='source_command' AND request_digest=?2 AND receipt_body=?3 AND receipt_digest=?4 AND committed_sequence=?5 AND incarnation=?6 FROM intents WHERE intent_id=?1",params![id,value["request_digest"].as_str(),bytes,identity::blob_digest(&bytes),seq,value["incarnation"].as_str()],|r|r.get(0)).map_err(db_error)?;
    let header = state(c)?;
    let command_bytes = canonical(&value["command"], p)?;
    if !matches
        || value["command"]["command_id"] != id
        || value["command"]["workspace"] != header["workspace_id"]
        || value["command"]["expected_incarnation"] != value["incarnation"]
        || value["incarnation"] != header["incarnation"]
        || value["profile_id"] != p.profile_id
        || value["committed_sequence"].as_str() != Some(seq.to_string().as_str())
        || value["request_digest"] != identity::blob_digest(&command_bytes)
    {
        return Err(Error("CORRUPT_STORE"));
    }
    if value["command"]["arguments"]
        .get("task_partitions")
        .is_some()
    {
        let owner = OwnerStamp {
            incarnation: value["incarnation"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .into(),
            generation: value["owner_generation"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .ok_or(Error("CORRUPT_STORE"))?,
        };
        partition_domains::source_assignments(c, p, &owner, seq, &value["command"])?;
    }
    Ok(Some(
        read_operation::ReadValue::with_size_bound(value, bytes.len())
            .with_source_command_size(command_bytes.len())?,
    ))
}

/// Membership is native source-command authority, not a claimed producer/DAG
/// name. Historical executions need their original valid owner generation, not
/// the accepting writer's current generation.
pub(super) fn authorized_construction(
    c: &Connection,
    p: &OperationalProfile,
    construction: &str,
    cut: i64,
) -> Result<(), Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = authorized_construction_inner(c, p, construction, cut);
    operation.finish(c, result)
}

fn authorized_construction_inner(
    c: &Connection,
    p: &OperationalProfile,
    construction: &str,
    cut: i64,
) -> Result<(), Error> {
    let link:Option<(String,i64)>=c.query_row(
        "SELECT source_command_id,intended_sequence FROM source_construction_links WHERE construction_id=?1",
        [construction],|row|Ok((row.get(0)?,row.get(1)?))).optional().map_err(db_error)?;
    let (source, sequence) = link.ok_or(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"))?;
    if sequence > cut {
        return Err(Error("CONTEXT_NOT_AT_CUT"));
    }
    let start = initial(c, p, &source)?.ok_or(Error("CORRUPT_STORE"))?;
    // Only the immutable terminal sequence is needed here. Do not rebuild the
    // full SOURCE/workflow/task view for every materialization at every cut.
    // Misses/errors remain uncached and the requested cut is checked below on
    // every call, including when this completed proof is reused.
    let terminal = read_operation::memo(c, &format!("source-terminal:{source}"), || {
        // Authorization needs complete native history, not an expanded public
        // report. Keep the same construction/workflow/task/group proofs and
        // authenticate the terminal before retaining only its immutable sequence.
        match verified_terminal_history(c, p, &source)? {
            VerifiedSourceHistory::Incomplete => Ok(None),
            VerifiedSourceHistory::Rejected => Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED")),
            VerifiedSourceHistory::Completed(verified) => {
                Ok(Some(verified.sequence.to_string().into()))
            }
        }
    })?
    .ok_or(Error("SOURCE_COMMAND_INCOMPLETE"))?;
    let terminal = terminal
        .as_str()
        .and_then(|text| text.parse::<i64>().ok())
        .ok_or(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"))?;
    verify_construction_authorization(&start, construction, &source, sequence, terminal, cut)
}

fn verify_construction_authorization(
    start: &Value,
    construction: &str,
    source: &str,
    sequence: i64,
    terminal: i64,
    cut: i64,
) -> Result<(), Error> {
    if sequence > cut {
        return Err(Error("CONTEXT_NOT_AT_CUT"));
    }
    if start["command"]["command_id"] != source
        || start["children"]["construction"] != construction
        || start["command"]["operation"] != "run_source"
        || start["command"]["arguments"]["trust_project"] != true
        || start["committed_sequence"].as_str() != Some(sequence.to_string().as_str())
        || terminal > cut
    {
        return Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"));
    }
    Ok(())
}

pub(super) fn verify_workflow_parent(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    creating_owner: Option<&OwnerStamp>,
) -> Result<(), Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let owner_key = creating_owner
        .map(|owner| format!("{}:{}", owner.incarnation, owner.generation))
        .unwrap_or_else(|| "historical".to_owned());
    let key = format!(
        "source-workflow-parent:{}:{owner_key}",
        identity::blob_digest(&canonical(command, p)?)
    );
    let verify = || {
        let construction = command["arguments"]["construction_id"]
            .as_str()
            .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?;
        let reservations = {
            let mut statement = c.prepare("SELECT substr(entity_id,1,256),length(CAST(entity_id AS BLOB)),sequence FROM facts WHERE kind='SOURCE_COMMAND_INTENDED' AND json_extract(CAST(canonical_body AS TEXT),'$.command.operation')='run_source' AND json_extract(CAST(canonical_body AS TEXT),'$.children.workflow')=?1 LIMIT 2").map_err(db_error)?;
            statement
                .query_map(
                    [command["command_id"]
                        .as_str()
                        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?],
                    |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, i64>(1)?,
                            row.get::<_, i64>(2)?,
                        ))
                    },
                )
                .map_err(db_error)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(db_error)?
        };
        if reservations.len() > 1 {
            return Err(Error("CORRUPT_STORE"));
        }
        if let Some((id, length, sequence)) = reservations.first() {
            if !(1..=256).contains(length) {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let source = initial(c, p, id)?.ok_or(Error("CORRUPT_STORE"))?;
            if source["children"]["construction"] != construction {
                return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
            }
            if source["committed_sequence"].as_str() != Some(sequence.to_string().as_str()) {
                return Err(Error("CORRUPT_STORE"));
            }
        }
        let link: Option<(String,i64)> = c.query_row(
            "SELECT source_command_id,intended_sequence FROM source_construction_links WHERE construction_id=?1",
            [construction],|row| Ok((row.get(0)?,row.get(1)?))).optional().map_err(db_error)?;
        let Some((id, sequence)) = link else {
            if !reservations.is_empty() {
                return Err(Error("CORRUPT_STORE"));
            }
            let missing: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM facts WHERE kind='SOURCE_COMMAND_INTENDED' AND json_extract(CAST(canonical_body AS TEXT),'$.children.construction')=?1)",
                [construction],|row| row.get(0)).map_err(db_error)?;
            return if missing {
                Err(Error("CORRUPT_STORE"))
            } else {
                Ok(())
            };
        };
        if reservations
            .first()
            .is_some_and(|(reserved, _, _)| *reserved != id)
        {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        let source = initial(c, p, &id)?.ok_or(Error("CORRUPT_STORE"))?;
        let rejected: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM source_commands s JOIN facts f ON f.sequence=s.terminal_sequence WHERE s.command_id=?1 AND f.kind='SOURCE_COMMAND_REJECTED')",[&id],|r|r.get(0)).map_err(db_error)?;
        if rejected {
            outcome(c, p, &id)?.ok_or(Error("CORRUPT_STORE"))?;
            return Err(Error("SOURCE_SELECTION_REJECTED"));
        }
        if source["children"]["construction"] != construction
            || source["committed_sequence"].as_str() != Some(sequence.to_string().as_str())
        {
            return Err(Error("CORRUPT_STORE"));
        }
        if source["command"]["operation"] == "run_source"
            && command["command_id"] == source["children"]["workflow"]
        {
            if source["command"]["arguments"].get("reuse_eligible")
                != command["arguments"].get("reuse_eligible")
                || source["command"]["arguments"].get("resource_scope")
                    != command["arguments"].get("resource_scope")
                || source["command"]["arguments"].get("invocation_policy")
                    != command["arguments"].get("invocation_policy")
                || source["command"]["arguments"].get("targets")
                    != command["arguments"].get("targets")
                || source["command"]["arguments"].get("partition")
                    != command["arguments"].get("partition")
                || source["command"]["arguments"].get("task_partitions")
                    != command["arguments"].get("task_partitions")
                || source["command"]["workspace"] != command["workspace"]
                || source["incarnation"] != command["expected_incarnation"]
            {
                return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
            }
            if let Some(owner) = creating_owner
                && (source["incarnation"] != owner.incarnation
                    || source["owner_generation"].as_str()
                        != Some(owner.generation.to_string().as_str()))
            {
                return Err(Error("SOURCE_RECOVERY_REQUIRED"));
            }
        } else {
            // A different workflow is an explicit independent invocation only
            // after the source operation completed; never resume its pending slot.
            // This is a native completion fence, not a public SOURCE response.
            // Keep complete construction/workflow/task/terminal authentication
            // without allocating and charging a discarded presentation report.
            match verified_terminal_history(c, p, &id)? {
                VerifiedSourceHistory::Incomplete => return Err(Error("SOURCE_RECOVERY_REQUIRED")),
                VerifiedSourceHistory::Rejected => return Err(Error("SOURCE_SELECTION_REJECTED")),
                VerifiedSourceHistory::Completed(_) => (),
            }
        }
        Ok(())
    };
    let result = read_operation::memo(c, &key, || {
        verify()?;
        Ok(Some(Value::Bool(true)))
    });
    operation.finish(c, result).map(|_| ())
}
/// Parent agreement/ownership is independently checked by verify_workflow_parent.
/// New mapped/per-task declarations belong to the original SOURCE invocation,
/// not the later workflow preparation cut. Independent workflows retain their
/// own invocation cut after the source operation has completed.
pub(super) fn original_partition_cut(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
    definition: &Value,
    workflow_cut: i64,
) -> Result<i64, Error> {
    let mut new_lane = command["arguments"].get("task_partitions").is_some()
        || definition["payload"]
            .get("partition_predecessors")
            .is_some();
    if !new_lane {
        for task in definition["payload"]["tasks"]
            .as_array()
            .ok_or(Error("CORRUPT_STORE"))?
        {
            read_operation::step(c, 1)?;
            new_lane |= task.get("input_windows").is_some();
            for binding in task["bindings"]
                .as_object()
                .ok_or(Error("CORRUPT_STORE"))?
                .values()
            {
                read_operation::step(c, 1)?;
                new_lane |= binding.get("mapping_relation_id").is_some();
            }
        }
    }
    if !new_lane {
        return Ok(workflow_cut);
    }
    let source_id: Option<String> = c
        .query_row(
            "SELECT source_command_id FROM source_construction_links WHERE construction_id=?1",
            [command["arguments"]["construction_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?],
            |row| row.get(0),
        )
        .optional()
        .map_err(db_error)?;
    let Some(source_id) = source_id else {
        return Ok(workflow_cut);
    };
    let source = initial(c, p, &source_id)?.ok_or(Error("CORRUPT_STORE"))?;
    if source["command"]["operation"] != "run_source"
        || source["children"]["workflow"] != command["command_id"]
    {
        return Ok(workflow_cut);
    }
    let cut = source["committed_sequence"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    if cut > workflow_cut {
        return Err(Error("CONTEXT_NOT_AT_CUT"));
    }
    Ok(cut)
}

fn checked_construction(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
) -> Result<read_operation::ReadValue, Error> {
    let child = start["children"]["construction"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let construction =
        constructions::read(c, p, child)?.ok_or(Error("SOURCE_COMMAND_INCOMPLETE"))?;
    if construction["state"] != "COMMITTED"
        || !trusted_builder_matches(c, p, start, &construction["command"])?
        || construction["bindings"]["source_id"] != start["source_id"]
        || construction["bindings"]["environment_id"] != start["environment_id"]
        || construction["owner_generation"] != start["owner_generation"]
        || construction["incarnation"] != start["incarnation"]
    {
        return Err(Error("SOURCE_COMMAND_INCOMPLETE"));
    }
    let started = start["committed_sequence"]
        .as_str()
        .and_then(|s| s.parse::<i64>().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    if construction["committed_sequence"]
        .as_str()
        .and_then(|s| s.parse::<i64>().ok())
        .is_none_or(|n| n <= started)
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(construction)
}

/// Derive only metadata from the exact native parent and committed construction.
/// This is not permission to create or execute its reserved workflow.
fn workflow_request(
    c: &Connection,
    p: &OperationalProfile,
    command: &Value,
) -> Result<Value, Error> {
    read_operation::native_phase(c, || validate(command, p))?;
    let id = command["command_id"]
        .as_str()
        .ok_or(Error("INVALID_COMMAND_INTENT"))?;
    let start = initial(c, p, id)?.ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
    if start["request_digest"] != identity::blob_digest(&canonical(command, p)?) {
        return Err(Error("INTENT_COLLISION"));
    }
    if command["operation"] != "run_source" {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    let construction = checked_construction(c, p, &start)?;
    // Reserve the borrowed native fields before constructing an owned request.
    // Optional arrays/maps can be large even with warmed history proofs.
    read_operation::step(c, 256)?;
    for value in [
        &start["children"]["workflow"],
        &command["workspace"],
        &start["children"]["construction"],
        &construction["request_digest"],
        &command["expected_incarnation"],
    ] {
        read_operation::copy_value(c, p, value, 0)?;
    }
    read_operation::copy_string(c, &p.profile_id)?;
    let mut child = object!({"schema_version":1,"command_id":start["children"]["workflow"],
        "workspace":command["workspace"],"operation":"run_workflow",
        "arguments":{"construction_id":start["children"]["construction"],"construction_request_digest":construction["request_digest"]},
        "profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":command["expected_incarnation"]});
    for field in [
        "partition",
        "task_partitions",
        "targets",
        "invocation_policy",
    ] {
        if let Some(value) = command["arguments"].get(field) {
            read_operation::copy_value(c, p, value, 0)?;
            child["arguments"][field] = value.clone();
        }
    }
    if command["arguments"].get("reuse_eligible").is_some() {
        child["arguments"]["reuse_eligible"] = true.into();
    }
    read_operation::copy_value(c, p, &child, 0)?;
    read_operation::native_phase(c, || flow_model::workflow::validate_request(&child, p))?;
    read_operation::response(p, &child)?;
    Ok(child)
}

pub(super) fn trusted_builder_matches(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    actual: &Value,
) -> Result<bool, Error> {
    read_operation::native_phase(c, || {
        let Some(fields) = actual.as_object() else {
            return Ok(false);
        };
        Ok(fields.len() == 4
            && fields.get("operation").and_then(Value::as_str) == Some("trusted_builder")
            && fields.get("arguments") == Some(&start["command"]["arguments"])
            && fields.get("profile_id").and_then(Value::as_str) == Some(p.profile_id.as_str())
            && fields.get("trust_project") == Some(&Value::Bool(true)))
    })
}

/// Declaration metadata needs the committed native construction, not a selected
/// physical execution. No SOURCE completion, continuation or execution authority
/// is inferred; existing writer ownership and active-work fences remain unchanged.
pub(super) fn declaration_construction(
    c: &Connection,
    p: &OperationalProfile,
    source: &str,
    cut: i64,
) -> Result<read_operation::ReadValue, Error> {
    let start = initial(c, p, source)?.ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
    let sequence = start["committed_sequence"]
        .as_str()
        .and_then(|value| value.parse::<i64>().ok())
        .ok_or(Error("CORRUPT_STORE"))?;
    if sequence > cut {
        return Err(Error("CONTEXT_NOT_AT_CUT"));
    }
    if !matches!(
        start["command"]["operation"].as_str(),
        Some("compile_source" | "run_source")
    ) || start["command"]["arguments"]["trust_project"] != true
    {
        return Err(Error("SOURCE_DECLARATION_NOT_AUTHORIZED"));
    }
    let child = start["children"]["construction"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let linked:Option<(String,i64)>=c.query_row("SELECT source_command_id,intended_sequence FROM source_construction_links WHERE construction_id=?1",[child],|row|Ok((row.get(0)?,row.get(1)?))).optional().map_err(db_error)?;
    if linked != Some((source.to_owned(), sequence)) {
        return Err(Error("CORRUPT_STORE"));
    }
    let construction = checked_construction(c, p, &start)?;
    if construction["committed_sequence"]
        .as_str()
        .and_then(|value| value.parse::<i64>().ok())
        .is_none_or(|sequence| sequence > cut)
    {
        return Err(Error("CONTEXT_NOT_AT_CUT"));
    }
    Ok(construction)
}

struct JoinedSource {
    // Retain the authenticated workflow until complete SOURCE admission.
    // value holds its null placeholder, never an unadmitted owned copy.
    value: Value,
    workflow: Option<read_operation::ReadValue>,
    workflow_bytes: usize,
    workflow_shape: read_operation::LogicalShape,
}

struct SourceJoin {
    construction: read_operation::ReadValue,
    workflow: Option<read_operation::ReadValue>,
    time_partition: Option<flow_model::partition::BoundPartition>,
}

#[cfg(test)]
fn verify_join(c: &Connection, p: &OperationalProfile, start: &Value) -> Result<SourceJoin, Error> {
    verify_join_authorized(c, p, start, None)
}

fn verify_join_authorized(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    execution: Option<&execution::ExecutionProof>,
) -> Result<SourceJoin, Error> {
    let child = start["children"]["construction"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let construction = checked_construction(c, p, start)?;
    let workflow = if start["command"]["operation"] == "run_source" {
        let value = workflows::outcome_shared(
            c,
            p,
            start["children"]["workflow"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?
        .ok_or(Error("SOURCE_COMMAND_INCOMPLETE"))?;
        if value["command"]["arguments"].get("reuse_eligible")
            != start["command"]["arguments"].get("reuse_eligible")
            || value["command"]["arguments"].get("targets")
                != start["command"]["arguments"].get("targets")
            || value["command"]["arguments"]["construction_id"] != child
            || value["command"]["arguments"].get("partition")
                != start["command"]["arguments"].get("partition")
            || value["command"]["arguments"].get("task_partitions")
                != start["command"]["arguments"].get("task_partitions")
            || value["command"]["arguments"]["construction_request_digest"]
                != construction["request_digest"]
            || (execution.is_none() && value["owner_generation"] != start["owner_generation"])
            || value["incarnation"] != start["incarnation"]
        {
            return Err(Error("CORRUPT_STORE"));
        }
        if let Some(execution) = execution {
            execution.verify_workflow(&value)?;
        }
        Some(value)
    } else {
        None
    };
    let time_partition = if start["command"]["arguments"]["partition"]
        .get("time_axis_binding_id")
        .is_some()
    {
        let cut = start["committed_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .and_then(|n| n.checked_sub(1))
            .ok_or(Error("CORRUPT_STORE"))?;
        let owner = OwnerStamp {
            incarnation: start["incarnation"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?
                .into(),
            generation: start["owner_generation"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .ok_or(Error("CORRUPT_STORE"))?,
        };
        let bound = partition_domains::resolve(c, p, &owner, cut, &start["command"])?
            .ok_or(Error("CORRUPT_STORE"))?;
        bound.time_axis().ok_or(Error("CORRUPT_STORE"))?;
        Some(bound)
    } else {
        None
    };
    Ok(SourceJoin {
        construction,
        workflow,
        time_partition,
    })
}

fn definition_ref(
    c: &Connection,
    start: &Value,
    construction: &Value,
    p: &OperationalProfile,
) -> Result<Value, Error> {
    let fields = definition_ref_fields(start, construction, p)?;
    // This helper builds one joined reference. The writer separately reserves
    // the complete terminal body before cloning that reference; historical
    // verification compares borrowed fields without building another terminal.
    // Retain the existing per-copy key/string/node charge for this allocation.
    let per_copy = fields
        .iter()
        .try_fold(fields.len() + 1, |sum, (key, text)| {
            sum.checked_add(key.len())
                .and_then(|sum| sum.checked_add(text.len()))
                .ok_or(Error("RESOURCE_LIMIT"))
        })?;
    read_operation::step(c, per_copy)?;
    #[cfg(test)]
    authorization_tests::mark_definition_reference_copy();
    Ok(Value::Object(
        fields
            .into_iter()
            .map(|(key, text)| (key.to_owned(), Value::String(text.to_owned())))
            .collect(),
    ))
}

fn definition_ref_fields<'a>(
    start: &'a Value,
    construction: &'a Value,
    p: &'a OperationalProfile,
) -> Result<[(&'static str, &'a str); 8], Error> {
    let text = |value: &'a Value| value.as_str().ok_or(Error("CORRUPT_STORE"));
    Ok([
        ("construction_id", text(&start["children"]["construction"])?),
        (
            "construction_request_digest",
            text(&construction["request_digest"])?,
        ),
        (
            "definition_id",
            text(&construction["definition"]["record_id"])?,
        ),
        ("source_id", text(&start["source_id"])?),
        ("environment_id", text(&start["environment_id"])?),
        ("workspace", text(&start["command"]["workspace"])?),
        ("incarnation", text(&start["incarnation"])?),
        ("profile_id", &p.profile_id),
    ])
}

fn verify_definition_ref_fields(actual: &Value, fields: &[(&str, &str); 8]) -> Result<(), Error> {
    let actual = actual.as_object().ok_or(Error("CORRUPT_STORE"))?;
    if actual.len() != fields.len()
        || fields
            .iter()
            .any(|(name, expected)| actual.get(*name).and_then(Value::as_str) != Some(*expected))
    {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

#[cfg(test)]
fn verify_native_terminal_reference(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    construction: &Value,
    terminal: &Value,
    sequence: i64,
    workflow_sequence: Option<&Value>,
) -> Result<(), Error> {
    verify_native_terminal_reference_authorized(
        c,
        p,
        start,
        construction,
        (terminal, sequence),
        workflow_sequence,
        None,
    )
}

fn verify_native_terminal_reference_authorized(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    construction: &Value,
    terminal: (&Value, i64),
    workflow_sequence: Option<&Value>,
    authority: Option<&recovery::Authority>,
) -> Result<(), Error> {
    let (terminal, sequence) = terminal;
    // No copy is needed here, but removal of its reservation must not remove
    // cooperative failure/deadline checks around native authentication.
    read_operation::native_phase(c, || {
        let fields = definition_ref_fields(start, construction, p)?;
        let actual = completed_terminal_definition(
            start,
            terminal,
            sequence,
            &construction["committed_sequence"],
            workflow_sequence,
            authority,
        )?;
        verify_definition_ref_fields(actual, &fields)
    })
}

fn joined_prepared(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
) -> Result<JoinedSource, Error> {
    joined_prepared_authorized(c, p, start, None)
}

fn joined_prepared_authorized(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    execution: Option<&execution::ExecutionProof>,
) -> Result<JoinedSource, Error> {
    let SourceJoin {
        construction,
        workflow,
        time_partition,
    } = verify_join_authorized(c, p, start, execution)?;
    let (workflow_bytes, workflow_shape) = if let Some(workflow) = &workflow {
        let bytes = workflow.encoded_bytes()?;
        let shape = workflow.logical_shape()?;
        (bytes, shape)
    } else {
        (4, read_operation::LogicalShape { nodes: 1, depth: 0 })
    };
    let mut contracts = serde_json::Map::new();
    let mut failures = serde_json::Map::new();
    for task in construction["definition"]["payload"]["tasks"]
        .as_array()
        .ok_or(Error("CORRUPT_STORE"))?
    {
        let path = task["path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
        let fields = workflow
            .as_ref()
            .map(|workflow| &workflow["tasks"][path]["completion_proposal"]["payload"]["entries"]);
        if let Some(fields) = fields
            && let Some(raw) = fields.get("failure")
        {
            read_operation::step(c, path.len() + 1)?;
            read_operation::copy_value(c, p, raw, 0)?;
            let module = &task["implementation"]["module"];
            if !module.is_string() {
                return Err(Error("CORRUPT_STORE"));
            }
            read_operation::copy_value(c, p, module, 0)?;
            let failure = flow_model::task_failure::TaskFailureDiagnostic::parse(fields)?
                .ok_or(Error("CORRUPT_STORE"))?;
            failures.insert(
                path.to_owned(),
                failure.projection(module.as_str().ok_or(Error("CORRUPT_STORE"))?),
            );
        }
        let (path, contract) = task_contract_entry(c, task)?;
        contracts.insert(path, contract);
    }
    let mut result = object!({"definition_ref":definition_ref(c, start, &construction, p)?,
          "construction_sequence":construction["committed_sequence"]});
    result["workflow"] = Value::Null;
    result["task_contracts"] = Value::Object(contracts);
    if let Some(bound) = time_partition {
        result["partition_time_axis"] = bound
            .time_axis()
            .ok_or(Error("CORRUPT_STORE"))?
            .value(p.limits, &mut |n| read_operation::step(c, n))?;
    }
    result["contract_validation"] =
        flow_core::contract_report::report(&construction["definition"], p)?;
    if !failures.is_empty() {
        result["task_failures"] = Value::Object(failures);
    }
    if construction.get("configuration_resolutions").is_some() {
        #[cfg(test)]
        authorization_tests::mark_configuration_owners(construction.raw_owners_for_test());
        result["configuration_resolutions"] = construction.into_construction_configuration(c, p)?;
    }
    Ok(JoinedSource {
        value: result,
        workflow,
        workflow_bytes,
        workflow_shape,
    })
}

fn task_contract_entry(c: &Connection, task: &Value) -> Result<(String, Value), Error> {
    let path = task["path"].as_str().ok_or(Error("CORRUPT_STORE"))?;
    let mode = task["dependency_contract"]["mode"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let effect = task["effect_contract"]["kind"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let eligibility = if mode == "OPAQUE_NONCACHEABLE" {
        "NONCACHEABLE"
    } else {
        "NOT_EVALUATED"
    };
    let fields = [
        ("dependency_mode", mode),
        ("reuse_eligibility", eligibility),
        ("effect_contract_kind", effect),
    ];
    read_operation::copy_text_bytes(c, path)?;
    read_operation::step(c, 16)?; // Owned contract object.
    for (key, text) in fields {
        read_operation::copy_text_bytes(c, key)?;
        read_operation::copy_string(c, text)?;
    }
    #[cfg(test)]
    authorization_tests::mark_task_contract_copy();
    Ok((
        path.to_owned(),
        object!({"dependency_mode":mode,"reuse_eligibility":eligibility,"effect_contract_kind":effect}),
    ))
}

#[cfg(test)]
fn copy_configuration_resolutions(
    c: &Connection,
    p: &OperationalProfile,
    proofs: &Value,
) -> Result<Value, Error> {
    read_operation::copy_value(c, p, proofs, 0)?;
    #[cfg(test)]
    authorization_tests::mark_configuration_copy();
    Ok(proofs.clone())
}
#[cfg(test)]
fn terminal_body(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    joined: &JoinedSource,
    sequence: i64,
) -> Result<Value, Error> {
    terminal_from_refs(
        c,
        p,
        start,
        &joined.value["definition_ref"],
        &joined.value["construction_sequence"],
        joined
            .workflow
            .as_ref()
            .map(|workflow| &workflow["committed_sequence"]),
        sequence,
    )
}

#[cfg(test)]
fn terminal_transferring_reference(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    joined: &mut JoinedSource,
    sequence: i64,
) -> Result<Value, Error> {
    let reference = joined.value["definition_ref"].take();
    terminal_from_reference(
        c,
        p,
        start,
        std::borrow::Cow::Owned(reference),
        &joined.value["construction_sequence"],
        joined
            .workflow
            .as_ref()
            .map(|workflow| &workflow["committed_sequence"]),
        sequence,
    )
}

#[cfg(test)]
fn terminal_from_refs(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    definition: &Value,
    construction_sequence: &Value,
    workflow_sequence: Option<&Value>,
    sequence: i64,
) -> Result<Value, Error> {
    terminal_from_reference(
        c,
        p,
        start,
        std::borrow::Cow::Borrowed(definition),
        construction_sequence,
        workflow_sequence,
        sequence,
    )
}

#[cfg(test)]
fn terminal_from_reference(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    definition: std::borrow::Cow<'_, Value>,
    construction_sequence: &Value,
    workflow_sequence: Option<&Value>,
    sequence: i64,
) -> Result<Value, Error> {
    let fields = terminal_fields(start, construction_sequence, workflow_sequence);
    // Use exactly the existing JSON-copy reservation family for the complete
    // generated object, before allocating any keys or cloning any values.
    read_operation::step(c, 16)?;
    for (name, value) in fields {
        read_operation::copy_text_bytes(c, name)?;
        read_operation::copy_value(c, p, value, 1)?;
    }
    read_operation::copy_text_bytes(c, "definition_ref")?;
    if let std::borrow::Cow::Borrowed(value) = &definition {
        read_operation::copy_value(c, p, value, 1)?;
    }
    read_operation::copy_text_bytes(c, "committed_sequence")?;
    read_operation::copy_string_length(c, sequence_string_length(sequence))?;
    #[cfg(test)]
    authorization_tests::mark_terminal_copy();
    let mut body: serde_json::Map<String, Value> = fields
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value.clone()))
        .collect();
    body.insert("definition_ref".into(), definition.into_owned());
    body.insert("committed_sequence".into(), sequence.to_string().into());
    Ok(Value::Object(body))
}

fn terminal_fields<'a>(
    start: &'a Value,
    construction_sequence: &'a Value,
    workflow_sequence: Option<&'a Value>,
) -> [(&'static str, &'a Value); 8] {
    [
        ("command_id", &start["command"]["command_id"]),
        ("request_digest", &start["request_digest"]),
        ("construction_sequence", construction_sequence),
        (
            "workflow_id",
            if workflow_sequence.is_some() {
                &start["children"]["workflow"]
            } else {
                &Value::Null
            },
        ),
        (
            "workflow_sequence",
            workflow_sequence.unwrap_or(&Value::Null),
        ),
        ("incarnation", &start["incarnation"]),
        ("owner_generation", &start["owner_generation"]),
        ("profile_id", &start["profile_id"]),
    ]
}

fn exact_sequence(value: Option<&Value>, sequence: i64) -> bool {
    let Some(text) = value.and_then(Value::as_str) else {
        return false;
    };
    // Preserve exact to_string equality without allocating an expected string.
    // Parsing alone would incorrectly accept +1, 01 and -0.
    (text == "0" || (!text.starts_with('0') && !text.starts_with('+') && !text.starts_with("-0")))
        && text.parse::<i64>() == Ok(sequence)
}

fn sequence_string_length(sequence: i64) -> usize {
    let magnitude = sequence.unsigned_abs();
    let digits = if magnitude == 0 {
        1
    } else {
        magnitude.ilog10() as usize + 1
    };
    digits + usize::from(sequence < 0)
}

#[cfg(test)]
fn verify_completed_terminal(
    start: &Value,
    terminal: &Value,
    sequence: i64,
    definition: &Value,
    construction_sequence: &Value,
    workflow_sequence: Option<&Value>,
) -> Result<(), Error> {
    verify_completed_terminal_authorized(
        start,
        terminal,
        sequence,
        definition,
        construction_sequence,
        workflow_sequence,
        None,
    )
}

fn verify_completed_terminal_authorized(
    start: &Value,
    terminal: &Value,
    sequence: i64,
    definition: &Value,
    construction_sequence: &Value,
    workflow_sequence: Option<&Value>,
    authority: Option<&recovery::Authority>,
) -> Result<(), Error> {
    let actual = completed_terminal_definition(
        start,
        terminal,
        sequence,
        construction_sequence,
        workflow_sequence,
        authority,
    )?;
    if actual != definition {
        return Err(Error("CORRUPT_STORE"));
    }
    Ok(())
}

/// Validate the common terminal header/cuts and borrow its required reference.
/// Callers must still compare that reference against independently derived data.
fn completed_terminal_definition<'a>(
    start: &Value,
    terminal: &'a Value,
    sequence: i64,
    construction_sequence: &Value,
    workflow_sequence: Option<&Value>,
    authority: Option<&recovery::Authority>,
) -> Result<&'a Value, Error> {
    let fields = terminal_fields(start, construction_sequence, workflow_sequence);
    let map = terminal.as_object().ok_or(Error("CORRUPT_STORE"))?;
    if map.len() != fields.len() + 2 + if authority.is_some() { 2 } else { 0 }
        || fields.iter().any(|(name, expected)| {
            map.get(*name)
                != Some(if *name == "owner_generation" {
                    authority.map_or(*expected, |a| a.owner_generation())
                } else {
                    *expected
                })
        })
        || !exact_sequence(map.get("committed_sequence"), sequence)
        || construction_sequence
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .is_none_or(|n| n >= sequence)
        || workflow_sequence.is_some_and(|value| {
            value
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .is_none_or(|n| n >= sequence)
        })
    {
        return Err(Error("CORRUPT_STORE"));
    }
    map.get("definition_ref").ok_or(Error("CORRUPT_STORE"))
}

#[derive(Clone, Copy)]
enum SelectionRejection {
    MissingTarget,
    PreparationLimit,
    Partition,
}

/// Only deterministic declaration failures may terminalize an unstarted SOURCE.
/// Corruption, deadlines and failed/uncertain physical activity are not selection
/// rejections and must retain their separate recovery obligations.
fn partition_selection_failure(code: &str) -> bool {
    flow_core::partition::predecessor::declaration_rejection(code).is_some()
        || matches!(
            code,
            "UNKNOWN_TASK_PARTITION_PATH"
                | "PARTITION_NOT_IN_SPACE"
                | "PARTITION_SPACE_REVISION_MISMATCH"
                | "PARTITION_MAPPING_PAIR_EXCLUDED"
                | "PARTITION_MAPPING_REQUIRES_SELECTION"
                | "TIME_AXIS_SELECTION_MISMATCH"
                | "INPUT_WINDOW_SPACE_MISMATCH"
                | "INPUT_WINDOW_TIME_MISMATCH"
                | "INPUT_WINDOW_MEMBER_SET_MISMATCH"
                | "CALENDAR_HORIZON_UNPROVEN"
                | "PARTITION_REFERENCE_NOT_AT_SOURCE_CUT"
        )
}

struct SelectionRejectionProof<'a> {
    construction_id: &'a str,
    construction: read_operation::ReadValue,
    code: &'static str,
    stage: Option<&'static str>,
}

fn selection_rejection_proof<'a>(
    c: &Connection,
    p: &OperationalProfile,
    start: &'a Value,
    sequence: i64,
    rejection: SelectionRejection,
) -> Result<SelectionRejectionProof<'a>, Error> {
    if start["command"]["operation"] != "run_source" {
        return Err(Error("SOURCE_REJECTION_NOT_DETERMINISTIC"));
    }
    let construction_id = start["children"]["construction"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    let construction =
        constructions::read(c, p, construction_id)?.ok_or(Error("CONSTRUCTION_NOT_FOUND"))?;
    if construction["state"] != "COMMITTED"
        || !trusted_builder_matches(c, p, start, &construction["command"])?
        || construction["incarnation"] != start["incarnation"]
        || construction["owner_generation"] != start["owner_generation"]
        || construction["bindings"]["source_id"] != start["source_id"]
        || construction["bindings"]["environment_id"] != start["environment_id"]
        || construction["committed_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .is_none_or(|s| s >= sequence)
    {
        return Err(Error("SOURCE_REJECTION_NOT_DETERMINISTIC"));
    }
    // This is a committed, successfully reaped builder, not inferred cleanup or
    // an arbitrary failed/uncertain operation being promoted to terminal state.
    launch::verify_terminal(c, p, &construction["process_receipt"])?;
    let rejection_code = match rejection {
        SelectionRejection::MissingTarget => {
            if !matches!(
                flow_model::workflow::selected_paths_with_meter(
                    &start["command"],
                    &construction["definition"],
                    p,
                    &mut |n| read_operation::step(c, n)
                ),
                Err(Error("WORKFLOW_TARGET_NOT_FOUND"))
            ) {
                return Err(Error("SOURCE_REJECTION_NOT_DETERMINISTIC"));
            }
            "WORKFLOW_TARGET_NOT_FOUND"
        }
        SelectionRejection::PreparationLimit => "RESOURCE_LIMIT",
        SelectionRejection::Partition => {
            let owner = OwnerStamp {
                incarnation: start["incarnation"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .into(),
                generation: start["owner_generation"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .ok_or(Error("CORRUPT_STORE"))?,
            };
            let original_cut = start["committed_sequence"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .ok_or(Error("CORRUPT_STORE"))?;
            match partition_domains::task_assignments(
                c,
                p,
                &owner,
                original_cut,
                &start["command"],
                &construction["definition"],
            ) {
                Err(Error("PARTITION_REFERENCE_UNAVAILABLE_AT_CUT")) => {
                    "PARTITION_REFERENCE_NOT_AT_SOURCE_CUT"
                }
                Err(error) if partition_selection_failure(error.0) => error.0,
                Err(error) => return Err(error),
                Ok(_) => return Err(Error("SOURCE_REJECTION_NOT_DETERMINISTIC")),
            }
        }
    };
    let admitted: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM runtime_admissions WHERE committed_sequence<?2 AND json_extract(CAST(body AS TEXT),'$.command.arguments.construction_id')=?1) OR EXISTS(SELECT 1 FROM facts WHERE entity_id=?3 AND kind='WORKFLOW_INTENDED' AND sequence<?2)",params![construction_id,sequence,start["children"]["workflow"].as_str()],|r|r.get(0)).map_err(db_error)?;
    if admitted {
        return Err(Error("SOURCE_REJECTION_NOT_DETERMINISTIC"));
    }
    let stage = match rejection {
        SelectionRejection::MissingTarget => None,
        SelectionRejection::PreparationLimit => {
            if start["command"]["arguments"]["reuse_eligible"] != true {
                return Err(Error("SOURCE_REJECTION_NOT_DETERMINISTIC"));
            }
            Some("NATIVE_WORKFLOW_PREPARATION")
        }
        SelectionRejection::Partition => Some("ORIGINAL_SOURCE_PARTITION_SELECTION"),
    };
    Ok(SelectionRejectionProof {
        construction_id,
        construction,
        code: rejection_code,
        stage,
    })
}

fn rejected_selection(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    sequence: i64,
    rejection: SelectionRejection,
) -> Result<Value, Error> {
    let proof = selection_rejection_proof(c, p, start, sequence, rejection)?;
    #[cfg(test)]
    authorization_tests::mark_rejection_writer_phase(c, "selection_proof");
    selection_rejection_body(c, p, start, sequence, &proof)
}

fn selection_rejection_values<'a>(
    start: &'a Value,
    proof: &'a SelectionRejectionProof<'_>,
) -> [(&'static str, &'a Value); 6] {
    [
        ("command", &start["command"]),
        ("request_digest", &start["request_digest"]),
        (
            "construction_sequence",
            &proof.construction["committed_sequence"],
        ),
        ("workflow", &Value::Null),
        ("incarnation", &start["incarnation"]),
        ("owner_generation", &start["owner_generation"]),
    ]
}

fn selection_rejection_strings<'a>(
    p: &'a OperationalProfile,
    proof: &'a SelectionRejectionProof<'a>,
) -> [(&'static str, &'a str); 6] {
    [
        ("source_status", "REJECTED"),
        ("rejection_code", proof.code),
        ("construction_id", proof.construction_id),
        ("execution", "NOT_STARTED"),
        ("shutdown", "QUIESCENT"),
        ("profile_id", p.profile_id.as_str()),
    ]
}

fn selection_rejection_body(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    sequence: i64,
    proof: &SelectionRejectionProof<'_>,
) -> Result<Value, Error> {
    let values = selection_rejection_values(start, proof);
    let strings = selection_rejection_strings(p, proof);
    #[cfg(test)]
    authorization_tests::mark_rejection_copy_entry(c);
    // Reserve the complete generated object using the existing copy policy.
    // In particular, admit the full command tree before cloning any field.
    read_operation::step(c, 16)?;
    for (name, value) in values {
        read_operation::copy_text_bytes(c, name)?;
        read_operation::copy_value(c, p, value, 1)?;
    }
    for (name, value) in strings {
        read_operation::copy_text_bytes(c, name)?;
        read_operation::copy_string(c, value)?;
    }
    read_operation::copy_text_bytes(c, "committed_sequence")?;
    read_operation::copy_string_length(c, sequence_string_length(sequence))?;
    if let Some(stage) = proof.stage {
        read_operation::copy_text_bytes(c, "refusal_stage")?;
        read_operation::copy_string(c, stage)?;
    }
    #[cfg(test)]
    authorization_tests::mark_selection_rejection_copy();
    let mut result = serde_json::Map::new();
    for (name, value) in values {
        result.insert(name.to_owned(), value.clone());
    }
    for (name, value) in strings {
        result.insert(name.to_owned(), Value::String(value.to_owned()));
    }
    result.insert("committed_sequence".into(), sequence.to_string().into());
    if let Some(stage) = proof.stage {
        result.insert("refusal_stage".into(), stage.into());
    }
    Ok(Value::Object(result))
}

fn validate_rejected_terminal(
    c: &Connection,
    p: &OperationalProfile,
    start: &Value,
    sequence: i64,
    terminal: &Value,
) -> Result<(), Error> {
    if terminal["rejection_stage"] == "BUILDER_VALIDATION" {
        // Diagnostic policy/provenance bounds are intrinsic validation, not
        // disposable presentation work. Keep them on native authorization too.
        return builder_rejections::validate(c, p, start, sequence, terminal);
    }
    if builder_rejections::has_cycle_evidence(
        c,
        start["command"]["command_id"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?,
    )? {
        return Err(Error("CORRUPT_STORE"));
    }
    let rejection = match terminal["rejection_code"].as_str() {
        Some("RESOURCE_LIMIT") => SelectionRejection::PreparationLimit,
        Some("WORKFLOW_TARGET_NOT_FOUND") => SelectionRejection::MissingTarget,
        Some(code)
            if terminal["refusal_stage"] == "ORIGINAL_SOURCE_PARTITION_SELECTION"
                && partition_selection_failure(code) =>
        {
            SelectionRejection::Partition
        }
        _ => return Err(Error("CORRUPT_STORE")),
    };
    let proof =
        selection_rejection_proof(c, p, start, sequence, rejection).map_err(
            |error| match error {
                Error("RESOURCE_LIMIT" | "ARTIFACT_DEADLINE") => error,
                _ => Error("CORRUPT_STORE"),
            },
        )?;
    read_operation::native_phase(c, || {
        let fields = terminal.as_object().ok_or(Error("CORRUPT_STORE"))?;
        let values = selection_rejection_values(start, &proof);
        let strings = selection_rejection_strings(p, &proof);
        if fields.len() != values.len() + strings.len() + 1 + usize::from(proof.stage.is_some())
            || values
                .iter()
                .any(|(name, expected)| fields.get(*name) != Some(*expected))
            || strings.iter().any(|(name, expected)| {
                fields.get(*name).and_then(Value::as_str) != Some(*expected)
            })
            || !exact_sequence(fields.get("committed_sequence"), sequence)
            || proof.stage.is_some_and(|stage| {
                fields.get("refusal_stage").and_then(Value::as_str) != Some(stage)
            })
        {
            return Err(Error("CORRUPT_STORE"));
        }
        Ok(())
    })
}

pub(super) fn outcome(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<Option<Value>, Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = outcome_prepared(c, p, id)
        .and_then(|value| value.map(|value| value.into_owned(c)).transpose());
    operation.finish(c, result)
}

struct SourceTerminal {
    sequence: i64,
    rejected: bool,
    body: Value,
}

fn read_terminal(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<Option<SourceTerminal>, Error> {
    let sequence: Option<i64> = c
        .query_row(
            "SELECT terminal_sequence FROM source_commands WHERE command_id=?1",
            [id],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    let terminal_facts = {
        let mut query=c.prepare("SELECT sequence,kind FROM facts WHERE kind IN ('SOURCE_COMMAND_COMPLETED','SOURCE_COMMAND_REJECTED') AND entity_id=?1 LIMIT 2").map_err(db_error)?;
        query
            .query_map([id], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))
            .map_err(db_error)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(db_error)?
    };
    let Some(sequence) = sequence else {
        if !terminal_facts.is_empty() {
            return Err(Error("CORRUPT_STORE"));
        }
        return Ok(None);
    };
    if terminal_facts.len() != 1 || terminal_facts[0].0 != sequence {
        return Err(Error("CORRUPT_STORE"));
    }
    let body = file_outputs::read_fact(c, p, sequence, &terminal_facts[0].1, id)?;
    Ok(Some(SourceTerminal {
        sequence,
        rejected: terminal_facts[0].1 == "SOURCE_COMMAND_REJECTED",
        body,
    }))
}

/// Borrowed native execution evidence, not an owned inspection response or a
/// publication capability. The operation borrow prevents reuse after its meter
/// is finished; authorization still checks the native link and requested cut.
pub(super) struct SourceExecutionView<'op> {
    operation: &'op read_operation::Operation,
    start: read_operation::ReadValue,
    construction: read_operation::ReadValue,
    workflow: read_operation::ReadValue,
    terminal_sequence: i64,
}
impl SourceExecutionView<'_> {
    pub(super) fn command(&self) -> &Value {
        &self.start["command"]
    }
    pub(super) fn construction(&self) -> &Value {
        &self.construction
    }
    pub(super) fn workflow(&self) -> &Value {
        &self.workflow
    }
    pub(super) fn authorize_construction_at_cut(
        &self,
        c: &Connection,
        cut: i64,
    ) -> Result<(), Error> {
        self.operation.check(c)?;
        let construction = self.start["children"]["construction"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        let link: Option<(String, i64)> = c.query_row("SELECT source_command_id,intended_sequence FROM source_construction_links WHERE construction_id=?1",
            [construction], |row| Ok((row.get(0)?, row.get(1)?))).optional().map_err(db_error)?;
        let (source, sequence) = link.ok_or(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"))?;
        if self.start["children"]["construction"] != self.construction["intent_id"] {
            return Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"));
        }
        verify_construction_authorization(
            &self.start,
            construction,
            &source,
            sequence,
            self.terminal_sequence,
            cut,
        )
    }
}

pub(super) fn execution_view<'op>(
    operation: &'op read_operation::Operation,
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<Option<SourceExecutionView<'op>>, Error> {
    operation.check(c)?;
    let completed = match verified_terminal_history(c, p, id)? {
        VerifiedSourceHistory::Incomplete => return Ok(None),
        VerifiedSourceHistory::Rejected => return Err(Error("SOURCE_SELECTION_REJECTED")),
        VerifiedSourceHistory::Completed(completed) => completed,
    };
    let VerifiedSourceCompletion {
        start,
        join,
        sequence,
    } = *completed;
    let workflow = join
        .workflow
        .ok_or(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"))?;
    if start["command"]["operation"] != "run_source" {
        return Err(Error("PUBLICATION_SOURCE_NOT_AUTHORIZED"));
    }
    operation.check(c)?;
    Ok(Some(SourceExecutionView {
        operation,
        start,
        construction: join.construction,
        workflow,
        terminal_sequence: sequence,
    }))
}

struct VerifiedSourceCompletion {
    start: read_operation::ReadValue,
    join: SourceJoin,
    sequence: i64,
}
enum VerifiedSourceHistory {
    Incomplete,
    Rejected,
    Completed(Box<VerifiedSourceCompletion>),
}

/// Complete native history authentication, without constructing an inspection
/// report. Construction already validates graph/Definition identity and task
/// completion readers validate failure context; verify_join retains original-cut
/// TIME resolution as well as all workflow/task/reservation proofs.
fn verified_terminal_history(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<VerifiedSourceHistory, Error> {
    let Some(start) = initial(c, p, id)? else {
        return Ok(VerifiedSourceHistory::Incomplete);
    };
    let Some(terminal) = read_terminal(c, p, id)? else {
        return Ok(VerifiedSourceHistory::Incomplete);
    };
    if terminal.rejected {
        // Rejection is not a trusted projection label. Run its full native
        // rederivation before returning the stable capture refusal.
        validate_rejected_terminal(c, p, &start, terminal.sequence, &terminal.body)?;
        return Ok(VerifiedSourceHistory::Rejected);
    }
    let authority =
        recovery::Authority::for_terminal(c, p, &start, &terminal.body, terminal.sequence)?;
    let join = verify_join_authorized(c, p, &start, authority.as_ref().and_then(|a| a.execution()))
        .map_err(|error| match error {
            Error("RESOURCE_LIMIT" | "ARTIFACT_DEADLINE") => error,
            _ => Error("CORRUPT_STORE"),
        })?;
    verify_native_terminal_reference_authorized(
        c,
        p,
        &start,
        &join.construction,
        (&terminal.body, terminal.sequence),
        join.workflow
            .as_ref()
            .map(|workflow| &workflow["committed_sequence"]),
        authority.as_ref(),
    )?;
    Ok(VerifiedSourceHistory::Completed(Box::new(
        VerifiedSourceCompletion {
            start,
            join,
            sequence: terminal.sequence,
        },
    )))
}

/// Inventory authenticates native history, including rejected and incomplete
/// sources, without constructing/exporting an inspection response. This is the
/// same verifier used by native construction/publication authorization, not a
/// projection-only or sequence-only backup substitute.
pub(super) fn verify_backup(c: &Connection, p: &OperationalProfile, id: &str) -> Result<(), Error> {
    verified_terminal_history(c, p, id).map(|_| ())
}

fn outcome_prepared(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<Option<read_operation::ReadValue>, Error> {
    let Some(start) = initial(c, p, id)? else {
        return Ok(None);
    };
    let Some(terminal) = read_terminal(c, p, id)? else {
        return Ok(None);
    };
    let sequence = terminal.sequence;
    if terminal.rejected {
        let terminal = terminal.body;
        validate_rejected_terminal(c, p, &start, sequence, &terminal)?;
        #[cfg(test)]
        authorization_tests::mark_rejection_presentation();
        let bytes = read_operation::admit_logical(c, &terminal)?;
        return Ok(Some(read_operation::ReadValue::with_size_bound(
            terminal, bytes,
        )));
    }
    let authority = recovery::Authority::for_terminal(c, p, &start, &terminal.body, sequence)?;
    let joined =
        joined_prepared_authorized(c, p, &start, authority.as_ref().and_then(|a| a.execution()))
            .map_err(|error| match error {
                Error("RESOURCE_LIMIT" | "ARTIFACT_DEADLINE") => error,
                _ => Error("CORRUPT_STORE"),
            })?;
    verify_completed_terminal_authorized(
        &start,
        &terminal.body,
        sequence,
        &joined.value["definition_ref"],
        &joined.value["construction_sequence"],
        joined
            .workflow
            .as_ref()
            .map(|workflow| &workflow["committed_sequence"]),
        authority.as_ref(),
    )?;
    assemble_outcome_authorized(c, p, start, joined, sequence, authority.as_ref()).map(Some)
}

fn assemble_outcome(
    c: &Connection,
    p: &OperationalProfile,
    start: read_operation::ReadValue,
    joined: JoinedSource,
    sequence: i64,
) -> Result<read_operation::ReadValue, Error> {
    assemble_outcome_authorized(c, p, start, joined, sequence, None)
}

fn assemble_outcome_authorized(
    c: &Connection,
    p: &OperationalProfile,
    start: read_operation::ReadValue,
    joined: JoinedSource,
    sequence: i64,
    authority: Option<&recovery::Authority>,
) -> Result<read_operation::ReadValue, Error> {
    assemble_outcome_with_bounds(c, p, start, joined, sequence, authority, None)
}

fn assemble_outcome_with_bounds(
    c: &Connection,
    p: &OperationalProfile,
    start: read_operation::ReadValue,
    joined: JoinedSource,
    sequence: i64,
    authority: Option<&recovery::Authority>,
    prepared_bounds: Option<SourcePresentationBounds>,
) -> Result<read_operation::ReadValue, Error> {
    let JoinedSource {
        value: mut data,
        workflow,
        workflow_bytes,
        workflow_shape,
    } = joined;
    let command_bytes = start.source_command_bytes()?;
    let command_shape =
        workflows::logical_bounds(&start["command"], None, command_bytes, p.limits, &mut |n| {
            read_operation::step(c, n)
        })?;
    let mut result = object!({"request_digest":start["request_digest"],"committed_sequence":sequence.to_string()});
    if let Some(authority) = authority {
        authority.decorate(&mut result);
    }
    for field in [
        "definition_ref",
        "workflow",
        "task_contracts",
        "contract_validation",
    ] {
        result[field] = data[field].take();
    }
    if let Some(proofs) = data.get_mut("configuration_resolutions") {
        result["configuration_resolutions"] = proofs.take();
    }
    if let Some(failures) = data.get_mut("task_failures") {
        result["task_failures"] = failures.take();
    }
    if let Some(pin) = data.get_mut("partition_time_axis") {
        result["partition_time_axis"] = pin.take();
    }
    // The workflow has already passed complete logical admission. Admit only
    // the new SOURCE wrapper's scalar encoding; combined nodes/depth remain
    // checked over the complete logical tree without a second workflow copy.
    // Reuse bounds only for the exact native subtrees admitted immediately by
    // terminal preparation. No supplied/public proof enters this private path.
    let retained = prepared_bounds.as_ref().map(|bounds| {
        (
            result["definition_ref"].take(),
            bounds.recovery.as_ref().map(|_| result["recovery"].take()),
        )
    });
    let (mut wrapper_bytes, mut wrapper_shape) = read_operation::admit_logical_bounds(c, &result)?;
    if let Some((definition, recovery)) = retained {
        result["definition_ref"] = definition;
        if let Some(recovery) = recovery {
            result["recovery"] = recovery;
        }
    }
    if let Some(bounds) = prepared_bounds {
        for (bytes, shape) in std::iter::once(bounds.definition).chain(bounds.recovery) {
            wrapper_bytes = wrapper_bytes
                .checked_sub(4)
                .and_then(|n| n.checked_add(bytes))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            wrapper_shape = read_operation::compose_logical_member(
                c,
                wrapper_shape,
                shape,
                wrapper_bytes,
                p.limits,
            )?;
        }
    }
    let bytes_without_command = wrapper_bytes
        .checked_sub(4)
        .and_then(|n| n.checked_add(workflow_bytes))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let shape = read_operation::compose_logical_member(
        c,
        wrapper_shape,
        workflow_shape,
        bytes_without_command,
        p.limits,
    )?;
    let bytes = bytes_without_command
        .checked_add("command".len() + 4)
        .and_then(|n| n.checked_add(command_bytes))
        .ok_or(Error("RESOURCE_LIMIT"))?;
    let shape = read_operation::append_logical_member(c, shape, command_shape, bytes, p.limits)?;
    // A surviving reader may force a charged clone only after the whole SOURCE
    // return fits. Unique transfers still release only their exact cache entry.
    if let Some(workflow) = workflow {
        let workflow_id = start["children"]["workflow"]
            .as_str()
            .ok_or(Error("CORRUPT_STORE"))?;
        read_operation::step(
            c,
            workflow_id
                .len()
                .checked_add(17)
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
        #[cfg(test)]
        authorization_tests::mark_workflow_transfer();
        result["workflow"] =
            workflow.into_owned_releasing(c, &format!("workflow-outcome:{workflow_id}"))?;
    }
    let source = start["command"]["command_id"]
        .as_str()
        .ok_or(Error("CORRUPT_STORE"))?;
    read_operation::step(
        c,
        source
            .len()
            .checked_add(p.profile_id.len())
            .and_then(|n| n.checked_add(16))
            .ok_or(Error("RESOURCE_LIMIT"))?,
    )?;
    let key = format!("source-initial:{}:{source}", p.profile_id);
    result["command"] = start.into_source_command(c, &key)?;
    Ok(read_operation::ReadValue::with_logical_shape(
        result, bytes, shape,
    ))
}

/// Share only a fully verified immutable terminal SOURCE outcome within the
/// inherited operation. Caller cut/ownership/publication checks remain separate;
/// pending results and failed verification never become cache authority.
/// Retained for read-ownership controls; production authorization now borrows
/// the complete native history proof instead of building this public response.
#[cfg(test)]
pub(super) fn outcome_shared(
    c: &Connection,
    p: &OperationalProfile,
    id: &str,
) -> Result<Option<read_operation::ReadValue>, Error> {
    read_operation::memo_prepared(c, &format!("source-outcome:{id}"), || {
        outcome_prepared(c, p, id)
    })
}
pub(super) fn ensure_free(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = (|| {
        operation.check(c)?;
        ensure_free_inner(c, p)
    })();
    operation.finish(c, result)
}

fn ensure_free_inner(c: &Connection, p: &OperationalProfile) -> Result<(), Error> {
    let active: bool = c
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM source_commands WHERE terminal_sequence IS NULL)",
            [],
            |r| r.get(0),
        )
        .map_err(db_error)?;
    if active {
        return Err(Error("SOURCE_RECOVERY_REQUIRED"));
    }
    let latest:Option<(i64,i64)>=c.query_row("SELECT sequence,length(CAST(entity_id AS BLOB)) FROM facts WHERE kind='SOURCE_COMMAND_INTENDED' ORDER BY sequence DESC LIMIT 1",[],|r|Ok((r.get(0)?,r.get(1)?))).optional().map_err(db_error)?;
    if let Some((sequence, length)) = latest {
        if !(1..=256).contains(&length) {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let id: String = c
            .query_row(
                "SELECT entity_id FROM facts WHERE sequence=?1",
                [sequence],
                |r| r.get(0),
            )
            .map_err(db_error)?;
        if let VerifiedSourceHistory::Incomplete = verified_terminal_history(c, p, &id)? {
            return Err(Error("CORRUPT_STORE"));
        }
    }
    Ok(())
}
pub(super) fn append(
    c: &Connection,
    p: &OperationalProfile,
    owner: &OwnerStamp,
    id: &str,
    kind: &str,
    body: &Value,
    seq: i64,
) -> Result<(), Error> {
    prepare_append(c, p, body, seq)?.write(c, owner, id, kind)
}

struct PreparedSourceAppend<'a> {
    workspace: Value,
    body: identity::CanonicalValue,
    profile: &'a OperationalProfile,
    sequence: i64,
    members: Vec<(String, Value)>,
}
impl PreparedSourceAppend<'_> {
    fn with_members(mut self, members: Vec<(String, Value)>) -> Result<Self, Error> {
        if members.is_empty() {
            return Ok(self);
        }
        let count = i64::try_from(members.len()).map_err(|_| Error("RESOURCE_LIMIT"))?;
        let last = self
            .sequence
            .checked_add(count)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        self.workspace["last_sequence"] = last.to_string().into();
        let mut bytes = self
            .body
            .as_bytes()
            .len()
            .checked_mul(3)
            .and_then(|n| n.checked_add(canonical(&self.workspace, self.profile).ok()?.len()))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        for (_, body) in &members {
            bytes = bytes
                .checked_add(canonical(body, self.profile)?.len())
                .ok_or(Error("RESOURCE_LIMIT"))?;
        }
        if bytes > self.profile.limit("transaction_batch_bytes")?
            || members.len() + 1 > self.profile.limit("transaction_batch_events")?
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        self.members = members;
        Ok(self)
    }
    fn write(self, c: &Connection, owner: &OwnerStamp, id: &str, kind: &str) -> Result<(), Error> {
        fact_prepared(c, self.sequence, owner, id, kind, &self.body)?;
        for (index, (child, body)) in self.members.iter().enumerate() {
            let sequence = self
                .sequence
                .checked_add(i64::try_from(index).map_err(|_| Error("RESOURCE_LIMIT"))?)
                .and_then(|n| n.checked_add(1))
                .ok_or(Error("RESOURCE_LIMIT"))?;
            fact(
                c,
                sequence,
                owner,
                child,
                "SOURCE_INVOCATION_MEMBER",
                body,
                self.profile,
            )?;
        }
        let last = self.workspace["last_sequence"]
            .as_str()
            .and_then(|n| n.parse::<i64>().ok())
            .ok_or(Error("CORRUPT_STORE"))?;
        c.execute(
            "UPDATE workspace_header SET last_sequence=?1 WHERE singleton=1",
            [last],
        )
        .map_err(db_error)?;
        projection_prepared(c, id, self.sequence, &self.body)?;
        projection(c, "workspace", last, &self.workspace, self.profile)
    }
}

enum AppendBody<'a> {
    Value(&'a Value),
    #[cfg(test)]
    Object(&'a [(&'a str, &'a Value)]),
    ObjectParts(
        &'a [(&'a str, &'a Value)],
        &'a mut dyn FnMut(&str, usize, read_operation::LogicalShape),
    ),
}

struct SourcePresentationBounds {
    definition: (usize, read_operation::LogicalShape),
    recovery: Option<(usize, read_operation::LogicalShape)>,
}

/// Ordinary and recovery finalization use the same canonical object-parts
/// encoder. These are private native fields from the in-transaction join, never
/// a supplied receipt or permission carried across write admission.
fn prepare_ordinary_terminal_append<'a>(
    c: &Connection,
    p: &'a OperationalProfile,
    start: &Value,
    joined: &JoinedSource,
    seq: i64,
) -> Result<(PreparedSourceAppend<'a>, SourcePresentationBounds), Error> {
    read_operation::copy_string_length(c, sequence_string_length(seq))?;
    let sequence = Value::String(seq.to_string());
    let workflow_sequence = joined
        .workflow
        .as_ref()
        .map(|value| &value["committed_sequence"]);
    let [
        command,
        request,
        construction,
        workflow,
        workflow_seq,
        incarnation,
        owner,
        profile,
    ] = terminal_fields(
        start,
        &joined.value["construction_sequence"],
        workflow_sequence,
    );
    let fields = [
        command,
        request,
        construction,
        workflow,
        workflow_seq,
        incarnation,
        owner,
        profile,
        ("definition_ref", &joined.value["definition_ref"]),
        ("committed_sequence", &sequence),
    ];
    let mut definition = None;
    let prepared = prepare_append_body(
        c,
        p,
        AppendBody::ObjectParts(&fields, &mut |name, bytes, shape| {
            if name == "definition_ref" {
                definition = Some((bytes, shape));
            }
        }),
        seq,
    )?;
    read_operation::step(c, fields.len() * 2)?;
    Ok((
        prepared,
        SourcePresentationBounds {
            definition: definition.ok_or(Error("CORRUPT_STORE"))?,
            recovery: None,
        },
    ))
}

fn prepare_append<'a>(
    c: &Connection,
    p: &'a OperationalProfile,
    body: &Value,
    seq: i64,
) -> Result<PreparedSourceAppend<'a>, Error> {
    prepare_append_body(c, p, AppendBody::Value(body), seq)
}

fn prepare_terminal_append<'a>(
    c: &Connection,
    p: &'a OperationalProfile,
    start: &Value,
    joined: &JoinedSource,
    seq: i64,
    authority: &recovery::Authority,
) -> Result<(PreparedSourceAppend<'a>, SourcePresentationBounds), Error> {
    // Only borrowed field handles and one generated sequence survive until
    // encoding. No terminal key/string/definition tree is cloned for persistence.
    read_operation::copy_string_length(c, sequence_string_length(seq))?;
    let sequence = Value::String(seq.to_string());
    let workflow_sequence = joined
        .workflow
        .as_ref()
        .map(|value| &value["committed_sequence"]);
    let [
        command,
        request,
        construction,
        workflow,
        workflow_seq,
        incarnation,
        _,
        profile,
    ] = terminal_fields(
        start,
        &joined.value["construction_sequence"],
        workflow_sequence,
    );
    let [owner, producer, recovery] = authority.terminal_fields();
    let fields = [
        command,
        request,
        construction,
        workflow,
        workflow_seq,
        incarnation,
        profile,
        ("definition_ref", &joined.value["definition_ref"]),
        ("committed_sequence", &sequence),
        owner,
        producer,
        recovery,
    ];
    let mut definition = None;
    let mut recovery = None;
    let prepared = prepare_append_body(
        c,
        p,
        AppendBody::ObjectParts(&fields, &mut |name, bytes, shape| match name {
            "definition_ref" => definition = Some((bytes, shape)),
            "recovery" => recovery = Some((bytes, shape)),
            _ => {}
        }),
        seq,
    )?;
    read_operation::step(c, fields.len() * 2)?;
    Ok((
        prepared,
        SourcePresentationBounds {
            definition: definition.ok_or(Error("CORRUPT_STORE"))?,
            recovery: Some(recovery.ok_or(Error("CORRUPT_STORE"))?),
        },
    ))
}

fn prepare_append_body<'a>(
    c: &Connection,
    p: &'a OperationalProfile,
    mut body: AppendBody<'_>,
    seq: i64,
) -> Result<PreparedSourceAppend<'a>, Error> {
    let operation = read_operation::Operation::begin(c, p, std::time::Instant::now())?;
    let result = (|| {
        let mut workspace = state(c)?;
        workspace["last_sequence"] = seq.to_string().into();
        // Only lengths are needed here. The existing logical admission walk
        // validates structure and charges scalar bytes without allocating and
        // immediately discarding either canonical encoding. Actual persistence
        // still uses the canonical writer after complete batch admission.
        let limits = write_limits(p)?;
        let body_bytes = match &mut body {
            AppendBody::Value(value) => {
                read_operation::admit_logical_with_limits(c, value, limits)?
            }
            #[cfg(test)]
            AppendBody::Object(fields) => read_operation::admit_logical_object(c, fields, limits)?,
            AppendBody::ObjectParts(fields, parts) => {
                read_operation::admit_logical_object_parts(c, fields, limits, *parts)?
            }
        };
        let workspace_bytes = read_operation::admit_logical_with_limits(c, &workspace, p.limits)?;
        if body_bytes
            .checked_mul(3)
            .and_then(|n| n.checked_add(workspace_bytes))
            .ok_or(Error("RESOURCE_LIMIT"))?
            > p.limit("transaction_batch_bytes")?
            || p.limit("transaction_batch_events")? < 1
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(PreparedSourceAppend {
            workspace,
            // Retain the encoding admitted above; no JSON candidate reference
            // needs to survive until the write or be encoded again for history.
            body: match body {
                AppendBody::Value(value) => identity::CanonicalValue::new(value, limits)?,
                #[cfg(test)]
                AppendBody::Object(fields) => {
                    identity::CanonicalValue::from_object(fields, limits)?
                }
                AppendBody::ObjectParts(fields, _) => {
                    identity::CanonicalValue::from_object(fields, limits)?
                }
            },
            profile: p,
            sequence: seq,
            members: Vec::new(),
        })
    })();
    operation.finish(c, result)
}

#[cfg(test)]
pub(super) fn append_preflight_for_test(
    c: &Connection,
    p: &OperationalProfile,
    body: &Value,
    seq: i64,
) -> Result<(), Error> {
    prepare_append(c, p, body, seq).map(drop)
}
impl Store<'_> {
    /// Only called by the native begin-workflow boundary after it observed a
    /// preparation RESOURCE_LIMIT. It is not a public arbitrary-error abort API.
    pub(super) fn reject_source_preparation(&mut self, command: &Value) -> Result<(), Error> {
        if command["arguments"]["reuse_eligible"] != true {
            return Ok(());
        }
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = (|| {
            self.artifact_owner()?;
            let reservations = {
                let mut query = self.connection.prepare("SELECT CAST(substr(CAST(entity_id AS BLOB),1,256) AS TEXT),length(CAST(entity_id AS BLOB)) FROM facts WHERE kind='SOURCE_COMMAND_INTENDED' AND json_extract(CAST(canonical_body AS TEXT),'$.children.workflow')=?1 LIMIT 2").map_err(db_error)?;
                query
                    .query_map(
                        [command["command_id"]
                            .as_str()
                            .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?],
                        |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                    )
                    .map_err(db_error)?
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(db_error)?
            };
            if reservations.is_empty() {
                return Ok(Value::Null);
            }
            if reservations.len() != 1 || !(1..=256).contains(&reservations[0].1) {
                return Err(Error("CORRUPT_STORE"));
            }
            let id = &reservations[0].0;
            verify_workflow_parent(&self.connection, self.profile, command, Some(&self.stamp))?;
            self.reject_source_before_workflow(id, SelectionRejection::PreparationLimit)
        })();
        operation.finish(&self.connection, result).map(|_| ())
    }

    pub fn reject_source_selection(&mut self, id: &str) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.reject_source_before_workflow(id, SelectionRejection::MissingTarget);
        operation.finish(&self.connection, result)
    }

    /// Re-derive a deterministic partition declaration failure at the original
    /// SOURCE cut. A caller cannot supply a rejection code or cleanup testimony.
    pub fn reject_source_partition_selection(&mut self, id: &str) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.reject_source_before_workflow(id, SelectionRejection::Partition);
        operation.finish(&self.connection, result)
    }

    fn reject_source_before_workflow(
        &mut self,
        id: &str,
        rejection: SelectionRejection,
    ) -> Result<Value, Error> {
        self.artifact_owner()?;
        #[cfg(test)]
        authorization_tests::mark_rejection_writer_phase(&self.connection, "owner");
        let start = initial(&self.connection, self.profile, id)?
            .ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
        #[cfg(test)]
        authorization_tests::mark_rejection_writer_phase(&self.connection, "initial");
        if start["incarnation"] != self.stamp.incarnation
            || start["owner_generation"].as_str()
                != Some(self.stamp.generation.to_string().as_str())
        {
            return Err(Error("STALE_OWNER"));
        }
        if let Some(prior) = outcome(&self.connection, self.profile, id)? {
            return if prior["source_status"] == "REJECTED" {
                Ok(prior)
            } else {
                Err(Error("SOURCE_ALREADY_COMPLETED"))
            };
        }
        #[cfg(test)]
        authorization_tests::mark_rejection_writer_phase(&self.connection, "prior_outcome");
        runtime_admissions::ensure_free(&self.connection, self.profile)?;
        #[cfg(test)]
        authorization_tests::mark_rejection_writer_phase(&self.connection, "runtime_admissions");
        file_outputs::ensure_free(&self.connection, self.profile)?;
        #[cfg(test)]
        authorization_tests::mark_rejection_writer_phase(&self.connection, "file_outputs");
        workflows::ensure_free(&self.connection, self.profile)?;
        #[cfg(test)]
        authorization_tests::mark_rejection_writer_phase(&self.connection, "workflows");
        launch::reject_unfinished(&self.connection, self.profile)?;
        #[cfg(test)]
        authorization_tests::mark_rejection_writer_phase(&self.connection, "unfinished_launches");
        admit_write(&self.root, &self.connection, self.profile)?;
        #[cfg(test)]
        authorization_tests::mark_rejection_writer_phase(&self.connection, "write_admission");
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let seq = state(&tx)?["last_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .and_then(|n| n.checked_add(1))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        #[cfg(test)]
        authorization_tests::mark_rejection_writer_phase(&tx, "transaction_stamp_and_sequence");
        let body = rejected_selection(&tx, self.profile, &start, seq, rejection)?;
        #[cfg(test)]
        authorization_tests::mark_rejection_writer_phase(&tx, "body_reservation_and_construction");
        append(
            &tx,
            self.profile,
            &self.stamp,
            id,
            "SOURCE_COMMAND_REJECTED",
            &body,
            seq,
        )?;
        #[cfg(test)]
        authorization_tests::mark_rejection_writer_phase(&tx, "append");
        let changed=tx.execute("UPDATE source_commands SET terminal_sequence=?2 WHERE command_id=?1 AND terminal_sequence IS NULL",params![id,seq]).map_err(db_error)?;
        if changed != 1 {
            return Err(Error("CORRUPT_STORE"));
        }
        read_operation::commit_handoff(&tx)?;
        #[cfg(test)]
        authorization_tests::mark_rejection_writer_phase(&tx, "source_projection_and_handoff");
        tx.commit().map_err(db_error)?;
        #[cfg(test)]
        authorization_tests::mark_rejection_writer_phase(&self.connection, "commit");
        Ok(body)
    }

    pub fn source_outcome(&self, command: &Value) -> Result<Option<Value>, Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.source_outcome_inner(command);
        operation.finish(&self.connection, result)
    }

    fn source_outcome_inner(&self, command: &Value) -> Result<Option<Value>, Error> {
        self.artifact_owner()?;
        validate(command, self.profile)?;
        let id = command["command_id"]
            .as_str()
            .ok_or(Error("INVALID_COMMAND_INTENT"))?;
        if let Some(start) = initial(&self.connection, self.profile, id)? {
            if start["command"] != *command {
                return Err(Error("INTENT_COLLISION"));
            }
            return outcome(&self.connection, self.profile, id)?
                .map(Some)
                .ok_or(Error("SOURCE_RECOVERY_REQUIRED"));
        }
        partition_domains::resolve(
            &self.connection,
            self.profile,
            &self.stamp,
            publication::cut(&self.connection)?,
            command,
        )?;
        partition_domains::source_assignments(
            &self.connection,
            self.profile,
            &self.stamp,
            publication::cut(&self.connection)?,
            command,
        )?;
        Ok(None)
    }
    pub fn begin_source_command(
        &mut self,
        command: &Value,
        children: &Value,
        source_id: &str,
        environment_id: &str,
    ) -> Result<(), Error> {
        let operation = read_operation::Operation::begin(
            &self.connection,
            self.profile,
            std::time::Instant::now(),
        )?;
        let result = self.begin_source_command_inner(command, children, source_id, environment_id);
        operation.finish(&self.connection, result)
    }

    fn begin_source_command_inner(
        &mut self,
        command: &Value,
        children: &Value,
        source_id: &str,
        environment_id: &str,
    ) -> Result<(), Error> {
        validate(command, self.profile)?;
        self.artifact_owner()?;
        if command["arguments"].get("plan_preparation").is_some() {
            saved_plans::require(&self.connection, self.profile)?;
        }
        admit_write(&self.root, &self.connection, self.profile)?;
        let owner_deadline = self
            .owner_started
            .checked_add(std::time::Duration::from_millis(
                u64::try_from(self.profile.limit("invocation_deadline_ms")?)
                    .map_err(|_| Error("RESOURCE_LIMIT"))?,
            ))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        partition_domains::resolve(
            &tx,
            self.profile,
            &self.stamp,
            publication::cut(&tx)?,
            command,
        )?;
        partition_domains::source_assignments(
            &tx,
            self.profile,
            &self.stamp,
            publication::cut(&tx)?,
            command,
        )?;
        ensure_free(&tx, self.profile)?;
        let id = command["command_id"]
            .as_str()
            .ok_or(Error("INVALID_COMMAND_INTENT"))?;
        let current = state(&tx)?;
        if command["workspace"] != current["workspace_id"]
            || command["expected_incarnation"] != self.stamp.incarnation
        {
            return Err(Error("STALE_OWNER"));
        }
        exact_fields(
            children
                .as_object()
                .ok_or(Error("INVALID_COMMAND_INTENT"))?,
            ROLES,
        )?;
        let mut ids = std::collections::BTreeSet::new();
        ids.insert(id);
        for role in ROLES {
            let child = children[role]
                .as_str()
                .ok_or(Error("INVALID_COMMAND_INTENT"))?;
            valid_intent(child)?;
            if !ids.insert(child) {
                return Err(Error("INTENT_COLLISION"));
            }
        }
        for name in ids {
            workflows::check_namespace(&tx, self.profile, name, None)?;
            let used:bool=tx.query_row("SELECT EXISTS(SELECT 1 FROM intents WHERE intent_id=?1) OR EXISTS(SELECT 1 FROM launches WHERE intent_id=?1) OR EXISTS(SELECT 1 FROM constructions WHERE intent_id=?1) OR EXISTS(SELECT 1 FROM source_capture_intents WHERE intent_id=?1) OR EXISTS(SELECT 1 FROM runtime_admissions WHERE command_id=?1) OR EXISTS(SELECT 1 FROM workflows WHERE command_id=?1) OR EXISTS(SELECT 1 FROM file_outputs WHERE intent_id=?1) OR EXISTS(SELECT 1 FROM source_commands WHERE command_id=?1)",[name],|r|r.get(0)).map_err(db_error)?;
            if used {
                return Err(Error("INTENT_COLLISION"));
            }
        }
        let digest = identity::blob_digest(&canonical(command, self.profile)?);
        let next = current["last_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .and_then(|n| n.checked_add(1))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let mut body = object!({"command":command,"request_digest":digest,"children":children,"source_id":source_id,"environment_id":environment_id,"profile_id":self.profile.profile_id,"incarnation":self.stamp.incarnation,"owner_generation":self.stamp.generation.to_string(),"committed_sequence":next.to_string()});
        if let Some(budget) = source_invocations::prepare(&tx, self.profile, command)? {
            body["invocation_budget"] = budget;
        }
        let prepared_append = prepare_append(&tx, self.profile, &body, next)?
            .with_members(source_invocations::members(&body, self.profile)?)?;
        let prepared_receipt = prepare_receipt(
            &tx,
            Intent {
                id,
                operation: "source_command",
                request_digest: &digest,
            },
            &self.stamp.incarnation,
            next,
            &body,
            self.profile,
        )?;
        #[cfg(test)]
        begin_preparation_probe(&tx)?;
        self._owner.verify(&self.root)?;
        if std::time::Instant::now() >= owner_deadline {
            return Err(Error("ARTIFACT_DEADLINE"));
        }
        // All native/namespace/encoding/quota checks precede this boundary.
        // The prepared DML tail is outside the read-proof meter; transaction
        // bytes/events and actual SQL/IO errors retain their separate meaning.
        read_operation::commit_handoff(&tx)?;
        prepared_append.write(&tx, &self.stamp, id, "SOURCE_COMMAND_INTENDED")?;
        prepared_receipt.write(&tx)?;
        tx.execute(
            "INSERT INTO source_commands VALUES(?1,?2,NULL)",
            params![id, next],
        )
        .map_err(db_error)?;
        tx.execute(
            "INSERT INTO source_construction_links VALUES(?1,?2,?3)",
            params![children["construction"].as_str(), id, next],
        )
        .map_err(db_error)?;
        tx.commit().map_err(db_error)
    }
    pub fn finish_source_command(&mut self, id: &str) -> Result<Value, Error> {
        let operation = read_operation::Operation::begin_at_root(
            &self.connection,
            self.profile,
            &self.root,
            std::time::Instant::now(),
        )?;
        let result = self.finish_source_command_inner(id);
        operation.finish(&self.connection, result)
    }

    fn finish_source_command_inner(&mut self, id: &str) -> Result<Value, Error> {
        self.artifact_owner()?;
        let start = initial(&self.connection, self.profile, id)?
            .ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
        if start["owner_generation"].as_str() != Some(self.stamp.generation.to_string().as_str())
            || start["incarnation"] != self.stamp.incarnation
        {
            return Err(Error("STALE_OWNER"));
        }
        if let Some(prior) = outcome(&self.connection, self.profile, id)? {
            return Ok(prior);
        }
        admit_write(&self.root, &self.connection, self.profile)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(db_error)?;
        if stamp(&tx)? != self.stamp {
            return Err(Error("STALE_OWNER"));
        }
        let seq = state(&tx)?["last_sequence"]
            .as_str()
            .and_then(|s| s.parse::<i64>().ok())
            .and_then(|n| n.checked_add(1))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        // Authenticate once under the fenced transaction, and admit the exact
        // public return before any durable terminal write. No post-commit read
        // or reconstruction may turn successful finalization into a late limit.
        let joined = joined_prepared(&tx, self.profile, &start)?;
        let (prepared, bounds) =
            prepare_ordinary_terminal_append(&tx, self.profile, &start, &joined, seq)?;
        #[cfg(test)]
        authorization_tests::mark_finish_assembly(1);
        // Persistence encoding admitted this exact definition reference. Move it
        // into the complete response and compose its retained bounds, without
        // copying a discarded terminal object or adding an absent recovery key.
        let result = assemble_outcome_with_bounds(
            &tx,
            self.profile,
            start,
            joined,
            seq,
            None,
            Some(bounds),
        )?
        .into_owned(&tx)?;
        #[cfg(test)]
        authorization_tests::mark_finish_assembly(2);
        read_operation::commit_handoff(&tx)?;
        prepared.write(&tx, &self.stamp, id, "SOURCE_COMMAND_COMPLETED")?;
        tx.execute(
            "UPDATE source_commands SET terminal_sequence=?2 WHERE command_id=?1",
            params![id, seq],
        )
        .map_err(db_error)?;
        tx.commit().map_err(db_error)?;
        Ok(result)
    }
}
impl Snapshot<'_> {
    /// Exact immutable terminal replay needs no writer generation. This grants
    /// no permission to resume an incomplete command or execute a new one.
    pub fn replay_source_command(&self, command: &Value) -> Result<Option<Value>, Error> {
        self._root.reject_historical_layout()?;
        if restore::is_restored(&self._root)? {
            return Err(Error("INACTIVE_WORKSPACE"));
        }
        let operation = self.read_operation()?;
        let result = (|| {
            self.summary_fields()?;
            validate(command, self.profile)?;
            let id = command["command_id"]
                .as_str()
                .ok_or(Error("INVALID_COMMAND_INTENT"))?;
            let Some(start) = initial(&self.connection, self.profile, id)? else {
                return Ok(None);
            };
            let birth = start["committed_sequence"]
                .as_str()
                .and_then(|n| n.parse::<i64>().ok())
                .ok_or(Error("CORRUPT_STORE"))?;
            if birth > self.cut {
                return Ok(None);
            }
            if start["command"] != *command {
                return Err(Error("INTENT_COLLISION"));
            }
            self.source_outcome_inner(id)
                .and_then(|value| value.map(Some).ok_or(Error("SOURCE_RECOVERY_REQUIRED")))
                .map_err(|error| {
                    if error == Error("SOURCE_COMMAND_INCOMPLETE") {
                        Error("SOURCE_RECOVERY_REQUIRED")
                    } else {
                        error
                    }
                })
        })();
        operation.finish(&self.connection, result)
    }

    pub fn source_outcome(&self, id: &str) -> Result<Option<Value>, Error> {
        let operation = self.read_operation()?;
        let result = self.source_outcome_inner(id);
        operation.finish(&self.connection, result)
    }

    /// Passive retained authoring context. Labels come from the captured manifest,
    /// never an ambient filename; this is geometry, not semantic attestation.
    pub fn source_locations(&self, id: &str) -> Result<Value, Error> {
        let operation = self.read_operation()?;
        let result = (|| {
            let outcome = self
                .source_outcome_inner(id)?
                .ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
            let start = initial(&self.connection, self.profile, id)?
                .ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?;
            let rejected = outcome["rejection_stage"] == "BUILDER_VALIDATION";
            let mut construction = if rejected {
                Value::Null
            } else {
                checked_construction(&self.connection, self.profile, &start)?
                    .into_owned(&self.connection)?
            };
            let header = self.summary_fields()?;
            let owner = OwnerStamp {
                incarnation: header["incarnation"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?
                    .to_owned(),
                generation: header["generation"]
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .ok_or(Error("CORRUPT_STORE"))?,
            };
            let (mapping, captures) = if rejected {
                builder_rejections::retained_origins(
                    &self.connection,
                    self.profile,
                    &start,
                    outcome["committed_sequence"]
                        .as_str()
                        .and_then(|s| s.parse().ok())
                        .ok_or(Error("CORRUPT_STORE"))?,
                    &outcome["diagnostic"],
                )?
            } else {
                let mapping = construction["source_map"].take();
                let captures = source_capture::map_sources(
                    &self.connection,
                    &self._root,
                    self.profile,
                    &owner,
                    self.cut,
                    &mapping,
                )?;
                (mapping, captures)
            };
            let mapping = &mapping;
            constructions::validate_map_members(
                &captures,
                &start["source_id"],
                mapping,
                self.profile,
            )?;
            let root = captures.first().ok_or(Error("SOURCE_BINDING_MISMATCH"))?;
            let manifest = flow_model::prepared_project::parse(
                std::str::from_utf8(root.bytes()).map_err(|_| Error("CORRUPT_SOURCE_BYTES"))?,
                self.profile.limits,
            )?;
            let include_root = manifest.is_none()
                || mapping["payload"]["entries"]
                    .as_array()
                    .ok_or(Error("INVALID_RECORD"))?
                    .iter()
                    .any(|entry| {
                        (rejected
                            || entry["semantic_pointer"]
                                .as_str()
                                .is_some_and(|pointer| pointer.starts_with("/tasks/")))
                            && entry["span"]["source_id"] == root.record()["record_id"]
                    });
            // Pre-admit a conservative escaped response bound before allocating
            // any output text/array. The prepared root stays retained, not echoed.
            let mut bound = canonical(mapping, self.profile)?
                .len()
                .checked_add(1024)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            for (index, capture) in captures.iter().enumerate() {
                bound = bound
                    .checked_add(canonical(capture.record(), self.profile)?.len())
                    .and_then(|n| n.checked_add(512))
                    .ok_or(Error("RESOURCE_LIMIT"))?;
                if index != 0 || include_root {
                    bound = bound
                        .checked_add(
                            capture
                                .bytes()
                                .len()
                                .checked_mul(6)
                                .ok_or(Error("RESOURCE_LIMIT"))?,
                        )
                        .ok_or(Error("RESOURCE_LIMIT"))?;
                }
            }
            if let Some(manifest) = &manifest {
                for module in manifest["modules"]
                    .as_array()
                    .ok_or(Error("INVALID_PREPARED_PROJECT"))?
                {
                    let name = module["name"]
                        .as_str()
                        .ok_or(Error("INVALID_PREPARED_MODULE"))?;
                    bound = bound
                        .checked_add(
                            name.len()
                                .checked_mul(6)
                                .and_then(|n| n.checked_add(64))
                                .ok_or(Error("RESOURCE_LIMIT"))?,
                        )
                        .ok_or(Error("RESOURCE_LIMIT"))?;
                }
            }
            if bound > self.profile.query_bytes {
                return Err(Error("RESOURCE_LIMIT"));
            }
            let mut sources = Vec::new();
            for (index, capture) in captures.iter().enumerate() {
                let mut paths = Vec::new();
                if let Some(manifest) = &manifest {
                    for module in manifest["modules"]
                        .as_array()
                        .ok_or(Error("INVALID_PREPARED_PROJECT"))?
                    {
                        if capture.record()["payload"]["language"] == "python"
                            && module["digest"] == capture.record()["payload"]["original_digest"]
                        {
                            let name = module["name"]
                                .as_str()
                                .ok_or(Error("INVALID_PREPARED_MODULE"))?;
                            paths.push(format!(
                                "{}{}",
                                name.replace('.', "/"),
                                if module["package"] == 1 {
                                    "/__init__.py"
                                } else {
                                    ".py"
                                }
                            ));
                        }
                    }
                }
                if capture.record()["payload"]["language"] == "yaml" {
                    // Membership above independently rederives this snapshot from
                    // the retained prepared resource. This is a prepared label,
                    // not a claim about the caller's original local filename.
                    paths.push(flow_model::prepared_project::YAML_SOURCE_PATH.to_owned());
                }
                let text = if index == 0 && !include_root {
                    None
                } else {
                    Some(
                        std::str::from_utf8(capture.bytes())
                            .map_err(|_| Error("CORRUPT_SOURCE_BYTES"))?,
                    )
                };
                sources.push(
                    object!({"snapshot":capture.record(),"module_paths":paths,"source_utf8":text}),
                );
            }
            let report = if rejected {
                object!({"root_source_snapshot_id":start["source_id"],"diagnostic":outcome["diagnostic"],"sources":sources,"retained_bytes_verified":true,"semantic_mapping_verified":false})
            } else {
                object!({"root_source_snapshot_id":start["source_id"],"definition_id":construction["definition"]["record_id"],"source_map":mapping,"sources":sources,"retained_bytes_verified":true,"semantic_mapping_verified":false})
            };
            read_operation::response(self.profile, &report)?;
            Ok(report)
        })();
        operation.finish(&self.connection, result)
    }

    fn source_outcome_inner(&self, id: &str) -> Result<Option<Value>, Error> {
        self.summary_fields()?;
        let value = outcome(&self.connection, self.profile, id)?;
        if value.is_none()
            && let Some(start) = initial(&self.connection, self.profile, id)?
            && start["committed_sequence"]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .is_some_and(|n| n <= self.cut)
        {
            return Err(Error("SOURCE_COMMAND_INCOMPLETE"));
        }
        if value.as_ref().is_some_and(|v| {
            v["committed_sequence"]
                .as_str()
                .and_then(|s| s.parse::<i64>().ok())
                .is_none_or(|n| n > self.cut)
        }) {
            return Ok(None);
        }
        if let Some(value) = &value
            && canonical(value, self.profile)?.len() > self.profile.query_bytes
        {
            return Err(Error("RESOURCE_LIMIT"));
        }
        Ok(value)
    }
}

#[cfg(test)]
#[path = "source_authorization_tests.rs"]
mod authorization_tests;

#[cfg(test)]
mod logical_shape_tests {
    use super::*;

    #[test]
    fn definition_reference_copy_reservation_counts_real_fields_before_copying() {
        let c = Connection::open_in_memory().unwrap();
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        let start = object!({"children":{"construction":"construction"},"source_id":"source","environment_id":"environment",
            "command":{"workspace":"workspace"},"incarnation":"incarnation"});
        let construction =
            object!({"request_digest":"digest","definition":{"record_id":"definition"}});
        let operation =
            read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
        let before = read_operation::remaining_work(&c);
        let expected = definition_ref(&c, &start, &construction, &p).unwrap();
        let required = before - read_operation::remaining_work(&c);
        let one_copy = expected
            .as_object()
            .unwrap()
            .iter()
            .map(|(key, value)| key.len() + value.as_str().unwrap().len() + 1)
            .sum::<usize>()
            + 1;
        assert_eq!(required, one_copy);
        operation.finish(&c, Ok(())).unwrap();
        for remaining in [required, required - 1, 0] {
            let operation =
                read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
            let available = read_operation::remaining_work(&c);
            read_operation::step(&c, available - remaining).unwrap();
            let result = definition_ref(&c, &start, &construction, &p);
            if remaining == required {
                assert_eq!(result.unwrap(), expected);
                operation.finish(&c, Ok(())).unwrap();
            } else {
                assert_eq!(result, Err(Error("RESOURCE_LIMIT")));
                assert_eq!(operation.finish(&c, Ok(())), Err(Error("RESOURCE_LIMIT")));
            }
        }
    }

    #[test]
    fn assembled_source_bounds_match_full_tree_with_null_or_nested_workflow() {
        let c = Connection::open_in_memory().unwrap();
        let p = flow_model::profile::parse(
            include_bytes!("../../../profiles/candidates/builder-linux.json"),
            true,
        )
        .unwrap();
        for workflow in [
            Value::Null,
            object!({"tasks":{"é":{"outputs":[1,null,"\\\n"]}}}),
        ] {
            for surviving in [false, true] {
                let operation =
                    read_operation::Operation::begin(&c, &p, std::time::Instant::now()).unwrap();
                let (workflow_bytes, workflow_shape) =
                    read_operation::admit_logical_bounds(&c, &workflow).unwrap();
                let start = object!({"command":{"operation":"compile_source","command_id":"command:r128:11111111111111111111111111111111","arguments":{"text":"\"é\\\n".repeat(10)}},"request_digest":"verified","children":{"workflow":"command:r128:22222222222222222222222222222222"}});
                let command_bytes = canonical(&start["command"], &p).unwrap().len();
                let start_bytes = canonical(&start, &p).unwrap().len();
                let start = read_operation::ReadValue::with_size_bound(start, start_bytes)
                    .with_source_command_size(command_bytes)
                    .unwrap();
                let pointer = start["command"]["arguments"]["text"]
                    .as_str()
                    .unwrap()
                    .as_ptr();
                let reader = surviving.then(|| start.clone());
                let data = object!({"definition_ref":{"id":"é"},"workflow":null,
                "task_contracts":{},"contract_validation":{"status":"DECLARED"},
                "configuration_resolutions":[{"value":true}],"task_failures":{"name":"failure"},
                "partition_time_axis":{"name":"hour"}});
                let joined = JoinedSource {
                    value: data,
                    workflow: (!workflow.is_null()).then(|| {
                        read_operation::ReadValue::with_logical_shape(
                            workflow.clone(),
                            workflow_bytes,
                            workflow_shape,
                        )
                    }),
                    workflow_bytes,
                    workflow_shape,
                };
                let assembled = assemble_outcome(&c, &p, start, joined, 17).unwrap();
                let full = read_operation::admit_logical_bounds(&c, &assembled).unwrap();
                assert_eq!(
                    (
                        assembled.encoded_bytes().unwrap(),
                        assembled.logical_shape().unwrap()
                    ),
                    full
                );
                assert_eq!(assembled["workflow"], workflow);
                let returned = assembled["command"]["arguments"]["text"]
                    .as_str()
                    .unwrap()
                    .as_ptr();
                if let Some(reader) = reader {
                    assert_ne!(pointer, returned);
                    assert_eq!(reader["command"], assembled["command"]);
                } else {
                    assert_eq!(pointer, returned);
                }
                assert_eq!(
                    full.0,
                    identity::canonical(&assembled, p.limits).unwrap().len()
                );
                operation.finish(&c, Ok(())).unwrap();
            }
        }
    }
}
