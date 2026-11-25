//! Finite builtin-output DAG planning/frontier semantics. No clock, I/O or authority.
use crate::{
    Error, control::ControlRule, definition, identity, plan, profile::OperationalProfile,
    task_context, task_output, value,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
#[path = "workflow_completion.rs"]
pub(crate) mod completion;
#[path = "workflow_plan.rs"]
mod planning;
use planning::{OutputUnit, SelectionReason};
pub use planning::{PlanUnit, UnitResolution};
#[path = "workflow_input_windows.rs"]
pub mod input_windows;
#[cfg(test)]
#[path = "workflow_partition_tests.rs"]
mod partition_tests;
#[path = "workflow_partitions.rs"]
pub mod partitions;
#[path = "workflow_predecessors.rs"]
pub mod predecessors;
#[path = "workflow_request_read.rs"]
mod request_read;
pub use request_read::read_request_canonical;

pub fn validate_request(command: &Value, profile: &OperationalProfile) -> Result<(), Error> {
    let mut remaining = profile.limit("parser_work")?;
    validate_request_with_meter(command, profile, None, &mut |amount| {
        remaining = remaining
            .checked_sub(amount)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    })
}

fn validate_request_with_meter(
    command: &Value,
    profile: &OperationalProfile,
    parsed_assignments: Option<&partitions::TaskPartitionAssignments>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    validate_request_composed(command, profile, parsed_assignments, charge, false)
}

fn validate_request_composed(
    command: &Value,
    profile: &OperationalProfile,
    parsed_assignments: Option<&partitions::TaskPartitionAssignments>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
    composed: bool,
) -> Result<(), Error> {
    // Admit the original target-inclusive request before cloning a compatibility
    // view for the ordinary task-intent grammar.
    let bytes = if composed {
        identity::canonical_with_meter(command, profile.limits, charge)?
    } else {
        identity::canonical(command, profile.limits)?
    };
    if command["operation"] != "run_workflow" {
        return Err(Error("INVALID_WORKFLOW_REQUEST"));
    }
    let mut fields = vec!["construction_id", "construction_request_digest"];
    if let Some(binding) = command["arguments"].get("saved_plan") {
        if binding != "EXPLICIT_APPLY_V1" {
            return Err(Error("INVALID_WORKFLOW_REQUEST"));
        }
        fields.push("saved_plan");
    }
    if let Some(policy) = command["arguments"].get("invocation_policy") {
        fields.push("invocation_policy");
        charge(bytes.len())?;
        crate::invocation_budget::InvocationPolicy::parse(policy, profile)?;
    }
    if let Some(scope) = command["arguments"].get("resource_scope") {
        fields.push("resource_scope");
        charge(bytes.len())?;
        crate::cleanup::ResourceScopeDeclaration::parse(scope, profile.limits)?;
    }
    if let Some(reuse) = command["arguments"].get("reuse_eligible") {
        if reuse != true {
            return Err(Error("INVALID_WORKFLOW_REQUEST"));
        }
        fields.push("reuse_eligible");
    }
    if let Some(targets) = command["arguments"].get("targets") {
        fields.push("targets");
        charge(bytes.len().checked_mul(2).ok_or(Error("RESOURCE_LIMIT"))?)?;
        crate::workflow_selection::Targets::parse_with_meter(targets, profile.limits, charge)?;
    }
    if let Some(partition) = command["arguments"].get("partition") {
        fields.push("partition");
        crate::partition::PartitionSelection::parse(partition, profile.limits)?;
    }
    if let Some(assignments) = command["arguments"].get("task_partitions") {
        fields.push("task_partitions");
        if let Some(parsed) = parsed_assignments {
            parsed.validate_wire(assignments, charge)?;
        } else {
            partitions::TaskPartitionAssignments::validate_unbound(
                assignments,
                profile.limits,
                charge,
            )?;
        }
    }
    value::exact_fields(
        command["arguments"]
            .as_object()
            .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?,
        &fields,
    )?;
    if composed {
        identity::admit_value_copy(command, charge)?;
        charge(128)?;
    }
    let mut selected = command.clone();
    selected["arguments"]
        .as_object_mut()
        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?
        .remove("saved_plan");
    selected["arguments"]
        .as_object_mut()
        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?
        .remove("invocation_policy");
    selected["arguments"]
        .as_object_mut()
        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?
        .remove("resource_scope");
    selected["arguments"]
        .as_object_mut()
        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?
        .remove("reuse_eligible");
    selected["arguments"]
        .as_object_mut()
        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?
        .remove("targets");
    selected["operation"] = "run".into();
    selected["arguments"]
        .as_object_mut()
        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?
        .remove("task_partitions");
    selected["arguments"]["task_path"] = "workflow".into();
    if selected["arguments"].get("partition").is_some() {
        selected["arguments"]["workflow_id"] = command["command_id"].clone();
    }
    if composed {
        task_context::validate_run_intent_with_meter(&selected, profile.limits, charge)
    } else {
        task_context::validate_run_intent(&selected, profile.limits)
    }
}
pub fn validate_definition(record: &Value, profile: &OperationalProfile) -> Result<(), Error> {
    admit_definition_graph(record, profile, &mut |_| Ok(())).map(|_| ())
}

pub(crate) fn admit_definition_graph<'a>(
    record: &'a Value,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<definition::AdmittedGraph<'a>, Error> {
    let graph = definition::admit_graph_with_meter(record, profile, charge)?;
    let tasks = record["payload"]["tasks"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?;
    if tasks.is_empty() {
        return Err(Error("EMPTY_WORKFLOW"));
    }
    for task in tasks {
        charge(1)?;
        validate_supported_task(
            task,
            profile,
            record["payload"].get("blueprint_provenance").is_some(),
        )?;
    }
    Ok(graph)
}

/// Complete candidate validation uses the same supported-task predicates as an
/// ordinary workflow. Structural/aggregate checks precede this shared boundary.
pub(crate) fn validate_task_candidate(
    task: &Value,
    profile: &OperationalProfile,
) -> Result<(), Error> {
    definition::validate_type(task, "TaskDef", profile.limits)?;
    let data_limits = crate::Limits {
        bytes: profile
            .limits
            .bytes
            .min(profile.limit("inline_value_bytes")?),
        ..profile.limits
    };
    crate::value::validate(&task["configuration"], data_limits)?;
    for binding in task["bindings"]
        .as_object()
        .ok_or(Error("INVALID_RECORD"))?
        .values()
    {
        if binding["kind"] == "literal" {
            crate::value::validate(&binding["value"], data_limits)?;
        }
    }
    validate_supported_task(task, profile, false)
}

/// The executable terminal-handler subset. Pure control evaluation deliberately
/// supports more rules; accepting a predicate is not execution authorization.
fn workflow_control_rule(name: &str) -> Result<ControlRule, Error> {
    let profile = if name == ControlRule::AllDoneMinOneSuccess.as_str()
        || name == ControlRule::OneFailed.as_str()
        || name == ControlRule::OneDone.as_str()
    {
        crate::control::ControlProfile::CommonV2
    } else {
        crate::control::ControlProfile::BaselineV1
    };
    ControlRule::parse_for_profile(name, profile)
}

pub(crate) fn supported_control_rule(task: &Value) -> Result<ControlRule, Error> {
    let rule = workflow_control_rule(
        task["control_rule"]
            .as_str()
            .ok_or(Error("INVALID_CONTROL_RULE"))?,
    )?;
    if !matches!(
        rule,
        ControlRule::AllSuccess
            | ControlRule::AllFailed
            | ControlRule::AllDone
            | ControlRule::AllDoneMinOneSuccess
            | ControlRule::OneFailed
            | ControlRule::OneSuccess
            | ControlRule::OneDone
            | ControlRule::NoneFailedMinOneSuccess
    ) {
        return Err(Error("UNSUPPORTED_WORKFLOW_CONTRACT"));
    }
    Ok(rule)
}

fn validate_supported_task(
    task: &Value,
    profile: &OperationalProfile,
    blueprint: bool,
) -> Result<(), Error> {
    supported_control_rule(task)?;
    crate::workflow_branches::selector(task)?;
    if !task_context::uses_sdk(&task_context::callable(task)?)
        || !matches!(
            task["dependency_contract"]["mode"].as_str(),
            Some("OPAQUE_NONCACHEABLE" | "DECLARED_TRUSTED")
        )
        || if task["implementation"]["kind"] == "provider_operation" {
            !matches!(
                task["effect_contract"]["kind"].as_str(),
                Some("OBSERVATION" | "MANAGED")
            )
        } else {
            !matches!(
                task["effect_contract"]["kind"].as_str(),
                Some("OPAQUE" | "PURE")
            )
        }
        || (!blueprint && task["required_validator_ids"] != json!([]))
        || task["resources"]["external"] != json!({})
    {
        return Err(Error("UNSUPPORTED_WORKFLOW_CONTRACT"));
    }
    for key in [
        "mapping_id",
        "partition_policy_id",
        "continuation_contract_id",
    ] {
        if !task[key].is_null() {
            return Err(Error("UNSUPPORTED_WORKFLOW_CONTRACT"));
        }
    }
    for binding in task["bindings"]
        .as_object()
        .ok_or(Error("INVALID_RECORD"))?
        .values()
    {
        if ![
            Some("literal"),
            Some("output"),
            Some("collection"),
            Some("parameter"),
            Some("context"),
            Some("secret"),
        ]
        .contains(&binding["kind"].as_str())
        {
            return Err(Error("UNSUPPORTED_WORKFLOW_CONTRACT"));
        }
    }
    task_output::validate_runtime_contract(&task["outputs"])?;
    task_output::file_limit(&task["outputs"], &task["resources"])?;
    task_context::check_resources(&task["resources"], profile)?;
    Ok(())
}
pub fn records(
    command: &Value,
    outcome: &Value,
    baseline: &str,
    run: &str,
    generation: &str,
    profile: &OperationalProfile,
) -> Result<Value, Error> {
    records_with_meter(
        command,
        outcome,
        baseline,
        run,
        generation,
        profile,
        &mut |_| Ok(()),
    )
}

pub fn records_with_meter(
    command: &Value,
    outcome: &Value,
    baseline: &str,
    run: &str,
    generation: &str,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Value, Error> {
    records_with_resolution(
        command,
        outcome,
        baseline,
        run,
        generation,
        profile,
        charge,
        &mut |_, _| Ok(UnitResolution::execute()),
    )
}

/// Passive compatibility emission hook. The callback may amend the serialized
/// unit before final Plan validation. Native decisions use records_with_resolution;
/// this raw hook grants no reuse, selection, or execution authority.
#[allow(clippy::too_many_arguments)]
pub fn records_with_unit_resolution(
    command: &Value,
    outcome: &Value,
    baseline: &str,
    run: &str,
    generation: &str,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
    resolve: &mut impl FnMut(
        &mut Value,
        &mut dyn FnMut(usize) -> Result<(), Error>,
    ) -> Result<(), Error>,
) -> Result<Value, Error> {
    records_inner(
        command,
        outcome,
        baseline,
        run,
        generation,
        profile,
        charge,
        None,
        &mut |unit, charge| {
            let mut value = unit.wire(UnitResolution::execute())?;
            resolve(&mut value, charge)?;
            Ok(value)
        },
    )
    .map(|(records, _)| records)
}

/// Resolve admitted planning meanings, then serialize once into the final Plan.
/// No producer proof or execution permission is supplied by this constructor.
#[allow(clippy::too_many_arguments)]
pub fn records_with_resolution<'r>(
    command: &Value,
    outcome: &Value,
    baseline: &str,
    run: &str,
    generation: &str,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
    resolve: &mut impl FnMut(
        &PlanUnit<'_>,
        &mut dyn FnMut(usize) -> Result<(), Error>,
    ) -> Result<UnitResolution<'r>, Error>,
) -> Result<Value, Error> {
    records_with_assignments_and_resolution(
        command, outcome, baseline, run, generation, profile, charge, None, resolve,
    )
}

/// Plan with the caller's authenticated original-cut task assignments. Parsing
/// these portable meanings alone supplies no membership or execution authority.
/// Native request admission must separately authenticate these assignments.
#[allow(clippy::too_many_arguments)]
pub fn records_with_assignments_and_resolution<'r>(
    command: &Value,
    outcome: &Value,
    baseline: &str,
    run: &str,
    generation: &str,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
    assignments: Option<&partitions::TaskPartitionAssignments>,
    resolve: &mut impl FnMut(
        &PlanUnit<'_>,
        &mut dyn FnMut(usize) -> Result<(), Error>,
    ) -> Result<UnitResolution<'r>, Error>,
) -> Result<Value, Error> {
    records_and_selection_with_assignments(
        command,
        outcome,
        baseline,
        run,
        generation,
        profile,
        charge,
        assignments,
        resolve,
    )
    .map(|(records, _)| records)
}

/// Return the exact selected task paths used to construct these records, without
/// resolving the same graph twice. The set borrows the supplied Definition; it
/// grants no producer, membership, reuse or execution authority. Existing record-
/// only constructors discard this set after the same validation and emission.
#[allow(clippy::too_many_arguments)]
pub fn records_and_selection_with_assignments<'d, 'r>(
    command: &Value,
    outcome: &'d Value,
    baseline: &str,
    run: &str,
    generation: &str,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
    assignments: Option<&partitions::TaskPartitionAssignments>,
    resolve: &mut impl FnMut(
        &PlanUnit<'_>,
        &mut dyn FnMut(usize) -> Result<(), Error>,
    ) -> Result<UnitResolution<'r>, Error>,
) -> Result<(Value, BTreeSet<&'d str>), Error> {
    records_inner(
        command,
        outcome,
        baseline,
        run,
        generation,
        profile,
        charge,
        assignments,
        &mut |unit, charge| unit.wire(resolve(unit, charge)?),
    )
}

#[allow(clippy::too_many_arguments)]
fn records_inner<'d>(
    command: &Value,
    outcome: &'d Value,
    baseline: &str,
    run: &str,
    generation: &str,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
    task_partitions: Option<&partitions::TaskPartitionAssignments>,
    emit: &mut impl FnMut(
        &PlanUnit<'_>,
        &mut dyn FnMut(usize) -> Result<(), Error>,
    ) -> Result<Value, Error>,
) -> Result<(Value, BTreeSet<&'d str>), Error> {
    records_inner_composed(
        command,
        outcome,
        baseline,
        run,
        generation,
        profile,
        charge,
        task_partitions,
        emit,
        false,
    )
}

/// Ordinary archive reconstruction through the common planner. Native callers
/// retain their existing units; this entry admits the nested portable work too.
#[allow(clippy::too_many_arguments)]
pub(crate) fn records_for_archive<'d>(
    command: &Value,
    outcome: &'d Value,
    baseline: &str,
    run: &str,
    generation: &str,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(Value, BTreeSet<&'d str>), Error> {
    records_inner_composed(
        command,
        outcome,
        baseline,
        run,
        generation,
        profile,
        charge,
        None,
        &mut |unit, _| unit.wire(UnitResolution::execute()),
        true,
    )
}

#[allow(clippy::too_many_arguments)]
fn records_inner_composed<'d>(
    command: &Value,
    outcome: &'d Value,
    baseline: &str,
    run: &str,
    generation: &str,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
    task_partitions: Option<&partitions::TaskPartitionAssignments>,
    emit: &mut impl FnMut(
        &PlanUnit<'_>,
        &mut dyn FnMut(usize) -> Result<(), Error>,
    ) -> Result<Value, Error>,
    composed: bool,
) -> Result<(Value, BTreeSet<&'d str>), Error> {
    let mut remaining = profile.limit("parser_work")?;
    let mut spend = |amount| {
        remaining = remaining
            .checked_sub(amount)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        charge(amount)
    };
    validate_request_composed(command, profile, task_partitions, &mut spend, composed)?;
    if composed {
        definition::admit_archive_graph(&outcome["definition"], profile, &mut spend)?;
        for task in outcome["definition"]["payload"]["tasks"]
            .as_array()
            .ok_or(Error("INVALID_RECORD"))?
        {
            spend(256)?;
            identity::admit_value_copy(&task["implementation"], &mut spend)?;
            for value in task["implementation"]
                .as_object()
                .ok_or(Error("INVALID_RECORD"))?
                .values()
            {
                if let Some(text) = value.as_str() {
                    spend(text.len().checked_mul(2).ok_or(Error("RESOURCE_LIMIT"))?)?;
                }
            }
            spend(
                task["bindings"]
                    .as_object()
                    .ok_or(Error("INVALID_RECORD"))?
                    .len(),
            )?;
            let ports = task["outputs"].as_array().ok_or(Error("INVALID_RECORD"))?;
            for port in ports {
                spend(
                    (port["name"].as_str().map(str::len).unwrap_or(0) + 32)
                        .checked_mul(4 * (ports.len() + 1))
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
            }
            validate_supported_task(task, profile, false)?;
        }
    } else {
        validate_definition(&outcome["definition"], profile)?;
    }
    let paths = selected_paths_with_meter(command, &outcome["definition"], profile, &mut spend)?;
    let requested = command["arguments"]
        .get("targets")
        .map(|raw| {
            crate::workflow_selection::Targets::parse_with_meter(raw, profile.limits, &mut spend)?
                .index(&mut spend)
        })
        .transpose()?;
    if !identity::is_event_id("run", run) {
        return Err(Error("INVALID_WORKFLOW_RUN"));
    }
    if composed {
        spend(
            2048usize
                .checked_add(baseline.len())
                .and_then(|n| n.checked_add(generation.len()))
                .ok_or(Error("RESOURCE_LIMIT"))?,
        )?;
    }
    let mut policy_payload = json!({"kind":"WORKFLOW_OWNER_V1","workspace_id":command["workspace"],"incarnation":command["expected_incarnation"],
        "owner_generation":generation,"profile_id":profile.profile_id,"baseline_acceptance_event":baseline,"resume":"FORBIDDEN_AFTER_OWNER_CHANGE",
        "task_deadline_ms":profile.limit("task_deadline_ms")?.to_string(),"invocation_deadline_ms":profile.limit("invocation_deadline_ms")?.to_string()});
    if let Some(policy) = command["arguments"].get("invocation_policy")
        && crate::invocation_budget::InvocationPolicy::parse(policy, profile)?.permits_recovery()
    {
        policy_payload["kind"] = "WORKFLOW_INVOCATION_SEGMENTS_V1".into();
        policy_payload["resume"] = "EXPLICIT_QUIESCENT_SEGMENT_AUTHORITY:1".into();
        policy_payload["invocation_policy"] = policy.clone();
    }
    if command["arguments"].get("reuse_eligible").is_some() {
        policy_payload["request_id"] = command["command_id"].clone();
    }
    let expiry_id = if composed {
        identity::content_id_with_meter("policy", &policy_payload, profile.limits, &mut spend)?
    } else {
        identity::content_id("policy", &policy_payload, profile.limits)?
    };
    if composed {
        identity::admit_value_copy(&policy_payload, &mut spend)?;
    }
    let expiry = json!({"schema_version":1,"record_type":"policy","record_id":expiry_id,"payload":policy_payload});
    // Review readiness is not an execution lease. The ordinary expiry policy
    // above still binds the current owner and is checked at task permission.
    let readiness = if command["arguments"].get("saved_plan").is_some() {
        let payload = json!({"kind":"SAVED_WORKFLOW_READINESS_V1",
            "request_digest":identity::blob_digest(&identity::canonical_with_meter(command, profile.limits, &mut spend)?),
            "workspace_id":command["workspace"],"incarnation":command["expected_incarnation"],
            "profile_id":profile.profile_id,"baseline_acceptance_event":baseline,
            "execution_authority":"FRESH_NATIVE_ADMISSION_REQUIRED"});
        Some(json!({"schema_version":1,"record_type":"policy",
            "record_id":identity::content_id_with_meter("policy", &payload, profile.limits, &mut spend)?,
            "payload":payload}))
    } else {
        None
    };
    let partition_key = command["arguments"]
        .get("partition")
        .map(|raw| {
            crate::partition::PartitionSelection::parse(raw, profile.limits)
                .map(|selection| selection.unit_key())
        })
        .transpose()?;
    // Keep per-task coordinates in the common planner rather than adding a
    // partition-specific scheduler or graph path. Native callers supply the
    // original-cut proven map; portable callers still validate every path.
    let parsed_assignments = if task_partitions.is_none() {
        command["arguments"]
            .get("task_partitions")
            .map(|raw| {
                partitions::TaskPartitionAssignments::parse(
                    raw,
                    outcome["definition"]["payload"]["tasks"]
                        .as_array()
                        .ok_or(Error("INVALID_RECORD"))?,
                    profile.limits,
                    &mut spend,
                )
            })
            .transpose()?
    } else {
        None
    };
    let task_partitions = task_partitions.or(parsed_assignments.as_ref());
    let mut assigned_keys = BTreeMap::new();
    if let Some(assignments) = task_partitions {
        for (path, selection) in assignments.assigned() {
            let comparisons = path
                .len()
                .checked_mul(assigned_keys.len())
                .ok_or(Error("RESOURCE_LIMIT"))?;
            spend(
                selection
                    .space_revision_id()
                    .len()
                    .checked_add(selection.time_axis_binding_id().map(str::len).unwrap_or(0))
                    .and_then(|n| n.checked_add(256))
                    .and_then(|n| n.checked_add(comparisons))
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
            assigned_keys.insert(path, selection.unit_key());
        }
    }
    let names: BTreeMap<&str, Vec<OutputUnit<'_>>> = outcome["definition"]["payload"]["tasks"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
        .iter()
        .filter(|task| {
            task["path"]
                .as_str()
                .is_some_and(|path| paths.contains(path))
        })
        .map(|task| {
            let path = task["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
            let partition_key = if assigned_keys.is_empty() {
                partition_key.as_deref()
            } else {
                spend(
                    path.len()
                        .checked_mul(assigned_keys.len())
                        .and_then(|n| n.checked_add(1))
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                assigned_keys
                    .get(path)
                    .map(String::as_str)
                    .or(partition_key.as_deref())
            };
            let ports = task["outputs"].as_array().ok_or(Error("INVALID_RECORD"))?;
            if composed || requested.is_some() {
                spend(
                    (path.len() + partition_key.map(str::len).unwrap_or(0) + 128)
                        .checked_mul(ports.len().max(1))
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
            }
            let mut units = Vec::new();
            for port in ports {
                let name = port["name"].as_str().ok_or(Error("INVALID_RECORD"))?;
                if composed || requested.is_some() {
                    spend(name.len() * 4 + 128)?;
                }
                units.push(OutputUnit {
                    task_path: path,
                    output_name: Some(name),
                    partition_key,
                });
            }
            units.sort_by_key(|unit| unit.output_name);
            if units.is_empty() {
                units.push(OutputUnit {
                    task_path: path,
                    output_name: None,
                    partition_key,
                });
            }
            Ok((path, units))
        })
        .collect::<Result<_, Error>>()?;
    let mut selected = Vec::new();
    let mut units = Vec::new();
    let mut incoming: BTreeMap<&str, Vec<(&str, completion::Dependency<'_>)>> = BTreeMap::new();
    for edge in outcome["definition"]["payload"]["edges"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        let child = edge["to_task"].as_str().ok_or(Error("INVALID_RECORD"))?;
        if composed || requested.is_some() {
            spend(
                (child.len() + 32)
                    .checked_mul(2 + paths.len().max(1).ilog2() as usize)
                    .ok_or(Error("RESOURCE_LIMIT"))?,
            )?;
        }
        if paths.contains(child) {
            let parent = edge["from_task"].as_str().ok_or(Error("INVALID_RECORD"))?;
            incoming
                .entry(child)
                .or_default()
                .push((parent, completion::Dependency::parse(edge)?));
        }
    }
    for task in outcome["definition"]["payload"]["tasks"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?
    {
        let path = task["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
        if !paths.contains(path) {
            continue;
        }
        let mut dependencies = std::collections::BTreeMap::new();
        for &(parent, dependency) in incoming.get(path).into_iter().flatten() {
            if composed || requested.is_some() {
                spend(32)?;
            }
            for unit in names.get(parent).ok_or(Error("INVALID_RECORD"))? {
                crate::frontier_observer::count!("plan_parent_ports");
                let port = match dependency {
                    completion::Dependency::Data(name) => Some(name),
                    completion::Dependency::Control => None,
                };
                if composed || requested.is_some() {
                    spend(
                        unit.output_name.map(str::len).unwrap_or(0)
                            + port.map(str::len).unwrap_or(0)
                            + 16,
                    )?;
                }
                if matches!(dependency, completion::Dependency::Control) || unit.output_name == port
                {
                    if composed || requested.is_some() {
                        spend(unit.copy_work()?)?;
                    }
                    dependencies.insert((parent, unit.output_name), *unit);
                    crate::frontier_observer::count!("plan_dependency_insert_attempts");
                }
            }
        }
        let dependency_work = dependencies.values().try_fold(0usize, |sum, unit| {
            sum.checked_add(unit.copy_work()?)
                .ok_or(Error("RESOURCE_LIMIT"))
        })?;
        if composed || requested.is_some() {
            spend(dependency_work)?;
        }
        let dependency_units = dependencies.values().copied().collect::<Vec<_>>();
        crate::frontier_observer::count!("plan_distinct_dependencies", dependency_units.len());
        for current in names.get(path).ok_or(Error("INVALID_RECORD"))? {
            if composed && requested.is_none() {
                spend(
                    current
                        .copy_work()?
                        .checked_mul(4)
                        .and_then(|n| {
                            dependency_work
                                .checked_mul(2)
                                .and_then(|d| n.checked_add(d))
                        })
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
            }
            let (explicit, root, port_goal) = if let Some(targets) = &requested {
                spend(
                    current
                        .copy_work()?
                        .checked_mul(4)
                        .and_then(|n| {
                            dependency_work
                                .checked_mul(2)
                                .and_then(|d| n.checked_add(d))
                        })
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
                targets.classify(path, current.output_name, &mut spend)?
            } else {
                (true, true, false)
            };
            if explicit {
                selected.push(current.wire());
            }
            let reason = if requested.is_none() {
                SelectionReason::Workflow
            } else if explicit {
                SelectionReason::Target
            } else if root {
                SelectionReason::Footprint
            } else {
                SelectionReason::Ancestor
            };
            let unit = PlanUnit {
                unit: *current,
                dependencies: &dependency_units,
                reason,
                port_goal,
            };
            units.push(emit(&unit, &mut spend)?);
            crate::frontier_observer::count!("plan_units");
        }
    }
    if composed || requested.is_some() {
        spend(2048)?;
    }
    if composed {
        for unit in selected.iter().chain(&units) {
            identity::admit_value_copy(unit, &mut spend)?;
        }
        for value in [
            &outcome["source_map"]["record_id"],
            &outcome["bindings"]["environment_id"],
            &outcome["definition"]["record_id"],
        ] {
            identity::admit_value_copy(value, &mut spend)?;
        }
    }
    let payload = json!({"workspace_id":command["workspace"],"incarnation":command["expected_incarnation"],"definition_id":outcome["definition"]["record_id"],
        "source_map_id":outcome["source_map"]["record_id"],"environment_id":outcome["bindings"]["environment_id"],"baseline_acceptance_event":baseline,
        "request_id":command["command_id"],"selected_units":selected,"units":units,"observation_ids":[],"approval_ids":[],"profile_id":profile.profile_id,
        "expansion_contract_ids":[],"effect_scope_ids":[],"expires_policy_id":readiness.as_ref().unwrap_or(&expiry)["record_id"]});
    let plan_id = if composed {
        identity::content_id_with_meter("plan", &payload, profile.limits, &mut spend)?
    } else {
        identity::content_id("plan", &payload, profile.limits)?
    };
    if composed {
        identity::admit_value_copy(&payload, &mut spend)?;
    }
    let plan_record =
        json!({"schema_version":1,"record_type":"plan","record_id":plan_id,"payload":payload});
    if composed {
        plan::validate_with_meter(&plan_record, profile.limits, &mut spend)?;
    } else {
        plan::validate(&plan_record, profile.limits)?;
    }
    let run_payload = json!({"workspace_id":command["workspace"],"incarnation":command["expected_incarnation"],"request_id":command["command_id"],"plan_id":plan_record["record_id"],
        "parent_run_id":null,"mode":"RUN","definition_id":outcome["definition"]["record_id"],"environment_id":outcome["bindings"]["environment_id"],"expansion_ids":[]});
    let run_record =
        json!({"schema_version":1,"record_type":"run","record_id":run,"payload":run_payload});
    if composed {
        definition::validate_shape_with_meter(&run_record, "run", profile.limits, &mut spend)?;
        for record in [&expiry, &plan_record, &run_record] {
            identity::admit_value_copy(record, &mut spend)?;
        }
    } else {
        definition::validate_shape(&run_record, "run", profile.limits)?;
    }
    let mut records = json!({"expiry_policy":expiry,"plan":plan_record,"run":run_record});
    if let Some(readiness) = readiness {
        identity::admit_value_copy(&readiness, &mut spend)?;
        records["readiness_policy"] = readiness;
    }
    Ok((records, paths))
}

pub fn selected_paths<'d>(
    command: &Value,
    definition: &'d Value,
    profile: &OperationalProfile,
) -> Result<BTreeSet<&'d str>, Error> {
    selected_paths_with_meter(command, definition, profile, &mut |_| Ok(()))
}

pub fn selected_paths_with_meter<'d>(
    command: &Value,
    definition: &'d Value,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<BTreeSet<&'d str>, Error> {
    crate::workflow_selection::resolve(
        definition,
        command["arguments"].get("targets"),
        profile.limits,
        profile.limit("parser_work")?,
        charge,
    )
}

/// Immutable result of one frontier calculation, not workflow execution authority.
pub struct FrontierSummary {
    ready: Vec<String>,
    blocked: Vec<String>,
    all_supplied_completions_succeeded: bool,
}

impl FrontierSummary {
    pub fn ready(&self) -> &[String] {
        &self.ready
    }
    pub fn blocked(&self) -> &[String] {
        &self.blocked
    }
    /// Quantifies only over supplied, admitted completions; true for an empty map.
    /// This proves neither selected-task coverage nor requested-output presence,
    /// producer/reuse provenance, or execution permission.
    pub fn all_supplied_completions_succeeded(&self) -> bool {
        self.all_supplied_completions_succeeded
    }
    pub fn into_parts(self) -> (Vec<String>, Vec<String>) {
        (self.ready, self.blocked)
    }
}

pub fn frontier_for(
    command: &Value,
    definition: &Value,
    completed: &serde_json::Map<String, Value>,
    profile: &OperationalProfile,
) -> Result<(Vec<String>, Vec<String>), Error> {
    frontier_for_with_meter(command, definition, completed, profile, &mut |_| Ok(()))
}

pub fn frontier_for_with_meter(
    command: &Value,
    definition: &Value,
    completed: &serde_json::Map<String, Value>,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(Vec<String>, Vec<String>), Error> {
    frontier_summary_for_with_meter(command, definition, completed, profile, charge)
        .map(FrontierSummary::into_parts)
}

/// Crate-internal ordinary static projection over a selection already returned
/// by records_and_selection_with_assignments. Callers retain that Definition and
/// forward their finite invocation meter. This is not admission/store authority.
pub(crate) fn frontier_for_selected_with_meter<'a>(
    definition: &'a Value,
    selected: &BTreeSet<&str>,
    completed: impl IntoIterator<Item = (&'a str, &'a Value)>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<FrontierSummary, Error> {
    frontier_inner(
        definition,
        completed,
        Some(SelectedPaths::Tree(selected)),
        &[],
        None,
        charge,
    )
}

/// Admit completions once and return their aggregate meaning alongside readiness.
/// The caller retains Definition validation and authoritative completeness proofs.
pub fn frontier_summary_for_with_meter(
    command: &Value,
    definition: &Value,
    completed: &serde_json::Map<String, Value>,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<FrontierSummary, Error> {
    let mut remaining = profile.limit("parser_work")?;
    let mut spend = |amount| {
        remaining = remaining
            .checked_sub(amount)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        charge(amount)
    };
    let selected = selected_paths_with_meter(command, definition, profile, &mut spend)?;
    if completed
        .keys()
        .any(|path| !selected.contains(path.as_str()))
    {
        return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
    }
    frontier_inner(
        definition,
        completed
            .iter()
            .map(|(path, receipt)| (path.as_str(), receipt)),
        Some(SelectedPaths::Tree(&selected)),
        &[],
        None,
        &mut spend,
    )
}

/// Same frontier over borrowed, already-authoritative completion receipts.
/// Completion meaning is still validated here; store ownership proof is separate.
pub fn frontier_for_borrowed_with_meter<'a>(
    command: &Value,
    definition: &'a Value,
    completed: impl IntoIterator<Item = (&'a str, &'a Value)>,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(Vec<String>, Vec<String>), Error> {
    frontier_for_fields_with_meter(command, definition, completed, profile, charge)
}

pub fn frontier_for_fields_with_meter<'a>(
    command: &Value,
    definition: &'a Value,
    completed: impl IntoIterator<Item = (&'a str, impl Into<crate::json::FieldRead<'a>>)>,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(Vec<String>, Vec<String>), Error> {
    frontier_summary_for_fields_with_meter(command, definition, completed, profile, charge)
        .map(FrontierSummary::into_parts)
}

/// The same admitted completion meaning without taking ownership of task trees.
/// Native provenance and selected-task completeness remain the caller's proofs.
pub fn frontier_summary_for_borrowed_with_meter<'a>(
    command: &Value,
    definition: &'a Value,
    completed: impl IntoIterator<Item = (&'a str, &'a Value)>,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<FrontierSummary, Error> {
    frontier_summary_for_fields_with_meter(command, definition, completed, profile, charge)
}

pub fn frontier_summary_for_fields_with_meter<'a>(
    command: &Value,
    definition: &'a Value,
    completed: impl IntoIterator<Item = (&'a str, impl Into<crate::json::FieldRead<'a>>)>,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<FrontierSummary, Error> {
    let mut remaining = profile.limit("parser_work")?;
    let mut spend = |n| {
        remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
        charge(n)
    };
    let selected = selected_paths_with_meter(command, definition, profile, &mut spend)?;
    frontier_inner(
        definition,
        completed,
        Some(SelectedPaths::Tree(&selected)),
        &[],
        None,
        &mut spend,
    )
}

/// A native non-execution classification, never a substitute output receipt.
/// These typed values carry no provenance or authority by themselves. Durable
/// ownership, branch selection, cancellation/quiescence and uncertainty evidence
/// must be authenticated by the caller before use in any admission decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NonExecutionState {
    Waiting,
    Skipped,
    Canceled,
    Blocked,
    Uncertain,
}

impl NonExecutionState {
    fn control_state(self) -> crate::control::ParentState {
        match self {
            Self::Waiting => crate::control::ParentState::Waiting,
            Self::Skipped => crate::control::ParentState::Skipped,
            Self::Canceled => crate::control::ParentState::Canceled,
            Self::Blocked => crate::control::ParentState::Blocked,
            Self::Uncertain => crate::control::ParentState::Uncertain,
        }
    }

    fn terminal(self) -> bool {
        matches!(self, Self::Skipped | Self::Canceled)
    }
}

/// The same frontier with separate caller-authenticated non-execution facts.
/// No string receipt grammar or persisted meaning is expanded by this API.
/// A missing completion remains pending; K/C/B/U must be supplied explicitly.
/// Classifications cannot overlap a completion, repeat, or leave selected scope.
pub fn frontier_summary_for_classified_with_meter<'a>(
    command: &Value,
    definition: &'a Value,
    completed: impl IntoIterator<Item = (&'a str, &'a Value)>,
    classified: &[(&'a str, NonExecutionState)],
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<FrontierSummary, Error> {
    frontier_summary_for_classified_fields_with_meter(
        command, definition, completed, classified, profile, charge,
    )
}

pub fn frontier_summary_for_classified_fields_with_meter<'a>(
    command: &Value,
    definition: &'a Value,
    completed: impl IntoIterator<Item = (&'a str, impl Into<crate::json::FieldRead<'a>>)>,
    classified: &[(&'a str, NonExecutionState)],
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<FrontierSummary, Error> {
    let mut remaining = profile.limit("parser_work")?;
    let mut spend = |n| {
        remaining = remaining.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
        charge(n)
    };
    let selected = selected_paths_with_meter(command, definition, profile, &mut spend)?;
    frontier_inner(
        definition,
        completed,
        Some(SelectedPaths::Tree(&selected)),
        classified,
        None,
        &mut spend,
    )
}

/// Pure format2 readiness over one checked static plan. A cohort barrier is not
/// a native seal: callers still authenticate publication, completions, owner,
/// invocation policy and execution permission through the existing Store path.
pub fn frontier_summary_for_generation_plan_with_meter<'a>(
    plan: &crate::keyed_expansions::GenerationPlan<'a>,
    completed: impl IntoIterator<Item = (&'a str, &'a Value)>,
    classified: &[(&'a str, NonExecutionState)],
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<FrontierSummary, Error> {
    frontier_summary_for_generation_fields_with_meter(plan, completed, classified, charge)
}

pub fn frontier_summary_for_generation_fields_with_meter<'a>(
    plan: &crate::keyed_expansions::GenerationPlan<'a>,
    completed: impl IntoIterator<Item = (&'a str, impl Into<crate::json::FieldRead<'a>>)>,
    classified: &[(&'a str, NonExecutionState)],
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<FrontierSummary, Error> {
    let mut remaining = plan.profile().limit("parser_work")?;
    let mut spend = |amount| {
        remaining = remaining
            .checked_sub(amount)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        charge(amount)
    };
    frontier_inner(
        plan.definition(),
        completed,
        Some(SelectedPaths::Tree(plan.selected_set())),
        classified,
        Some(GenerationCohorts::Plan(plan.cohorts())),
        &mut spend,
    )
}

/// Crate-private adapter for the owned derivative of an admitted static plan.
/// It accepts no public raw cohort proof and retains no dynamic classification.
pub(crate) fn frontier_for_reconstructed_generation<'a>(
    definition: &'a Value,
    profile: &OperationalProfile,
    selected: &BTreeSet<&str>,
    cohorts: &[crate::keyed_expansions::GenerationCohort<'a>],
    completed: impl IntoIterator<Item = (&'a str, impl Into<crate::json::FieldRead<'a>>)>,
    classified: &[(&'a str, NonExecutionState)],
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<FrontierSummary, Error> {
    let mut remaining = profile.limit("parser_work")?;
    frontier_inner(
        definition,
        completed,
        Some(SelectedPaths::Tree(selected)),
        classified,
        Some(GenerationCohorts::Plan(cohorts)),
        &mut |amount| {
            remaining = remaining
                .checked_sub(amount)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            charge(amount)
        },
    )
}

pub(crate) fn frontier_for_static_generation<'a>(
    definition: &'a Value,
    profile: &OperationalProfile,
    selected: &'a [String],
    cohorts: &'a [(usize, Vec<String>)],
    completed: impl IntoIterator<Item = (&'a str, impl Into<crate::json::FieldRead<'a>>)>,
    classified: &[(&'a str, NonExecutionState)],
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<FrontierSummary, Error> {
    let mut remaining = profile.limit("parser_work")?;
    frontier_inner(
        definition,
        completed,
        Some(SelectedPaths::Sorted(selected)),
        classified,
        Some(GenerationCohorts::Owned(cohorts)),
        &mut |amount| {
            remaining = remaining
                .checked_sub(amount)
                .ok_or(Error("RESOURCE_LIMIT"))?;
            charge(amount)
        },
    )
}

pub fn frontier(
    definition: &Value,
    completed: &serde_json::Map<String, Value>,
) -> Result<(Vec<String>, Vec<String>), Error> {
    frontier_inner(
        definition,
        completed
            .iter()
            .map(|(path, receipt)| (path.as_str(), receipt)),
        None,
        &[],
        None,
        &mut |_| Ok(()),
    )
    .map(FrontierSummary::into_parts)
}

// Only the admitted GenerationReadiness derivative supplies Sorted/Owned. These
// views admit no raw public metadata and own no path, index or dynamic outcome.
#[derive(Clone, Copy)]
enum SelectedPaths<'a> {
    Tree(&'a BTreeSet<&'a str>),
    Sorted(&'a [String]),
}

impl SelectedPaths<'_> {
    fn contains(self, path: &str) -> bool {
        match self {
            Self::Tree(paths) => paths.contains(path),
            Self::Sorted(paths) => {
                // One comparison per halving, including unsuccessful searches.
                // This is within the former BTree lookup's conservative
                // logarithmic text-comparison bound, not a zero-cost lookup.
                let mut low = 0;
                let mut high = paths.len();
                while low < high {
                    let middle = low + (high - low) / 2;
                    match paths[middle].as_str().cmp(path) {
                        std::cmp::Ordering::Less => low = middle + 1,
                        std::cmp::Ordering::Greater => high = middle,
                        std::cmp::Ordering::Equal => return true,
                    }
                }
                false
            }
        }
    }
}

#[derive(Clone, Copy)]
enum GenerationCohorts<'a> {
    Plan(&'a [crate::keyed_expansions::GenerationCohort<'a>]),
    Owned(&'a [(usize, Vec<String>)]),
}

enum CohortPaths<'a> {
    Plan(std::slice::Iter<'a, &'a str>),
    Owned(std::slice::Iter<'a, String>),
}

impl<'a> GenerationCohorts<'a> {
    fn paths(self, index: usize) -> Option<CohortPaths<'a>> {
        match self {
            Self::Plan(cohorts) => cohorts
                .get(index)
                .map(|cohort| CohortPaths::Plan(cohort.templates().iter())),
            Self::Owned(cohorts) => cohorts
                .get(index)
                .map(|(_, paths)| CohortPaths::Owned(paths.iter())),
        }
    }
}

impl<'a> Iterator for CohortPaths<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Plan(paths) => paths.next().copied(),
            Self::Owned(paths) => paths.next().map(String::as_str),
        }
    }
}

#[cfg(test)]
#[test]
fn admitted_static_frontier_views_are_fixed_shells_and_borrow_original_strings() {
    // Requested representation, not allocator/RSS or compiler-spill accounting.
    let shell = std::mem::size_of::<Option<SelectedPaths<'_>>>()
        + std::mem::size_of::<Option<GenerationCohorts<'_>>>()
        + std::mem::size_of::<CohortPaths<'_>>()
        + 4 * std::mem::size_of::<usize>();
    assert!(
        shell <= 128,
        "fixed representation needs fallback if it grows"
    );
    let selected: Vec<_> = (0..257).map(|i| format!("common_prefix_{i:04}")).collect();
    let tree: BTreeSet<_> = selected.iter().map(String::as_str).collect();
    let view = SelectedPaths::Sorted(&selected);
    for path in
        selected
            .iter()
            .map(String::as_str)
            .chain(["", "outside", "common_prefix_0100_suffix"])
    {
        assert_eq!(view.contains(path), tree.contains(path));
    }
    let cohorts: Vec<_> = (0..33).map(|index| (index, selected.clone())).collect();
    let view = GenerationCohorts::Owned(&cohorts);
    for (index, (_, expected)) in cohorts.iter().enumerate() {
        let mut actual = view.paths(index).unwrap();
        for path in expected {
            let borrowed = actual.next().unwrap();
            assert!(std::ptr::eq(borrowed.as_ptr(), path.as_ptr()));
        }
        assert!(actual.next().is_none());
    }
    assert!(view.paths(cohorts.len()).is_none());
}

fn frontier_inner<'a>(
    definition: &'a Value,
    completed: impl IntoIterator<Item = (&'a str, impl Into<crate::json::FieldRead<'a>>)>,
    selected: Option<SelectedPaths<'_>>,
    classified: &[(&'a str, NonExecutionState)],
    generation_cohorts: Option<GenerationCohorts<'_>>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<FrontierSummary, Error> {
    use crate::control::{ControlDecision, ControlRule, ParentState, evaluate_with_meter};

    if generation_cohorts.is_none()
        && definition["payload"]
            .get("keyed_expansions")
            .is_some_and(|declared| declared["format_version"] != 1)
    {
        return Err(Error("GENERATION_PLAN_REQUIRED"));
    }

    let tasks = definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?;
    let edges = definition["payload"]["edges"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?;
    // One derived, operation-local adjacency view over the authoritative
    // definition. No second scheduler or retained mutable graph state.
    let mut children: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut controls = BTreeMap::new();
    for task in tasks {
        crate::frontier_observer::count!("frontier_tasks");
        let path = task["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
        charge(path.len() + 16)?;
        if selected.is_some_and(|paths| !paths.contains(path)) {
            continue;
        }
        if children.insert(path, Vec::new()).is_some() {
            return Err(Error("INVALID_RECORD"));
        }
        // Legacy minimal pure-frontier callers omit this field. Explicit null
        // is not omission. Only the selected CommonV2 joins are added here;
        // persisted activation remains a separate native capability check.
        let rule = match task.get("control_rule") {
            None => ControlRule::AllSuccess,
            Some(value) => {
                let name = value.as_str().ok_or(Error("INVALID_CONTROL_RULE"))?;
                workflow_control_rule(name)?
            }
        };
        // The existing fixed task charge covers bounded preset dispatch. Keep
        // the all-success conjunction fused with its edge walk: collecting and
        // rescanning that same information adds no meaning and would impose
        // new allocation/work on every historical workflow.
        if rule != ControlRule::AllSuccess {
            controls.insert(path, (rule, Vec::new()));
        }
    }
    let mut blocked = BTreeSet::new();
    let mut waiting = BTreeSet::new();
    let mut admitted = BTreeMap::new();
    let mut all_supplied_completions_succeeded = true;
    for (path, receipt) in completed {
        crate::frontier_observer::count!("completed_entries");
        charge(path.len().checked_add(16).ok_or(Error("RESOURCE_LIMIT"))?)?;
        if !children.contains_key(path) {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        let completion = completion::Completion::parse(receipt.into(), charge)?;
        all_supplied_completions_succeeded &= completion.succeeded();
        if admitted.insert(path, completion).is_some() {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
    }
    let mut non_execution = BTreeMap::new();
    for &(path, state) in classified {
        charge(path.len().checked_add(32).ok_or(Error("RESOURCE_LIMIT"))?)?;
        if !children.contains_key(path)
            || admitted.contains_key(path)
            || non_execution.insert(path, state).is_some()
        {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        if state == NonExecutionState::Waiting {
            waiting.insert(path);
        } else if !state.terminal() {
            blocked.insert(path);
        }
    }
    let resolved = |path: &str| {
        admitted.contains_key(path)
            || non_execution
                .get(path)
                .is_some_and(|state| state.terminal())
    };
    for edge in edges {
        crate::frontier_observer::count!("frontier_edges");
        let parent = edge["from_task"].as_str().ok_or(Error("INVALID_RECORD"))?;
        let child = edge["to_task"].as_str().ok_or(Error("INVALID_RECORD"))?;
        charge(parent.len() + child.len() + 16)?;
        if selected.is_some_and(|paths| !paths.contains(child)) {
            continue;
        }
        let dependency = completion::Dependency::parse(edge)?;
        if !children.contains_key(child) {
            return Err(Error("INVALID_RECORD"));
        }
        children
            .get_mut(parent)
            .ok_or(Error("INVALID_RECORD"))?
            .push(child);
        crate::frontier_observer::count!("adjacency_insertions");
        let permitted = match dependency {
            completion::Dependency::Data(_) => {
                if non_execution.get(parent) == Some(&NonExecutionState::Waiting) {
                    None
                } else if non_execution.contains_key(parent) {
                    Some(false)
                } else {
                    admitted
                        .get(parent)
                        .map(|receipt| receipt.permits(dependency))
                        .transpose()?
                }
            }
            completion::Dependency::Control => {
                if let Some((_, parents)) = controls.get_mut(child) {
                    let state = admitted
                        .get(parent)
                        .map(completion::Completion::control_state)
                        .or_else(|| non_execution.get(parent).map(|state| state.control_state()))
                        .unwrap_or(ParentState::Waiting);
                    parents.push(state);
                    continue;
                }
                if non_execution.get(parent) == Some(&NonExecutionState::Waiting) {
                    None
                } else if non_execution.contains_key(parent) {
                    Some(false)
                } else {
                    admitted
                        .get(parent)
                        .map(|receipt| receipt.permits(dependency))
                        .transpose()?
                }
            }
        };
        if resolved(child) {
            continue;
        }
        if let Some(permitted) = permitted {
            if !permitted {
                blocked.insert(child);
            }
        } else {
            waiting.insert(child);
        }
    }
    for (&path, (rule, parents)) in &controls {
        charge(path.len().checked_add(16).ok_or(Error("RESOURCE_LIMIT"))?)?;
        let decision = evaluate_with_meter(*rule, parents, charge)?;
        if resolved(path) {
            continue;
        }
        match decision {
            ControlDecision::Satisfied => {}
            ControlDecision::Waiting => {
                waiting.insert(path);
            }
            ControlDecision::Unsatisfied
            | ControlDecision::PrerequisiteBarrier
            | ControlDecision::UncertaintyBarrier => {
                // Nonpermission is not a durable F/K/C receipt. Descendants
                // receive a prerequisite barrier until authoritative state
                // resolves the reason; permissive rules cannot bypass B.
                blocked.insert(path);
            }
        }
    }
    let mut pending: VecDeque<_> = blocked.iter().copied().collect();
    crate::frontier_observer::count!("queue_initial", pending.len());
    let mut batch_index = 0usize;
    loop {
        while let Some(parent) = pending.pop_front() {
            crate::frontier_observer::count!("queue_pops");
            for child in &children[parent] {
                crate::frontier_observer::count!("propagated_edges");
                charge(parent.len() + child.len() + 16)?;
                if !resolved(child) && blocked.insert(*child) {
                    pending.push_back(*child);
                    crate::frontier_observer::count!("queue_pushes");
                }
            }
        }
        let mut batch = BTreeSet::new();
        if let Some(cohorts) = generation_cohorts {
            let Some(cohort) = cohorts.paths(batch_index) else {
                break;
            };
            for path in cohort {
                charge(path.len().checked_add(16).ok_or(Error("RESOURCE_LIMIT"))?)?;
                if !children.contains_key(path) || !batch.insert(path) {
                    return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
                }
            }
        } else {
            if batch_index != 0 {
                break;
            }
            let Some(declared) = definition["payload"].get("keyed_expansions") else {
                break;
            };
            // Format1 retains its one complete selected batch and original
            // charges. Only the checked-plan entrypoint can scope format2.
            for template in declared["templates"]
                .as_array()
                .ok_or(Error("INVALID_KEYED_EXPANSIONS"))?
            {
                let path = template["task_path"]
                    .as_str()
                    .ok_or(Error("INVALID_KEYED_EXPANSIONS"))?;
                charge(path.len().checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?)?;
                if children.contains_key(path) && !batch.insert(path) {
                    return Err(Error("INVALID_KEYED_EXPANSIONS"));
                }
            }
        }
        batch_index = batch_index.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))?;
        let mut batch_blocked = false;
        let mut batch_waiting = false;
        for &path in &batch {
            charge(1)?;
            batch_blocked |= blocked.contains(path)
                || non_execution
                    .get(path)
                    .is_some_and(|state| state.terminal());
            batch_waiting |= !resolved(path) && waiting.contains(path);
        }
        for path in batch {
            charge(1)?;
            if resolved(path) {
                continue;
            }
            if batch_blocked && blocked.insert(path) {
                pending.push_back(path);
                crate::frontier_observer::count!("queue_pushes");
            } else if batch_waiting {
                waiting.insert(path);
            }
        }
        // Propagate this barrier before inspecting the next rank. Combined-graph
        // admission guarantees template ancestry only points to later ranks, so
        // no fixed-point rescanning or second scheduling engine is needed.
        // Waiting leaves ordinary producers and unrelated ready tasks runnable.
    }
    let mut ready = Vec::new();
    for &path in children.keys() {
        crate::frontier_observer::count!("ready_candidates");
        charge(path.len() + 16)?;
        if !resolved(path) && !waiting.contains(path) && !blocked.contains(path) {
            ready.push(path.to_owned());
            crate::frontier_observer::count!("ready_emissions");
        }
    }
    let mut blocked_names = Vec::new();
    for path in blocked {
        crate::frontier_observer::count!("blocked_emissions");
        charge(path.len() + 16)?;
        blocked_names.push(path.to_owned());
    }
    Ok(FrontierSummary {
        ready,
        blocked: blocked_names,
        all_supplied_completions_succeeded,
    })
}
