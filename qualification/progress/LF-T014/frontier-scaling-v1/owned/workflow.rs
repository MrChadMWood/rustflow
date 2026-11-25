//! Finite builtin-output DAG planning/frontier semantics. No clock, I/O or authority.
use crate::{
    Error, definition, identity, plan, profile::OperationalProfile, task_context, task_output,
    value,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
#[path = "workflow_completion.rs"]
pub(crate) mod completion;
#[path = "workflow_plan.rs"]
mod planning;
use planning::{OutputUnit, SelectionReason};
pub use planning::{PlanUnit, UnitResolution};

pub fn validate_request(command: &Value, profile: &OperationalProfile) -> Result<(), Error> {
    let mut remaining = profile.limit("parser_work")?;
    validate_request_with_meter(command, profile, &mut |amount| {
        remaining = remaining
            .checked_sub(amount)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    })
}

fn validate_request_with_meter(
    command: &Value,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    // Admit the original target-inclusive request before cloning a compatibility
    // view for the ordinary task-intent grammar.
    let bytes = identity::canonical(command, profile.limits)?;
    if command["operation"] != "run_workflow" {
        return Err(Error("INVALID_WORKFLOW_REQUEST"));
    }
    let mut fields = vec!["construction_id", "construction_request_digest"];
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
    value::exact_fields(
        command["arguments"]
            .as_object()
            .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?,
        &fields,
    )?;
    let mut selected = command.clone();
    selected["arguments"]
        .as_object_mut()
        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?
        .remove("reuse_eligible");
    selected["arguments"]
        .as_object_mut()
        .ok_or(Error("INVALID_WORKFLOW_REQUEST"))?
        .remove("targets");
    selected["operation"] = "run".into();
    selected["arguments"]["task_path"] = "workflow".into();
    if selected["arguments"].get("partition").is_some() {
        selected["arguments"]["workflow_id"] = command["command_id"].clone();
    }
    task_context::validate_run_intent(&selected, profile.limits)
}
pub fn validate_definition(record: &Value, profile: &OperationalProfile) -> Result<(), Error> {
    definition::validate_graph(record, profile)?;
    let tasks = record["payload"]["tasks"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?;
    if tasks.is_empty() {
        return Err(Error("EMPTY_WORKFLOW"));
    }
    for task in tasks {
        if task["control_rule"] != "all_success"
            || !task_context::uses_sdk(&task_context::callable(task)?)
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
            || task["required_validator_ids"] != json!([])
            || task["resources"]["external"] != json!({})
        {
            return Err(Error("UNSUPPORTED_WORKFLOW_CONTRACT"));
        }
        for key in [
            "mapping_id",
            "partition_policy_id",
            "branch_contract_id",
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
    }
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
        &mut |unit, charge| {
            let mut value = unit.wire(UnitResolution::execute())?;
            resolve(&mut value, charge)?;
            Ok(value)
        },
    )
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
    records_inner(
        command,
        outcome,
        baseline,
        run,
        generation,
        profile,
        charge,
        &mut |unit, charge| unit.wire(resolve(unit, charge)?),
    )
}

#[allow(clippy::too_many_arguments)]
fn records_inner(
    command: &Value,
    outcome: &Value,
    baseline: &str,
    run: &str,
    generation: &str,
    profile: &OperationalProfile,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
    emit: &mut impl FnMut(
        &PlanUnit<'_>,
        &mut dyn FnMut(usize) -> Result<(), Error>,
    ) -> Result<Value, Error>,
) -> Result<Value, Error> {
    let mut remaining = profile.limit("parser_work")?;
    let mut spend = |amount| {
        remaining = remaining
            .checked_sub(amount)
            .ok_or(Error("RESOURCE_LIMIT"))?;
        charge(amount)
    };
    validate_request_with_meter(command, profile, &mut spend)?;
    validate_definition(&outcome["definition"], profile)?;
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
    let mut policy_payload = json!({"kind":"WORKFLOW_OWNER_V1","workspace_id":command["workspace"],"incarnation":command["expected_incarnation"],
        "owner_generation":generation,"profile_id":profile.profile_id,"baseline_acceptance_event":baseline,"resume":"FORBIDDEN_AFTER_OWNER_CHANGE",
        "task_deadline_ms":profile.limit("task_deadline_ms")?.to_string(),"invocation_deadline_ms":profile.limit("invocation_deadline_ms")?.to_string()});
    if command["arguments"].get("reuse_eligible").is_some() {
        policy_payload["request_id"] = command["command_id"].clone();
    }
    let expiry = json!({"schema_version":1,"record_type":"policy","record_id":identity::content_id("policy",&policy_payload,profile.limits)?,"payload":policy_payload});
    let partition_key = command["arguments"]
        .get("partition")
        .map(|raw| {
            crate::partition::PartitionSelection::parse(raw, profile.limits)
                .map(|selection| selection.unit_key())
        })
        .transpose()?;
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
            let ports = task["outputs"].as_array().ok_or(Error("INVALID_RECORD"))?;
            if requested.is_some() {
                spend(
                    (path.len() + partition_key.as_deref().map(str::len).unwrap_or(0) + 128)
                        .checked_mul(ports.len().max(1))
                        .ok_or(Error("RESOURCE_LIMIT"))?,
                )?;
            }
            let mut units = Vec::new();
            for port in ports {
                let name = port["name"].as_str().ok_or(Error("INVALID_RECORD"))?;
                if requested.is_some() {
                    spend(name.len() * 4 + 128)?;
                }
                units.push(OutputUnit {
                    task_path: path,
                    output_name: Some(name),
                    partition_key: partition_key.as_deref(),
                });
            }
            units.sort_by_key(|unit| unit.output_name);
            if units.is_empty() {
                units.push(OutputUnit {
                    task_path: path,
                    output_name: None,
                    partition_key: partition_key.as_deref(),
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
        if requested.is_some() {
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
            if requested.is_some() {
                spend(32)?;
            }
            for unit in names.get(parent).ok_or(Error("INVALID_RECORD"))? {
                crate::observer::visit("plan_parent_ports");
                let port = match dependency {
                    completion::Dependency::Data(name) => Some(name),
                    completion::Dependency::Control => None,
                };
                if requested.is_some() {
                    spend(
                        unit.output_name.map(str::len).unwrap_or(0)
                            + port.map(str::len).unwrap_or(0)
                            + 16,
                    )?;
                }
                if matches!(dependency, completion::Dependency::Control) || unit.output_name == port
                {
                    if requested.is_some() {
                        spend(unit.copy_work()?)?;
                    }
                    dependencies.insert((parent, unit.output_name), *unit);
                    crate::observer::visit("plan_dependency_insert_attempts");
                }
            }
        }
        let dependency_work = dependencies.values().try_fold(0usize, |sum, unit| {
            sum.checked_add(unit.copy_work()?)
                .ok_or(Error("RESOURCE_LIMIT"))
        })?;
        if requested.is_some() {
            spend(dependency_work)?;
        }
        let dependency_units = dependencies.values().copied().collect::<Vec<_>>();
        crate::observer::add("plan_distinct_dependencies", dependency_units.len() as u64);
        for current in names.get(path).ok_or(Error("INVALID_RECORD"))? {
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
            crate::observer::visit("plan_units");
        }
    }
    if requested.is_some() {
        spend(2048)?;
    }
    let payload = json!({"workspace_id":command["workspace"],"incarnation":command["expected_incarnation"],"definition_id":outcome["definition"]["record_id"],
        "source_map_id":outcome["source_map"]["record_id"],"environment_id":outcome["bindings"]["environment_id"],"baseline_acceptance_event":baseline,
        "request_id":command["command_id"],"selected_units":selected,"units":units,"observation_ids":[],"approval_ids":[],"profile_id":profile.profile_id,
        "expansion_contract_ids":[],"effect_scope_ids":[],"expires_policy_id":expiry["record_id"]});
    let plan_record = json!({"schema_version":1,"record_type":"plan","record_id":identity::content_id("plan",&payload,profile.limits)?,"payload":payload});
    plan::validate(&plan_record, profile.limits)?;
    let run_payload = json!({"workspace_id":command["workspace"],"incarnation":command["expected_incarnation"],"request_id":command["command_id"],"plan_id":plan_record["record_id"],
        "parent_run_id":null,"mode":"RUN","definition_id":outcome["definition"]["record_id"],"environment_id":outcome["bindings"]["environment_id"],"expansion_ids":[]});
    let run_record =
        json!({"schema_version":1,"record_type":"run","record_id":run,"payload":run_payload});
    definition::validate_shape(&run_record, "run", profile.limits)?;
    Ok(json!({"expiry_policy":expiry,"plan":plan_record,"run":run_record}))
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
    frontier_inner(definition, completed, Some(&selected), &mut spend)
}
pub fn frontier(
    definition: &Value,
    completed: &serde_json::Map<String, Value>,
) -> Result<(Vec<String>, Vec<String>), Error> {
    frontier_inner(definition, completed, None, &mut |_| Ok(())).map(FrontierSummary::into_parts)
}

fn frontier_inner(
    definition: &Value,
    completed: &serde_json::Map<String, Value>,
    selected: Option<&BTreeSet<&str>>,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<FrontierSummary, Error> {
    let tasks = definition["payload"]["tasks"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?;
    let edges = definition["payload"]["edges"]
        .as_array()
        .ok_or(Error("INVALID_RECORD"))?;
    // One derived, operation-local adjacency view over the authoritative
    // definition. No second scheduler or retained mutable graph state.
    let mut children: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for task in tasks {
        crate::observer::visit("frontier_tasks");
        let path = task["path"].as_str().ok_or(Error("INVALID_RECORD"))?;
        charge(path.len() + 16)?;
        if selected.is_some_and(|paths| !paths.contains(path)) {
            continue;
        }
        if children.insert(path, Vec::new()).is_some() {
            return Err(Error("INVALID_RECORD"));
        }
    }
    let mut blocked = BTreeSet::new();
    let mut waiting = BTreeSet::new();
    let mut admitted = BTreeMap::new();
    let mut all_supplied_completions_succeeded = true;
    for (path, receipt) in completed {
        crate::observer::visit("completed_entries");
        charge(path.len().checked_add(16).ok_or(Error("RESOURCE_LIMIT"))?)?;
        if !children.contains_key(path.as_str()) {
            return Err(Error("WORKFLOW_SCOPE_MISMATCH"));
        }
        let completion = completion::Completion::parse(receipt, charge)?;
        all_supplied_completions_succeeded &= completion.succeeded();
        admitted.insert(path.as_str(), completion);
    }
    for edge in edges {
        crate::observer::visit("frontier_edges");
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
        crate::observer::visit("adjacency_insertions");
        let permitted = admitted
            .get(parent)
            .map(|receipt| receipt.permits(dependency))
            .transpose()?;
        if admitted.contains_key(child) {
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
    let mut pending: VecDeque<_> = blocked.iter().copied().collect();
    crate::observer::add("queue_initial", pending.len() as u64);
    while let Some(parent) = pending.pop_front() {
        crate::observer::visit("queue_pops");
        for child in &children[parent] {
            crate::observer::visit("propagated_edges");
            charge(parent.len() + child.len() + 16)?;
            if !admitted.contains_key(*child) && blocked.insert(*child) {
                pending.push_back(*child);
                crate::observer::visit("queue_pushes");
            }
        }
    }
    let mut ready = Vec::new();
    for &path in children.keys() {
        crate::observer::visit("ready_candidates");
        charge(path.len() + 16)?;
        if !admitted.contains_key(path) && !waiting.contains(path) && !blocked.contains(path) {
            ready.push(path.to_owned());
            crate::observer::visit("ready_emissions");
        }
    }
    let mut blocked_names = Vec::new();
    for path in blocked {
        crate::observer::visit("blocked_emissions");
        charge(path.len() + 16)?;
        blocked_names.push(path.to_owned());
    }
    Ok(FrontierSummary {
        ready,
        blocked: blocked_names,
        all_supplied_completions_succeeded,
    })
}
