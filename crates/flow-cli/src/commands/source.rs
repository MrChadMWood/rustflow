//! Public SOURCE frontend; compilation and execution stay native-owned.
use super::Success;
use flow_model::{Error, command};
use serde_json::{Value, json};
use std::io::Read;
use std::io::Write;
use std::{ffi::OsString, path::PathBuf};

pub fn execute(operation: &str, args: &[OsString]) -> Result<Success, Error> {
    let mut args = args.iter();
    let source = if operation == "inspect" {
        None
    } else {
        Some(PathBuf::from(
            args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
        ))
    };
    let (mut workspace, mut profile, mut interpreter, mut intent, mut cwd) =
        (None, None, None, None, None);
    let (mut candidate, mut trust) = (false, false);
    let mut secret_grants = Vec::new();
    let mut trusted_results = false;
    let mut prepared_project = false;
    let mut resource_file = None;
    let mut allowed_resources = Vec::new();
    let (mut partition_space, mut partition_index) = (None, None);
    let mut time_axis_binding = None;
    let mut task_partitions_file = None;
    let mut invocation_policy_file = None;
    let mut targets = Vec::new();
    let mut reuse_eligible = false;
    let mut task_logs = false;
    let mut retain_task_logs = false;
    let mut source_locations = false;
    let mut blueprint_provenance = false;
    let (mut plan_intent, mut save_intent) = (None, None);
    while let Some(flag) = args.next() {
        if flag == "--plan-intent" && operation == "plan" && plan_intent.is_none() {
            plan_intent = Some(
                args.next()
                    .and_then(|s| s.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?
                    .to_owned(),
            );
        } else if flag == "--save-intent" && operation == "plan" && save_intent.is_none() {
            save_intent = Some(
                args.next()
                    .and_then(|s| s.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?
                    .to_owned(),
            );
        } else if flag == "--workspace" && workspace.is_none() {
            workspace = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--profile" && profile.is_none() {
            profile = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--interpreter" && interpreter.is_none() && operation != "inspect" {
            interpreter = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--cwd" && cwd.is_none() && operation != "inspect" {
            cwd = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--intent" && intent.is_none() {
            intent = Some(
                args.next()
                    .and_then(|s| s.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?
                    .to_owned(),
            );
        } else if flag == "--candidate-profile" && !candidate {
            candidate = true;
        } else if flag == "--trust-project" && !trust && operation != "inspect" {
            trust = true;
        } else if flag == "--resources" && operation != "inspect" && resource_file.is_none() {
            resource_file = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--allow-resource" && operation != "inspect" {
            allowed_resources.push(
                args.next()
                    .and_then(|s| s.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?
                    .to_owned(),
            );
        } else if flag == "--prepared-project" && operation != "inspect" && !prepared_project {
            prepared_project = true;
        } else if flag == "--trusted-python-results"
            && matches!(operation, "run" | "plan")
            && !trusted_results
        {
            trusted_results = true;
        } else if flag == "--partition-space" && operation == "run" && partition_space.is_none() {
            partition_space = Some(
                args.next()
                    .and_then(|value| value.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?
                    .to_owned(),
            );
        } else if flag == "--partition-index" && operation == "run" && partition_index.is_none() {
            partition_index = Some(
                args.next()
                    .and_then(|value| value.to_str())
                    .and_then(|value| value.parse::<usize>().ok())
                    .ok_or(Error("INVALID_ARGUMENTS"))?,
            );
        } else if flag == "--partition-time-axis"
            && operation == "run"
            && time_axis_binding.is_none()
        {
            time_axis_binding = Some(
                args.next()
                    .and_then(|s| s.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?
                    .to_owned(),
            );
        } else if flag == "--task-partitions"
            && operation == "run"
            && task_partitions_file.is_none()
        {
            task_partitions_file = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--invocation-policy-file"
            && operation == "run"
            && invocation_policy_file.is_none()
        {
            invocation_policy_file = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if (flag == "--select-task" || flag == "--select-output")
            && matches!(operation, "run" | "plan")
        {
            let path = args
                .next()
                .and_then(|value| value.to_str())
                .ok_or(Error("INVALID_ARGUMENTS"))?;
            let port = if flag == "--select-output" {
                Some(
                    args.next()
                        .and_then(|value| value.to_str())
                        .ok_or(Error("INVALID_ARGUMENTS"))?,
                )
            } else {
                None
            };
            targets.push((path.to_owned(), port.map(str::to_owned)));
        } else if flag == "--source-locations" && operation == "inspect" && !source_locations {
            source_locations = true;
        } else if flag == "--blueprint-provenance"
            && operation == "inspect"
            && !blueprint_provenance
        {
            blueprint_provenance = true;
        } else if flag == "--task-logs" && matches!(operation, "run" | "inspect") && !task_logs {
            task_logs = true;
        } else if flag == "--retain-task-logs" && operation == "run" && !retain_task_logs {
            retain_task_logs = true;
        } else if flag == "--reuse-eligible"
            && matches!(operation, "run" | "plan")
            && !reuse_eligible
        {
            reuse_eligible = true;
        } else if flag == "--secret-env" && matches!(operation, "run" | "plan") {
            let mut next = || {
                args.next()
                    .and_then(|s| s.to_str())
                    .map(str::to_owned)
                    .ok_or(Error("INVALID_ARGUMENTS"))
            };
            secret_grants.push(json!({"reference_id":next()?,"capability_scope":next()?,"environment_name":next()?}));
        } else {
            return Err(Error("INVALID_ARGUMENTS"));
        }
    }
    if operation != "inspect" && !trust {
        return Err(Error("TRUST_REQUIRED"));
    }
    let intent = intent.ok_or(Error("INTENT_REQUIRED"))?;
    if !flow_model::identity::is_event_id("command", &intent) {
        return Err(Error("INVALID_INTENT"));
    }
    let workspace = workspace.ok_or(Error("WORKSPACE_REQUIRED"))?;
    if operation == "plan" {
        for id in [&plan_intent, &save_intent] {
            if !id
                .as_deref()
                .is_some_and(|id| flow_model::identity::is_event_id("command", id))
            {
                return Err(Error("INVALID_INTENT"));
            }
        }
    }
    let profile = flow_inspect::profile::load(
        flow_runtime::source::open_regular(&profile.ok_or(Error("PROFILE_REQUIRED"))?)?,
        candidate,
    )?;
    if (task_logs && retain_task_logs)
        || (source_locations && task_logs)
        || (blueprint_provenance && (task_logs || source_locations))
    {
        return Err(Error("INVALID_ARGUMENTS"));
    }
    let invocation_policy = if let Some(path) = invocation_policy_file {
        // Read once before dispatch. The command binds the validated contents,
        // never a filename whose later contents could change replay authority.
        let cap = u64::try_from(profile.limits.bytes)
            .ok()
            .and_then(|n| n.checked_add(1))
            .ok_or(Error("RESOURCE_LIMIT"))?;
        let mut bytes = Vec::new();
        flow_runtime::source::open_regular(&path)?
            .take(cap)
            .read_to_end(&mut bytes)
            .map_err(|_| Error("READ_FAILED"))?;
        if bytes.len() > profile.limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let value = flow_model::json::parse(&bytes, profile.limits)?;
        let policy = flow_model::invocation_budget::InvocationPolicy::parse(&value, &profile)?;
        // This is the existing SOURCE policy restriction, not a new mode or an
        // implicit policy upgrade. Native admission checks capabilities/anchor.
        if !policy.permits_recovery()
            || reuse_eligible
            || partition_space.is_some()
            || partition_index.is_some()
            || time_axis_binding.is_some()
            || task_partitions_file.is_some()
        {
            return Err(Error("UNSUPPORTED_INVOCATION_BUDGET"));
        }
        Some(value)
    } else {
        None
    };
    let partition = match (partition_space, partition_index) {
        (None, None) if time_axis_binding.is_none() => None,
        (Some(space), Some(index)) => {
            let mut value = json!({"space_revision_id":space,"member_index":index});
            if let Some(id) = time_axis_binding {
                value["time_axis_binding_id"] = id.into();
            }
            flow_model::partition::PartitionSelection::parse(&value, profile.limits)?;
            Some(value)
        }
        _ => return Err(Error("INVALID_PARTITION_SELECTION")),
    };
    let task_partitions = if let Some(path) = task_partitions_file {
        let mut bytes = Vec::new();
        flow_runtime::source::open_regular(&path)?
            .take(profile.limits.bytes as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| Error("READ_FAILED"))?;
        let value = flow_model::json::parse(&bytes, profile.limits)?;
        let mut work = profile.limit("parser_work")?;
        flow_model::workflow::partitions::TaskPartitionAssignments::validate_unbound(
            &value,
            profile.limits,
            &mut |n| {
                work = work.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                Ok(())
            },
        )?;
        Some(value)
    } else {
        None
    };
    targets.sort();
    let targets = if targets.is_empty() {
        None
    } else {
        let value = Value::Array(targets.into_iter().map(|(task_path, output_name)| json!({"task_path":task_path,"output_name":output_name})).collect());
        flow_model::workflow_selection::Targets::parse(
            &value,
            profile.limits,
            profile.limit("parser_work")?,
        )?;
        Some(value)
    };
    let driver_resources = if let Some(path) = resource_file {
        let mut bytes = Vec::new();
        flow_runtime::source::open_regular(&path)?
            .take((profile.limits.bytes as u64) + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| Error("READ_FAILED"))?;
        if bytes.len() > profile.limits.bytes {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let definitions = flow_model::json::parse(&bytes, profile.limits)?;
        flow_runtime::provider_registry::resolve_resources(
            &definitions,
            &allowed_resources,
            profile.limits,
        )?
    } else {
        if !allowed_resources.is_empty() {
            return Err(Error("RESOURCE_NOT_FOUND"));
        }
        json!([])
    };
    let snapshot = flow_store::Snapshot::open(&workspace, &profile)?;
    let mut diagnostics = (task_logs && operation == "run")
        .then(|| flow_runtime::source::TaskLogCapture::new(&profile));
    let mut retained =
        retain_task_logs.then(|| flow_runtime::source::CompletedTaskLogCapture::new(&profile));
    // Both flags together would need two native observers. Keep one explicit
    // consumer per invocation rather than silently shrinking transient capture.
    let data = if operation == "inspect" {
        if blueprint_provenance {
            return Ok(Success {
                data: snapshot.blueprint_provenance(&intent)?,
                outcomes: command::no_domain_outcomes(),
            });
        }
        if source_locations {
            return Ok(Success {
                data: snapshot.source_locations(&intent)?,
                outcomes: command::no_domain_outcomes(),
            });
        }
        if task_logs {
            return Ok(Success {
                data: snapshot.task_logs(&intent)?,
                outcomes: command::no_domain_outcomes(),
            });
        }
        snapshot
            .source_outcome(&intent)?
            .ok_or(Error("SOURCE_COMMAND_NOT_FOUND"))?
    } else {
        let header = snapshot.summary()?;
        let source = std::path::absolute(source.ok_or(Error("INVALID_ARGUMENTS"))?)
            .map_err(|_| Error("INVALID_ARGUMENTS"))?;
        let cwd = std::path::absolute(cwd.unwrap_or(if operation == "plan" {
            // Bind a durable execution directory at review time. Application
            // never falls back to a different directory when source is gone.
            workspace.clone()
        } else {
            source
                .parent()
                .ok_or(Error("INVALID_ARGUMENTS"))?
                .to_path_buf()
        }))
        .map_err(|_| Error("INVALID_ARGUMENTS"))?;
        let interpreter = std::path::absolute(interpreter.ok_or(Error("INTERPRETER_REQUIRED"))?)
            .map_err(|_| Error("INVALID_ARGUMENTS"))?;
        let grants = flow_runtime::secrets::EnvironmentGrants::new(
            &Value::Array(secret_grants),
            profile.limits,
        )?
        .with_driver_resources(&driver_resources, profile.limits)?
        .with_result_reporting(if trusted_results {
            flow_model::result_reporting::ResultReporting::TrustedPythonV1
        } else {
            flow_model::result_reporting::ResultReporting::Restrictive
        });
        let mut command = json!({"schema_version":1,"command_id":intent,"workspace":header["workspace_id"],"operation":if operation=="run"{"run_source"}else{"compile_source"},
            "arguments":{"source":source.to_str().ok_or(Error("INVALID_ARGUMENTS"))?,"interpreter":interpreter.to_str().ok_or(Error("INVALID_ARGUMENTS"))?,"cwd":cwd.to_str().ok_or(Error("INVALID_ARGUMENTS"))?,"trust_project":true},"profile_id":profile.profile_id,"trust_grants":[],"expected_incarnation":header["incarnation"]});
        if operation == "plan" {
            command["arguments"]["plan_preparation"] = "BOUND_PLAN_V1".into();
        }
        if let Some(policy) = invocation_policy {
            command["arguments"]["invocation_policy"] = policy;
        }
        if let Some(partition) = partition {
            command["arguments"]["partition"] = partition;
        }
        if let Some(assignments) = task_partitions {
            command["arguments"]["task_partitions"] = assignments;
        }
        if let Some(targets) = &targets
            && operation == "run"
        {
            command["arguments"]["targets"] = targets.clone();
        }
        if reuse_eligible && operation == "run" {
            command["arguments"]["reuse_eligible"] = true.into();
        }
        if grants.metadata() != json!([]) {
            command["arguments"]["secret_grants"] = grants.metadata();
        }
        if trusted_results {
            command["arguments"]["result_reporting"] = grants.result_reporting().name().into();
        }
        if prepared_project {
            command["arguments"]["prepared_project"] = true.into();
        }
        if grants.resource_metadata() != json!([]) {
            command["arguments"]["driver_resources"] = grants.resource_metadata();
        }
        if let Some(prior) = snapshot.replay_source_command(&command)? {
            if let Some(capture) = &diagnostics {
                let _ = capture.write_to(std::io::stderr().lock());
            }
            if retain_task_logs {
                let _ = writeln!(
                    std::io::stderr().lock(),
                    "{{\"kind\":\"TASK_LOG_RETENTION\",\"status\":\"TASK_LOGS_REPLAY_UNCHANGED\"}}"
                );
            }
            prior
        } else {
            drop(snapshot);
            let mut store = flow_store::Store::open(&workspace, &profile)?;
            let result = flow_runtime::source::execute_with_completed_task_retention(
                &mut store,
                &profile,
                &command,
                &std::env::current_exe().map_err(|_| Error("READ_FAILED"))?,
                grants,
                diagnostics.as_mut(),
                retained.as_mut(),
            );
            let result = result.and_then(|compiled| {
                if operation == "plan" && compiled.get("validation_error").is_none() {
                    // Retain the same native owner/invocation clock from capture
                    // through binding; preview does not acquire a new allowance.
                    flow_runtime::saved_plan::prepare(
                        &mut store,
                        &profile,
                        &compiled,
                        plan_intent.as_deref().ok_or(Error("INVALID_INTENT"))?,
                        save_intent.as_deref().ok_or(Error("INVALID_INTENT"))?,
                        targets.as_ref(),
                        reuse_eligible,
                    )
                } else {
                    Ok(compiled)
                }
            });
            // Native workers have shut down on both success and error. Release
            // writer authority before ordinary external output/backpressure.
            drop(store);
            if let Some(capture) = &retained {
                let _ = capture.write_status(std::io::stderr().lock());
            }
            if let Some(capture) = &diagnostics {
                let _ = capture.write_to(std::io::stderr().lock());
            }
            result?
        }
    };
    let data = if data["source_status"] == "REJECTED" {
        flow_runtime::source::rejection_response(data)?
    } else {
        data
    };
    if operation == "plan" && data.get("validation_error").is_none() && data.get("plan").is_none() {
        let mut store = flow_store::Store::open(&workspace, &profile)?;
        let data = flow_runtime::saved_plan::prepare(
            &mut store,
            &profile,
            &data,
            plan_intent.as_deref().ok_or(Error("INVALID_INTENT"))?,
            save_intent.as_deref().ok_or(Error("INVALID_INTENT"))?,
            targets.as_ref(),
            reuse_eligible,
        )?;
        return Ok(Success {
            data,
            outcomes: command::no_domain_outcomes(),
        });
    }
    let outcomes = if data["workflow"].is_null() {
        command::no_domain_outcomes()
    } else {
        let mut fields = serde_json::Map::new();
        for name in [
            "execution",
            "required_outputs",
            "checks",
            "publication",
            "shutdown",
        ] {
            fields.insert(name.into(), data["workflow"][name].clone());
        }
        Value::Object(fields)
    };
    command::validate_outcomes(&outcomes)?;
    Ok(Success { data, outcomes })
}
