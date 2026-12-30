//! Candidate native scalar DAG driver, not the complete public run frontend.
#![forbid(unsafe_code)]
use flow_model::{
    Error, environment::Selection, json, profile, value::exact_fields, worker::Binding,
};
use flow_runtime::{
    python::PythonWorkflow,
    python_builder, python_worker,
    supervisor::{self, GatedChild},
};
use flow_store::{AdmissionSpec, Snapshot, Store};
use serde_json::Value;
use std::{
    io::{Read, Write},
    path::Path,
};
fn read(path: &str) -> Result<Vec<u8>, Error> {
    let mut data = Vec::new();
    std::fs::File::open(path)
        .map_err(|_| Error("INPUT_IO"))?
        .take(65537)
        .read_to_end(&mut data)
        .map_err(|_| Error("INPUT_IO"))?;
    if data.len() > 65536 {
        return Err(Error("RESOURCE_LIMIT"));
    }
    Ok(data)
}
fn pause(state: &str) -> Result<(), Error> {
    println!("{}", serde_json::json!({"state":state}));
    std::io::stdout().flush().map_err(|_| Error("CONTROL_IO"))?;
    let mut bytes = [0; 8];
    std::io::stdin()
        .read_exact(&mut bytes)
        .map_err(|_| Error("CONTROL_IO"))?;
    if &bytes != b"release\n" {
        return Err(Error("CONTROL_IO"));
    }
    Ok(())
}
fn event(domain: &str) -> Result<String, Error> {
    let mut bytes = [0; 16];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(&mut bytes))
        .map_err(|_| Error("ENTROPY_FAILED"))?;
    Ok(format!(
        "{domain}:r128:{}",
        flow_model::identity::hex(&bytes)
    ))
}

// Exercise the writer directly, deliberately bypassing coordinator forecasts.
// Retained gates are permitted but receive no task-execution frame.
fn probe_admissions(
    store: &mut Store<'_>,
    profile: &flow_model::profile::OperationalProfile,
    input: &Value,
    executable: &Path,
    mode: &str,
) -> Result<Value, Error> {
    let id = input["command"]["command_id"]
        .as_str()
        .ok_or(Error("ARGUMENTS"))?;
    let progress = store.workflow_progress(id)?;
    let initial = &progress["initial"];
    let interpreter = Path::new(input["interpreter"].as_str().ok_or(Error("ARGUMENTS"))?);
    let environment = python_builder::environment_record(interpreter, profile)?;
    let p = &environment["payload"];
    let owner = store.stamp();
    let mut gates = Vec::new();
    let mut attempts = Vec::new();
    for (index, (path, command_id)) in initial["task_commands"]
        .as_object()
        .ok_or(Error("ARGUMENTS"))?
        .iter()
        .enumerate()
    {
        if mode == "admission-retained-after-first-task" && progress["tasks"].get(path).is_some() {
            continue;
        }
        if mode == "cancel-unstarted" && input["task_path"] != path.as_str() {
            continue;
        }
        let selection = Selection {
            interpreter_identity: p["interpreter_identity"]
                .as_str()
                .ok_or(Error("ARGUMENTS"))?,
            interpreter_digest: p["interpreter_digest"].as_str().ok_or(Error("ARGUMENTS"))?,
            abi: p["abi"].as_str().ok_or(Error("ARGUMENTS"))?,
            profile_id: &profile.profile_id,
        };
        let mut command = serde_json::json!({"schema_version":1,"command_id":command_id,
            "workspace":input["command"]["workspace"],"operation":"run",
            "arguments":{"construction_id":input["command"]["arguments"]["construction_id"],
                "construction_request_digest":input["command"]["arguments"]["construction_request_digest"],
                "task_path":path,"workflow_id":id,"input_results":{}},
            "profile_id":profile.profile_id,"trust_grants":[],"expected_incarnation":owner.incarnation});
        if mode == "admission-retained-after-first-task" {
            // Use the ordinary dispatcher reference projection for this native
            // control too. Store still verifies every exact producer/input.
            let task = initial["construction"]["definition"]["payload"]["tasks"]
                .as_array()
                .ok_or(Error("ARGUMENTS"))?
                .iter()
                .find(|task| task["path"] == path.as_str())
                .ok_or(Error("ARGUMENTS"))?;
            let completed = progress["tasks"].as_object().ok_or(Error("ARGUMENTS"))?;
            let references = flow_model::dispatch::DispatchReferences::parse_with_lookup(
                task,
                flow_model::dispatch::InvocationReferences {
                    commands: &initial["task_commands"],
                    run_id: &initial["records"]["run"]["record_id"],
                },
                path,
                profile,
                profile.limit("parser_work")?,
                completed.len(),
                |path| completed.get(path),
            )?;
            command["arguments"]["input_results"] = references.input_results();
            let collections = references.input_collections();
            if collections.as_object().is_some_and(|map| !map.is_empty()) {
                command["arguments"]["input_collections"] = collections;
            }
        }
        if let Some(partition) = input["command"]["arguments"].get("partition") {
            command["arguments"]["partition"] = partition.clone();
        }
        let context = store.review_construction_task(
            &owner,
            &command,
            selection.interpreter_identity,
            selection.interpreter_digest,
            selection.abi,
        )?;
        let mut binding = Binding {
            channel_id: event("channel")?,
            incarnation: owner.incarnation.clone(),
            owner_generation: owner.generation as u64,
            run_id: initial["records"]["run"]["record_id"]
                .as_str()
                .ok_or(Error("ARGUMENTS"))?
                .to_owned(),
            attempt_id: event("attempt")?,
            segment_id: event("segment")?,
            task_path: path.clone(),
        };
        if mode == "admission-foreign-run" && index == 1 {
            binding.run_id = event("run")?;
        }
        let request = python_worker::task_request(
            interpreter,
            Path::new(
                context["execution_cwd"]
                    .as_str()
                    .ok_or(Error("ARGUMENTS"))?,
            ),
            &binding,
            profile,
        )?;
        let request = store.file_task_spawn_request(&context, request)?;
        let cancellation = if mode == "cancel-unstarted" {
            Some(store.cancel_unstarted_workflow_task(&owner, id, path)?)
        } else {
            None
        };
        match store.admit_construction_task(
            &owner,
            AdmissionSpec {
                command: &command,
                selection,
                binding: &binding,
                launch_intent_id: &event("command")?,
                spawn_request: &request,
            },
        ) {
            Ok(admitted) => {
                attempts.push(serde_json::json!({"path":path,"admission":admitted.receipt()}));
                let launch = store.admitted_task_launch(&admitted, &request)?;
                let mut gate = GatedChild::spawn(executable, &launch, &request, profile)?;
                store.register_admitted_process(&admitted, &launch, gate.process())?;
                gate.release(store.permit_launch(&launch)?)?;
                if matches!(
                    mode,
                    "admission-late-completion"
                        | "admission-after-durable-exit"
                        | "admission-retained-proposal"
                        | "admission-retain-after-observation"
                        | "admission-retained-after-first-task"
                ) {
                    let permit = store.task_execution_permit(&admitted)?;
                    let session =
                        flow_runtime::task_worker::TaskSession::connect(gate, &permit, profile)?;
                    let observed = session.execute(permit).map_err(|failure| failure.error())?;
                    if matches!(
                        mode,
                        "admission-retained-proposal"
                            | "admission-retain-after-observation"
                            | "admission-retained-after-first-task"
                    ) {
                        if mode == "admission-retain-after-observation" {
                            pause("NATIVE_EXIT_OBSERVED_BEFORE_RETENTION")?;
                        }
                        let local = observed.retain_scalar_proposal(store, &admitted, &launch)?;
                        pause("PROPOSAL_AND_NATIVE_EXIT_RETAINED")?;
                        return local.commit(store, &admitted);
                    }
                    if mode == "admission-after-durable-exit" {
                        let local = observed.observe_local_exit(store, &launch)?;
                        pause("PROCESS_EXIT_COMMITTED_BEFORE_TASK_COMPLETION")?;
                        return local.commit(store, &admitted);
                    }
                    pause("WORKER_EXIT_OBSERVED_BEFORE_DURABLE_EVIDENCE")?;
                    let permission_error = match store.task_execution_permit(&admitted) {
                        Ok(_) => return Err(Error("EXPECTED_REFUSAL")),
                        Err(error) => error.0,
                    };
                    let local = observed.observe_local_exit(store, &launch)?;
                    let receipt = local.commit(store, &admitted)?;
                    return Ok(
                        serde_json::json!({"permission_error":permission_error,"receipt":receipt}),
                    );
                }
                gates.push(gate);
                if mode == "admission-expired-permission" {
                    pause("ADMISSION_BEFORE_FRESH_TASK_PERMISSION")?;
                    let permission = match store.task_execution_permit(&admitted) {
                        Ok(_) => serde_json::json!({"permitted":true}),
                        Err(error) => serde_json::json!({"permission_error":error.0}),
                    };
                    attempts.last_mut().ok_or(Error("ARGUMENTS"))?["permission"] = permission;
                    break;
                }
                if mode == "admission-prepare-inputs" {
                    let permit = store.task_execution_permit(&admitted)?;
                    let value = match permit.prepare_inputs() {
                        Ok(value) => {
                            serde_json::json!({"prepared":true,"source_bytes":value["source_utf8"].as_str().ok_or(Error("ARGUMENTS"))?.len()})
                        }
                        Err(error) => serde_json::json!({"prepare_error":error.0}),
                    };
                    attempts.last_mut().ok_or(Error("ARGUMENTS"))?["preparation"] = value;
                    break;
                }
                if index == 0 && mode == "admission-pause" {
                    pause("FIRST_ADMISSION_PERMITTED")?;
                }
            }
            Err(error) => {
                let mut refusal = serde_json::json!({"path":path,"error":error.0});
                if let Some(cancellation) = cancellation {
                    refusal["cancellation"] = cancellation;
                }
                attempts.push(refusal);
                break;
            }
        }
    }
    let cleanup: Vec<_> = gates.iter_mut().map(|gate| gate.stop().as_json()).collect();
    Ok(serde_json::json!({"attempts":attempts,"cleanup":cleanup}))
}
fn run(args: &[String]) -> Result<Value, Error> {
    if args.len() != 5
        || ![
            "run",
            "after-intent",
            "recover-execution",
            "recover-execution-pause",
            "recover-cancel-finish",
            "recover-cancel-after-commit",
            "recover-sealed-family",
            "recover-direct-child-admission",
            "after-first-task",
            "after-branch-decision",
            "finish-after-two-tasks",
            "after-completion",
            "finish-before-steps",
            "inspect",
            "admission-boundary",
            "admission-prepare-inputs",
            "admission-foreign-run",
            "admission-pause",
            "admission-expired-permission",
            "admission-late-completion",
            "admission-after-durable-exit",
            "admission-retained-proposal",
            "admission-retain-after-observation",
            "admission-retained-after-first-task",
            "inspect-retained-proposal",
            "inspect-retained-proposal-held",
            "recover-retained-task",
            "recover-admission-retained-proposal",
            "inspect-task-completion",
            "cancel-unstarted",
            "cancel-unstarted-continue",
            "read-cancellation",
            "cancel-completed-task",
            "cancel-finish",
            "cancel-after-commit",
            "seal-after-producer",
            "run-sealed-children",
            "finish-sealed-family",
            "before-family-completion",
            "schedule-sealed-family",
            "schedule-owned-family",
            "recover-owned-family",
            "recover-before-family-completion",
            "after-owned-setup",
            "before-child-review",
            "schedule-after-first-child",
            "pause-after-first-child",
            "retain-expansion-seal",
            "recover-finalization",
            "reconcile-task-unknown",
            "inspect-task-unknown",
            "inspect-task-unknown-held",
            "standalone-task",
            "before-standalone-task",
            "before-cleanup-resolution",
            "resolve-cleanup",
            "before-workflow-prepare",
            "before-explicit-workflow-begin",
            "read-expansion-seal",
        ]
        .contains(&args[1].as_str())
    {
        return Err(Error("ARGUMENTS"));
    }
    // A budget-expiry proof names a file holding how far its invocation clock
    // has been moved forward, instead of sleeping past a short real budget.
    if let Some(path) = std::env::var_os("PYTHON_WORKFLOW_CLOCK_ADVANCE") {
        flow_store::invocation_clock_fixture::advance_from(path.into())?;
    }
    let profile = profile::parse(&read(&args[3])?, true)?;
    let input = json::parse(&read(&args[4])?, profile.limits)?;
    let cancellation_mode = matches!(
        args[1].as_str(),
        "cancel-unstarted"
            | "cancel-unstarted-continue"
            | "read-cancellation"
            | "cancel-completed-task"
            | "cancel-finish"
            | "cancel-after-commit"
            | "recover-cancel-finish"
            | "recover-cancel-after-commit"
    );
    let expansion_mode = matches!(
        args[1].as_str(),
        "seal-after-producer"
            | "read-expansion-seal"
            | "run-sealed-children"
            | "finish-sealed-family"
            | "before-family-completion"
            | "schedule-sealed-family"
            | "schedule-owned-family"
            | "recover-owned-family"
            | "recover-before-family-completion"
            | "after-owned-setup"
            | "before-child-review"
            | "schedule-after-first-child"
            | "pause-after-first-child"
            | "retain-expansion-seal"
    );
    let fields: &[&str] = if args[1] == "recover-direct-child-admission" {
        &["command", "interpreter", "child_command", "run_id", "cwd"]
    } else if matches!(
        args[1].as_str(),
        "schedule-owned-family"
            | "recover-owned-family"
            | "recover-before-family-completion"
            | "after-owned-setup"
    ) {
        &[
            "command",
            "interpreter",
            "task_path",
            "discovery_inputs",
            "discovery_intent",
            "seal_intent",
            "setup_task",
        ]
    } else if matches!(
        args[1].as_str(),
        "inspect-retained-proposal" | "inspect-retained-proposal-held" | "inspect-task-completion"
    ) {
        &["command", "interpreter", "task_command_id"]
    } else if args[1] == "before-explicit-workflow-begin" {
        &["command", "interpreter", "task_commands"]
    } else if expansion_mode {
        &[
            "command",
            "interpreter",
            "task_path",
            "discovery_inputs",
            "discovery_intent",
            "seal_intent",
        ]
    } else if cancellation_mode
        || matches!(
            args[1].as_str(),
            "reconcile-task-unknown"
                | "inspect-task-unknown"
                | "inspect-task-unknown-held"
                | "recover-retained-task"
        )
    {
        &["command", "interpreter", "task_path"]
    } else {
        &["command", "interpreter"]
    };
    exact_fields(input.as_object().ok_or(Error("ARGUMENTS"))?, fields)?;
    if args[1] == "recover-retained-task" {
        return Store::recover_retained_task_completion(
            Path::new(&args[2]),
            &profile,
            &input["command"],
            input["task_path"].as_str().ok_or(Error("ARGUMENTS"))?,
        );
    }
    if args[1] == "inspect-task-completion" {
        return Ok(Snapshot::open(Path::new(&args[2]), &profile)?
            .task_completion(
                input["task_command_id"]
                    .as_str()
                    .ok_or(Error("ARGUMENTS"))?,
            )?
            .unwrap_or(Value::Null));
    }
    if matches!(
        args[1].as_str(),
        "inspect-retained-proposal" | "inspect-retained-proposal-held"
    ) {
        let snapshot = Snapshot::open(Path::new(&args[2]), &profile)?;
        if args[1] == "inspect-retained-proposal-held" {
            pause("RETAINED_PROPOSAL_SNAPSHOT_CAPTURED")?;
        }
        return Ok(snapshot
            .retained_task_proposal(
                input["task_command_id"]
                    .as_str()
                    .ok_or(Error("ARGUMENTS"))?,
            )?
            .unwrap_or(Value::Null));
    }
    if args[1] == "recover-finalization" {
        return Store::recover_quiescent_workflow(Path::new(&args[2]), &profile, &input["command"]);
    }
    if matches!(
        args[1].as_str(),
        "reconcile-task-unknown" | "inspect-task-unknown" | "inspect-task-unknown-held"
    ) {
        let task_path = input["task_path"].as_str().ok_or(Error("ARGUMENTS"))?;
        return if args[1] == "reconcile-task-unknown" {
            Store::reconcile_quiescent_task_unknown(
                Path::new(&args[2]),
                &profile,
                &input["command"],
                task_path,
            )
        } else {
            let snapshot = Snapshot::open(Path::new(&args[2]), &profile)?;
            if args[1] == "inspect-task-unknown-held" {
                pause("UNKNOWN_SNAPSHOT_CAPTURED")?;
            }
            Ok(snapshot
                .workflow_task_unknown(&input["command"], task_path)?
                .unwrap_or(Value::Null))
        };
    }
    if matches!(
        args[1].as_str(),
        "standalone-task"
            | "before-standalone-task"
            | "before-cleanup-resolution"
            | "resolve-cleanup"
    ) {
        let mut store = Store::open(Path::new(&args[2]), &profile)?;
        if args[1] == "before-standalone-task" {
            pause("BEFORE_STANDALONE_TASK")?;
        }
        if args[1] == "resolve-cleanup" {
            return store.resolve_cleanup(&input["command"]);
        }
        let mut result = flow_runtime::python::run_standalone_task(
            &mut store,
            &profile,
            &input["command"],
            Path::new(input["interpreter"].as_str().ok_or(Error("ARGUMENTS"))?),
            &std::env::current_exe().map_err(|_| Error("EXECUTABLE_IO"))?,
            &flow_runtime::secrets::EnvironmentGrants::default(),
        )?;
        if input["command"]["arguments"]
            .get("cleanup_scope_id")
            .is_some()
        {
            if args[1] == "before-cleanup-resolution" {
                pause("CLEANUP_COMPLETION_COMMITTED")?;
            }
            result["cleanup_resolution"] = store.resolve_cleanup(&input["command"])?;
        }
        return Ok(result);
    }
    if args[1] == "read-expansion-seal" {
        return Ok(Snapshot::open(Path::new(&args[2]), &profile)?
            .workflow_expansion_seal(input["seal_intent"].as_str().ok_or(Error("ARGUMENTS"))?)?
            .unwrap_or(Value::Null));
    }
    if args[1] == "read-cancellation" {
        return Ok(Snapshot::open(Path::new(&args[2]), &profile)?
            .workflow_task_cancellation(
                input["command"]["command_id"]
                    .as_str()
                    .ok_or(Error("ARGUMENTS"))?,
                input["task_path"].as_str().ok_or(Error("ARGUMENTS"))?,
            )?
            .unwrap_or(Value::Null));
    }
    if args[1] == "inspect" {
        return Ok(Snapshot::open(Path::new(&args[2]), &profile)?
            .workflow_outcome(
                input["command"]["command_id"]
                    .as_str()
                    .ok_or(Error("ARGUMENTS"))?,
            )?
            .unwrap_or(Value::Null));
    }
    let mut store = if args[1].starts_with("recover-execution")
        || matches!(
            args[1].as_str(),
            "recover-owned-family"
                | "recover-direct-child-admission"
                | "recover-sealed-family"
                | "recover-cancel-finish"
                | "recover-cancel-after-commit"
                | "recover-before-family-completion"
                | "recover-admission-retained-proposal"
        ) {
        Store::recover_workflow_execution(Path::new(&args[2]), &profile, &input["command"])?
    } else {
        Store::open(Path::new(&args[2]), &profile)?
    };
    if args[1] == "recover-execution-pause" {
        pause("INVOCATION_SEGMENT_ACQUIRED")?;
    }
    if args[1] == "recover-direct-child-admission" {
        pause("SUCCESSOR_BEFORE_DIRECT_CHILD_ADMISSION")?;
        let interpreter = Path::new(input["interpreter"].as_str().ok_or(Error("ARGUMENTS"))?);
        let environment = python_builder::environment_record(interpreter, &profile)?;
        let p = &environment["payload"];
        let owner = store.stamp();
        let binding = Binding {
            channel_id: event("channel")?,
            incarnation: owner.incarnation.clone(),
            owner_generation: owner.generation as u64,
            run_id: input["run_id"]
                .as_str()
                .ok_or(Error("ARGUMENTS"))?
                .to_owned(),
            attempt_id: event("attempt")?,
            segment_id: event("segment")?,
            task_path: input["child_command"]["arguments"]["task_path"]
                .as_str()
                .ok_or(Error("ARGUMENTS"))?
                .to_owned(),
        };
        let spawn = python_worker::task_request(
            interpreter,
            Path::new(input["cwd"].as_str().ok_or(Error("ARGUMENTS"))?),
            &binding,
            &profile,
        )?;
        return store
            .admit_construction_task(
                &owner,
                AdmissionSpec {
                    command: &input["child_command"],
                    selection: Selection {
                        interpreter_identity: p["interpreter_identity"]
                            .as_str()
                            .ok_or(Error("ARGUMENTS"))?,
                        interpreter_digest: p["interpreter_digest"]
                            .as_str()
                            .ok_or(Error("ARGUMENTS"))?,
                        abi: p["abi"].as_str().ok_or(Error("ARGUMENTS"))?,
                        profile_id: &profile.profile_id,
                    },
                    binding: &binding,
                    launch_intent_id: &event("command")?,
                    spawn_request: &spawn,
                },
            )
            .map(|admitted| admitted.receipt().clone());
    }
    if args[1] == "before-explicit-workflow-begin" {
        pause("BEFORE_EXPLICIT_WORKFLOW_BEGIN")?;
        return store.begin_workflow(&input["command"], &event("run")?, &input["task_commands"]);
    }
    if args[1] == "before-workflow-prepare" {
        pause("BEFORE_WORKFLOW_PREPARE")?;
    }
    let executable = std::env::current_exe().map_err(|_| Error("EXECUTABLE_IO"))?;
    let mut workflow = PythonWorkflow::prepare(
        &mut store,
        &profile,
        &input["command"],
        Path::new(input["interpreter"].as_str().ok_or(Error("ARGUMENTS"))?),
        &executable,
    )?;
    if matches!(
        args[1].as_str(),
        "seal-after-producer"
            | "run-sealed-children"
            | "finish-sealed-family"
            | "before-family-completion"
            | "schedule-sealed-family"
            | "schedule-owned-family"
            | "recover-owned-family"
            | "recover-before-family-completion"
            | "after-owned-setup"
            | "before-child-review"
            | "schedule-after-first-child"
            | "pause-after-first-child"
            | "retain-expansion-seal"
    ) {
        // A composed development journey, deliberately reporting the missing
        // child execution boundary rather than labeling a seal as a mapped run.
        if matches!(
            args[1].as_str(),
            "schedule-owned-family" | "after-owned-setup"
        ) {
            let setup = workflow.step()?.ok_or(Error("EXPECTED_COMPLETION"))?;
            if setup["receipt"]["command"]["arguments"]["task_path"] != input["setup_task"] {
                return Err(Error("EXPECTED_SETUP_COMPLETION"));
            }
            if args[1] == "after-owned-setup" {
                pause("OWNED_SETUP_COMMITTED_BEFORE_PRODUCTION")?;
            }
        }
        let producer = workflow.step()?.ok_or(Error("EXPECTED_COMPLETION"))?;
        let names = input["discovery_inputs"]
            .as_array()
            .ok_or(Error("ARGUMENTS"))?
            .iter()
            .map(|name| name.as_str().map(str::to_owned).ok_or(Error("ARGUMENTS")))
            .collect::<Result<Vec<_>, _>>()?;
        let discovery_intent = input["discovery_intent"]
            .as_str()
            .ok_or(Error("ARGUMENTS"))?;
        workflow.publish_keyed_discovery(
            discovery_intent,
            producer["receipt"]["command"]["command_id"]
                .as_str()
                .ok_or(Error("EXPECTED_COMPLETION"))?,
            "result",
            &names,
        )?;
        let requests = [flow_store::KeyedExpansionRequest {
            template_path: input["task_path"].as_str().ok_or(Error("ARGUMENTS"))?,
            discovery_intent,
        }];
        let seal = workflow.seal_keyed_expansions(
            input["seal_intent"].as_str().ok_or(Error("ARGUMENTS"))?,
            &requests,
        )?;
        if args[1] == "before-child-review" {
            drop(workflow);
            let owner = store.stamp();
            let child = store.allocate_workflow_expansion_child(
                &owner,
                flow_store::ExpansionChildRequest {
                    workflow_id: input["command"]["command_id"]
                        .as_str()
                        .ok_or(Error("ARGUMENTS"))?,
                    seal_intent: input["seal_intent"].as_str().ok_or(Error("ARGUMENTS"))?,
                    template_path: input["task_path"].as_str().ok_or(Error("ARGUMENTS"))?,
                    ordinal: 0,
                    command_id: &event("command")?,
                },
            )?;
            pause("CHILD_ALLOCATED_BEFORE_REVIEW")?;
            let command = serde_json::json!({"schema_version":1,"operation":"run",
                "command_id":child["child"]["command_id"],"workspace":input["command"]["workspace"],
                "profile_id":profile.profile_id,"trust_grants":[],"expected_incarnation":owner.incarnation,
                "arguments":{"construction_id":input["command"]["arguments"]["construction_id"],
                    "construction_request_digest":input["command"]["arguments"]["construction_request_digest"],
                    "workflow_id":input["command"]["command_id"],"task_path":child["child"]["task"]["path"],"input_results":{}}});
            let environment = python_builder::environment_record(
                Path::new(input["interpreter"].as_str().ok_or(Error("ARGUMENTS"))?),
                &profile,
            )?;
            let p = &environment["payload"];
            return store.review_construction_task(
                &owner,
                &command,
                p["interpreter_identity"]
                    .as_str()
                    .ok_or(Error("ARGUMENTS"))?,
                p["interpreter_digest"].as_str().ok_or(Error("ARGUMENTS"))?,
                p["abi"].as_str().ok_or(Error("ARGUMENTS"))?,
            );
        }
        if args[1] == "retain-expansion-seal" {
            return Ok(
                serde_json::json!({"producer":producer,"seal":seal,"mapped_execution_complete":false}),
            );
        }
        if matches!(
            args[1].as_str(),
            "schedule-sealed-family"
                | "schedule-after-first-child"
                | "pause-after-first-child"
                | "schedule-owned-family"
                | "recover-owned-family"
        ) {
            let first = if matches!(
                args[1].as_str(),
                "schedule-after-first-child" | "pause-after-first-child"
            ) {
                Some(workflow.run_keyed_child(
                    input["seal_intent"].as_str().ok_or(Error("ARGUMENTS"))?,
                    input["task_path"].as_str().ok_or(Error("ARGUMENTS"))?,
                    0,
                )?)
            } else {
                None
            };
            if args[1] == "pause-after-first-child" {
                pause("FIRST_MAPPED_CHILD_COMMITTED")?;
            }
            let mut steps = Vec::new();
            while let Some(step) = workflow.step()? {
                steps.push(step);
            }
            let outcome = workflow.finish()?;
            let inspected = Snapshot::open(Path::new(&args[2]), &profile)?
                .workflow_outcome(
                    input["command"]["command_id"]
                        .as_str()
                        .ok_or(Error("ARGUMENTS"))?,
                )?
                .ok_or(Error("EXPECTED_COMPLETION"))?;
            return Ok(
                serde_json::json!({"producer":producer,"seal":seal,"steps":steps,
                "workflow":outcome,"inspected_workflow":inspected,"first":first}),
            );
        }
        if matches!(
            args[1].as_str(),
            "run-sealed-children"
                | "finish-sealed-family"
                | "before-family-completion"
                | "recover-before-family-completion"
        ) {
            let family_mode = args[1] != "run-sealed-children";
            let premature = if family_mode
                && seal["record"]["payload"]["templates"][0]["candidate_count"] != "0"
            {
                let error = workflow
                    .finish_keyed_family(input["task_path"].as_str().ok_or(Error("ARGUMENTS"))?)
                    .err()
                    .ok_or(Error("EXPECTED_INCOMPLETE_FAMILY"))?;
                if error != Error("WORKFLOW_INCOMPLETE") {
                    return Err(error);
                }
                Some(error.0)
            } else {
                None
            };
            let count = flow_model::worker::unsigned(
                seal["record"]["payload"]["templates"][0]["candidate_count"]
                    .as_str()
                    .ok_or(Error("CORRUPT_STORE"))?,
            )?;
            let mut children = Vec::new();
            for ordinal in 0..count {
                children.push(workflow.run_keyed_child(
                    input["seal_intent"].as_str().ok_or(Error("ARGUMENTS"))?,
                    input["task_path"].as_str().ok_or(Error("ARGUMENTS"))?,
                    ordinal,
                )?);
            }
            if matches!(
                args[1].as_str(),
                "before-family-completion" | "recover-before-family-completion"
            ) {
                pause("EXPANSION_CHILDREN_COMMITTED")?;
            }
            let finished = if family_mode {
                let family = workflow
                    .finish_keyed_family(input["task_path"].as_str().ok_or(Error("ARGUMENTS"))?)?;
                let outcome = workflow.finish()?;
                Some((family, outcome))
            } else {
                drop(workflow);
                None
            };
            let snapshot = Snapshot::open(Path::new(&args[2]), &profile)?;
            let mut inspected = Vec::new();
            for child in &children {
                inspected.push(
                    snapshot
                        .task_completion(
                            child["receipt"]["command"]["command_id"]
                                .as_str()
                                .ok_or(Error("CORRUPT_STORE"))?,
                        )?
                        .ok_or(Error("EXPECTED_COMPLETION"))?,
                );
            }
            if let Some((family, outcome)) = finished {
                let inspected_workflow = snapshot
                    .workflow_outcome(
                        input["command"]["command_id"]
                            .as_str()
                            .ok_or(Error("ARGUMENTS"))?,
                    )?
                    .ok_or(Error("EXPECTED_COMPLETION"))?;
                drop(snapshot);
                drop(store);
                let reopened = Store::open(Path::new(&args[2]), &profile)?;
                let recovered = reopened
                    .workflow_outcome(&input["command"])?
                    .ok_or(Error("EXPECTED_COMPLETION"))?;
                return Ok(
                    serde_json::json!({"producer":producer,"seal":seal,"children":children,
                    "inspected_children":inspected,"family":family,"workflow":outcome,
                    "inspected_workflow":inspected_workflow,"reopened_workflow":recovered,
                    "premature_family_error":premature,
                    "mapped_execution_complete":true}),
                );
            }
            return Ok(
                serde_json::json!({"producer":producer,"seal":seal,"children":children,
                "inspected_children":inspected,"workflow_finalization":"PENDING","mapped_execution_complete":false}),
            );
        }
        let blocker = workflow
            .step()
            .err()
            .ok_or(Error("EXPECTED_CHILD_ADMISSION_BLOCKER"))?;
        return Ok(serde_json::json!({"producer":producer,"seal":seal,
            "child_execution_blocker":blocker.0,"mapped_execution_complete":false}));
    }
    if args[1] == "cancel-completed-task" {
        let completed = workflow.step()?.ok_or(Error("EXPECTED_COMPLETION"))?;
        drop(workflow);
        let id = input["command"]["command_id"]
            .as_str()
            .ok_or(Error("ARGUMENTS"))?;
        let path = input["task_path"].as_str().ok_or(Error("ARGUMENTS"))?;
        let owner = store.stamp();
        let error = store
            .cancel_unstarted_workflow_task(&owner, id, path)
            .err()
            .ok_or(Error("EXPECTED_REFUSAL"))?;
        return Ok(serde_json::json!({"error":error.0,"completed":completed,
            "cancellation":store.workflow_task_cancellation(id, path)?}));
    }
    if args[1] == "cancel-unstarted-continue" {
        let path = input["task_path"].as_str().ok_or(Error("ARGUMENTS"))?;
        workflow.cancel_unstarted_task(path)?;
    }
    if args[1] == "cancel-unstarted" {
        drop(workflow);
        let id = input["command"]["command_id"]
            .as_str()
            .ok_or(Error("ARGUMENTS"))?;
        let path = input["task_path"].as_str().ok_or(Error("ARGUMENTS"))?;
        let owner = store.stamp();
        let admission = probe_admissions(
            &mut store,
            &profile,
            &input,
            &executable,
            "cancel-unstarted",
        )?;
        let cancellation = admission["attempts"][0]["cancellation"].clone();
        let replay = store.cancel_unstarted_workflow_task(&owner, id, path)?;
        let read = store.workflow_task_cancellation(id, path)?;
        let mut stale = owner.clone();
        stale.generation += 1;
        let error = store
            .cancel_unstarted_workflow_task(&stale, id, path)
            .err()
            .ok_or(Error("EXPECTED_REFUSAL"))?;
        return Ok(
            serde_json::json!({"cancellation":cancellation,"replay":replay,"read":read,
            "stale_owner_error":error.0,"admission":admission}),
        );
    }
    if args[1].starts_with("admission-") || args[1] == "recover-admission-retained-proposal" {
        if args[1] == "admission-retained-after-first-task" {
            workflow.step()?.ok_or(Error("EXPECTED_TASK"))?;
        }
        drop(workflow);
        let mode = if args[1] == "recover-admission-retained-proposal" {
            "admission-retained-proposal"
        } else {
            args[1].as_str()
        };
        return probe_admissions(&mut store, &profile, &input, &executable, mode);
    }
    if args[1] == "after-intent" {
        pause("WORKFLOW_INTENDED")?;
    }
    if args[1] == "finish-before-steps" {
        return workflow.finish();
    }
    let mut count = 0;
    if args[1] == "recover-cancel-finish" {
        pause("SUCCESSOR_BEFORE_UNSTARTED_CANCELLATION")?;
    }
    if matches!(
        args[1].as_str(),
        "cancel-finish"
            | "cancel-after-commit"
            | "recover-cancel-finish"
            | "recover-cancel-after-commit"
    ) {
        workflow.cancel_unstarted_task(input["task_path"].as_str().ok_or(Error("ARGUMENTS"))?)?;
    }
    if args[1] == "recover-cancel-after-commit" {
        pause("SUCCESSOR_CANCELLATION_COMMITTED")?;
    }
    if args[1] == "cancel-after-commit" {
        pause("ORIGINAL_CANCELLATION_COMMITTED")?;
    }
    while workflow.step()?.is_some() {
        count += 1;
        if count == 2 && args[1] == "finish-after-two-tasks" {
            return workflow.finish();
        }
        if count == 1 && args[1] == "after-first-task" {
            pause("WORKFLOW_FIRST_TASK_COMMITTED")?;
        }
        if count == 1 && args[1] == "after-branch-decision" {
            workflow.resolve_branches()?;
            pause("WORKFLOW_BRANCH_DECISION_COMMITTED")?;
        }
    }
    let result = workflow.finish()?;
    if args[1] == "after-completion" {
        pause("WORKFLOW_COMPLETED_BEFORE_ACK")?;
    }
    Ok(result)
}
fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("__native_gate") {
        std::process::exit(supervisor::gate_entry().unwrap_or(125));
    }
    match run(&args) {
        Ok(value) => println!("{value}"),
        Err(error) => {
            eprintln!("{}", error.0);
            std::process::exit(1)
        }
    }
}
