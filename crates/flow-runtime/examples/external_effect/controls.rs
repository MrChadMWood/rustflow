//! Real retained worker proposal through the existing supervisor/store APIs.
use super::*;
use flow_model::{environment::Selection, worker::Binding};
use flow_runtime::{python_builder, python_worker, task_worker::TaskSession};
use flow_store::AdmissionSpec;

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

pub(super) fn retain(
    store: &mut Store<'_>,
    p: &flow_model::profile::OperationalProfile,
    input: &Value,
    executable: &Path,
) -> Result<Value, Error> {
    let id = input["command"]["command_id"]
        .as_str()
        .ok_or(Error("ARGUMENTS"))?;
    let path = input["task_path"].as_str().ok_or(Error("ARGUMENTS"))?;
    let progress = store.workflow_progress(id)?;
    let initial = &progress["initial"];
    let owner = store.stamp();
    let interpreter = Path::new(input["interpreter"].as_str().ok_or(Error("ARGUMENTS"))?);
    let environment = python_builder::environment_record(interpreter, p)?;
    let payload = &environment["payload"];
    let selection = Selection {
        interpreter_identity: payload["interpreter_identity"]
            .as_str()
            .ok_or(Error("ARGUMENTS"))?,
        interpreter_digest: payload["interpreter_digest"]
            .as_str()
            .ok_or(Error("ARGUMENTS"))?,
        abi: payload["abi"].as_str().ok_or(Error("ARGUMENTS"))?,
        profile_id: &p.profile_id,
    };
    let mut command = json!({"schema_version":1,"command_id":initial["task_commands"][path],
        "workspace":input["command"]["workspace"],"operation":"run",
        "arguments":{"construction_id":input["command"]["arguments"]["construction_id"],
            "construction_request_digest":input["command"]["arguments"]["construction_request_digest"],
            "task_path":path,"workflow_id":id,"input_results":{}},
        "profile_id":p.profile_id,"trust_grants":[],"expected_incarnation":owner.incarnation});
    let task = initial["construction"]["definition"]["payload"]["tasks"]
        .as_array()
        .ok_or(Error("ARGUMENTS"))?
        .iter()
        .find(|task| task["path"] == path)
        .ok_or(Error("ARGUMENTS"))?;
    let completed = progress["tasks"].as_object().ok_or(Error("ARGUMENTS"))?;
    let references = flow_model::dispatch::DispatchReferences::parse_with_lookup(
        task,
        flow_model::dispatch::InvocationReferences {
            commands: &initial["task_commands"],
            run_id: &initial["records"]["run"]["record_id"],
        },
        path,
        p,
        p.limit("parser_work")?,
        completed.len(),
        |path| completed.get(path),
    )?;
    command["arguments"]["input_results"] = references.input_results();
    let collections = references.input_collections();
    if collections.as_object().is_some_and(|map| !map.is_empty()) {
        command["arguments"]["input_collections"] = collections;
    }
    let context = store.review_construction_task(
        &owner,
        &command,
        selection.interpreter_identity,
        selection.interpreter_digest,
        selection.abi,
    )?;
    let binding = Binding {
        channel_id: event("channel")?,
        incarnation: owner.incarnation.clone(),
        owner_generation: owner.generation as u64,
        run_id: initial["records"]["run"]["record_id"]
            .as_str()
            .ok_or(Error("ARGUMENTS"))?
            .to_owned(),
        attempt_id: event("attempt")?,
        segment_id: event("segment")?,
        task_path: path.to_owned(),
    };
    let request = python_worker::task_request(
        interpreter,
        Path::new(
            context["execution_cwd"]
                .as_str()
                .ok_or(Error("ARGUMENTS"))?,
        ),
        &binding,
        p,
    )?;
    let request = store.file_task_spawn_request(&context, request)?;
    let admitted = store.admit_construction_task(
        &owner,
        AdmissionSpec {
            command: &command,
            selection,
            binding: &binding,
            launch_intent_id: &event("command")?,
            spawn_request: &request,
        },
    )?;
    let launch = store.admitted_task_launch(&admitted, &request)?;
    if input["skip_arm"] != true {
        store.arm_external_effect(&admitted)?;
    }
    let mut gate = supervisor::GatedChild::spawn(executable, &launch, &request, p)?;
    store.register_admitted_process(&admitted, &launch, gate.process())?;
    let live_controls = if input["check_nonexecution"] == true {
        Some(nonexecution_controls(store, id, path)?)
    } else {
        None
    };
    if input["pause_permission"] == true {
        pause(
            &json!({"command_id":admitted.receipt()["command_id"],"launch_id":admitted.receipt()["launch_intent_id"]}),
        )?;
    }
    if input["arm_after_pause"] == true {
        if let Err(error) = store.arm_external_effect(&admitted) {
            return Ok(
                json!({"gate":"native_effect_arm","error":error.0,"admission":admitted.receipt()}),
            );
        }
    }
    let permit = match store.permit_launch(&launch) {
        Ok(permit) => permit,
        Err(error) => {
            return Ok(
                json!({"gate":"native_launch_permission","error":error.0,"admission":admitted.receipt()}),
            );
        }
    };
    gate.release(permit)?;
    let permit = store.task_execution_permit(&admitted)?;
    let session = TaskSession::connect(gate, &permit, p)?;
    let observed = session.execute(permit).map_err(|failure| failure.error())?;
    let local = if input["ordinary_completion"] == true {
        observed.observe_local_exit(store, &launch)?
    } else {
        observed.retain_scalar_proposal(store, &admitted, &launch)?
    };
    let proposal = local.proposal().clone();
    let process = local.process_receipt().clone();
    let quiescent_controls = if input["check_nonexecution"] == true {
        Some(nonexecution_controls(store, id, path)?)
    } else {
        None
    };
    let completion = match local.commit(store, &admitted) {
        Ok(value) => value,
        Err(error) => json!({"error":error.0}),
    };
    if input["observe_before_close"] == true {
        store.observe_external_effect_completion(&admitted, &proposal, &process)?;
    }
    Ok(
        json!({"admission":admitted.receipt(),"proposal":proposal,"completion":completion,
        "live_controls":live_controls,"quiescent_controls":quiescent_controls}),
    )
}

fn nonexecution_controls(
    store: &mut Store<'_>,
    workflow: &str,
    path: &str,
) -> Result<Value, Error> {
    let owner = store.stamp();
    let cancellation = match store.cancel_unstarted_workflow_task(&owner, workflow, path) {
        Ok(value) => value,
        Err(error) => json!({"error":error.0}),
    };
    let branches = match store.resolve_workflow_branches(workflow) {
        Ok(value) => json!(value),
        Err(error) => json!({"error":error.0}),
    };
    Ok(json!({"cancellation":cancellation,"branches":branches}))
}
