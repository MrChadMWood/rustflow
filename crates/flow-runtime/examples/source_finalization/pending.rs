//! Diagnostic composition for the closed-child/pending-parent boundary.
//! Deliberately no runtime hook, alternate scheduler or parent publication.
use flow_model::{
    Error, capture_policy, execution_policy, identity, profile::OperationalProfile,
    source::CapturedSource, worker::Binding,
};
use flow_runtime::{
    python::PythonWorkflow,
    python_builder::{self, BuilderSession},
    source,
    supervisor::GatedChild,
};
use flow_store::Store;
use serde_json::{Value, json};
use std::{io::Read, os::unix::fs::MetadataExt, path::Path};

fn event(domain: &str) -> Result<String, Error> {
    let mut bytes = [0; 16];
    std::fs::File::open("/dev/urandom")
        .and_then(|mut file| file.read_exact(&mut bytes))
        .map_err(|_| Error("ENTROPY_FAILED"))?;
    Ok(format!("{domain}:r128:{}", identity::hex(&bytes)))
}

pub(super) fn execute_children<'p>(
    store: &mut Store<'p>,
    profile: &'p OperationalProfile,
    command: &Value,
    executable: &Path,
) -> Result<Value, Error> {
    execute_until(store, profile, command, executable, Stop::Children)
}

pub(super) fn intend_workflow<'p>(
    store: &mut Store<'p>,
    profile: &'p OperationalProfile,
    command: &Value,
    executable: &Path,
) -> Result<Value, Error> {
    execute_until(store, profile, command, executable, Stop::WorkflowIntent)
}

pub(super) fn commit_construction<'p>(
    store: &mut Store<'p>,
    profile: &'p OperationalProfile,
    command: &Value,
    executable: &Path,
) -> Result<Value, Error> {
    execute_until(store, profile, command, executable, Stop::Construction)
}

pub(super) fn execute_steps<'p>(
    store: &mut Store<'p>,
    profile: &'p OperationalProfile,
    command: &Value,
    executable: &Path,
    steps: u8,
) -> Result<Value, Error> {
    if !(1..=3).contains(&steps) {
        return Err(Error("ARGUMENTS"));
    }
    execute_until(store, profile, command, executable, Stop::Steps(steps))
}

enum Stop {
    Construction,
    WorkflowIntent,
    Children,
    Steps(u8),
    DeclaredMetadata(bool),
}

pub(super) fn declared_metadata<'p>(
    store: &mut Store<'p>,
    profile: &'p OperationalProfile,
    command: &Value,
    executable: &Path,
    seal: bool,
) -> Result<Value, Error> {
    if profile.limit("worker_count")? != 1 {
        return Err(Error("ARGUMENTS"));
    }
    execute_until(
        store,
        profile,
        command,
        executable,
        Stop::DeclaredMetadata(seal),
    )
}

fn execute_until<'p>(
    store: &mut Store<'p>,
    profile: &'p OperationalProfile,
    command: &Value,
    executable: &Path,
    stop: Stop,
) -> Result<Value, Error> {
    // Keep the diagnostic bounded to the ordinary run fixture. Exact SOURCE
    // joins in Store, rather than this driver, authenticate all child wiring.
    let args = &command["arguments"];
    if command["operation"] != "run_source"
        || args.as_object().is_none_or(|args| {
            args.len()
                != 4 + usize::from(args.contains_key("invocation_policy"))
                    + usize::from(args.contains_key("targets"))
                || !["source", "interpreter", "cwd", "trust_project"]
                    .iter()
                    .all(|key| args.contains_key(*key))
        })
    {
        return Err(Error("ARGUMENTS"));
    }
    let path = |key: &str| args[key].as_str().map(Path::new).ok_or(Error("ARGUMENTS"));
    if !std::fs::metadata(path("cwd")?)
        .map_err(|_| Error("READ_FAILED"))?
        .is_dir()
    {
        return Err(Error("UNSUPPORTED_INPUT"));
    }
    let source_policy = capture_policy::record(profile)?;
    let file = source::open_regular(path("source")?)?;
    let before = file.metadata().map_err(|_| Error("READ_FAILED"))?;
    let cap = flow_store::source_capture_budget(profile)?;
    let mut bytes = Vec::new();
    file.take(cap.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))? as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("READ_FAILED"))?;
    if bytes.len() > cap {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let after =
        std::fs::metadata(path("source")?).map_err(|_| Error("SOURCE_CHANGED_DURING_CAPTURE"))?;
    let stamp = |m: &std::fs::Metadata| {
        (
            m.dev(),
            m.ino(),
            m.len(),
            m.mtime(),
            m.mtime_nsec(),
            m.ctime(),
            m.ctime_nsec(),
        )
    };
    if stamp(&before) != stamp(&after) {
        return Err(Error("SOURCE_CHANGED_DURING_CAPTURE"));
    }
    let captured = CapturedSource::capture(
        &bytes,
        "python",
        source_policy["record_id"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?,
        profile.limits,
        cap,
    )?;
    let source_id = captured.record()["record_id"]
        .as_str()
        .ok_or(Error("INVALID_RECORD"))?
        .to_owned();
    let text =
        std::str::from_utf8(captured.bytes()).map_err(|_| Error("INVALID_SOURCE_ENCODING"))?;
    if flow_model::prepared_project::parse(text, profile.limits)?.is_some() {
        return Err(Error("PREPARED_PROJECT_NOT_AUTHORIZED"));
    }
    let environment = python_builder::environment_for_source(path("interpreter")?, profile, text)?;
    let mut children = serde_json::Map::new();
    for role in [
        "capture_policy",
        "execution_policy",
        "capture",
        "environment",
        "approval",
        "construction",
        "launch",
        "workflow",
    ] {
        children.insert(role.into(), event("command")?.into());
    }
    let children = Value::Object(children);
    let child = |role: &str| {
        children[role]
            .as_str()
            .ok_or(Error("INVALID_COMMAND_INTENT"))
    };
    store.begin_source_command(
        command,
        &children,
        &source_id,
        environment["record_id"]
            .as_str()
            .ok_or(Error("INVALID_RECORD"))?,
    )?;
    let owner = store.stamp();
    store.register_source_capture_policy(&owner, child("capture_policy")?, &source_policy)?;
    let policy = execution_policy::record(profile)?;
    store.register_task_execution_policy(&owner, child("execution_policy")?, &policy)?;
    let mut capture = store.prepare_source_capture(&owner, child("capture")?, captured)?;
    capture.install()?;
    capture.commit()?;
    store.register_environment(&owner, child("environment")?, &environment)?;
    let scope =
        json!({"source_snapshot_ids":[source_id],"environment_id":environment["record_id"]});
    let approval = store.approve_trusted_compile(&owner, child("approval")?, &scope)?;
    let approval_id = approval["record"]["record_id"]
        .as_str()
        .ok_or(Error("INVALID_RECORD"))?;
    let binding = Binding {
        channel_id: event("channel")?,
        incarnation: owner.incarnation.clone(),
        owner_generation: owner.generation as u64,
        run_id: event("run")?,
        attempt_id: event("attempt")?,
        segment_id: event("segment")?,
        task_path: "builder/source".into(),
    };
    let request = python_builder::request(
        path("interpreter")?,
        path("cwd")?,
        &binding,
        profile,
        &json!({"source_id":source_id,"environment_id":environment["record_id"],"approval_id":approval_id,"policy_id":policy["record_id"]}),
    )?;
    let compile_command = json!({"operation":"trusted_builder","arguments":args,"profile_id":profile.profile_id,"trust_project":true});
    store.begin_construction(&owner, child("construction")?, &compile_command,
        &json!({"source_id":source_id,"environment_id":environment["record_id"],"approval_id":approval_id,"policy_id":policy["record_id"],
            "launch_id":child("launch")?,"launch_request_digest":identity::blob_digest(&identity::canonical(&request,profile.limits)?)}))?;
    let launch = store.begin_launch(child("launch")?, &request)?;
    let mut gate = GatedChild::spawn(executable, &launch, &request, profile)?;
    store.register_launch(&launch, gate.process())?;
    gate.release(store.permit_launch(&launch)?)?;
    let compilation = BuilderSession::connect(gate, profile)?
        .with_provider_resources(&json!([]))?
        .compile(
            store.compile_authorization(approval_id, &scope)?,
            &scope,
            policy["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?,
            profile,
        );
    let compiled = match compilation {
        Ok(compiled) => compiled,
        Err(failure) => {
            return source::rejection_response(
                failure.reject_source(store, &launch, command, profile)?,
            );
        }
    }
    .observe(store, &launch)?
    .commit(store, child("construction")?)?;
    if matches!(stop, Stop::Construction) {
        return Ok(
            json!({"state":"CONSTRUCTION_COMMITTED_WORKFLOW_ABSENT","children":children,
            "construction_request_digest":compiled["receipt"]["request_digest"]}),
        );
    }
    let workflow_command = store.source_workflow_request(command)?;
    let mut workflow = PythonWorkflow::prepare(
        store,
        profile,
        &workflow_command,
        path("interpreter")?,
        executable,
    )?;
    if matches!(stop, Stop::WorkflowIntent) {
        drop(workflow);
        return Ok(
            json!({"state":"WORKFLOW_INTENDED_PARENT_PENDING","children":children,"workflow_command":workflow_command}),
        );
    }
    if let Stop::Steps(count) = stop {
        // Fixed finite diagnostic cut through ordinary steps. Tests use the
        // single-worker profile, then physically lose this controller before
        // explicitly recovering. No production pause hook or second scheduler.
        for _ in 0..count {
            workflow.step()?.ok_or(Error("WORKFLOW_ALREADY_COMPLETE"))?;
        }
        drop(workflow);
        return Ok(json!({"state":"WORKFLOW_STEPPED_PARENT_PENDING",
            "children":children,"workflow_command":workflow_command,"steps":count}));
    }
    if let Stop::DeclaredMetadata(seal) = stop {
        // One ordinary producer step, then existing metadata APIs only. The
        // finite protocol pauses outside all native transactions for SIGKILL;
        // no production fault hook, child dispatcher or execution acquisition.
        workflow.step()?.ok_or(Error("WORKFLOW_ALREADY_COMPLETE"))?;
        drop(workflow);
        let id = workflow_command["command_id"]
            .as_str()
            .ok_or(Error("ARGUMENTS"))?;
        if seal {
            if !store.activate_declared_keyed_expansions(id)? {
                return Err(Error("WORKFLOW_NOT_READY"));
            }
        } else {
            let progress = store.workflow_progress_view(id)?;
            let initial = progress.initial();
            let declarations = initial["construction"]["definition"]["payload"]["keyed_expansions"]
                ["templates"]
                .as_array()
                .ok_or(Error("ARGUMENTS"))?;
            if declarations.len() != 1 {
                return Err(Error("ARGUMENTS"));
            }
            let declaration = &declarations[0];
            let path = declaration["task_path"]
                .as_str()
                .ok_or(Error("ARGUMENTS"))?;
            let role = &initial["declared_expansions"]["templates"][path];
            let inputs = declaration["input_names"]
                .as_array()
                .ok_or(Error("ARGUMENTS"))?
                .iter()
                .map(|name| name.as_str().map(str::to_owned).ok_or(Error("ARGUMENTS")))
                .collect::<Result<Vec<_>, _>>()?;
            let prepared = store.prepare_keyed_discovery(
                role["producer_command_id"]
                    .as_str()
                    .ok_or(Error("ARGUMENTS"))?,
                declaration["producer"]["output_name"]
                    .as_str()
                    .ok_or(Error("ARGUMENTS"))?,
                &inputs,
            )?;
            let owner = store.stamp();
            store.publish_keyed_discovery(
                &owner,
                role["discovery_intent"]
                    .as_str()
                    .ok_or(Error("ARGUMENTS"))?,
                prepared,
            )?;
        }
        return Ok(
            json!({"state":if seal {"DECLARED_SEALED_PARENT_PENDING"} else {"DECLARED_DISCOVERED_PARENT_PENDING"},
            "children":children,"workflow_command":workflow_command}),
        );
    }
    while workflow.step()?.is_some() {}
    let outcome = workflow.finish()?;
    Ok(json!({"state":"CHILDREN_COMPLETED_PARENT_PENDING","children":children,"workflow":outcome}))
}
