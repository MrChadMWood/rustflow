//! Public source command composition over the existing compiler/coordinator.
use crate::{
    python::{PythonWorkflow, event},
    python_builder::{self, BuilderSession},
    supervisor::GatedChild,
};
use flow_model::{
    Error, capture_policy, execution_policy, identity, profile::OperationalProfile,
    source::CapturedSource, worker::Binding,
};
use flow_store::Store;
use serde_json::{Value, json};
use std::{fs::File, io::Read, os::unix::fs::MetadataExt, path::Path};
mod diagnostics;
pub use diagnostics::{CompletedTaskLogCapture, TaskLogCapture};

/// Finite regular-file input boundary for SOURCE and its explicit profile.
pub fn open_regular(path: &Path) -> Result<File, Error> {
    let file: File = rustix::fs::open(
        path,
        rustix::fs::OFlags::RDONLY
            | rustix::fs::OFlags::NOFOLLOW
            | rustix::fs::OFlags::CLOEXEC
            | rustix::fs::OFlags::NONBLOCK,
        rustix::fs::Mode::empty(),
    )
    .map_err(|_| Error("READ_FAILED"))?
    .into();
    if !file.metadata().map_err(|_| Error("READ_FAILED"))?.is_file() {
        return Err(Error("UNSUPPORTED_INPUT"));
    }
    Ok(file)
}
fn capture(
    path: &Path,
    policy: &str,
    profile: &OperationalProfile,
) -> Result<CapturedSource, Error> {
    let file = open_regular(path)?;
    let before = file.metadata().map_err(|_| Error("READ_FAILED"))?;
    if !before.is_file() {
        return Err(Error("UNSUPPORTED_INPUT"));
    }
    let cap = flow_store::source_capture_budget(profile)?;
    let mut bytes = Vec::new();
    file.take(cap.checked_add(1).ok_or(Error("RESOURCE_LIMIT"))? as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| Error("READ_FAILED"))?;
    if bytes.len() > cap {
        return Err(Error("RESOURCE_LIMIT"));
    }
    let after = std::fs::metadata(path).map_err(|_| Error("SOURCE_CHANGED_DURING_CAPTURE"))?;
    if (
        before.dev(),
        before.ino(),
        before.len(),
        before.mtime(),
        before.mtime_nsec(),
        before.ctime(),
        before.ctime_nsec(),
    ) != (
        after.dev(),
        after.ino(),
        after.len(),
        after.mtime(),
        after.mtime_nsec(),
        after.ctime(),
        after.ctime_nsec(),
    ) {
        return Err(Error("SOURCE_CHANGED_DURING_CAPTURE"));
    }
    CapturedSource::capture(&bytes, "python", policy, profile.limits, cap)
}
pub fn execute<'p>(
    store: &mut Store<'p>,
    profile: &'p OperationalProfile,
    command: &Value,
    executable: &Path,
) -> Result<Value, Error> {
    execute_with_grants(
        store,
        profile,
        command,
        executable,
        crate::secrets::EnvironmentGrants::default(),
    )
}
pub fn execute_with_grants<'p>(
    store: &mut Store<'p>,
    profile: &'p OperationalProfile,
    command: &Value,
    executable: &Path,
    grants: crate::secrets::EnvironmentGrants,
) -> Result<Value, Error> {
    execute_with_grants_and_diagnostics(store, profile, command, executable, grants, None)
}

/// Execute normally, optionally capturing bounded, transient native task logs.
/// Capture never performs IO, changes authority or replaces an execution error.
/// Only newly completed tasks are covered, including those preceding an error.
pub fn execute_with_grants_and_diagnostics<'p>(
    store: &mut Store<'p>,
    profile: &'p OperationalProfile,
    command: &Value,
    executable: &Path,
    grants: crate::secrets::EnvironmentGrants,
    diagnostics: Option<&mut TaskLogCapture>,
) -> Result<Value, Error> {
    execute_with_completed_task_retention(
        store,
        profile,
        command,
        executable,
        grants,
        diagnostics,
        None,
    )
}

/// Explicit optional completed-task consumer. Existing callers (including
/// transient capture) retain their original signature, ordering and no-IO path.
pub fn execute_with_completed_task_retention<'p>(
    store: &mut Store<'p>,
    profile: &'p OperationalProfile,
    command: &Value,
    executable: &Path,
    grants: crate::secrets::EnvironmentGrants,
    diagnostics: Option<&mut TaskLogCapture>,
    retained: Option<&mut CompletedTaskLogCapture>,
) -> Result<Value, Error> {
    execute_with_enrollments(
        store,
        profile,
        command,
        executable,
        grants,
        SourceExecutionOptions {
            diagnostics,
            retained,
            ..Default::default()
        },
    )
}

/// Explicit native enrollment after captured construction and before scheduling.
/// Each approval uses the existing immutable workflow/task effect subject. The
/// caller still supplies SOURCE execution trust and private credential grants.
/// Enrollment is atomic per approval, not per slice: a later refusal may leave
/// an explicitly approved prefix. The loop completes before `workflow.step`, so
/// such a refusal dispatches no tasks through this execution call.
pub fn execute_with_effects<'p>(
    store: &mut Store<'p>,
    profile: &'p OperationalProfile,
    command: &Value,
    executable: &Path,
    grants: crate::secrets::EnvironmentGrants,
    effects: &[(String, flow_model::effects::EffectRequest)],
) -> Result<Value, Error> {
    if command["operation"] != "run_source" {
        return Err(Error("INVALID_COMMAND_INTENT"));
    }
    execute_with_enrollments(
        store,
        profile,
        command,
        executable,
        grants,
        SourceExecutionOptions {
            effects,
            ..Default::default()
        },
    )
}

pub(crate) fn execute_retained_validation<'p>(
    store: &mut Store<'p>,
    profile: &'p OperationalProfile,
    command: &Value,
    executable: &Path,
    grants: crate::secrets::EnvironmentGrants,
    captured: CapturedSource,
) -> Result<Value, Error> {
    if command["operation"] != "compile_source" {
        return Err(Error("INVALID_COMMAND_INTENT"));
    }
    execute_with_enrollments(
        store,
        profile,
        command,
        executable,
        grants,
        SourceExecutionOptions {
            retained_source: Some(captured),
            ..Default::default()
        },
    )
}

#[derive(Default)]
struct SourceExecutionOptions<'a> {
    diagnostics: Option<&'a mut TaskLogCapture>,
    retained: Option<&'a mut CompletedTaskLogCapture>,
    effects: &'a [(String, flow_model::effects::EffectRequest)],
    retained_source: Option<CapturedSource>,
}

fn execute_with_enrollments<'p>(
    store: &mut Store<'p>,
    profile: &'p OperationalProfile,
    command: &Value,
    executable: &Path,
    grants: crate::secrets::EnvironmentGrants,
    options: SourceExecutionOptions<'_>,
) -> Result<Value, Error> {
    let SourceExecutionOptions {
        mut diagnostics,
        mut retained,
        effects,
        retained_source,
    } = options;
    if flow_model::result_reporting::ResultReporting::parse(
        command["arguments"].get("result_reporting"),
    )? != grants.result_reporting()
    {
        return Err(Error("RESULT_REPORTING_BINDING_MISMATCH"));
    }
    if command["arguments"]
        .get("secret_grants")
        .cloned()
        .unwrap_or_else(|| json!([]))
        != grants.metadata()
    {
        return Err(Error("SECRET_GRANT_BINDING_MISMATCH"));
    }
    if command["arguments"]
        .get("driver_resources")
        .cloned()
        .unwrap_or_else(|| json!([]))
        != grants.resource_metadata()
    {
        return Err(Error("DRIVER_GRANT_BINDING_MISMATCH"));
    }
    if let Some(prior) = store.source_outcome(command)? {
        if prior["source_status"] == "REJECTED" {
            return rejection_response(prior);
        }
        return Ok(prior);
    }
    let args = &command["arguments"];
    let path = |key: &str| {
        args[key]
            .as_str()
            .map(Path::new)
            .ok_or(Error("INVALID_COMMAND_INTENT"))
    };
    if !std::fs::metadata(path("cwd")?)
        .map_err(|_| Error("READ_FAILED"))?
        .is_dir()
    {
        return Err(Error("UNSUPPORTED_INPUT"));
    }
    let source_policy = capture_policy::record(profile)?;
    let captured = if let Some(captured) = retained_source {
        if captured.record()["payload"]["capture_policy_id"] != source_policy["record_id"] {
            return Err(Error("STALE_PLAN"));
        }
        captured
    } else {
        capture(
            path("source")?,
            source_policy["record_id"]
                .as_str()
                .ok_or(Error("INVALID_RECORD"))?,
            profile,
        )?
    };
    let source_id = captured.record()["record_id"]
        .as_str()
        .ok_or(Error("INVALID_RECORD"))?
        .to_owned();
    let source_text =
        std::str::from_utf8(captured.bytes()).map_err(|_| Error("INVALID_SOURCE_ENCODING"))?;
    if flow_model::prepared_project::parse(source_text, profile.limits)?.is_some()
        && args.get("prepared_project") != Some(&Value::Bool(true))
    {
        return Err(Error("PREPARED_PROJECT_NOT_AUTHORIZED"));
    }
    let environment =
        python_builder::environment_for_source(path("interpreter")?, profile, source_text)?;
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
    store.begin_construction(&owner,child("construction")?,&compile_command,&json!({"source_id":source_id,"environment_id":environment["record_id"],"approval_id":approval_id,"policy_id":policy["record_id"],
        "launch_id":child("launch")?,"launch_request_digest":identity::blob_digest(&identity::canonical(&request,profile.limits)?)}))?;
    let launch = store.begin_launch(child("launch")?, &request)?;
    let mut gate = GatedChild::spawn(executable, &launch, &request, profile)?;
    store.register_launch(&launch, gate.process())?;
    gate.release(store.permit_launch(&launch)?)?;
    let compilation = BuilderSession::connect(gate, profile)?
        .with_provider_resources(&grants.resource_metadata())?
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
            let rejected = failure.reject_source(store, &launch, command, profile)?;
            return rejection_response(rejected);
        }
    }
    .observe(store, &launch)?
    .commit(store, child("construction")?)?;
    if command["operation"] == "run_source" {
        let workflow_command = store.source_workflow_request(command)?;
        if command["arguments"].get("targets").is_some()
            && let Err(error) = flow_model::workflow::selected_paths(
                &workflow_command,
                &compiled["receipt"]["definition"],
                profile,
            )
        {
            if error == Error("WORKFLOW_TARGET_NOT_FOUND") {
                store.reject_source_selection(
                    command["command_id"]
                        .as_str()
                        .ok_or(Error("INVALID_COMMAND_INTENT"))?,
                )?;
            }
            return Err(error);
        }
        let preparation = PythonWorkflow::prepare_with_grants(
            store,
            profile,
            &workflow_command,
            path("interpreter")?,
            executable,
            grants,
        );
        let mut workflow = match preparation {
            Ok(workflow) => workflow,
            Err(error)
                if matches!(
                    error.0,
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
                        | "PARTITION_REFERENCE_UNAVAILABLE_AT_CUT"
                ) || flow_core::partition::predecessor::declaration_rejection(error.0)
                    .is_some() =>
            {
                drop(preparation);
                let rejected = store.reject_source_partition_selection(
                    command["command_id"]
                        .as_str()
                        .ok_or(Error("INVALID_COMMAND_INTENT"))?,
                )?;
                return rejection_response(rejected);
            }
            Err(error) => return Err(error),
        };
        for (path, request) in effects {
            workflow.approve_external_effect(path, request)?;
        }
        while let Some(completion) = workflow.step()? {
            if let Some(capture) = diagnostics.as_deref_mut() {
                capture.observe(&completion);
            }
            if let Some(capture) = retained.as_deref_mut() {
                // step returned only after native commit and log quiescence.
                // A successful optional sync precedes the next admission step.
                capture.observe(
                    &mut workflow,
                    command["command_id"].as_str().unwrap_or(""),
                    &completion,
                    profile,
                );
            }
        }
        workflow.finish()?;
    }
    store.finish_source_command(
        command["command_id"]
            .as_str()
            .ok_or(Error("INVALID_COMMAND_INTENT"))?,
    )
}

/// The same immutable rejection is rendered by initial execution, replay and
/// passive SOURCE inspection. Historical errors never cause another import.
pub fn rejection_response(value: Value) -> Result<Value, Error> {
    if value["rejection_stage"] == "BUILDER_VALIDATION" {
        return Ok(json!({"validation_error":value["diagnostic"],"workflow":null}));
    }
    if let Some(error) = value["rejection_code"]
        .as_str()
        .and_then(flow_core::partition::predecessor::declaration_rejection)
    {
        return Err(error);
    }
    Err(match value["rejection_code"].as_str() {
        Some("RESOURCE_LIMIT") => Error("RESOURCE_LIMIT"),
        Some("WORKFLOW_TARGET_NOT_FOUND") => Error("WORKFLOW_TARGET_NOT_FOUND"),
        Some("UNKNOWN_TASK_PARTITION_PATH") => Error("UNKNOWN_TASK_PARTITION_PATH"),
        Some("PARTITION_NOT_IN_SPACE") => Error("PARTITION_NOT_IN_SPACE"),
        Some("PARTITION_SPACE_REVISION_MISMATCH") => Error("PARTITION_SPACE_REVISION_MISMATCH"),
        Some("PARTITION_MAPPING_PAIR_EXCLUDED") => Error("PARTITION_MAPPING_PAIR_EXCLUDED"),
        Some("PARTITION_MAPPING_REQUIRES_SELECTION") => {
            Error("PARTITION_MAPPING_REQUIRES_SELECTION")
        }
        Some("TIME_AXIS_SELECTION_MISMATCH") => Error("TIME_AXIS_SELECTION_MISMATCH"),
        Some("INPUT_WINDOW_SPACE_MISMATCH") => Error("INPUT_WINDOW_SPACE_MISMATCH"),
        Some("INPUT_WINDOW_TIME_MISMATCH") => Error("INPUT_WINDOW_TIME_MISMATCH"),
        Some("INPUT_WINDOW_MEMBER_SET_MISMATCH") => Error("INPUT_WINDOW_MEMBER_SET_MISMATCH"),
        Some("CALENDAR_HORIZON_UNPROVEN") => Error("CALENDAR_HORIZON_UNPROVEN"),
        Some("PARTITION_REFERENCE_NOT_AT_SOURCE_CUT") => {
            Error("PARTITION_REFERENCE_NOT_AT_SOURCE_CUT")
        }
        _ => Error("CORRUPT_STORE"),
    })
}
