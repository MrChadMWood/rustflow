//! Two-phase workflow preparation/application over the existing native scheduler.
use crate::{
    python::{PythonWorkflow, event},
    secrets::EnvironmentGrants,
};
use flow_model::{Error, profile::OperationalProfile, workflow};
use flow_store::Store;
use serde_json::{Value, json};
use std::path::Path;

/// `compiled` is only a locator: Store independently authenticates its native
/// construction before deriving or persisting a plan.
pub fn prepare(
    store: &mut Store<'_>,
    profile: &OperationalProfile,
    compiled: &Value,
    workflow_id: &str,
    save_intent: &str,
    targets: Option<&Value>,
    reuse_eligible: bool,
) -> Result<Value, Error> {
    let reference = &compiled["definition_ref"];
    let mut command = json!({"schema_version":1,"command_id":workflow_id,
        "workspace":reference["workspace"],"operation":"run_workflow",
        "arguments":{"construction_id":reference["construction_id"],
            "construction_request_digest":reference["construction_request_digest"],
            "saved_plan":"EXPLICIT_APPLY_V1"},
        "profile_id":profile.profile_id,"trust_grants":[],
        "expected_incarnation":reference["incarnation"]});
    if let Some(targets) = targets {
        command["arguments"]["targets"] = targets.clone();
    }
    if reuse_eligible {
        command["arguments"]["reuse_eligible"] = true.into();
    }
    workflow::validate_request(&command, profile)?;
    let construction = store.review_workflow(&command)?;
    let selected = workflow::selected_paths(&command, &construction["definition"], profile)?;
    let mut commands = serde_json::Map::new();
    for path in selected {
        commands.insert(path.to_owned(), event("command")?.into());
    }
    store.save_workflow_plan(save_intent, &command, &event("run")?, &commands.into())
}

/// Apply authentic native saved bytes. This does not accept a caller-supplied
/// plan body or turn diagnostics into permission. Child admission/permission,
/// source and environment verification are the ordinary workflow path.
pub fn apply<'p>(
    store: &mut Store<'p>,
    profile: &'p OperationalProfile,
    workflow_id: &str,
    interpreter: &Path,
    executable: &Path,
    grants: EnvironmentGrants,
) -> Result<Value, Error> {
    let saved = store
        .saved_workflow_plan(workflow_id)?
        .ok_or(Error("SAVED_PLAN_NOT_FOUND"))?;
    let mut workflow = PythonWorkflow::prepare_with_grants(
        store,
        profile,
        &saved["command"],
        interpreter,
        executable,
        grants,
    )?;
    while workflow.step()?.is_some() {}
    workflow.finish()
}
