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
    let construction = store.review_workflow(&saved["command"])?;
    let args = &construction["command"]["arguments"];
    if flow_model::result_reporting::ResultReporting::parse(args.get("result_reporting"))?
        != grants.result_reporting()
    {
        return Err(Error("RESULT_REPORTING_BINDING_MISMATCH"));
    }
    if args
        .get("secret_grants")
        .cloned()
        .unwrap_or_else(|| json!([]))
        != grants.metadata()
    {
        return Err(Error("SECRET_GRANT_BINDING_MISMATCH"));
    }
    if args
        .get("driver_resources")
        .cloned()
        .unwrap_or_else(|| json!([]))
        != grants.resource_metadata()
    {
        return Err(Error("DRIVER_GRANT_BINDING_MISMATCH"));
    }
    // Lost terminal acknowledgement never reruns validators or task workers.
    if let Some(outcome) = store.workflow_outcome(&saved["command"])? {
        return Ok(outcome);
    }
    if let Some(proof) = flow_model::blueprint::validate_definition(
        &construction["definition"]["payload"],
        profile.limits,
    )? && proof
        .instances
        .iter()
        .any(|instance| !instance.manifest.validators.is_empty())
    {
        let selected =
            workflow::selected_paths(&saved["command"], &construction["definition"], profile)?;
        let mut commands = serde_json::Map::new();
        for path in selected {
            commands.insert(path.to_owned(), event("command")?.into());
        }
        store.review_saved_plan_before_validation(
            &saved["command"],
            &event("run")?,
            &commands.into(),
        )?;
        let (command, captured) =
            store.saved_plan_validation_source(workflow_id, &event("command")?)?;
        let validation_grants = EnvironmentGrants::new(&grants.metadata(), profile.limits)?
            .with_driver_resources(&grants.resource_metadata(), profile.limits)?
            .with_result_reporting(grants.result_reporting());
        let compiled = crate::source::execute_retained_validation(
            store,
            profile,
            &command,
            executable,
            validation_grants,
            captured,
        )?;
        if compiled.get("validation_error").is_some() {
            return Err(Error("BLUEPRINT_REQUIRED_VALIDATION_BLOCKED"));
        }
        store.validate_saved_plan_with_construction(
            &event("command")?,
            workflow_id,
            compiled["definition_ref"]["construction_id"]
                .as_str()
                .ok_or(Error("CORRUPT_STORE"))?,
        )?;
    }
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
