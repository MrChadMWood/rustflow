//! Saved native plan inspection and explicit application.
use super::Success;
use flow_model::{Error, command};
use std::{ffi::OsString, path::PathBuf};

pub fn execute(operation: &str, args: &[OsString]) -> Result<Success, Error> {
    let mut args = args.iter();
    let id = args
        .next()
        .and_then(|s| s.to_str())
        .ok_or(Error("INVALID_INTENT"))?;
    if !flow_model::identity::is_event_id("command", id) {
        return Err(Error("INVALID_INTENT"));
    }
    let (mut workspace, mut profile, mut interpreter) = (None, None, None);
    let (mut candidate, mut trust) = (false, false);
    let mut secret_grants = Vec::new();
    let mut trusted_results = false;
    while let Some(flag) = args.next() {
        if flag == "--workspace" && workspace.is_none() {
            workspace = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--profile" && profile.is_none() {
            profile = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--interpreter" && operation == "apply" && interpreter.is_none() {
            interpreter = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--trusted-python-results" && operation == "apply" && !trusted_results {
            trusted_results = true;
        } else if flag == "--secret-env" && operation == "apply" {
            let mut next = || {
                args.next()
                    .and_then(|s| s.to_str())
                    .map(str::to_owned)
                    .ok_or(Error("INVALID_ARGUMENTS"))
            };
            secret_grants.push(serde_json::json!({"reference_id":next()?,"capability_scope":next()?,"environment_name":next()?}));
        } else if flag == "--candidate-profile" && !candidate {
            candidate = true;
        } else if flag == "--trust-project" && operation == "apply" && !trust {
            trust = true;
        } else {
            return Err(Error("INVALID_ARGUMENTS"));
        }
    }
    let workspace = workspace.ok_or(Error("WORKSPACE_REQUIRED"))?;
    let profile = flow_inspect::profile::load(
        flow_runtime::source::open_regular(&profile.ok_or(Error("PROFILE_REQUIRED"))?)?,
        candidate,
    )?;
    if operation == "plan-inspect" {
        let snapshot = flow_store::Snapshot::open(&workspace, &profile)?;
        return Ok(Success {
            data: snapshot
                .saved_workflow_plan(id)?
                .ok_or(Error("SAVED_PLAN_NOT_FOUND"))?,
            outcomes: command::no_domain_outcomes(),
        });
    }
    if !trust {
        return Err(Error("TRUST_REQUIRED"));
    }
    let interpreter = interpreter.ok_or(Error("INTERPRETER_REQUIRED"))?;
    let grants =
        flow_runtime::secrets::EnvironmentGrants::new(&secret_grants.into(), profile.limits)?
            .with_result_reporting(if trusted_results {
                flow_model::result_reporting::ResultReporting::TrustedPythonV1
            } else {
                flow_model::result_reporting::ResultReporting::Restrictive
            });
    let mut store = flow_store::Store::open(&workspace, &profile)?;
    let data = flow_runtime::saved_plan::apply(
        &mut store,
        &profile,
        id,
        &interpreter,
        &std::env::current_exe().map_err(|_| Error("READ_FAILED"))?,
        grants,
    )?;
    let mut outcomes = serde_json::Map::new();
    for name in [
        "execution",
        "required_outputs",
        "checks",
        "publication",
        "shutdown",
    ] {
        outcomes.insert(name.into(), data[name].clone());
    }
    let outcomes = outcomes.into();
    command::validate_outcomes(&outcomes)?;
    Ok(Success { data, outcomes })
}
