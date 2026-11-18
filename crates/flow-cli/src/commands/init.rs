//! Explicit workspace lifecycle commands; all mutation enters the store owner.
use super::Success;
use flow_model::{Error, command};
use std::{ffi::OsString, fs::File, path::PathBuf};

#[cfg(target_os = "linux")]
pub fn execute(operation: &str, args: &[OsString]) -> Result<Success, Error> {
    let mut args = args.iter();
    let mut workspace = None;
    let mut profile = None;
    let mut intent = None;
    let mut candidate = false;
    let mut saved_plans = false;
    let mut module_identity = false;
    let mut observations = false;
    let mut monthly_windows = false;
    while let Some(flag) = args.next() {
        if flag == "--workspace" && workspace.is_none() {
            workspace = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--profile" && profile.is_none() {
            profile = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--intent" && intent.is_none() && operation == "init" {
            intent = Some(
                args.next()
                    .and_then(|value| value.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?,
            );
        } else if flag == "--bound-plans" && operation == "init" && !saved_plans {
            saved_plans = true;
        } else if flag == "--module-identity-v1" && operation == "init" && !module_identity {
            module_identity = true;
        } else if flag == "--observations-development" && operation == "init" && !observations {
            observations = true;
        } else if flag == "--monthly-calendar-windows" && operation == "init" && !monthly_windows {
            monthly_windows = true;
        } else if flag == "--candidate-profile" && !candidate {
            candidate = true;
        } else {
            return Err(Error("INVALID_ARGUMENTS"));
        }
    }
    let profile = flow_inspect::profile::load(
        File::open(profile.ok_or(Error("PROFILE_REQUIRED"))?).map_err(|_| Error("READ_FAILED"))?,
        candidate,
    )?;
    let workspace = workspace.ok_or(Error("WORKSPACE_REQUIRED"))?;
    let data = if operation == "init"
        && (saved_plans || module_identity || observations || monthly_windows)
    {
        let mut initializer = flow_store::Initializer::prepare_calendar_contracts(
            &workspace,
            intent.ok_or(Error("INTENT_REQUIRED"))?,
            &profile,
            saved_plans,
            module_identity,
            observations,
            monthly_windows,
        )?;
        initializer.commit()?;
        initializer.finish()?
    } else if operation == "init" {
        flow_store::initialize(
            &workspace,
            intent.ok_or(Error("INTENT_REQUIRED"))?,
            &profile,
        )?
    } else {
        flow_store::inspect(&workspace, &profile)?
    };
    Ok(Success {
        data,
        outcomes: command::no_domain_outcomes(),
    })
}

#[cfg(not(target_os = "linux"))]
pub fn execute(_operation: &str, _args: &[OsString]) -> Result<Success, Error> {
    Err(Error("UNSUPPORTED_PLATFORM"))
}
