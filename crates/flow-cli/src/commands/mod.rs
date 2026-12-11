//! Command composition; no scheduling or persistent mutation authority.
mod archive;
mod asset;
mod backup;
#[cfg(target_os = "linux")]
mod catalog;
mod check;
mod cleanup;
mod config;
mod frontend;
mod init;
mod observation;
mod observation_indexed;
mod plan;
#[cfg(target_os = "linux")]
mod protected_plan;
mod publication;
mod recovery;
#[cfg(target_os = "linux")]
mod serve;
mod source;
use flow_model::{Error, command, identity, json, value};
use serde_json::{Value, json as object};
use std::{ffi::OsString, fs::File, path::PathBuf};

pub struct Success {
    pub data: Value,
    pub outcomes: Value,
}

/// Dispatch metadata, separate from domain data and existing handler results.
/// Only read-only handlers may opt in after loading their own profile.
pub struct Output {
    pub success: Success,
    pub output_limit: Option<usize>,
}

pub fn operation(args: &[OsString]) -> &'static str {
    match args.first().and_then(|s| s.to_str()) {
        Some("help" | "--help") => "help",
        Some("version" | "--version") => "version",
        Some("capabilities") => "capabilities",
        Some("inspect") => "inspect",
        Some("serve") => "serve",
        Some("identity") => "identity",
        Some("value") => "value",
        Some("identifiers") => "identifiers",
        Some("history") => "history",
        Some("recovery") => "recovery",
        Some("protected-plan") => "protected-plan",
        #[cfg(target_os = "linux")]
        Some("__daily_schedule_operator") => "__daily_schedule_operator",
        Some("init") => "init",
        Some("observation") => "observation",
        Some("run") => "run",
        Some("compile") => "compile",
        Some("plan") => "plan",
        Some("apply") => "apply",
        Some("plan-inspect") => "plan-inspect",
        Some("config") => "config",
        Some("bindings") => "bindings",
        Some("asset") => "asset",
        Some("archive") => "archive",
        Some("catalog") => "catalog",
        Some("backup") => "backup",
        Some("restore") => "restore",
        Some("check") => "check",
        Some("cleanup") => "cleanup",
        Some("validate-yaml") => "validate-yaml",
        Some("validate-schema") => "validate-schema",
        _ => "unknown",
    }
}

pub fn execute(args: &[OsString]) -> Result<Output, Error> {
    let operation = operation(args);
    if operation == "recovery" {
        return recovery::execute(&args[1..]);
    }
    if matches!(operation, "config" | "bindings") {
        return config::execute(operation, &args[1..]);
    }
    if operation == "asset" {
        return asset::execute(&args[1..]);
    }
    execute_inner(args).map(|success| Output {
        success,
        output_limit: None,
    })
}

fn execute_inner(args: &[OsString]) -> Result<Success, Error> {
    let operation = operation(args);
    #[cfg(target_os = "linux")]
    if operation == "__daily_schedule_operator" {
        return crate::schedule_operator::execute(&args[1..]).map(|data| Success {
            data,
            outcomes: command::no_domain_outcomes(),
        });
    }
    #[cfg(target_os = "linux")]
    if operation == "catalog" {
        return catalog::execute(&args[1..]).map(|data| Success {
            data,
            outcomes: command::no_domain_outcomes(),
        });
    }
    if operation == "protected-plan" {
        #[cfg(target_os = "linux")]
        return protected_plan::execute(&args[1..]);
        #[cfg(not(target_os = "linux"))]
        return Err(Error("UNSUPPORTED_PROTECTED_PLAN"));
    }
    #[cfg(target_os = "linux")]
    if operation == "serve" {
        return serve::execute(&args[1..]);
    }
    if matches!(operation, "backup" | "restore") {
        return backup::execute(operation, &args[1..]);
    }
    if matches!(operation, "apply" | "plan-inspect") {
        return plan::execute(operation, &args[1..]);
    }
    if operation == "observation" {
        return observation::execute(&args[1..]);
    }
    if operation == "archive" {
        return archive::execute(&args[1..]);
    }
    if operation == "cleanup" {
        return cleanup::execute(&args[1..]);
    }
    if operation == "check" {
        return check::execute(&args[1..]);
    }
    if matches!(operation, "validate-yaml" | "validate-schema") {
        return frontend::execute(operation, &args[1..]);
    }
    if matches!(operation, "run" | "compile" | "plan")
        || (operation == "inspect" && crate::global_args::has_option(args, "--intent"))
    {
        return source::execute(operation, &args[1..]);
    }
    if operation == "init"
        || (operation == "inspect" && crate::global_args::has_option(args, "--workspace"))
    {
        return init::execute(operation, &args[1..]);
    }
    let mut args = args.iter().skip(1);
    let simple = match operation {
        "capabilities" => Some(
            object!({"passive_inspection":"IMPLEMENTED_CANDIDATE", "logical_history":"IMPLEMENTED_CANDIDATE", "metadata_workspace":"IMPLEMENTED_CANDIDATE",
             "workflow_execution":"BUILTIN_ALL_SUCCESS_CANDIDATE", "browser_inspection":"EXPLICIT_LINUX_DEVELOPMENT_ONLY", "reusable_workers":"DISABLED",
            "legacy_import":"DISABLED", "public_format_freeze":"PENDING", "approved_profiles":[]}),
        ),
        "unknown" => return Err(Error("UNSUPPORTED_COMMAND")),
        _ => None,
    };
    if let Some(data) = simple {
        if args.next().is_some() {
            return Err(Error("INVALID_ARGUMENTS"));
        }
        return Ok(Success {
            data,
            outcomes: command::no_domain_outcomes(),
        });
    }
    let path = PathBuf::from(args.next().ok_or(Error("INVALID_ARGUMENTS"))?);
    let mut profile = None;
    let mut allow_candidate = false;
    let mut limit = None;
    let mut after = None;
    let mut cut = None;
    while let Some(flag) = args.next() {
        if flag == "--profile" && profile.is_none() {
            profile = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--candidate-profile" && !allow_candidate {
            allow_candidate = true;
        } else if flag == "--limit" && limit.is_none() && operation == "history" {
            limit = Some(
                usize::try_from(flow_inspect::query::counter(
                    args.next()
                        .and_then(|s| s.to_str())
                        .ok_or(Error("INVALID_ARGUMENTS"))?,
                )?)
                .map_err(|_| Error("RESOURCE_LIMIT"))?,
            );
        } else if flag == "--after" && after.is_none() && operation == "history" {
            after = Some(flow_inspect::query::counter(
                args.next()
                    .and_then(|s| s.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?,
            )?);
        } else if flag == "--cut" && cut.is_none() && operation == "history" {
            cut = Some(
                args.next()
                    .and_then(|s| s.to_str())
                    .ok_or(Error("INVALID_ARGUMENTS"))?,
            );
        } else {
            return Err(Error("INVALID_ARGUMENTS"));
        }
    }
    let profile =
        File::open(profile.ok_or(Error("PROFILE_REQUIRED"))?).map_err(|_| Error("READ_FAILED"))?;
    let profile = flow_inspect::profile::load(profile, allow_candidate)?;
    let limits = profile.limits;
    let file = File::open(path).map_err(|_| Error("READ_FAILED"))?;
    if !file.metadata().map_err(|_| Error("READ_FAILED"))?.is_file() {
        return Err(Error("UNSUPPORTED_INPUT"));
    }
    if operation == "history" {
        let (data, outcomes) = flow_inspect::query::history(
            file,
            &profile,
            after.unwrap_or(0),
            cut,
            limit.ok_or(Error("PAGE_LIMIT_REQUIRED"))?,
        )?;
        return Ok(Success { data, outcomes });
    }
    let data = if operation == "inspect" {
        flow_inspect::header::inspect(file, limits)?
    } else {
        let input = json::parse(
            &flow_inspect::header::read_bounded(file, limits.bytes)?,
            limits,
        )?;
        if operation == "identifiers" {
            let names: Vec<String> = input
                .as_array()
                .ok_or(Error("INVALID_IDENTIFIERS"))?
                .iter()
                .map(|v| {
                    v.as_str()
                        .map(str::to_owned)
                        .ok_or(Error("INVALID_IDENTIFIERS"))
                })
                .collect::<Result<_, _>>()?;
            object!({"identifiers":identity::normalized_identifiers(&names, limits)?})
        } else {
            let (domain, payload) = if operation == "value" {
                value::validate(&input, limits)?;
                ("result", &input)
            } else {
                let map = input.as_object().ok_or(Error("INVALID_IDENTITY_REQUEST"))?;
                value::exact_fields(map, &["domain", "payload"])?;
                (
                    map["domain"]
                        .as_str()
                        .ok_or(Error("INVALID_IDENTITY_REQUEST"))?,
                    &map["payload"],
                )
            };
            object!({"record_id":identity::content_id(domain, payload, limits)?, "canonical_utf8_hex":identity::hex(&identity::canonical(payload, limits)?)})
        }
    };
    Ok(Success {
        data,
        outcomes: command::no_domain_outcomes(),
    })
}
