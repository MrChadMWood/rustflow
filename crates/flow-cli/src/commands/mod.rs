//! Command composition; no scheduling or persistent mutation authority.
mod init;
use flow_model::{Error, command, identity, json, value};
use serde_json::{Value, json as object};
use std::{ffi::OsString, fs::File, path::PathBuf};

pub struct Success {
    pub data: Value,
    pub outcomes: Value,
}

pub fn operation(args: &[OsString]) -> &'static str {
    match args.first().and_then(|s| s.to_str()) {
        Some("help" | "--help") => "help",
        Some("version" | "--version") => "version",
        Some("capabilities") => "capabilities",
        Some("inspect") => "inspect",
        Some("identity") => "identity",
        Some("value") => "value",
        Some("identifiers") => "identifiers",
        Some("history") => "history",
        Some("init") => "init",
        _ => "unknown",
    }
}

pub fn execute(args: &[OsString]) -> Result<Success, Error> {
    let operation = operation(args);
    if operation == "init"
        || (operation == "inspect" && args.iter().any(|arg| arg == "--workspace"))
    {
        return init::execute(operation, &args[1..]);
    }
    let mut args = args.iter().skip(1);
    let simple = match operation {
        "help" => Some(
            object!({"text":"Rustflow development build\nflow inspect|history|identity|value|identifiers FILE --profile FILE --candidate-profile [--json]\nhistory requires --limit N; continuation requires --after SEQUENCE --cut DIGEST\nflow init --workspace DIR --profile FILE --candidate-profile --intent command:r128:HEX [--json]\nflow inspect --workspace DIR --profile FILE --candidate-profile [--json]\nWorkflow execution is unavailable."}),
        ),
        "version" => {
            Some(object!({"text":"Rustflow development 0.0.0 (identity lf/1; unqualified)"}))
        }
        "capabilities" => Some(
            object!({"passive_inspection":"IMPLEMENTED_CANDIDATE", "logical_history":"IMPLEMENTED_CANDIDATE", "metadata_workspace":"IMPLEMENTED_CANDIDATE",
            "workflow_execution":"UNAVAILABLE", "browser_inspection":"UNAVAILABLE", "reusable_workers":"DISABLED",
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
