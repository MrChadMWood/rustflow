//! Early native conformance/inspection commands. Workflow execution is not yet available.
#![forbid(unsafe_code)]

use flow_model::{Error, identity, json, value};
use serde_json::json as object;
use std::{env, fs::File, path::PathBuf, process::ExitCode};

fn run() -> Result<(), Error> {
    let mut args = env::args_os().skip(1);
    let operation = args.next().ok_or(Error("INVALID_ARGUMENTS"))?;
    if operation == "help" || operation == "--help" {
        println!(
            "Rustflow development build\nflow inspect|identity|value|identifiers FILE --profile FILE --candidate-profile\nNo workflow execution or qualified release profile yet."
        );
        return Ok(());
    }
    if operation == "version" || operation == "--version" {
        println!("Rustflow development 0.0.0 (identity lf/1; unqualified)");
        return Ok(());
    }
    if !["inspect", "identity", "value", "identifiers"]
        .iter()
        .any(|name| operation == *name)
    {
        return Err(Error("UNSUPPORTED_COMMAND"));
    }
    let path = PathBuf::from(args.next().ok_or(Error("INVALID_ARGUMENTS"))?);
    let mut profile = None;
    let mut allow_candidate = false;
    while let Some(flag) = args.next() {
        if flag == "--profile" && profile.is_none() {
            profile = Some(PathBuf::from(
                args.next().ok_or(Error("INVALID_ARGUMENTS"))?,
            ));
        } else if flag == "--candidate-profile" && !allow_candidate {
            allow_candidate = true;
        } else {
            return Err(Error("INVALID_ARGUMENTS"));
        }
    }
    let profile =
        File::open(profile.ok_or(Error("PROFILE_REQUIRED"))?).map_err(|_| Error("READ_FAILED"))?;
    let limits = flow_inspect::profile::load(profile, allow_candidate)?;
    let file = File::open(path).map_err(|_| Error("READ_FAILED"))?;
    if !file.metadata().map_err(|_| Error("READ_FAILED"))?.is_file() {
        return Err(Error("UNSUPPORTED_INPUT"));
    }
    let result = if operation == "inspect" {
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
            object!({"identifiers": identity::normalized_identifiers(&names, limits)?})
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
            object!({"record_id": identity::content_id(domain, payload, limits)?,
                     "canonical_utf8_hex": identity::hex(&identity::canonical(payload, limits)?)})
        }
    };
    println!(
        "{}",
        serde_json::to_string(&result).map_err(|_| Error("ENCODE_FAILED"))?
    );
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(Error(code)) => {
            eprintln!("{code}");
            let exit = if code == "RESOURCE_LIMIT" {
                8
            } else if code.starts_with("UNSUPPORTED_") {
                3
            } else if code == "READ_FAILED" || code == "ENCODE_FAILED" {
                10
            } else {
                2
            };
            ExitCode::from(exit)
        }
    }
}
