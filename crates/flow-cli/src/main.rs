//! Native command entry point; machine stdout contains one terminal envelope.
#![forbid(unsafe_code)]
mod bootstrap;
mod commands;
mod frontend_helper;
mod global_args;

use flow_model::{Error, command, identity};
use serde_json::Value;
use std::{
    env,
    fs::File,
    io::{Read, Write},
    process::ExitCode,
};

fn command_id() -> Result<String, Error> {
    // Internal Unix candidate only. Other platform entropy sources require their
    // own qualified adapter; no clock/PID/pseudorandom fallback is permitted.
    let mut bytes = [0_u8; 16];
    File::open("/dev/urandom")
        .and_then(|mut source| source.read_exact(&mut bytes))
        .map_err(|_| Error("ENTROPY_FAILED"))?;
    Ok(format!("command:r128:{}", identity::hex(&bytes)))
}

fn main() -> ExitCode {
    if env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("__frontend_helper")) {
        return ExitCode::from(if frontend_helper::entry().is_ok() {
            0
        } else {
            125
        });
    }
    if env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new("__native_gate")) {
        return ExitCode::from(
            u8::try_from(flow_runtime::supervisor::gate_entry().unwrap_or(125)).unwrap_or(125),
        );
    }
    let globals = global_args::extract(env::args_os().skip(1).collect());
    let args = globals.args;
    let json_flags = globals.json;
    let json_mode = json_flags != 0;
    let observation_flags = globals.observation;
    let no_timing_flags = globals.no_timing;
    let operation = commands::operation(&args);
    let simple_startup = matches!(operation, "help" | "version");
    let observe = observation_flags == 1;
    let invalid_observation = observation_flags > 1
        || no_timing_flags > 1
        || (observation_flags != 0 && (!json_mode || !simple_startup))
        || (no_timing_flags != 0 && !observe);
    let started = (observe && no_timing_flags == 0).then(std::time::Instant::now);
    let id = if json_mode && matches!(operation, "init" | "run" | "compile" | "plan") {
        global_args::option_value(&args, "--intent")
            .and_then(|value| value.to_str())
            .ok_or(Error("INTENT_REQUIRED"))
            .and_then(|value| {
                if identity::is_event_id("command", value) {
                    Ok(Some(value.to_owned()))
                } else {
                    Err(Error("INVALID_INTENT"))
                }
            })
    } else if json_mode {
        command_id().map(Some)
    } else {
        Ok(None)
    };
    let result = match &id {
        Err(error) => Err(*error),
        Ok(_) if json_flags > 1 || invalid_observation => Err(Error("INVALID_ARGUMENTS")),
        Ok(_) if simple_startup => bootstrap::execute(operation, &args),
        Ok(_) => commands::execute(&args),
    };
    let frontend_diagnostic = matches!(
        operation,
        "validate-yaml" | "validate-schema" | "compile" | "run" | "inspect" | "plan"
    )
    .then(|| {
        result
            .as_ref()
            .ok()
            .and_then(|success| success.data.get("validation_error"))
            .cloned()
    })
    .flatten();
    let error = result
        .as_ref()
        .err()
        .copied()
        .or_else(|| {
            frontend_diagnostic.as_ref().map(|diagnostic| {
                diagnostic["code"]
                    .as_str()
                    .and_then(flow_frontends::rejection_index)
                    .and_then(flow_frontends::rejection_at)
                    .map(Error)
                    .or_else(|| {
                        diagnostic["code"]
                            .as_str()
                            .and_then(flow_core::authoring_diagnostic::public_code)
                    })
                    .unwrap_or(Error("FRONTEND_PROTOCOL"))
            })
        })
        .or_else(|| {
            (matches!(operation, "run" | "apply")
                && result
                    .as_ref()
                    .is_ok_and(|success| success.outcomes["execution"] == "FAILED"))
            .then_some(Error("EXECUTION_FAILED"))
        });
    let mut code = error.map(|error| command::exit_code(&[error])).unwrap_or(0);
    if !json_mode && let Some(diagnostic) = &frontend_diagnostic {
        eprintln!(
            "{}",
            serde_json::to_string(diagnostic).expect("bounded frontend diagnostic")
        );
        return ExitCode::from(code);
    }
    let mut output = if json_mode {
        let (data, outcomes) = result
            .map(|success| {
                (
                    if frontend_diagnostic.is_some() {
                        Value::Null
                    } else {
                        success.data
                    },
                    success.outcomes,
                )
            })
            .unwrap_or_else(|_| (Value::Null, command::no_domain_outcomes()));
        let mut envelope = command::envelope(
            id.as_ref().ok().and_then(|id| id.as_deref()),
            operation,
            data,
            outcomes,
            error,
        );
        if let Some(diagnostic) = frontend_diagnostic {
            envelope["error"]["source_spans"] = diagnostic["source_spans"].clone();
            envelope["error"]["cause_codes"] = diagnostic["cause_codes"].clone();
            if let Some(details) = diagnostic.get("details") {
                envelope["error"]["details"] = details.clone();
            }
        }
        serde_json::to_string(&envelope).expect("typed JSON result serializes")
    } else {
        match result {
            Ok(success) => success
                .data
                .get("text")
                .and_then(Value::as_str)
                .map(str::to_owned)
                .unwrap_or_else(|| {
                    serde_json::to_string(&success.data).expect("typed JSON serializes")
                }),
            Err(error) => {
                eprintln!("{error}");
                return ExitCode::from(code);
            }
        }
    };
    if simple_startup && error.is_none() {
        output = match bootstrap::finish_output(output, observe, started) {
            Ok(output) => output,
            Err(error) => {
                code = command::exit_code(&[error]);
                if !json_mode {
                    eprintln!("{error}");
                    return ExitCode::from(code);
                }
                serde_json::to_string(&command::envelope(
                    id.as_ref().ok().and_then(|id| id.as_deref()),
                    operation,
                    Value::Null,
                    command::no_domain_outcomes(),
                    Some(error),
                ))
                .expect("typed JSON serializes")
            }
        };
    }
    if writeln!(std::io::stdout().lock(), "{output}").is_err() {
        return ExitCode::from(10);
    }
    ExitCode::from(code)
}
