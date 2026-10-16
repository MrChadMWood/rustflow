//! Native command entry point; machine stdout contains one terminal envelope.
#![forbid(unsafe_code)]
mod commands;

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
    let mut args: Vec<_> = env::args_os().skip(1).collect();
    let json_flags = args.iter().filter(|arg| *arg == "--json").count();
    let json_mode = json_flags != 0;
    args.retain(|arg| arg != "--json");
    let operation = commands::operation(&args);
    let id = if json_mode && operation == "init" {
        args.iter()
            .position(|arg| arg == "--intent")
            .and_then(|index| args.get(index + 1))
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
        Ok(_) if json_flags > 1 => Err(Error("INVALID_ARGUMENTS")),
        Ok(_) => commands::execute(&args),
    };
    let error = result.as_ref().err().copied();
    let code = error.map(|error| command::exit_code(&[error])).unwrap_or(0);
    let output = if json_mode {
        let (data, outcomes) = result
            .map(|success| (success.data, success.outcomes))
            .unwrap_or_else(|_| (Value::Null, command::no_domain_outcomes()));
        let envelope = command::envelope(
            id.as_ref().ok().and_then(|id| id.as_deref()),
            operation,
            data,
            outcomes,
            error,
        );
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
    if writeln!(std::io::stdout().lock(), "{output}").is_err() {
        return ExitCode::from(10);
    }
    ExitCode::from(code)
}
