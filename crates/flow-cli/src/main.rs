//! Native command entry point; machine stdout contains one terminal envelope.
#![forbid(unsafe_code)]
mod bootstrap;
#[cfg(target_os = "linux")]
mod capture_batch;
mod commands;
mod frontend_helper;
mod global_args;
#[cfg(target_os = "linux")]
mod observation_local_profile;
#[cfg(target_os = "linux")]
mod private_operator_config;
#[cfg(target_os = "linux")]
#[allow(
    dead_code,
    reason = "this binary uses only the owner exclusion-release socket checks"
)]
mod private_postgres_reader;
mod protected_resolution;
#[cfg(target_os = "linux")]
mod schedule_operator;

use flow_model::{Error, command, identity};
use serde_json::Value;
use std::{
    env,
    fs::File,
    io::{self, Read, Write},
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
        Ok(_) if simple_startup => {
            bootstrap::execute(operation, &args).map(|success| commands::Output {
                success,
                output_limit: None,
            })
        }
        Ok(_) => commands::execute(&args),
    };
    let (result, output_limit) = match result {
        Ok(output) => (Ok(output.success), output.output_limit),
        Err(error) => (Err(error), None),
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
    if let (Some(limit), None) = (output_limit, error) {
        let success = result.expect("a limit accompanies a successful result");
        return ExitCode::from(emit_bounded_success(
            success,
            json_mode,
            id.as_ref().ok().and_then(|id| id.as_deref()),
            operation,
            limit,
            &mut std::io::stdout().lock(),
            &mut std::io::stderr().lock(),
        ));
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

fn emit_bounded_success(
    success: commands::Success,
    json_mode: bool,
    id: Option<&str>,
    operation: &str,
    limit: usize,
    stdout: &mut impl Write,
    stderr: &mut impl Write,
) -> u8 {
    match bounded_success(success, json_mode, id, operation, limit) {
        Ok(bytes) => {
            if stdout.write_all(&bytes).is_ok() {
                0
            } else {
                10
            }
        }
        Err(error) => {
            let written = if json_mode {
                write_admission_error(stdout, id, operation, error)
            } else {
                writeln!(stderr, "{error}")
            };
            if written.is_err() {
                10
            } else {
                command::exit_code(&[error])
            }
        }
    }
}

struct BoundedOutput {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for BoundedOutput {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(io::Error::other("output limit"));
        }
        self.bytes
            .try_reserve_exact(bytes.len())
            .map_err(|_| io::Error::other("output allocation"))?;
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn write_admission_error(
    output: &mut impl Write,
    id: Option<&str>,
    operation: &str,
    error: Error,
) -> io::Result<()> {
    let envelope = command::envelope(
        id,
        operation,
        Value::Null,
        command::no_domain_outcomes(),
        Some(error),
    );
    serde_json::to_writer(&mut *output, &envelope).map_err(io::Error::other)?;
    writeln!(output)
}

/// Construct the complete success frame before writing anything to stdout.
fn bounded_success(
    success: commands::Success,
    json_mode: bool,
    id: Option<&str>,
    operation: &str,
    limit: usize,
) -> Result<Vec<u8>, Error> {
    let mut output = BoundedOutput {
        bytes: Vec::new(),
        limit,
    };
    if json_mode {
        let envelope = command::envelope(id, operation, success.data, success.outcomes, None);
        serde_json::to_writer(&mut output, &envelope).map_err(|_| Error("RESOURCE_LIMIT"))?;
    } else if let Some(text) = success.data.get("text").and_then(Value::as_str) {
        output
            .write_all(text.as_bytes())
            .map_err(|_| Error("RESOURCE_LIMIT"))?;
    } else {
        serde_json::to_writer(&mut output, &success.data).map_err(|_| Error("RESOURCE_LIMIT"))?;
    }
    output
        .write_all(b"\n")
        .map_err(|_| Error("RESOURCE_LIMIT"))?;
    Ok(output.bytes)
}

#[cfg(test)]
mod output_tests {
    use super::*;
    use serde_json::json;

    fn success() -> commands::Success {
        commands::Success {
            data: json!({"text": "é\"\\\n秘密"}),
            outcomes: command::no_domain_outcomes(),
        }
    }

    #[test]
    fn exact_and_one_short_text_and_json() {
        for json_mode in [false, true] {
            let expected = if json_mode {
                let s = success();
                let mut bytes = serde_json::to_vec(&command::envelope(
                    Some("command-id"),
                    "asset",
                    s.data,
                    s.outcomes,
                    None,
                ))
                .unwrap();
                bytes.push(b'\n');
                bytes
            } else {
                "é\"\\\n秘密\n".as_bytes().to_vec()
            };
            assert_eq!(
                bounded_success(
                    success(),
                    json_mode,
                    Some("command-id"),
                    "asset",
                    expected.len()
                )
                .unwrap(),
                expected
            );
            assert_eq!(
                bounded_success(
                    success(),
                    json_mode,
                    Some("command-id"),
                    "asset",
                    expected.len() - 1
                )
                .unwrap_err()
                .0,
                "RESOURCE_LIMIT"
            );
            let mut emitted = Vec::new();
            let mut diagnostic = Vec::new();
            assert_eq!(
                emit_bounded_success(
                    success(),
                    json_mode,
                    Some("command-id"),
                    "asset",
                    expected.len(),
                    &mut emitted,
                    &mut diagnostic
                ),
                0
            );
            assert_eq!(emitted, expected);
            assert!(diagnostic.is_empty());
            emitted.clear();
            assert_eq!(
                emit_bounded_success(
                    success(),
                    json_mode,
                    Some("command-id"),
                    "asset",
                    expected.len() - 1,
                    &mut emitted,
                    &mut diagnostic
                ),
                8
            );
            if !json_mode {
                assert!(emitted.is_empty());
                assert_eq!(diagnostic, b"RESOURCE_LIMIT\n");
            } else {
                let parsed: Value = serde_json::from_slice(&emitted).unwrap();
                assert_eq!(parsed["error"]["code"], "RESOURCE_LIMIT");
                assert_eq!(parsed["data"], Value::Null);
                assert!(!String::from_utf8(emitted).unwrap().contains("秘密"));
            }
        }
    }

    #[test]
    fn text_fallback_and_refusal_error_are_safe() {
        let make = || commands::Success {
            data: json!({"value":"é\""}),
            outcomes: command::no_domain_outcomes(),
        };
        let expected = b"{\"value\":\"\xc3\xa9\\\"\"}\n";
        assert_eq!(
            bounded_success(make(), false, None, "config", expected.len()).unwrap(),
            expected
        );
        let error = bounded_success(make(), false, None, "config", expected.len() - 1).unwrap_err();
        assert_eq!(command::exit_code(&[error]), 8);
        let mut stdout = Vec::new();
        write_admission_error(&mut stdout, Some("safe-id"), "config", error).unwrap();
        assert_eq!(stdout.last(), Some(&b'\n'));
        let envelope: Value = serde_json::from_slice(&stdout).unwrap();
        assert_eq!(envelope["error"]["code"], "RESOURCE_LIMIT");
        assert_eq!(envelope["data"], Value::Null);
        assert!(!String::from_utf8(stdout).unwrap().contains("é"));
    }
}
