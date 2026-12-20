//! Python task bodies through the existing SDK child, `flow_sdk._local_worker`.
//!
//! The exchange is the SDK's version 1 scalar request and reply, unchanged:
//! `{"version":1,"source":...,"task":...,"inputs":{parameter: value}}` in,
//! `{"version":1,"status":"succeeded","value":...}`, `"failed"` or
//! `"retryable"` out, followed by an optional report line. The task key is
//! the function name. Values are the scalar JSON the child already speaks;
//! wider values arrive with the codec stage.

use super::child::{ChildCommand, Exchange, exchange};
use super::program::{Attempt, Outcome, Program, Programs, Stop, class, worker_note};
use flow_engine::{BodyStarted, PlanSpec};
use flow_model::native_lifecycle::{AttemptReport, redact_failure};
use flow_store_api::EdgeKind;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;

/// `PlanSpec::code` kind this loader accepts.
pub const SOURCE_KIND: &str = "python-source/1";
const WORKER_MODULE: &str = "flow_sdk._local_worker";
const REPORT_ENV: &str = "FLOW_LOCAL_WORKER_REPORT";
/// The child's own reply bound (reply plus report line).
const REPLY_LIMIT: usize = 6144;

/// The `PlanSpec::code` text for a plan whose tasks are the decorated
/// functions of one module source.
pub fn source_code(source: &str) -> String {
    json!({"kind": SOURCE_KIND, "source": source}).to_string()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Code {
    kind: String,
    source: String,
}

/// Loads `python-source/1` plans and runs their tasks with one interpreter.
#[derive(Debug, Clone)]
pub struct PythonPrograms {
    /// Absolute path of an interpreter that can import `flow_sdk`.
    pub python: PathBuf,
}

impl Programs for PythonPrograms {
    fn load(&self, plan: &PlanSpec) -> Result<Arc<dyn Program>, String> {
        let code = plan.code.as_deref().ok_or("the plan carries no code")?;
        let code: Code = serde_json::from_str(code)
            .map_err(|_| "the plan's code is not a program description")?;
        if code.kind != SOURCE_KIND {
            return Err(format!("unsupported program kind {}", code.kind));
        }
        Ok(Arc::new(PythonSource {
            command: ChildCommand {
                program: self.python.clone(),
                // Isolated mode: no user site, no PYTHON* variables, no cwd on the path.
                args: ["-I", "-m", WORKER_MODULE].map(OsString::from).to_vec(),
                env: vec![(REPORT_ENV.into(), "1".into())],
            },
            source: code.source,
        }))
    }
}

/// One module source; each task is one of its decorated functions.
pub struct PythonSource {
    command: ChildCommand,
    source: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    version: u8,
    status: String,
    #[serde(default, deserialize_with = "present")]
    value: Option<Value>,
}

/// Distinguishes an absent `value` from a present `null`.
fn present<'de, D: serde::Deserializer<'de>>(from: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(from).map(Some)
}

/// The optional report line: the child's own clock and usage, and the
/// exception class and text of a failure.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireReport {
    started_at_ms: i64,
    finished_at_ms: i64,
    #[serde(default)]
    cpu_ms: Option<i64>,
    #[serde(default)]
    peak_rss_bytes: Option<i64>,
    #[serde(default)]
    error: Option<WireError>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireError {
    #[serde(rename = "type")]
    class: String,
    message: String,
}

/// A malformed report is dropped: telemetry never decides an outcome.
/// Failure text is kept only for a failure and only after redaction.
fn report(line: Option<&[u8]>, failed: bool) -> AttemptReport {
    let Some(wire) = line.and_then(|line| serde_json::from_slice::<WireReport>(line).ok()) else {
        return AttemptReport::default();
    };
    let report = AttemptReport {
        started_at_ms: Some(wire.started_at_ms),
        finished_at_ms: Some(wire.finished_at_ms),
        cpu_ms: wire.cpu_ms,
        peak_rss_bytes: wire.peak_rss_bytes,
        failure_message: wire
            .error
            .filter(|_| failed)
            .map(|error| redact_failure(&error.class, &error.message)),
    };
    if report.is_valid() {
        report
    } else {
        AttemptReport::default()
    }
}

fn scalar(value: &Value) -> bool {
    matches!(value, Value::Null | Value::Bool(_)) || value.as_i64().is_some()
}

impl Program for PythonSource {
    fn run(&self, attempt: &Attempt, stop: &Stop) -> Outcome {
        let mut inputs = Map::new();
        for input in &attempt.inputs {
            let (EdgeKind::Data, Some(parameter)) = (input.kind, &input.parameter) else {
                continue;
            };
            let value = match &input.value {
                // An optional input whose producer did not succeed is None.
                None => Value::Null,
                Some(bytes) => match serde_json::from_slice::<Value>(bytes) {
                    Ok(value) if scalar(&value) => value,
                    _ => {
                        return Outcome::not_started(
                            class::INPUT_UNAVAILABLE,
                            "an input is not a value this program reads",
                        );
                    }
                },
            };
            inputs.insert(parameter.clone(), value);
        }
        let request = json!({
            "version": 1, "source": self.source, "task": attempt.task(), "inputs": inputs,
        })
        .to_string();
        let reply = match exchange(&self.command, request.as_bytes(), REPLY_LIMIT, stop) {
            Exchange::Reply(reply) => reply,
            Exchange::Stopped(reason) => return Outcome::Stopped(reason),
            Exchange::NotStarted(why) => return Outcome::not_started(class::LAUNCH, &why),
            Exchange::Broken(why) => return broken(&why),
        };
        // Compact reply JSON has no raw newline; a report line may follow one.
        let (reply, line) = match reply.iter().position(|byte| *byte == b'\n') {
            Some(at) => (&reply[..at], Some(&reply[at + 1..])),
            None => (&reply[..], None),
        };
        let failed = |class: &str| Outcome::Failed {
            class: class.to_owned(),
            body_started: BodyStarted::Yes,
            report: report(line, true),
        };
        match serde_json::from_slice::<Reply>(reply) {
            Ok(Reply {
                version: 1,
                status,
                value,
            }) => match (status.as_str(), value) {
                ("succeeded", Some(value)) if scalar(&value) => Outcome::Succeeded {
                    outputs: vec![(
                        super::RETURN_SLOT.to_owned(),
                        value.to_string().into_bytes(),
                    )],
                    report: report(line, false),
                },
                ("failed", None) => failed(class::TASK),
                ("retryable", None) => failed(class::RETRYABLE),
                _ => broken("the child replied outside the scalar protocol"),
            },
            _ => broken("the child reply is not a version 1 reply"),
        }
    }
}

fn broken(why: &str) -> Outcome {
    Outcome::Failed {
        class: class::CHILD_PROTOCOL.to_owned(),
        body_started: BodyStarted::Unknown,
        report: worker_note(why),
    }
}
