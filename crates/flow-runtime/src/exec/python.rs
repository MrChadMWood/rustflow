//! Python task bodies through the existing SDK child, `flow_sdk._local_worker`.
//!
//! The exchange is the SDK's version 1 scalar request and reply, unchanged:
//! `{"version":1,"source":...,"task":...,"inputs":{parameter: value}}` in,
//! `{"version":1,"status":"succeeded","value":...}`, `"failed"` or
//! `"retryable"` out, followed by an optional report line. The task key is
//! the function name. Values are the scalar JSON the child already speaks;
//! wider values arrive with the codec stage.
//!
//! A plan with a task that declares a checkpoint runs through
//! `flow_sdk._engine_checkpoint_worker` instead. Its request may carry
//! `"checkpoint_hex"`, the committed checkpoint of a re-entry, which the
//! body receives as its `checkpoint` keyword; its reply may be
//! `{"version":1,"status":"deferred","delay_ms":...,"checkpoint_hex":...}`,
//! what the body's `defer(delay_ms=, checkpoint=)` returned. That child
//! writes no report line.
//!
//! A task with bound parameters (structural columns) also receives
//! `"bound": {parameter: {"key": asset, "roles": {role: [column, ...]}}}`,
//! from the stored plan revision; the child hands each parameter a frozen
//! `AssetView`.

use super::child::{ChildCommand, Exchange, exchange};
use super::program::{Attempt, Outcome, Program, Programs, Stop, class, worker_note};
use flow_engine::{BodyStarted, PlanSpec};
use flow_model::native_lifecycle::{AttemptReport, redact_failure};
use flow_store_api::EdgeKind;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::Arc;

/// `PlanSpec::code` kind this loader accepts.
pub const SOURCE_KIND: &str = "python-source/1";
const WORKER_MODULE: &str = "flow_sdk._local_worker";
const CHECKPOINT_MODULE: &str = "flow_sdk._engine_checkpoint_worker";
/// Largest checkpoint the checkpoint child exchanges, as in the module.
pub const CHECKPOINT_BYTES: usize = 1 << 20;
/// A deferred reply: the checkpoint as hex, and its envelope.
const CHECKPOINT_REPLY_LIMIT: usize = 2 * CHECKPOINT_BYTES + 1024;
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
        let resumable = plan.tasks.iter().any(|task| task.checkpoint.is_some());
        let module = if resumable {
            CHECKPOINT_MODULE
        } else {
            WORKER_MODULE
        };
        // Structural columns: each bound parameter receives a view of its
        // asset's roles, read from the stored plan revision, so a worker
        // needs no file beyond the plan to deliver them.
        let mut bound = BTreeMap::new();
        for (task, bindings) in &plan.structure.bindings {
            let mut views = Map::new();
            for binding in bindings {
                let roles = plan
                    .structure
                    .assets
                    .get(&binding.asset)
                    .ok_or("a bound asset declares no structure in this plan")?;
                views.insert(
                    binding.parameter.clone(),
                    json!({"key": binding.asset, "roles": roles.roles}),
                );
            }
            bound.insert(task.clone(), Value::Object(views));
        }
        Ok(Arc::new(PythonSource {
            command: ChildCommand {
                program: self.python.clone(),
                // Isolated mode: no user site, no PYTHON* variables, no cwd on the path.
                args: ["-I", "-m", module].map(OsString::from).to_vec(),
                env: vec![(REPORT_ENV.into(), "1".into())],
            },
            source: code.source,
            resumable,
            bound,
        }))
    }
}

/// One module source; each task is one of its decorated functions.
pub struct PythonSource {
    command: ChildCommand,
    source: String,
    /// The plan has a checkpoint task and runs through the checkpoint child.
    resumable: bool,
    /// Task to `{parameter: {"key": asset, "roles": {...}}}` for its bound
    /// parameters (structural columns); absent for a task with none.
    bound: BTreeMap<String, Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    version: u8,
    status: String,
    #[serde(default, deserialize_with = "present")]
    value: Option<Value>,
    #[serde(default)]
    delay_ms: Option<u32>,
    #[serde(default)]
    checkpoint_hex: Option<String>,
}

fn from_hex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) || !text.is_ascii() {
        return None;
    }
    text.as_bytes()
        .chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok())
        .collect()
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
        let mut request = json!({
            "version": 1, "source": self.source, "task": attempt.task(), "inputs": inputs,
        });
        if let Some(bound) = self.bound.get(attempt.task()) {
            request["bound"] = bound.clone();
        }
        if let (true, Some(checkpoint)) = (attempt.resumable, &attempt.checkpoint) {
            if checkpoint.len() > CHECKPOINT_BYTES {
                return Outcome::not_started(
                    class::CHECKPOINT_UNAVAILABLE,
                    "the committed checkpoint is larger than this program reads",
                );
            }
            request["checkpoint_hex"] = Value::String(flow_model::identity::hex(checkpoint));
        }
        let request = request.to_string();
        let limit = if self.resumable {
            CHECKPOINT_REPLY_LIMIT
        } else {
            REPLY_LIMIT
        };
        let reply = match exchange(&self.command, request.as_bytes(), limit, stop) {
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
                value: None,
                delay_ms: Some(delay_ms),
                checkpoint_hex: Some(checkpoint),
            }) if status == "deferred" && attempt.resumable => match from_hex(&checkpoint) {
                Some(checkpoint) => Outcome::Deferred {
                    delay_ms,
                    checkpoint,
                    report: report(line, false),
                },
                None => broken("the child replied with a malformed checkpoint"),
            },
            Ok(Reply {
                version: 1,
                status,
                value,
                delay_ms: None,
                checkpoint_hex: None,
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
