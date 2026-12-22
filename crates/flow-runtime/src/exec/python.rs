//! Python task bodies through one SDK child, `flow_sdk._engine_worker`.
//!
//! A plan's `PlanSpec::code` is a code reference ([`CodeRef`]), not source
//! text to execute:
//!
//! - `python-bundle/1`: the plan's source files and their digest. A worker
//!   checks the digest and writes the bundle once per worker process into a
//!   private directory named by the digest ([`PythonPrograms`]); every
//!   attempt imports the module from there, so Python compiles it once and
//!   later attempts read its cached bytecode.
//! - `python-installed/1`: a module importable in the worker's interpreter,
//!   with the SHA-256 of its source file when the plan was submitted. The
//!   child refuses to run a changed module (`program_unavailable`, the body
//!   did not start).
//!
//! Each attempt is still one fresh interpreter (one child process). The
//! child imports the module the ordinary way and calls the task's function,
//! so module-level constants, helpers, classes and imports are ordinary
//! Python. The exchange is the SDK's version 1 scalar request and reply:
//! `{"version":1,"code":...,"task":...,"inputs":{parameter: value},
//! "retry":bool}` in, `{"version":1,"status":"succeeded","value":...}`,
//! `"failed"`, `"retryable"` or `"unavailable"` out, followed by an optional
//! report line. The task key is the function name, unless the task runs
//! another name's function ([`PlanCode::functions`]: one function backs
//! several tasks); the request then adds `"function"`.
//!
//! A task that declares a checkpoint adds `"checkpoint":true` and, on a
//! re-entry, `"checkpoint_hex"`, the committed checkpoint, which the body
//! receives as its `checkpoint` keyword; its reply may be
//! `{"version":1,"status":"deferred","delay_ms":...,"checkpoint_hex":...}`,
//! what the body's `defer(delay_ms=, checkpoint=)` returned.
//!
//! A task with bound parameters (structural columns) also receives
//! `"bound": {parameter: {"key": asset, "roles": {role: [column, ...]}}}`,
//! from the stored plan revision; the child hands each parameter a frozen
//! `AssetView`.
//!
//! A linked run's task whose code did not change keeps its parent's
//! definition, and so its parent's code: `PlanSpec::code` is then a
//! [`PlanCode`] that names, besides the plan's own reference, the earlier
//! references such tasks keep. Each task runs with exactly the code its
//! definition digest commits to.

use super::child::{ChildCommand, Exchange, exchange};
use super::program::{Attempt, Outcome, Program, Programs, Stop, class, worker_note};
use flow_engine::{BodyStarted, PlanSpec};
use flow_model::identity::blob_digest;
use flow_model::native_lifecycle::{AttemptReport, redact_failure};
use flow_store_api::EdgeKind;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};

/// `PlanSpec::code` kind of a source bundle.
pub const BUNDLE_KIND: &str = "python-bundle/1";
/// `PlanSpec::code` kind of an installed module.
pub const INSTALLED_KIND: &str = "python-installed/1";
const WORKER_MODULE: &str = "flow_sdk._engine_worker";
/// Largest checkpoint the child exchanges, as in the module.
pub const CHECKPOINT_BYTES: usize = 1 << 20;
/// A deferred reply: the checkpoint as hex, and its envelope.
const CHECKPOINT_REPLY_LIMIT: usize = 2 * CHECKPOINT_BYTES + 1024;
const REPORT_ENV: &str = "FLOW_LOCAL_WORKER_REPORT";
/// The child's own reply bound (reply plus report line).
const REPLY_LIMIT: usize = 6144;
/// Most files of one source bundle.
pub const MAX_BUNDLE_FILES: usize = 4096;

/// The distribution that provides an installed module, when known.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Distribution {
    pub name: String,
    pub version: String,
}

/// Where a plan's task functions come from: `PlanSpec::code`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
pub enum CodeRef {
    /// Source files carried by the plan. `digest` is [`bundle_digest`] of
    /// `files`; `module` is imported from them.
    #[serde(rename = "python-bundle/1")]
    Bundle {
        module: String,
        digest: String,
        /// Relative `.py` paths and their UTF-8 text.
        files: BTreeMap<String, String>,
    },
    /// A module of the worker's environment; `sha256` is the lowercase hex
    /// digest of its source file at submission.
    #[serde(rename = "python-installed/1")]
    Installed {
        module: String,
        sha256: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        distribution: Option<Distribution>,
    },
}

/// The content digest of a source bundle's files.
pub fn bundle_digest(files: &BTreeMap<String, String>) -> String {
    let canonical = json!({ "files": files }).to_string();
    blob_digest(format!("rustflow/python-bundle/v1\0{canonical}").as_bytes())
}

fn module_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 256
        && name.split('.').all(|part| {
            let mut chars = part.chars();
            chars
                .next()
                .is_some_and(|first| first == '_' || first.is_ascii_alphabetic())
                && chars.all(|c| c == '_' || c.is_ascii_alphanumeric())
        })
}

/// A top-level Python name: one identifier part of at most 64 bytes.
fn python_name(name: &str) -> bool {
    name.len() <= 64 && !name.contains('.') && module_name(name)
}

fn bundle_path(path: &str) -> bool {
    let stem = path.strip_suffix(".py").unwrap_or("");
    !stem.is_empty()
        && Path::new(path)
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
        && module_name(&stem.replace('/', "."))
}

impl CodeRef {
    /// A bundle of one module's source: the file `<module path>.py`.
    pub fn single_file(module: &str, source: &str) -> Self {
        let files = BTreeMap::from([(
            format!("{}.py", module.replace('.', "/")),
            source.to_owned(),
        )]);
        Self::Bundle {
            module: module.to_owned(),
            digest: bundle_digest(&files),
            files,
        }
    }

    /// The stored `PlanSpec::code` text.
    pub fn to_code(&self) -> String {
        serde_json::to_string(self).expect("a code reference serializes")
    }

    /// Parse and check a stored `PlanSpec::code`: a well-formed module name,
    /// bundle paths that stay inside the bundle, a bundle that contains its
    /// module, and a digest that matches its files.
    pub fn parse(code: &str) -> Result<Self, String> {
        let parsed: Self = serde_json::from_str(code)
            .map_err(|_| "the plan's code is not a code reference this worker reads")?;
        match &parsed {
            Self::Bundle {
                module,
                digest,
                files,
            } => {
                let path = module.replace('.', "/");
                if !module_name(module)
                    || files.is_empty()
                    || files.len() > MAX_BUNDLE_FILES
                    || !files.keys().all(|path| bundle_path(path))
                    || !(files.contains_key(&format!("{path}.py"))
                        || files.contains_key(&format!("{path}/__init__.py")))
                {
                    return Err("the plan's source bundle is malformed".to_owned());
                }
                if *digest != bundle_digest(files) {
                    return Err("the plan's source bundle does not match its digest".to_owned());
                }
            }
            Self::Installed { module, sha256, .. } => {
                if !module_name(module)
                    || sha256.len() != 64
                    || !sha256
                        .bytes()
                        .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
                {
                    return Err("the plan's installed module reference is malformed".to_owned());
                }
            }
        }
        Ok(parsed)
    }

    /// The code identity a task's definition digest commits to.
    pub fn identity(&self) -> String {
        match self {
            Self::Bundle { digest, .. } => digest.clone(),
            Self::Installed { .. } => {
                blob_digest(format!("rustflow/python-installed/v1\0{}", self.to_code()).as_bytes())
            }
        }
    }

    pub fn module(&self) -> &str {
        match self {
            Self::Bundle { module, .. } | Self::Installed { module, .. } => module,
        }
    }
}

/// `PlanSpec::code` kind of a plan whose tasks do not all run one code
/// reference ([`PlanCode`]).
pub const PLAN_KIND: &str = "python-plan/1";

/// Earlier code that some tasks of a linked run keep.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeptCode {
    pub code: CodeRef,
    /// The tasks that run `code`, sorted and unique.
    pub tasks: Vec<String>,
}

/// A plan's `PlanSpec::code`: the reference every task runs, except the
/// tasks of `kept`. A task of a linked run whose code did not change keeps
/// its parent's definition, which commits to the parent's code identity, so
/// it also runs the parent's code. Without kept code or `functions` the
/// stored text is the plain [`CodeRef`]; otherwise `{"kind":
/// "python-plan/1", "code": ..., "kept": [{"code": ..., "tasks": [...]}],
/// "functions": {task: function}}`, each member present when nonempty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanCode {
    pub code: CodeRef,
    /// Each earlier reference once, with its tasks; no task in two groups,
    /// and no group with the plan's own reference.
    pub kept: Vec<KeptCode>,
    /// The function of each task that does not run the function of its own
    /// name: one function backs several tasks. A kept task runs the same
    /// function in its earlier code.
    pub functions: BTreeMap<String, String>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
enum PlanCodeText {
    #[serde(rename = "python-plan/1")]
    Plan {
        code: CodeRef,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        kept: Vec<KeptCode>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        functions: BTreeMap<String, String>,
    },
}

impl PlanCode {
    /// The code every task of a plan runs.
    pub fn single(code: CodeRef) -> Self {
        Self {
            code,
            kept: Vec::new(),
            functions: BTreeMap::new(),
        }
    }

    /// The stored `PlanSpec::code` text.
    pub fn to_code(&self) -> String {
        if self.kept.is_empty() && self.functions.is_empty() {
            return self.code.to_code();
        }
        serde_json::to_string(&PlanCodeText::Plan {
            code: self.code.clone(),
            kept: self.kept.clone(),
            functions: self.functions.clone(),
        })
        .expect("a plan's code serializes")
    }

    /// The function `task` runs.
    pub fn function<'a>(&'a self, task: &'a str) -> &'a str {
        self.functions.get(task).map_or(task, String::as_str)
    }

    /// The code reference `task` runs.
    pub fn for_task(&self, task: &str) -> &CodeRef {
        self.kept
            .iter()
            .find(|group| {
                group
                    .tasks
                    .binary_search_by(|t| t.as_str().cmp(task))
                    .is_ok()
            })
            .map_or(&self.code, |group| &group.code)
    }

    /// Parse and check a stored `PlanSpec::code`, as [`CodeRef::parse`] does
    /// for each reference it names.
    pub fn parse(code: &str) -> Result<Self, String> {
        let value: Value = serde_json::from_str(code)
            .map_err(|_| "the plan's code is not a code reference this worker reads")?;
        if value.get("kind").and_then(Value::as_str) != Some(PLAN_KIND) {
            return CodeRef::parse(code).map(Self::single);
        }
        let PlanCodeText::Plan {
            code,
            kept,
            functions,
        } = serde_json::from_value(value)
            .map_err(|_| "the plan's code is not a code reference this worker reads")?;
        let malformed = || "the plan's kept code is malformed".to_owned();
        if functions.iter().any(|(task, function)| {
            task == function || !python_name(task) || !python_name(function)
        }) {
            return Err("the plan's task functions are malformed".to_owned());
        }
        let code = CodeRef::parse(&code.to_code())?;
        let mut identities = HashSet::from([code.identity()]);
        let mut seen = HashSet::new();
        let mut checked = Vec::with_capacity(kept.len());
        for group in kept {
            let group_code = CodeRef::parse(&group.code.to_code())?;
            if group.tasks.is_empty()
                || !group.tasks.windows(2).all(|pair| pair[0] < pair[1])
                || !identities.insert(group_code.identity())
                || !group.tasks.iter().all(|task| seen.insert(task.clone()))
            {
                return Err(malformed());
            }
            checked.push(KeptCode {
                code: group_code,
                tasks: group.tasks,
            });
        }
        if checked.is_empty() && functions.is_empty() {
            return Err(malformed());
        }
        Ok(Self {
            code,
            kept: checked,
            functions,
        })
    }
}

/// The `PlanSpec::code` text of a one-file bundle: tests and embedders.
pub fn bundle_code(module: &str, source: &str) -> String {
    CodeRef::single_file(module, source).to_code()
}

/// Source bundles this worker process has written, by digest. The directory
/// is private to the process and removed when the last handle is dropped; a
/// killed worker leaves it behind in the temporary directory.
#[derive(Debug, Default)]
struct BundleCache {
    root: Option<PathBuf>,
    written: HashSet<String>,
}

impl BundleCache {
    fn root(&mut self) -> Result<PathBuf, String> {
        if let Some(root) = &self.root {
            return Ok(root.clone());
        }
        use std::os::unix::fs::DirBuilderExt;
        let base = std::env::temp_dir();
        for attempt in 0..16u32 {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |since| since.subsec_nanos());
            let root = base.join(format!(
                "rustflow-code-{}-{nanos:08x}{attempt}",
                std::process::id()
            ));
            match std::fs::DirBuilder::new().mode(0o700).create(&root) {
                Ok(()) => {
                    self.root = Some(root.clone());
                    return Ok(root);
                }
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => {
                    return Err(format!(
                        "the code cache directory could not be created: {}",
                        error.kind()
                    ));
                }
            }
        }
        Err("the code cache directory could not be created".to_owned())
    }

    /// The directory holding `files`, written on first use.
    fn bundle(
        &mut self,
        digest: &str,
        files: &BTreeMap<String, String>,
    ) -> Result<PathBuf, String> {
        let root = self.root()?;
        // The digest is `sha256:<hex>`; directory names avoid the colon.
        let name = digest.replace(':', "-");
        let dir = root.join(&name);
        if self.written.contains(digest) {
            return Ok(dir);
        }
        let failed = |error: std::io::Error| {
            format!("the source bundle could not be written: {}", error.kind())
        };
        let staging = root.join(format!(".{name}.partial"));
        let _ = std::fs::remove_dir_all(&staging);
        for (path, text) in files {
            let target = staging.join(path);
            if let Some(parent) = target.parent() {
                std::fs::create_dir_all(parent).map_err(failed)?;
            }
            std::fs::write(&target, text).map_err(failed)?;
        }
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::rename(&staging, &dir).map_err(failed)?;
        self.written.insert(digest.to_owned());
        Ok(dir)
    }
}

impl Drop for BundleCache {
    fn drop(&mut self) {
        if let Some(root) = &self.root {
            let _ = std::fs::remove_dir_all(root);
        }
    }
}

/// Loads plans whose code is a [`CodeRef`] and runs their tasks with one
/// interpreter. Clones share one bundle cache.
#[derive(Debug, Clone)]
pub struct PythonPrograms {
    /// Absolute path of an interpreter that can import `flow_sdk`.
    pub python: PathBuf,
    cache: Arc<Mutex<BundleCache>>,
}

impl PythonPrograms {
    pub fn new(python: impl Into<PathBuf>) -> Self {
        Self {
            python: python.into(),
            cache: Arc::default(),
        }
    }

    /// This worker process's private directory of source bundles, once a
    /// bundle was written: one subdirectory per bundle digest.
    pub fn cache_dir(&self) -> Option<PathBuf> {
        self.cache.lock().ok()?.root.clone()
    }
}

/// What the child needs to know about one task beyond its inputs.
#[derive(Debug, Clone, Copy)]
struct TaskFacts {
    retry: bool,
    resumable: bool,
}

impl PythonPrograms {
    /// The child's view of `code`; a bundle is written to the cache first.
    fn reference(&self, code: &CodeRef) -> Result<Value, String> {
        Ok(match code {
            CodeRef::Bundle {
                module,
                digest,
                files,
            } => {
                let dir = self
                    .cache
                    .lock()
                    .map_err(|_| "the code cache is unavailable")?
                    .bundle(digest, files)?;
                let path = dir
                    .to_str()
                    .ok_or("the code cache path is not UTF-8")?
                    .to_owned();
                json!({"kind": "bundle", "path": path, "module": module})
            }
            CodeRef::Installed { module, sha256, .. } => {
                json!({"kind": "installed", "module": module, "sha256": sha256})
            }
        })
    }
}

impl Programs for PythonPrograms {
    fn load(&self, plan: &PlanSpec) -> Result<Arc<dyn Program>, String> {
        let code = PlanCode::parse(plan.code.as_deref().ok_or("the plan carries no code")?)?;
        let reference = self.reference(&code.code)?;
        let functions = code.functions.clone();
        let mut kept = HashMap::new();
        for group in &code.kept {
            let reference = self.reference(&group.code)?;
            for task in &group.tasks {
                kept.insert(task.clone(), reference.clone());
            }
        }
        // Structural columns: each bound parameter receives a view of its
        // asset's roles, read from the stored plan revision, so a worker
        // needs no file beyond the plan to deliver them.
        let mut bound = HashMap::new();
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
        let tasks = plan
            .tasks
            .iter()
            .map(|task| {
                (
                    task.task.clone(),
                    TaskFacts {
                        retry: task.retry.is_some(),
                        resumable: task.checkpoint.is_some(),
                    },
                )
            })
            .collect();
        Ok(Arc::new(PythonTasks {
            command: ChildCommand {
                program: self.python.clone(),
                // Isolated mode: no user site, no PYTHON* variables, no cwd on the path.
                args: ["-I", "-m", WORKER_MODULE].map(OsString::from).to_vec(),
                env: vec![(REPORT_ENV.into(), "1".into())],
            },
            reference,
            kept,
            functions,
            tasks,
            bound,
        }))
    }
}

/// The tasks of one plan revision; each is a function of the referenced code.
pub struct PythonTasks {
    command: ChildCommand,
    /// The child's view of the plan's code reference.
    reference: Value,
    /// The child's view of the earlier code reference of each task that
    /// keeps one ([`PlanCode::kept`]).
    kept: HashMap<String, Value>,
    /// The function of each task that runs another name's function.
    functions: BTreeMap<String, String>,
    tasks: HashMap<String, TaskFacts>,
    /// Task to `{parameter: {"key": asset, "roles": {...}}}` for its bound
    /// parameters (structural columns); absent for a task with none.
    bound: HashMap<String, Value>,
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

impl Program for PythonTasks {
    fn run(&self, attempt: &Attempt, stop: &Stop) -> Outcome {
        let Some(facts) = self.tasks.get(attempt.task()).copied() else {
            return Outcome::not_started(
                class::PROGRAM_UNAVAILABLE,
                "the plan's code does not name this task",
            );
        };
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
            "version": 1, "code": self.kept.get(attempt.task()).unwrap_or(&self.reference),
            "task": attempt.task(), "inputs": inputs,
            "retry": facts.retry,
        });
        if let Some(function) = self.functions.get(attempt.task()) {
            request["function"] = Value::String(function.clone());
        }
        if let Some(bound) = self.bound.get(attempt.task()) {
            request["bound"] = bound.clone();
        }
        let resumable = facts.resumable && attempt.resumable;
        if resumable {
            request["checkpoint"] = Value::Bool(true);
        }
        if let (true, Some(checkpoint)) = (resumable, &attempt.checkpoint) {
            if checkpoint.len() > CHECKPOINT_BYTES {
                return Outcome::not_started(
                    class::CHECKPOINT_UNAVAILABLE,
                    "the committed checkpoint is larger than this program reads",
                );
            }
            request["checkpoint_hex"] = Value::String(flow_model::identity::hex(checkpoint));
        }
        let request = request.to_string();
        let limit = if resumable {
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
            }) if status == "deferred" && resumable => match from_hex(&checkpoint) {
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
                ("unavailable", None) => Outcome::not_started(
                    class::PROGRAM_UNAVAILABLE,
                    "the installed module is missing or is not the code the plan was submitted with",
                ),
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
