//! Python task bodies through one SDK child, `rflow._engine_worker`.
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
//! Each attempt is still one fresh interpreter (one child process), started
//! with [`worker_args`]: it sees the worker's environment unchanged
//! (`PYTHONPATH`, other `PYTHON*` variables and the user site included). The
//! child imports the module the ordinary way and calls the task's function,
//! so module-level constants, helpers, classes and imports are ordinary
//! Python. Values travel as files of a private per-attempt directory
//! (`0700`, removed afterwards): the worker writes each accepted input's
//! bytes, the child decodes them with the codec their `output` row records
//! and encodes each returned slot once into the file the request names. The
//! request is `{"version":1,"code":...,"task":...,"inputs":{parameter:
//! {"file","codec"} | null},"outputs":{slot: {"file","codec"}},"dir":...,
//! "trusted":bool,"retry":bool}`, plus `"retry_on":[NAME,...]` when the
//! retry names raised exception types; the reply's status is `"succeeded"`,
//! `"failed"`, `"retryable"`, `"unavailable"`, `"rflow_missing"` (the
//! bootstrap found no `rflow` package; no task code ran), `"input_codec"`,
//! `"output_codec"`, `"untrusted"`, or one of the resource lifecycle
//! failures `"resource_setup"`, `"resource_cleanup"` and
//! `"resource_setup_and_cleanup"` (failure classes of the same names),
//! followed by an optional report line. The child opens the resources a
//! task binds (`@task(resources=...)`, read from the imported function)
//! around the body.
//! Codec descriptors come from the stored plan (`PlanSpec::codecs`, and
//! [`DEFAULT_CODEC`]), so a reader never imports project code to know a
//! value's codec. The task key is the function name, unless the task runs
//! another name's function ([`PlanCode::functions`]: one function backs
//! several tasks); the request then adds `"function"`.
//!
//! A run with a context (`run.context`, why it started) adds `"run"`, the
//! context document as a JSON object. Every request carries `"identity"`:
//! `{"run", "flow", "task", "attempt"}`, the invocation's run and task, the
//! registered flow the run was submitted as (`null` for a plan submitted
//! directly) and the dispatch's fence epoch. A body reads both with
//! `rflow.local.run_context()`, and a body that never calls it is
//! unaffected.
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
//! A task whose plan declares assets (`PlanSpec::assets`) also receives
//! `"assets": {slot: asset key}`, `"optional": [slot, ...]` for the asset
//! slots that are not required (a subsettable task), and, when it declares
//! checks, `"checks": [name, ...]` and `"check_assets": {name: asset}`, each
//! check's asset; its succeeded reply may carry
//! `"checks": {name: "pass" | "fail" | "error"}`, only for declared names.
//!
//! Partitions: a keyed slot (one that holds a partitioned asset)
//! names the slices its attempt produces in `"slices": {slot: {"asset",
//! "domain", "reported", "keys": [...], "windows": [[start_s, end_s] |
//! null, ...]}}`. The succeeded reply then carries `"slices": {slot: {"values":
//! [key, ...], "empty": [key, ...]}}`, the `I`th value in file `out-N-I`
//! (stored as instance `SLOT@KEY`), `"empty": [slot, ...]` for a plain slot
//! reported empty, and a check over a partitioned asset as `{key:
//! verdict}`. An invocation's pinned asset inputs (input ports) travel as
//! `"asset_inputs": {parameter: {"asset", "slices": [{"key", "state",
//! "window", "file"?, "codec"?}]}}`, a bound slice's value in its own
//! `in-N` file. A consumer port's entry adds `"consumer": {"name",
//! "generation", "sequence", "operation", "versions": [{"key", "commit",
//! "accepted_at_ms"}]}` (one slice per version, in delivery order); a
//! succeeded reply may carry `"consumed": {parameter: {"count"?,
//! "changed_rows"?, "receipt"?}}`, the attempt's `Consumption`, and
//! `"unchanged": [slot, ...]`, plain slots accepted with no value. Every task of a run that pins partition domains also
//! receives the run's resolved selection, `"selection": {"domains":
//! {domain: {"keys", "windows"} | {"refused": why} | null}, "assets":
//! {asset: {"domain", "keys": ... | null}}}` (`null` where the run does not
//! select the domain), which `partition_keys` reads outside the task's own
//! outputs.
//!
//! Sources: a task that captures from a source receives
//! `"source": {"parameter", "name", "revision", "cursor"}` (the cursor
//! `null` before the first poll), and its succeeded reply must carry
//! `"capture": {"coverage": "batch" | "empty", "cursor"?, "range"?, "gap"?,
//! "schema"?: [[field, type], ...]}`; an empty poll writes no output file.
//!
//! A linked run's task whose code did not change keeps its parent's
//! definition, and so its parent's code: `PlanSpec::code` is then a
//! [`PlanCode`] that names, besides the plan's own reference, the earlier
//! references such tasks keep. Each task runs with exactly the code its
//! definition digest commits to.

use super::RETURN_SLOT;
use super::child::{ChildCommand, Exchange, exchange};
use super::program::{Attempt, Outcome, Program, Programs, Stop, StopReason, class, worker_note};
use flow_engine::{BodyStarted, Evaluation, EvaluationRequest, Evaluator, PlanSpec, ReportedCheck};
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
const WORKER_MODULE: &str = "rflow._engine_worker";

/// The child's bootstrap ([`worker_args`]). `rflow` is loaded from this
/// interpreter's own site-packages when it is installed there, so the
/// worker module matches the installed package even when the environment
/// puts another `rflow` earlier on the path; otherwise it is imported the
/// ordinary way. `sys.path` is left as the environment configured it, and a
/// task importing `rflow` gets the already loaded package.
const WORKER_BOOTSTRAP: &str = "\
import importlib.machinery, importlib.util, runpy, site, sys
module = sys.argv.pop(1)
spec = importlib.machinery.PathFinder.find_spec('rflow', site.getsitepackages())
if spec is not None:
    package = importlib.util.module_from_spec(spec)
    sys.modules['rflow'] = package
    spec.loader.exec_module(package)
elif importlib.util.find_spec('rflow') is None:
    sys.stdout.write('{\"version\":1,\"status\":\"rflow_missing\"}')
    sys.exit(0)
runpy.run_module(module, run_name='__main__', alter_sys=True)
";

/// The interpreter arguments that run `module` (an `rflow` worker module)
/// as `__main__`, followed by the module's own arguments.
///
/// The child is an ordinary interpreter: no isolated mode, no ignored
/// environment, user site enabled. `-P` only keeps the current directory
/// off the front of `sys.path`, so a file there cannot stand in for the
/// worker's own modules; `PYTHONPATH` entries stay on the path.
pub fn worker_args(module: &str) -> Vec<OsString> {
    ["-P", "-c", WORKER_BOOTSTRAP, module]
        .map(OsString::from)
        .to_vec()
}
/// Largest checkpoint the child exchanges, as in the module.
pub const CHECKPOINT_BYTES: usize = 1 << 20;
/// A deferred reply: the checkpoint as hex, and its envelope.
const CHECKPOINT_REPLY_LIMIT: usize = 2 * CHECKPOINT_BYTES + 1024;
const REPORT_ENV: &str = "FLOW_LOCAL_WORKER_REPORT";
/// The child's own reply bound (reply plus report line).
const REPLY_LIMIT: usize = 6144;
/// An evaluator's reply: up to 256 requests whose run contexts are each at
/// most 4096 bytes, and a cursor (as in the module).
const EVALUATION_REPLY_LIMIT: usize = 2 << 20;
/// The reply of a task with partitioned outputs: the keys of every slice it
/// reports and per-slice check verdicts.
const PARTITION_REPLY_LIMIT: usize = 8 << 20;
/// Most files of one source bundle.
pub const MAX_BUNDLE_FILES: usize = 4096;
/// Largest value file the worker reads back from the child; the engine
/// refuses a larger output (`Limits::object_bytes`).
pub const MAX_VALUE_BYTES: u64 = 64 << 20;

/// The canonical descriptor text of the default value registry
/// (`rflow._values`): every value a task returns without a declared
/// codec. Its encoded bytes describe themselves, so one contract decodes
/// every default value.
pub const DEFAULT_CODEC: &str = r#"{"id":"default","version":1}"#;

/// The codec contract digest of a canonical descriptor text.
pub fn codec_contract(descriptor: &str) -> String {
    blob_digest(format!("rustflow/codec/v1\0{descriptor}").as_bytes())
}

/// The contract of [`DEFAULT_CODEC`], which a plan need not list.
pub fn default_codec_contract() -> String {
    codec_contract(DEFAULT_CODEC)
}

/// The descriptors a plan's slots name, by contract: `PlanSpec::codecs`
/// checked against their digests, and the default registry.
fn plan_codecs(plan: &PlanSpec) -> Result<HashMap<String, Value>, String> {
    let mut codecs = HashMap::from([(
        default_codec_contract(),
        serde_json::from_str(DEFAULT_CODEC).expect("the default descriptor is JSON"),
    )]);
    for (contract, text) in &plan.codecs {
        let descriptor: Value = serde_json::from_str(text)
            .ok()
            .filter(|value: &Value| {
                value.is_object()
                    && serde_json::to_string(value).ok().as_deref() == Some(text.as_str())
            })
            .ok_or("a codec descriptor of the plan is not canonical JSON")?;
        if codec_contract(text) != *contract {
            return Err("a codec descriptor of the plan does not match its contract".to_owned());
        }
        codecs.insert(contract.clone(), descriptor);
    }
    Ok(codecs)
}

/// One attempt's private value directory, removed when dropped.
struct ValueDir(PathBuf);

impl ValueDir {
    fn create() -> Result<Self, String> {
        use std::os::unix::fs::DirBuilderExt;
        let base = std::env::temp_dir();
        for attempt in 0..16u32 {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |since| since.subsec_nanos());
            let dir = base.join(format!(
                "rustflow-values-{}-{nanos:08x}{attempt}",
                std::process::id()
            ));
            match std::fs::DirBuilder::new().mode(0o700).create(&dir) {
                Ok(()) => return Ok(Self(dir)),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => {
                    return Err(format!(
                        "the attempt's value directory could not be created: {}",
                        error.kind()
                    ));
                }
            }
        }
        Err("the attempt's value directory could not be created".to_owned())
    }

    fn write(&self, name: &str, bytes: &[u8]) -> Result<(), String> {
        std::fs::write(self.0.join(name), bytes)
            .map_err(|error| format!("an input value could not be written: {}", error.kind()))
    }

    /// The bytes the child wrote, bounded; `None` when absent or too large.
    fn read(&self, name: &str) -> Option<Vec<u8>> {
        use std::io::Read;
        let file = std::fs::File::open(self.0.join(name)).ok()?;
        let mut bytes = Vec::new();
        file.take(MAX_VALUE_BYTES + 1)
            .read_to_end(&mut bytes)
            .ok()?;
        (bytes.len() as u64 <= MAX_VALUE_BYTES).then_some(bytes)
    }
}

impl Drop for ValueDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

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
    /// Absolute path of an interpreter that can import `rflow`.
    pub python: PathBuf,
    /// The trust policy: whether pickle and custom codecs may run. Without
    /// it an attempt whose slots or inputs name one fails before its body
    /// (`codec_untrusted`).
    pub trusted: bool,
    cache: Arc<Mutex<BundleCache>>,
}

impl PythonPrograms {
    pub fn new(python: impl Into<PathBuf>) -> Self {
        Self {
            python: python.into(),
            trusted: false,
            cache: Arc::default(),
        }
    }

    /// The same programs under the trust policy.
    pub fn trusting(mut self, trusted: bool) -> Self {
        self.trusted = trusted;
        self
    }

    /// This worker process's private directory of source bundles, once a
    /// bundle was written: one subdirectory per bundle digest.
    pub fn cache_dir(&self) -> Option<PathBuf> {
        self.cache.lock().ok()?.root.clone()
    }
}

/// What the child needs to know about one task beyond its inputs.
#[derive(Debug, Clone)]
struct TaskFacts {
    retry: bool,
    /// The retry's raised exception types (`RetryPolicy::errors`), which
    /// the child reports as `"retryable"` beside `RetryTask`.
    retry_on: Vec<String>,
    resumable: bool,
    /// The plan is an evaluator of this kind: the child returns an
    /// evaluation, not an output.
    evaluator: Option<Evaluator>,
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
            .chain(plan.expand.values().map(|spec| &spec.task))
            .map(|task| {
                (
                    task.task.clone(),
                    TaskFacts {
                        retry: task.retry.is_some(),
                        retry_on: task
                            .retry
                            .as_ref()
                            .map(|retry| retry.errors.clone())
                            .unwrap_or_default(),
                        resumable: task.checkpoint.is_some(),
                        evaluator: plan.evaluator,
                    },
                )
            })
            .collect();
        let codecs = plan_codecs(plan)?;
        Ok(Arc::new(PythonTasks {
            trusted: self.trusted,
            codecs,
            command: ChildCommand {
                program: self.python.clone(),
                args: worker_args(WORKER_MODULE),
                env: task_environment(),
            },
            reference,
            kept,
            functions,
            tasks,
            bound,
            sources: plan
                .sources
                .iter()
                .map(|(task, spec)| (task.clone(), spec.parameter.clone()))
                .collect(),
            assets: plan
                .assets
                .iter()
                .map(|(task, assets)| (task.clone(), assets.clone()))
                .collect(),
            templates: plan
                .expand
                .iter()
                .map(|(name, spec)| (name.clone(), (spec.over.clone(), spec.inputs.clone())))
                .collect(),
            producers: plan
                .expand
                .iter()
                .map(|(name, spec)| (spec.over.clone(), name.clone()))
                .collect(),
        }))
    }
}

/// First value file index of a child's row inputs: past every edge and
/// asset input an attempt can have.
const ROW_FILES: usize = 50_000;

/// A task body's environment: the worker's own, as it was when the plan was
/// loaded (proxies, credentials, locale and anything else the user set), plus
/// the report request. RustFlow does not filter it, and the interpreter
/// honours it (`PYTHONPATH`, other `PYTHON*` variables, the user site).
fn task_environment() -> Vec<(OsString, OsString)> {
    std::env::vars_os()
        .filter(|(key, _)| key != REPORT_ENV)
        .chain([(REPORT_ENV.into(), "1".into())])
        .collect()
}

/// The tasks of one plan revision; each is a function of the referenced code.
pub struct PythonTasks {
    trusted: bool,
    /// Codec descriptors by contract ([`plan_codecs`]).
    codecs: HashMap<String, Value>,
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
    /// Task to the parameter that receives its source, for a task that
    /// captures from one.
    sources: HashMap<String, String>,
    /// The asset declarations of each task that has any.
    assets: HashMap<String, flow_engine::TaskAssets>,
    /// Template to its producer and row inputs, for each expansion of the
    /// plan. A child runs its template's function with its row.
    templates: HashMap<String, (String, Vec<String>)>,
    /// Producer to the template its result expands.
    producers: HashMap<String, String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reply {
    version: u8,
    status: String,
    #[serde(default)]
    delay_ms: Option<u32>,
    #[serde(default)]
    checkpoint_hex: Option<String>,
    #[serde(default)]
    checks: Option<BTreeMap<String, WireVerdict>>,
    /// Per keyed slot: the keys of the values it wrote (file `out-N-I` for
    /// the `I`th) and the keys it reported empty.
    #[serde(default)]
    slices: Option<BTreeMap<String, WireSlices>>,
    /// The plain slots reported empty (`EMPTY`).
    #[serde(default)]
    empty: Option<Vec<String>>,
    /// An evaluator's result.
    #[serde(default)]
    evaluation: Option<WireEvaluation>,
    /// With status `throttled`: the delay the body asked for.
    #[serde(default)]
    retry_after_ms: Option<u64>,
    /// With any status: what the body spent itself of each limit it
    /// called `rflow.local.limit` for.
    #[serde(default)]
    limits: Option<BTreeMap<String, WireUnits>>,
    /// A capturing task's success: what it reported of its poll.
    #[serde(default)]
    capture: Option<WireCapture>,
    /// With status `succeeded`: per consumer port, what the body
    /// confirmed (`batches.confirm`); a port it does not name is
    /// confirmed whole.
    #[serde(default)]
    consumed: Option<BTreeMap<String, WireConsumed>>,
    /// With status `succeeded`: the plain slots returned `UNCHANGED`.
    #[serde(default)]
    unchanged: Option<Vec<String>>,
}

/// `{"coverage": "batch" | "empty", "cursor"?, "range"?, "gap"?,
/// "schema"?: [[FIELD, TYPE], ...]}`: a capturing body's poll
/// (`flow_engine::sources::Capture`).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireCapture {
    coverage: String,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    range: Option<Value>,
    #[serde(default)]
    gap: Option<Value>,
    #[serde(default)]
    schema: Option<Vec<(String, String)>>,
}

impl WireCapture {
    /// The capture, or `None` outside its bounds.
    fn capture(self) -> Option<flow_engine::sources::Capture> {
        use flow_store_api::sources::PollCoverage;
        let coverage = match self.coverage.as_str() {
            "batch" => PollCoverage::Batch,
            "empty" => PollCoverage::Empty,
            _ => return None,
        };
        let document = |value: Option<Value>| match value {
            None | Some(Value::Null) => Some(None),
            Some(value @ Value::Object(_)) => Some(Some(value.to_string())),
            Some(_) => None,
        };
        let capture = flow_engine::sources::Capture {
            coverage,
            cursor: self.cursor,
            range: document(self.range)?,
            gap: document(self.gap)?,
            schema: self.schema,
        };
        capture.is_well_formed().then_some(capture)
    }
}

/// `{"count": N?, "changed_rows": N?, "receipt": "..."?}`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireConsumed {
    #[serde(default)]
    count: Option<i64>,
    #[serde(default)]
    changed_rows: Option<i64>,
    #[serde(default)]
    receipt: Option<String>,
}

/// `{"units": N, "age_ms": N, "waited_ms": N}`: the units the body spent
/// of one limit (the one its dispatch counts included), how long before
/// the reply it spent the last, and how long it waited for them.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireUnits {
    units: i64,
    age_ms: i64,
    waited_ms: i64,
}

/// The reply's `limits` as the attempt report keeps them. A limit the
/// dispatch does not hold exclusively is dropped, and so is a malformed
/// entry: the body's own accounting never fails its attempt.
fn spent_units(
    held: &[flow_engine::limits::Held],
    limits: Option<BTreeMap<String, WireUnits>>,
) -> Vec<flow_model::native_lifecycle::LimitUnits> {
    limits
        .unwrap_or_default()
        .into_iter()
        .filter(|(limit, spent)| {
            held.iter()
                .any(|held| held.limit == *limit && held.pace.is_some())
                && spent.units >= 1
                && spent.age_ms >= 0
                && spent.waited_ms >= 0
        })
        .map(|(limit, spent)| flow_model::native_lifecycle::LimitUnits {
            limit,
            units: spent.units,
            waited_ms: spent.waited_ms,
            age_ms: spent.age_ms,
        })
        .collect()
}

/// An evaluator's reply: `{"requests": [{"flow", "key", "params",
/// "partitions"}], "cursor": JSON, "more": bool, "discoveries": {DOMAIN:
/// [KEY]}, "retirements": {DOMAIN: [KEY]}}`. The cursor is the evaluation's
/// new cursor (`null` clears it).
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireEvaluation {
    // A recovery evaluator's reply carries `recovery` and no
    // requests or cursor, so both default.
    #[serde(default)]
    requests: Vec<WireRequest>,
    #[serde(default)]
    cursor: Value,
    #[serde(default)]
    more: bool,
    #[serde(default)]
    recovery: Option<WireRecovery>,
    /// Dynamic partition keys found and retired, by domain.
    #[serde(default)]
    discoveries: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    retirements: BTreeMap<String, Vec<String>>,
}

// Recovery evaluators: `{"action": NAME | null, "reason": TEXT,
// "evidence": TEXT | null, "risk": TEXT | null}`, and for a consumer's
// `reconcile_completion` `"receipt": TEXT, "changed_rows": N | null`. Evidence that is not
// already a digest is recorded as the digest of its UTF-8 text, the form
// every resolution's evidence takes; an unknown action name is passed on
// as an invalid decision for the engine to refuse.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireRecovery {
    action: Option<String>,
    #[serde(default)]
    reason: String,
    #[serde(default)]
    evidence: Option<String>,
    #[serde(default)]
    risk: Option<String>,
    /// `reconcile_completion`'s consumption result.
    #[serde(default)]
    receipt: Option<String>,
    #[serde(default)]
    changed_rows: Option<i64>,
}

impl WireRecovery {
    fn decision(self) -> Option<flow_engine::RecoveryDecision> {
        let action = match self.action.as_deref() {
            None => None,
            Some(name) => Some(flow_store_api::ResolutionAction::parse(name)?),
        };
        let evidence = self.evidence.map(|text| {
            if flow_model::native_task::valid_digest(&text) {
                text
            } else {
                flow_model::identity::blob_digest(text.as_bytes())
            }
        });
        Some(flow_engine::RecoveryDecision {
            action,
            reason: self.reason,
            evidence,
            risk: self.risk,
            receipt: self.receipt,
            changed_rows: self.changed_rows,
        })
    }
}
// End recovery evaluators.

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireRequest {
    flow: String,
    key: String,
    params: Value,
    /// The run's partition selection, or `null`.
    #[serde(default)]
    partitions: Value,
}

impl WireEvaluation {
    /// The engine's evaluation: documents in canonical JSON. `None` when a
    /// recovery decision names an action the engine does not know.
    fn evaluation(self) -> Option<Evaluation> {
        let canonical = flow_engine::project::canonical;
        let recovery = match self.recovery {
            Some(wire) => Some(wire.decision()?),
            None => None,
        };
        Some(Evaluation {
            requests: self
                .requests
                .into_iter()
                .map(|request| EvaluationRequest {
                    flow: request.flow,
                    key: request.key,
                    params: canonical(&request.params),
                    partitions: (!request.partitions.is_null())
                        .then(|| canonical(&request.partitions)),
                })
                .collect(),
            cursor: (!self.cursor.is_null()).then(|| canonical(&self.cursor)),
            more: self.more,
            recovery,
            discoveries: self.discoveries,
            retirements: self.retirements,
        })
    }
}

/// A check's verdict in a reply: one over an unpartitioned asset, or one
/// per slice of a partitioned asset.
#[derive(Deserialize)]
#[serde(untagged)]
enum WireVerdict {
    Whole(String),
    Slices(BTreeMap<String, String>),
}

/// What a keyed slot reported: the keys of its values, in file order, and
/// the keys it reported empty.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireSlices {
    #[serde(default)]
    values: Vec<String>,
    #[serde(default)]
    empty: Vec<String>,
}

/// The verdicts of a succeeded reply, or `None` when one names a check the
/// task does not declare, is not `pass`, `fail` or `error`, or is whole
/// over a partitioned asset (or per slice over an unpartitioned one).
/// `keyed` names the assets held by keyed slots.
fn reported_checks(
    declared: Option<&flow_engine::TaskAssets>,
    keyed: &HashSet<&str>,
    checks: Option<BTreeMap<String, WireVerdict>>,
) -> Option<Vec<ReportedCheck>> {
    use flow_store_api::CheckVerdict;
    let Some(checks) = checks else {
        return Some(Vec::new());
    };
    let verdict =
        |text: &str| CheckVerdict::parse(text).filter(|verdict| *verdict != CheckVerdict::NotRun);
    let mut out = Vec::new();
    for (name, reported) in checks {
        let check = declared?.checks.get(&name)?;
        match (reported, keyed.contains(check.asset.as_str())) {
            (WireVerdict::Whole(text), false) => out.push(ReportedCheck {
                name,
                verdict: verdict(&text)?,
                partition: None,
            }),
            (WireVerdict::Slices(slices), true) => {
                for (key, text) in slices {
                    out.push(ReportedCheck {
                        name: name.clone(),
                        verdict: verdict(&text)?,
                        partition: Some(key),
                    });
                }
            }
            _ => return None,
        }
    }
    Some(out)
}

/// `[start_s, end_s]` of a slice window, or `null`.
fn window_json(window: Option<flow_store_api::partitions::SliceWindow>) -> Value {
    window.map_or(Value::Null, |window| json!([window.start_s, window.end_s]))
}

/// One resolved selection as the child reads it: `{"keys", "windows"}`,
/// or `{"refused": why}`.
fn resolved_json(resolved: &flow_engine::partition::Resolved) -> Value {
    match resolved {
        flow_engine::partition::Resolved::Keys { keys, windows } => json!({
            "keys": keys,
            "windows": windows.iter().map(|window| window_json(*window)).collect::<Vec<_>>(),
        }),
        flow_engine::partition::Resolved::Refused(why) => json!({ "refused": why }),
    }
}

/// The run's resolved selection (`"selection"`): `{"domains": {domain:
/// resolved | null}, "assets": {asset: {"domain", "keys": resolved |
/// null}}}`, `null` where the run does not select the domain.
fn selection_json(selection: &flow_engine::partition::RunSelection) -> Value {
    let domains: Map<String, Value> = selection
        .domains
        .iter()
        .map(|(domain, resolved)| {
            (
                domain.clone(),
                resolved.as_ref().map_or(Value::Null, resolved_json),
            )
        })
        .collect();
    let assets: Map<String, Value> = selection
        .assets
        .iter()
        .map(|(asset, found)| {
            let keys = found.keys.as_ref().map_or(Value::Null, resolved_json);
            (
                asset.clone(),
                json!({ "domain": found.domain, "keys": keys }),
            )
        })
        .collect();
    json!({ "domains": domains, "assets": assets })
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
        limits: Vec::new(),
        consumption: None,
    };
    if report.is_valid() {
        report
    } else {
        AttemptReport::default()
    }
}

impl Program for PythonTasks {
    fn run(&self, attempt: &Attempt, stop: &Stop) -> Outcome {
        let span = super::trace::start();
        let outcome = self.exchange(attempt, stop);
        super::trace::end(span, "exchange", Some(&attempt.fence.attempt));
        let Some(template) = self.producers.get(attempt.task()) else {
            return outcome;
        };
        // A producer's success is the expansion its rows declare.
        match outcome {
            Outcome::Succeeded {
                outputs,
                report,
                checks,
                empty,
                capture,
                expanded: _,
            } => {
                let inputs = &self.templates[template].1;
                let rows = outputs
                    .iter()
                    .find(|(slot, _)| slot == RETURN_SLOT)
                    .ok_or("the task returned no value")
                    .and_then(|(_, value)| super::expansion::expanded(template, value, inputs));
                match rows {
                    Ok(expanded) => Outcome::Succeeded {
                        outputs,
                        report,
                        checks,
                        empty,
                        capture,
                        expanded: Some(expanded),
                    },
                    Err(why) => Outcome::Failed {
                        class: flow_engine::expansion::FAILURE_INVALID.to_owned(),
                        body_started: BodyStarted::Yes,
                        report: AttemptReport {
                            limits: report.limits,
                            ..worker_note(why)
                        },
                    },
                }
            }
            other => other,
        }
    }
}

impl PythonTasks {
    /// One exchange with a child process: the request of `attempt` and the
    /// outcome its reply reports.
    fn exchange(&self, attempt: &Attempt, stop: &Stop) -> Outcome {
        // A child of an expansion runs its template's function.
        let template = flow_engine::expansion::template_of(attempt.task())
            .and_then(|template| self.templates.get_key_value(template));
        let name = template.map_or(attempt.task(), |(template, _)| template.as_str());
        let Some(facts) = self.tasks.get(name).cloned() else {
            return Outcome::not_started(
                class::PROGRAM_UNAVAILABLE,
                "the plan's code does not name this task",
            );
        };
        let dir = match ValueDir::create() {
            Ok(dir) => dir,
            Err(why) => return Outcome::not_started(class::LAUNCH, &why),
        };
        let dir_text = match dir.0.to_str() {
            Some(text) => text.to_owned(),
            None => return Outcome::not_started(class::LAUNCH, "the value directory is not UTF-8"),
        };
        let mut inputs = Map::new();
        for (index, input) in attempt.inputs.iter().enumerate() {
            let (EdgeKind::Data, Some(parameter)) = (input.kind, &input.parameter) else {
                continue;
            };
            if let Some((template, (producer, names))) = template
                && input.predecessor == *producer
            {
                // The producer's rows: this child receives the inputs of
                // its own, each under the producer's codec.
                let row = input.value.as_deref().and_then(|value| {
                    super::expansion::row(template, attempt.task(), value, names)
                });
                let codec = input
                    .codec
                    .as_ref()
                    .and_then(|codec| self.codecs.get(codec));
                let (Some(row), Some(codec)) = (row, codec) else {
                    return Outcome::not_started(
                        class::INPUT_UNAVAILABLE,
                        "the producer's result holds no row for this child",
                    );
                };
                for (at, (parameter, value)) in row.into_iter().enumerate() {
                    let file = format!("in-{}", ROW_FILES + at);
                    if let Err(why) = dir.write(&file, &value) {
                        return Outcome::not_started(class::LAUNCH, &why);
                    }
                    inputs.insert(parameter, json!({"file": file, "codec": codec}));
                }
                continue;
            }
            let entry = match (&input.value, &input.codec) {
                // An optional input whose producer did not succeed is None.
                (None, _) => Value::Null,
                (Some(bytes), Some(contract)) => {
                    let Some(codec) = self.codecs.get(contract) else {
                        return Outcome::not_started(
                            class::INPUT_CODEC,
                            "an input's codec is not one this plan describes",
                        );
                    };
                    let file = format!("in-{index}");
                    if let Err(why) = dir.write(&file, bytes) {
                        return Outcome::not_started(class::LAUNCH, &why);
                    }
                    json!({"file": file, "codec": codec})
                }
                (Some(_), None) => {
                    return Outcome::not_started(
                        class::INPUT_CODEC,
                        "an input has no recorded codec",
                    );
                }
            };
            inputs.insert(parameter.clone(), entry);
        }
        // Asset input ports: each pinned slice, a bound one with its value
        // file. An unpartitioned asset is one slice of key "".
        let mut asset_inputs = Map::new();
        for (index, input) in attempt.asset_inputs.iter().enumerate() {
            let mut slice = json!({
                "key": input.key, "state": input.state.as_str(), "window": window_json(input.window),
            });
            if let (Some(bytes), Some(contract)) = (&input.value, &input.codec) {
                let Some(codec) = self.codecs.get(contract) else {
                    return Outcome::not_started(
                        class::INPUT_CODEC,
                        "an asset input's codec is not one this plan describes",
                    );
                };
                let file = format!("in-{}", attempt.inputs.len() + index);
                if let Err(why) = dir.write(&file, bytes) {
                    return Outcome::not_started(class::LAUNCH, &why);
                }
                slice["file"] = Value::String(file);
                slice["codec"] = codec.clone();
            } else if input.state == flow_store_api::partitions::AssetInputState::Bound {
                return Outcome::not_started(
                    class::INPUT_UNAVAILABLE,
                    "a bound asset input has no value",
                );
            }
            let port = asset_inputs
                .entry(input.parameter.clone())
                .or_insert_with(|| json!({"asset": input.asset, "slices": []}));
            port["slices"]
                .as_array_mut()
                .expect("slices is an array")
                .push(slice);
        }
        let mut outputs = Map::new();
        let mut files = Vec::with_capacity(attempt.outputs.len());
        for (index, slot) in attempt.outputs.iter().enumerate() {
            let Some(codec) = self.codecs.get(&slot.codec_contract) else {
                return Outcome::not_started(
                    class::PROGRAM_UNAVAILABLE,
                    "an output slot's codec is not one this plan describes",
                );
            };
            let file = format!("out-{index}");
            outputs.insert(slot.slot.clone(), json!({"file": file, "codec": codec}));
            files.push((slot.slot.clone(), file, slot.keyed));
        }
        // The requested slices of each keyed slot, with their windows.
        let mut slices = Map::new();
        for port in &attempt.output_slices {
            slices.insert(
                port.slot.clone(),
                json!({
                    "asset": port.asset,
                    "domain": port.domain,
                    "reported": port.reported,
                    "keys": port.slices.iter().map(|slice| &slice.key).collect::<Vec<_>>(),
                    "windows": port.slices.iter().map(|slice| window_json(slice.window)).collect::<Vec<_>>(),
                }),
            );
        }
        for (slot, _, keyed) in &files {
            if *keyed && !slices.contains_key(slot) {
                return Outcome::not_started(
                    class::PROGRAM_UNAVAILABLE,
                    "a partitioned output slot has no requested slices",
                );
            }
        }
        let partitioned = !slices.is_empty();
        let mut request = json!({
            "version": 1, "code": self.kept.get(name).unwrap_or(&self.reference),
            "task": name, "inputs": inputs, "outputs": outputs,
            "dir": dir_text, "trusted": self.trusted, "retry": facts.retry,
        });
        if !facts.retry_on.is_empty() {
            request["retry_on"] = json!(facts.retry_on);
        }
        if let Some(function) = self.functions.get(name) {
            request["function"] = Value::String(function.clone());
        }
        if let Some(bound) = self.bound.get(name) {
            request["bound"] = bound.clone();
        }
        // A consumer port also names its consumer, the operation identity
        // its versions share and those versions, in delivery order (the
        // order of its slices).
        for delivery in &attempt.consumers {
            let port = asset_inputs
                .entry(delivery.parameter.clone())
                .or_insert_with(|| json!({"asset": delivery.asset, "slices": []}));
            port["consumer"] = json!({
                "name": delivery.consumer, "generation": delivery.generation,
                "sequence": delivery.sequence, "operation": delivery.operation,
                "versions": delivery.versions.iter().map(|version| json!({
                    "key": version.key, "commit": version.commit,
                    "accepted_at_ms": version.accepted_at_ms,
                })).collect::<Vec<_>>(),
            });
        }
        if !asset_inputs.is_empty() {
            request["asset_inputs"] = Value::Object(asset_inputs);
        }
        if partitioned {
            request["slices"] = Value::Object(slices);
        }
        if let Some(selection) = &attempt.selection {
            request["selection"] = selection_json(selection);
        }
        // A capturing task's source as its claim read it.
        if let Some(source) = &attempt.source {
            let Some(parameter) = self.sources.get(name) else {
                return Outcome::not_started(
                    class::PROGRAM_UNAVAILABLE,
                    "the plan names no parameter for the task's source",
                );
            };
            request["source"] = json!({
                "parameter": parameter,
                "name": source.name,
                "revision": source.revision,
                "cursor": source.cursor,
            });
        }
        // The named limits the dispatch holds: how the body paces itself
        // by an exclusive one, `null` for a shared one. A dispatch that
        // holds none sends nothing.
        if !attempt.limits.is_empty() {
            let held: Map<String, Value> = attempt
                .limits
                .iter()
                .map(|held| {
                    let pace = held.pace.map_or(Value::Null, |pace| {
                        json!({
                            "interval_ms": pace.interval_ms,
                            "jitter": pace.jitter_pct,
                            "burst": pace.burst,
                        })
                    });
                    (held.limit.clone(), pace)
                })
                .collect();
            request["limits"] = Value::Object(held);
        }
        let declared = self.assets.get(name);
        if let Some(assets) = declared {
            // The asset slots this invocation has: a run's selection may
            // narrow a subsettable task to some of its assets
            // (`flow_engine::link::narrowed`).
            let held = |slot: &str| attempt.outputs.iter().any(|contract| contract.slot == slot);
            let slots: Map<String, Value> = assets
                .outputs
                .iter()
                .filter(|(_, slot)| held(slot))
                .map(|(asset, slot)| (slot.clone(), Value::String(asset.clone())))
                .collect();
            let recorded = |asset: &str| assets.outputs.get(asset).is_some_and(|slot| held(slot));
            request["assets"] = Value::Object(slots);
            // A subsettable task's asset slots are optional: its body
            // returns any nonempty subset of them.
            let optional: Vec<&str> = attempt
                .outputs
                .iter()
                .filter(|slot| !slot.required && assets.asset_of(&slot.slot).is_some())
                .map(|slot| slot.slot.as_str())
                .collect();
            if !optional.is_empty() {
                request["optional"] = json!(optional);
            }
            let checks: Vec<(&String, &flow_engine::assets::CheckSpec)> = assets
                .checks
                .iter()
                .filter(|(_, check)| recorded(&check.asset))
                .collect();
            if !checks.is_empty() {
                request["checks"] = json!(checks.iter().map(|(name, _)| name).collect::<Vec<_>>());
                let over: Map<String, Value> = checks
                    .iter()
                    .map(|(name, check)| ((*name).clone(), Value::String(check.asset.clone())))
                    .collect();
                request["check_assets"] = Value::Object(over);
            }
        }
        // Who the attempt is: what `rflow.local.run_context()` reports as
        // `run`, `flow`, `task` and `attempt` in every run, with a context
        // or without.
        request["identity"] = json!({
            "run": attempt.run(),
            "flow": attempt.flow,
            "task": attempt.task(),
            "attempt": attempt.fence.epoch,
        });
        // The run context, as stored: a body reads it with
        // `rflow.local.run_context()`; a run without one sends no "run".
        if let Some(context) = &attempt.context {
            match serde_json::from_str::<Value>(context) {
                Ok(value @ Value::Object(_)) => request["run"] = value,
                _ => {
                    return Outcome::not_started(
                        class::LAUNCH,
                        "the run context is not a JSON object",
                    );
                }
            }
        }
        let resumable = facts.resumable && attempt.resumable;
        if resumable {
            request["checkpoint"] = Value::Bool(true);
        }
        if let Some(evaluator) = facts.evaluator {
            request["evaluator"] = Value::String(evaluator.as_str().to_owned());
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
        } else if partitioned {
            PARTITION_REPLY_LIMIT
        } else if facts.evaluator.is_some() {
            EVALUATION_REPLY_LIMIT
        } else {
            REPLY_LIMIT
        };
        let span = super::trace::start();
        let exchanged = exchange(&self.command, request.as_bytes(), limit, stop);
        super::trace::end_with(
            span,
            "child",
            Some(&attempt.fence.attempt),
            serde_json::Map::from_iter([
                ("run".to_owned(), json!(attempt.run())),
                ("task".to_owned(), json!(attempt.task())),
                ("epoch".to_owned(), json!(attempt.fence.epoch)),
                ("request_bytes".to_owned(), json!(request.len())),
            ]),
        );
        let reply = match exchanged {
            Exchange::Reply(reply) => reply,
            Exchange::Stopped(reason) => return Outcome::Stopped(reason),
            Exchange::StoppedBeforeSpawn(StopReason::LeaseLost) => {
                return Outcome::LeaseEndedBeforeStart;
            }
            Exchange::StoppedBeforeSpawn(reason) => return Outcome::Stopped(reason),
            Exchange::NotStarted(why) => return Outcome::not_started(class::LAUNCH, &why),
            Exchange::Broken(why) => return broken(&why),
        };
        // Compact reply JSON has no raw newline; a report line may follow one.
        let (reply, line) = match reply.iter().position(|byte| *byte == b'\n') {
            Some(at) => (&reply[..at], Some(&reply[at + 1..])),
            None => (&reply[..], None),
        };
        let mut parsed = serde_json::from_slice::<Reply>(reply);
        let spent = spent_units(
            &attempt.limits,
            parsed.as_mut().ok().and_then(|reply| reply.limits.take()),
        );
        // A success's consumption, taken as its limits are; any other
        // reply that carries one is outside the protocol below.
        let (consumed, unchanged) = match parsed.as_mut() {
            Ok(reply) if reply.status == "succeeded" => {
                (reply.consumed.take(), reply.unchanged.take())
            }
            _ => (None, None),
        };
        let report = |line: Option<&[u8]>, failed: bool| AttemptReport {
            limits: spent.clone(),
            ..report(line, failed)
        };
        let failed = |class: &str| Outcome::Failed {
            class: class.to_owned(),
            body_started: BodyStarted::Yes,
            report: report(line, true),
        };
        match parsed {
            Ok(Reply {
                version: 1,
                status,
                delay_ms: Some(delay_ms),
                checkpoint_hex: Some(checkpoint),
                checks: None,
                evaluation: None,
                slices: None,
                empty: None,
                retry_after_ms: None,
                limits: None,
                capture: None,
                consumed: None,
                unchanged: None,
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
                delay_ms: None,
                checkpoint_hex: None,
                checks: None,
                evaluation: Some(evaluation),
                slices: None,
                empty: None,
                retry_after_ms: None,
                limits: None,
                capture: None,
                consumed: None,
                unchanged: None,
            }) if status == "succeeded" && facts.evaluator.is_some() => {
                let Some(evaluation) = evaluation.evaluation() else {
                    return broken("the child replied with a recovery action that does not exist");
                };
                if !evaluation.is_well_formed() {
                    return broken("the child replied with an evaluation outside its bounds");
                }
                Outcome::Evaluated {
                    evaluation,
                    report: report(line, false),
                }
            }
            Ok(Reply {
                version: 1,
                status,
                delay_ms: None,
                checkpoint_hex: None,
                checks: None,
                evaluation: None,
                slices: None,
                empty: None,
                retry_after_ms,
                limits: None,
                capture: None,
                consumed: None,
                unchanged: None,
            }) if status == "throttled" => Outcome::Throttled {
                retry_after_ms,
                report: report(line, true),
            },
            Ok(Reply {
                version: 1,
                status,
                delay_ms: None,
                checkpoint_hex: None,
                checks,
                evaluation: None,
                slices: reported_slices,
                empty: reported_empty,
                retry_after_ms: None,
                limits: None,
                capture,
                consumed: None,
                unchanged: None,
            }) => match status.as_str() {
                _ if capture.is_some() && (status != "succeeded" || attempt.source.is_none()) => {
                    broken("the child replied with a capture of a task that captures nothing")
                }
                "succeeded" if facts.evaluator.is_some() => {
                    broken("the evaluator child replied without an evaluation")
                }
                "succeeded" => {
                    let keyed: HashSet<&str> = attempt
                        .output_slices
                        .iter()
                        .map(|port| port.asset.as_str())
                        .collect();
                    let Some(checks) = reported_checks(declared, &keyed, checks) else {
                        return broken("the child reported a check its task does not declare");
                    };
                    let capture = match capture.map(WireCapture::capture) {
                        None => None,
                        Some(Some(capture)) => Some(capture),
                        Some(None) => {
                            return broken("the child replied with a capture outside its bounds");
                        }
                    };
                    // An empty poll lands nothing: a slot it wrote no file
                    // for carries no value.
                    let empty_poll = capture.as_ref().is_some_and(|capture| {
                        capture.coverage == flow_store_api::sources::PollCoverage::Empty
                    });
                    let mut reported_slices = reported_slices.unwrap_or_default();
                    let mut empty = reported_empty.unwrap_or_default();
                    let Some(consumption) =
                        consumption(attempt, &files, &empty, consumed, unchanged)
                    else {
                        return broken("the child reported a consumption outside its ports");
                    };
                    let mut values = Vec::with_capacity(files.len());
                    for (slot, file, slot_keyed) in &files {
                        if !slot_keyed {
                            if empty.contains(slot)
                                || consumption
                                    .as_ref()
                                    .is_some_and(|c| c.unchanged.contains(slot))
                            {
                                continue;
                            }
                            // A subsettable task leaves an optional slot
                            // unfilled by writing no file for it.
                            let optional = attempt
                                .outputs
                                .iter()
                                .any(|contract| &contract.slot == slot && !contract.required);
                            match dir.read(file) {
                                Some(bytes) => values.push((slot.clone(), bytes)),
                                None if empty_poll || optional => {}
                                None => {
                                    return broken("the child did not write an output it reported");
                                }
                            }
                            continue;
                        }
                        let Some(reported) = reported_slices.remove(slot) else {
                            continue;
                        };
                        for (at, key) in reported.values.iter().enumerate() {
                            match dir.read(&format!("{file}-{at}")) {
                                Some(bytes) => values.push((
                                    flow_engine::envelope::instance_name(slot, Some(key)),
                                    bytes,
                                )),
                                None => {
                                    return broken("the child did not write an output it reported");
                                }
                            }
                        }
                        empty.extend(
                            reported
                                .empty
                                .iter()
                                .map(|key| flow_engine::envelope::instance_name(slot, Some(key))),
                        );
                    }
                    if !reported_slices.is_empty()
                        || !empty
                            .iter()
                            .all(|name| flow_engine::envelope::valid_instance(name))
                        || !values
                            .iter()
                            .all(|(name, _)| flow_engine::envelope::valid_instance(name))
                    {
                        return broken("the child reported a slice of an undeclared slot");
                    }
                    Outcome::Succeeded {
                        outputs: values,
                        expanded: None,
                        report: AttemptReport {
                            consumption,
                            ..report(line, false)
                        },
                        checks,
                        empty,
                        capture,
                    }
                }
                "failed" => failed(class::TASK),
                "output_codec" => failed(class::OUTPUT_CODEC),
                "input_codec" => Outcome::Failed {
                    class: class::INPUT_CODEC.to_owned(),
                    body_started: BodyStarted::No,
                    report: report(line, true),
                },
                "untrusted" => Outcome::Failed {
                    class: class::CODEC_UNTRUSTED.to_owned(),
                    body_started: BodyStarted::No,
                    report: report(line, true),
                },
                "unavailable" => Outcome::not_started(
                    class::PROGRAM_UNAVAILABLE,
                    "the installed module is missing or is not the code the plan was submitted with",
                ),
                // The bootstrap found no `rflow` to import: nothing ran.
                "rflow_missing" => Outcome::not_started(
                    class::LAUNCH,
                    &format!(
                        "the task interpreter {} cannot import rflow; install the rflow wheel into it, or start the worker from an environment that has it",
                        self.command.program.display()
                    ),
                ),
                "retryable" => failed(class::RETRYABLE),
                "resource_setup" => failed(class::RESOURCE_SETUP),
                "resource_cleanup" => failed(class::RESOURCE_CLEANUP),
                "resource_setup_and_cleanup" => failed(class::RESOURCE_SETUP_AND_CLEANUP),
                _ => broken("the child replied outside the value protocol"),
            },
            _ => broken("the child reply is not a version 1 reply"),
        }
    }
}

/// The consumption of a success's reply: confirmations of the attempt's
/// own consumer ports only, a count within what each was given, and
/// unchanged plain slots it declares and did not report empty. `None`
/// when the reply is malformed; `Some(None)` when it reports none.
fn consumption(
    attempt: &Attempt,
    files: &[(String, String, bool)],
    empty: &[String],
    consumed: Option<BTreeMap<String, WireConsumed>>,
    unchanged: Option<Vec<String>>,
) -> Option<Option<flow_model::native_lifecycle::Consumption>> {
    use flow_model::native_lifecycle::{Consumption, PortConsumption};
    let mut out = Consumption::default();
    for (parameter, wire) in consumed.unwrap_or_default() {
        let delivery = attempt
            .consumers
            .iter()
            .find(|delivery| delivery.parameter == parameter)?;
        if wire
            .count
            .is_some_and(|count| count < 0 || count as usize > delivery.versions.len())
        {
            return None;
        }
        out.ports.push(PortConsumption {
            parameter,
            count: wire.count,
            changed_rows: wire.changed_rows,
            receipt: wire.receipt,
        });
    }
    let mut unchanged = unchanged.unwrap_or_default();
    unchanged.sort();
    unchanged.dedup();
    for slot in &unchanged {
        if empty.contains(slot) || !files.iter().any(|(name, _, keyed)| name == slot && !*keyed) {
            return None;
        }
    }
    out.unchanged = unchanged;
    if !out.is_valid() {
        return None;
    }
    Some(Some(out).filter(|out| !out.is_empty()))
}

fn broken(why: &str) -> Outcome {
    Outcome::Failed {
        class: class::CHILD_PROTOCOL.to_owned(),
        body_started: BodyStarted::Unknown,
        report: worker_note(why),
    }
}
