//! The execution-engine surface of `flow-local`.
//!
//! One dispatcher decides per plan whether the PreviewStore routes or the execution
//! engine take a `run`/`resume`: [`legacy_facets`] names every facet that
//! has not moved to the engine yet, and an empty list sends the plan to the
//! engine. Plans with facets keep their PreviewStore route unchanged.
//!
//! For engine plans this module owns plan lowering (`Plan` to
//! `flow_engine::PlanSpec`, including optional inputs of tolerant trigger
//! rules), submission, and the run-level
//! commands `runs list`, `inspect --run`, `explain --run`, `cancel --run` and
//! `resume --run` over a v2 deployment on SQLite (`--db PATH`) or PostgreSQL
//! (`--postgres`, schema [`SCHEMA`]).
//!
//! Executing a submitted run belongs to the worker loop (`flow_runtime`),
//! reached through the one boundary [`executor`]. `--slots 0` submits
//! without executing. A plain `run`/`resume` (no `--slots`/`--run`) of a plan
//! without legacy facets runs on the engine too; old command forms without
//! `--run` choose the deployment's one run ([`select_run`]); with several
//! runs they refuse with `ENGINE_RUN_REQUIRED`. Old-route verbs that would
//! open an engine deployment refuse first ([`refuse_engine_store`]).

use super::wire::{self, Plan};
use super::{Error, Result, store::SocketEndpoint, write_response};
use flow_engine::{
    Backoff, EdgeSpec, Engine, PlanSpec, RetryOn, RetryPolicy, RunRequest, SlotContract, TaskSpec,
    WriteScope,
};
use flow_model::identity::blob_digest;
use flow_model::native_task::{
    Cancellation, InvocationId, MAX_DISCOVERY_PAGE, Rejection, RunCancellationOutcome, valid_key,
};
use flow_model::ordinary_retry::RetryBackoff;
use flow_runtime::exec::python::{CodeRef, KeptCode, PlanCode};
use flow_store_api::{
    AttemptRow, EdgeKind, InvocationRow, InvocationState, RunRow, RunState, Store, StoreError,
};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::io::{self, BufRead, Read, Write};
use std::path::{Path, PathBuf};

/// PostgreSQL schema of the local execution deployment, beside the old schema.
pub const SCHEMA: &str = "flow_native_v2";
/// Deployment namespace of a deployment `flow-local` initializes: the one
/// reserved local workspace that the PreviewStore routes' stores also use, so one
/// workspace catalog spans engine and PreviewStore deployments.
pub const NAMESPACE: &str = flow_store::native_task::local_preview::NAMESPACE;
/// The one output slot of a scalar task.
pub const RETURN_SLOT: &str = "return";
pub use flow_runtime::exec::python::{codec_contract, default_codec_contract};
/// Failure class of `RetryTask`; an authored retry retries only this class
/// and [`THROTTLED_CLASS`].
pub const RETRY_CLASS: &str = "retryable";
/// Failure class of `Throttled`. A dispatch that holds limits waits by
/// their `on-throttle` policies; any other spends the task's own retry.
pub const THROTTLED_CLASS: &str = flow_engine::limits::FAILURE_THROTTLED;
/// Most concurrent task bodies one `flow-local` process runs.
pub const MAX_SLOTS: usize = 64;

/// One facet that keeps a plan on the PreviewStore route, and the numbered step
/// that moves it to the engine (`stage` on the wire).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct Facet {
    pub name: &'static str,
    pub stage: u8,
}

/// Run-level storage and trust options of the command line: where values
/// above the inline limit go, and whether pickle and custom codecs may run.
/// Both stores may be configured together: a value is published to the
/// bucket and either can be read (`flow_artifacts::Stores::configured`).
#[derive(Clone, Debug, Default)]
pub struct Storage {
    pub artifact_root: Option<PathBuf>,
    pub object_store: Option<PathBuf>,
    /// `--artifact-s3 LOCATION`: a project target's `artifacts: {s3: ...}`
    /// (in place of `--object-store`).
    pub artifact_s3: Option<String>,
    pub trusted: bool,
}

impl Storage {
    /// The artifact stores this command's worker reads and publishes to.
    pub(super) fn stores(&self) -> Result<flow_runtime::flow_artifacts::Stores> {
        configured_stores(
            self.artifact_root.as_deref(),
            self.object_store.as_deref(),
            self.artifact_s3.as_deref(),
        )
        .map_err(|error| {
            Error::Engine(format!(
                "ARTIFACTS_UNREACHABLE: the configured artifact store cannot be used: {error}"
            ))
        })
    }
}

/// The artifact stores of `--artifact-root DIR`, `--object-store CONFIG`
/// and `--artifact-s3 LOCATION` (a project target's `artifacts`), as
/// [`flow_runtime::flow_artifacts::Stores::configured`] orders them: the
/// bucket first, where values are published, then the directory.
pub(super) fn configured_stores(
    artifact_root: Option<&std::path::Path>,
    object_store: Option<&std::path::Path>,
    artifact_s3: Option<&str>,
) -> std::result::Result<flow_runtime::flow_artifacts::Stores, String> {
    use flow_runtime::flow_artifacts::{ArtifactStore, LocalCas, Stores};
    let Some(s3) = artifact_s3 else {
        return Stores::configured(artifact_root, object_store).map_err(|e| e.to_string());
    };
    if object_store.is_some() {
        return Err("name one of --object-store and --artifact-s3".to_owned());
    }
    let mut stores: Vec<std::sync::Arc<dyn ArtifactStore>> =
        vec![std::sync::Arc::new(super::destination::artifact_store(s3)?)];
    if let Some(root) = artifact_root {
        stores.push(std::sync::Arc::new(
            LocalCas::open(root).map_err(|e| e.to_string())?,
        ));
    }
    Ok(Stores::new(stores))
}

/// The canonical descriptor text of a declared codec, as the SDK's
/// `rflow._values.descriptor_text` writes it.
pub fn descriptor_text(codec: &flow_model::ordinary_object::ObjectCodec) -> String {
    use flow_model::ordinary_object::CodecId;
    let id = match codec.id {
        CodecId::Json => "json",
        CodecId::Pickle => "pickle",
        CodecId::Custom => "custom",
    };
    let mut text = json!({"id": id, "max_bytes": codec.max_bytes, "version": codec.version});
    if let Some(module) = &codec.module {
        text["module"] = module.clone().into();
    }
    text.to_string()
}

/// Whether a declared codec runs only under the trust policy.
fn needs_trust(codec: &flow_model::ordinary_object::ObjectCodec) -> bool {
    use flow_model::ordinary_object::CodecId;
    matches!(codec.id, CodecId::Pickle | CodecId::Custom)
}

/// The engine's refusal of a plan whose codecs the trust policy forbids.
pub(super) fn refuse_untrusted(plan: &Plan, trusted: bool) -> Result<()> {
    let untrusted: Vec<&str> = plan
        .tasks
        .iter()
        .filter(|task| {
            task.output_codec
                .iter()
                .chain(task.named_outputs.values())
                .any(needs_trust)
        })
        .map(|task| task.name.as_str())
        .collect();
    if trusted || untrusted.is_empty() {
        return Ok(());
    }
    Err(Error::Engine(format!(
        "TRUST_POLICY_FORBIDS_CODEC: task(s) {} declare a pickle or custom codec, which runs \
         arbitrary code when a value is read; pass --trust-codecs (SDK: trust_codecs=True) \
         to run them, or return a value of the default registry; nothing was written",
        untrusted.join(", ")
    )))
}

/// Whether this plan is the old `rflow mapped run-window`/`resume-window`
/// command form: only that command binds a monthly window into a plan, and
/// it runs on the PreviewStore route. It is not a plan facet; the engine
/// refuses it everywhere else ([`lower`]).
pub fn old_command_form(plan: &Plan) -> bool {
    plan.monthly_window.is_some()
}

/// The inverse of `Plan::specialized_route` and of every other PreviewStore
/// facet: what keeps this plan off the execution engine. Empty means the
/// engine takes it. Both backends are engine backends, so the backend adds
/// no facet; it is a parameter because later stages add backend facets.
pub fn legacy_facets(plan: &Plan, _postgres: bool) -> Vec<Facet> {
    // Every task that declares assets records them on the engine (G-04),
    // with or without an artifact root: subsettable and yielding bodies
    // and empty assets included. `rflow materialize` is a run of the plan
    // (its `--asset` selection is the run context's `select`).
    // Resources open in the engine worker's child around the body;
    // hooks are the engine's `on_success`/`on_failure` rules.
    // A monthly window is an old command form ([`old_command_form`]).
    // Keyed children are an expansion of the engine ([`lower_expansion`]).
    // No facet is left: every plan runs on the engine.
    let _ = plan;
    Vec::new()
}

/// The parameter a keyed-child template's data edge names. A child's body
/// never receives it: the worker hands the child the inputs of its own row
/// of the producer's result (`flow_runtime::exec::expansion`).
const ROWS_PARAMETER: &str = "rows";

/// `--keyed-child LEAF` as the engine's expansion: the plan's one task is
/// the producer, and `LEAF` is the template its accepted rows expand, one
/// child per key. The leaf is a plain function of the plan's code; a child
/// returns one value under the default codec.
fn lower_expansion(
    plan: &Plan,
    code: &CodeRef,
) -> Result<BTreeMap<String, flow_engine::expansion::ExpandSpec>> {
    let Some(template) = &plan.keyed_child else {
        return Ok(BTreeMap::new());
    };
    let [producer] = plan.tasks.as_slice() else {
        return Err(Error::Contract);
    };
    let leaf = template.task();
    let definition = json!({"code": code.identity(), "module": code.module(), "task": leaf});
    let inputs = json!({"rows": producer.name, "inputs": template.inputs()});
    let task = TaskSpec {
        task: leaf.to_owned(),
        definition: digest("rustflow/python-task/v2", &definition),
        inputs: digest("rustflow/python-inputs/v1", &inputs),
        outputs: vec![SlotContract {
            slot: RETURN_SLOT.to_owned(),
            codec_contract: default_codec_contract(),
            required: true,
            keyed: false,
        }],
        loss_policy: flow_model::native_task::LossPolicy::Hold,
        queue: flow_engine::plan::DEFAULT_QUEUE.to_owned(),
        trigger_rule: flow_store_api::TriggerRule::AllSuccess,
        retry: None,
        deadline_at_ms: None,
        attempt_timeout_ms: plan.budgets.map(|budgets| i64::from(budgets.task_ms)),
        after: vec![EdgeSpec {
            predecessor: producer.name.clone(),
            kind: EdgeKind::Data,
            slot: Some(RETURN_SLOT.to_owned()),
            parameter: Some(ROWS_PARAMETER.to_owned()),
            optional: false,
            binding: 0,
        }],
        writes: Vec::new(),
        once: false,
        checkpoint: None,
    };
    Ok(BTreeMap::from([(
        leaf.to_owned(),
        flow_engine::expansion::ExpandSpec {
            over: producer.name.clone(),
            task,
            inputs: template.inputs().to_vec(),
        },
    )]))
}

/// The engine's submission of one validated plan.
pub struct Lowered {
    pub plan: PlanSpec,
    pub request: RunRequest,
    /// The code reference the worker loop imports, also stored as
    /// `PlanSpec.code` (`flow_runtime::exec::python::CodeRef`).
    #[cfg_attr(not(test), allow(dead_code))]
    pub code: String,
}

fn digest(domain: &str, value: &Value) -> String {
    blob_digest(format!("{domain}\0{value}").as_bytes())
}

/// The output slot of each asset a task declares, in key order:
/// `asset_00`, `asset_01`, ... (two digits keep them ascending). A task
/// that declares assets records them (`record_assets` restates it).
pub fn asset_slots(task: &wire::Task) -> Vec<(String, String)> {
    let mut keys: Vec<&String> = task.assets.iter().collect();
    keys.sort();
    keys.dedup();
    keys.into_iter()
        .enumerate()
        .map(|(index, key)| (key.clone(), format!("asset_{index:02}")))
        .collect()
}

/// The slot of `producer`'s one recorded asset, which a data input of
/// another task reads; `None` for any other producer.
fn single_asset_slot(plan: &Plan, producer: &str) -> Option<String> {
    let task = plan.tasks.iter().find(|task| task.name == producer)?;
    let [(_, slot)] = &asset_slots(task)[..] else {
        return None;
    };
    task.records().then(|| slot.clone())
}

/// The engine's asset declaration of a task that declares assets: its
/// asset slots and its checks over them. A run's selection may narrow a
/// subsettable task's invocation to some of them
/// (`flow_engine::link::narrowed`).
fn task_assets(task: &wire::Task) -> flow_engine::TaskAssets {
    use flow_model::result_bundle::CheckSeverity as Declared;
    flow_engine::TaskAssets {
        outputs: asset_slots(task).into_iter().collect(),
        checks: task
            .checks
            .iter()
            .map(|(name, check)| {
                let severity = match check.severity {
                    Some(Declared::Warn) => flow_store_api::CheckSeverity::Warn,
                    Some(Declared::Error) | None => flow_store_api::CheckSeverity::Error,
                };
                (
                    name.clone(),
                    flow_engine::CheckSpec {
                        asset: check.asset.clone(),
                        severity,
                    },
                )
            })
            .collect(),
        partitions: None,
        expands: None,
    }
}

/// The engine policy of an authored retry, which the admission table
/// already held to the engine's range; it retries only `RetryTask` (and
/// the exception types of its `on` list, which the worker reports under the
/// same class), `Throttled` and, on a task that `captures` from a source, a
/// poll a source reset superseded (which wrote nothing). Only a capturing
/// task can fail `source_superseded`, so no other stored policy names it.
pub fn retry_policy(retry: wire::TaskRetry, captures: bool) -> Result<RetryPolicy> {
    let mut classes = vec![RETRY_CLASS.to_owned(), THROTTLED_CLASS.to_owned()];
    if captures {
        classes.push(flow_engine::sources::FAILURE_SOURCE_SUPERSEDED.to_owned());
    }
    let policy = RetryPolicy {
        max_retries: u32::try_from(retry.max_retries).map_err(|_| Error::Contract)?,
        delay_ms: retry.delay_ms,
        backoff: match retry.backoff {
            RetryBackoff::Fixed => Backoff::Fixed,
            RetryBackoff::Exponential => Backoff::Exponential,
        },
        max_delay_ms: retry.max_delay_ms,
        jitter_permille: retry.jitter_permille().ok_or(Error::Contract)?,
        retry_on: RetryOn::Only(classes),
        errors: retry.on,
    };
    if policy.is_valid() {
        Ok(policy)
    } else {
        Err(Error::Contract)
    }
}

/// The write scopes of a task's `once=` declaration, each a once-only
/// target (`TaskSpec.once`): an asset, or one partition of it. The wire
/// declaration is already sorted and unique, and so are these.
fn once_writes(task: &wire::Task) -> Vec<WriteScope> {
    task.once
        .iter()
        .flatten()
        .map(|scope| WriteScope::asset(&scope.asset, scope.partition.as_deref()))
        .collect()
}

/// The refusal of a plan frame that carries a repair source. On the engine
/// a repaired body is an edited source: `rerun --parent` with the edited
/// file re-executes each task whose function changed, and its dependants.
const REPAIR_SOURCE_REFUSED: &str = "ENGINE_REPAIR_SOURCE: the execution engine takes no repair \
     source; rerun the run with the edited file as its source (`rflow rerun FILE --parent RUN \
     --from TASK`), which re-executes every task whose function changed and its dependants; \
     nothing was written";

/// A monthly window plan anywhere but `rflow mapped run-window`.
const MONTHLY_WINDOW_REFUSED: &str = "ENGINE_ROUTE_UNAVAILABLE: a monthly window runs only \
     through `rflow mapped run-window` or `resume-window`; nothing was written";

/// Lower a plan with no legacy facets. The wire rows already admitted it on
/// the engine route, so a tolerant rule's data inputs are optional here.
pub fn lower(plan: &Plan, run: Option<&str>) -> Result<Lowered> {
    if plan.repair_source.is_some() {
        return Err(Error::Engine(REPAIR_SOURCE_REFUSED.to_owned()));
    }
    if old_command_form(plan) {
        return Err(Error::Engine(MONTHLY_WINDOW_REFUSED.to_owned()));
    }
    let code = code_ref(plan);
    let identity = code.identity();
    let expand = lower_expansion(plan, &code)?;
    let mut tasks = Vec::with_capacity(plan.tasks.len());
    let mut functions = BTreeMap::new();
    let mut codecs = BTreeMap::new();
    let mut slot = |codec: Option<&flow_model::ordinary_object::ObjectCodec>| match codec {
        None => default_codec_contract(),
        Some(codec) => {
            let text = descriptor_text(codec);
            let contract = codec_contract(&text);
            codecs.insert(contract.clone(), text);
            contract
        }
    };
    for task in &plan.tasks {
        let trigger_rule = task.trigger_rule.map_or(
            flow_store_api::TriggerRule::AllSuccess,
            wire::TriggerRule::engine,
        );
        let mut edges: BTreeMap<(&str, i64), EdgeSpec> = task
            .after
            .iter()
            .map(|predecessor| ((predecessor.as_str(), 0), EdgeSpec::control(predecessor)))
            .collect();
        let mut bound: BTreeMap<&str, i64> = BTreeMap::new();
        for (parameter, predecessor) in &task.inputs {
            // The first parameter of a predecessor replaces its `after` edge;
            // each further one is the next binding of the same producer.
            // A parameter bound to a named output reads that slot.
            let binding = bound.entry(predecessor.as_str()).or_insert(0);
            let ordinal = *binding;
            *binding += 1;
            // A task that records one asset passes its value: the asset's
            // slot (the engine records it and the consumer reads it).
            let slot = task
                .input_slots
                .get(parameter)
                .cloned()
                .or_else(|| single_asset_slot(plan, predecessor))
                .unwrap_or_else(|| RETURN_SLOT.to_owned());
            edges.insert(
                (predecessor.as_str(), ordinal),
                EdgeSpec {
                    predecessor: predecessor.clone(),
                    kind: EdgeKind::Data,
                    slot: Some(slot),
                    parameter: Some(parameter.clone()),
                    optional: task.optional_inputs.binary_search(parameter).is_ok(),
                    binding: ordinal,
                },
            );
        }
        // A task that runs another name's function names it too: tasks of
        // one function share its code identity and differ by task key and
        // inputs (their bindings).
        let mut definition = json!({"code": identity, "module": code.module(), "task": task.name});
        if let Some(function) = &task.function {
            definition["function"] = json!(function);
            functions.insert(task.name.clone(), function.clone());
        }
        // The resources the body binds (parameter to factory): the worker's
        // child opens them around the body from the imported function's
        // own declaration. Their factories and settings are source text, so
        // the code identity covers them; the bindings are named here too.
        if !task.resources.is_empty() {
            definition["resources"] = json!(task.resources);
        }
        tasks.push(TaskSpec {
            task: task.name.clone(),
            definition: digest("rustflow/python-task/v2", &definition),
            inputs: digest("rustflow/python-inputs/v1", &task_inputs(plan, task)),
            // Named outputs replace the one `return` slot; every slot is
            // required, and each is encoded once by its own codec. A task
            // that declares assets has one slot per declared asset, each
            // optional when it is subsettable (any nonempty subset).
            outputs: if task.records() {
                asset_slots(task)
                    .into_iter()
                    .map(|(_, slot)| SlotContract {
                        slot,
                        codec_contract: default_codec_contract(),
                        required: !task.subsettable,
                        keyed: false,
                    })
                    .collect()
            } else if task.named_outputs.is_empty() {
                vec![SlotContract {
                    slot: RETURN_SLOT.to_owned(),
                    codec_contract: slot(task.output_codec.as_ref()),
                    required: true,
                    keyed: false,
                }]
            } else {
                task.named_outputs
                    .iter()
                    .map(|(name, codec)| SlotContract {
                        slot: name.clone(),
                        codec_contract: slot(Some(codec)),
                        required: true,
                        keyed: false,
                    })
                    .collect()
            },
            // Each task's own declaration: a lost attempt is held, or under
            // `retry_safe` dispatched again after its lease ends (on a
            // checkpoint task, only to re-enter a committed checkpoint).
            loss_policy: match task.loss_policy {
                Some(wire::AuthoredLossPolicy::RetrySafe) => {
                    flow_model::native_task::LossPolicy::RetrySafe
                }
                None => flow_model::native_task::LossPolicy::Hold,
            },
            queue: flow_engine::plan::DEFAULT_QUEUE.to_owned(),
            trigger_rule,
            retry: task
                .retry
                .clone()
                .map(|retry| retry_policy(retry, task.source.is_some()))
                .transpose()?,
            deadline_at_ms: task.deadline_at_ms,
            // The plan's `budgets.task_ms` bounds each attempt: past it the
            // worker stops the body and the attempt fails with class
            // `timeout` (retried only if a retry policy names it).
            attempt_timeout_ms: plan.budgets.map(|budgets| i64::from(budgets.task_ms)),
            after: edges.into_values().collect(),
            writes: once_writes(task),
            once: task.once.is_some(),
            checkpoint: None,
        });
        super::engine_checkpoint::lower_deferral(task, tasks.last_mut().expect("just pushed"));
    }
    tasks.sort_unstable_by(|a, b| a.task.cmp(&b.task));
    let assets = plan
        .tasks
        .iter()
        .filter(|task| task.records())
        .map(|task| (task.name.clone(), task_assets(task)))
        .collect();
    let code = PlanCode {
        code,
        kept: Vec::new(),
        functions,
    }
    .to_code();
    Ok(Lowered {
        plan: PlanSpec {
            tasks,
            code: Some(code.clone()),
            placement: Default::default(),
            structure: structure(plan),
            codecs,
            assets,
            evaluator: None,
            // The canonical gate of `rflow._order.gate`, read by guard 9.
            requires: plan
                .tasks
                .iter()
                .filter_map(|task| Some((task.name.clone(), task.gate.clone()?)))
                .collect(),
            // The resolved order of `rflow._order.resolve`: guard 9 admits
            // the task after the previous unit of its stream.
            order: plan
                .tasks
                .iter()
                .filter_map(|task| Some((task.name.clone(), task.order.clone()?)))
                .collect(),
            // The SDK's partition facet, as it lowered it: plan::validate
            // and submission check it.
            partitions: plan.partitions.clone().unwrap_or_default(),
            // `source(...)` parameter defaults: the engine derives each
            // capturing task's `source` write scope from them.
            sources: plan
                .tasks
                .iter()
                .filter_map(|task| Some((task.name.clone(), task.source.clone()?)))
                .collect(),
            expand,
        },
        request: RunRequest {
            run: run.map(str::to_owned),
            parameters: empty_parameters(),
            deadline_at_ms: None,
            max_running: None,
            context: None,
        },
        code,
    })
}

/// The run parameters of a run submitted without any.
pub fn empty_parameters() -> String {
    digest("rustflow/run-parameters/v1", &json!({}))
}

/// The text of a bundle's module file; an installed module has none here.
fn module_text(code: &CodeRef) -> Option<&str> {
    let CodeRef::Bundle { module, files, .. } = code else {
        return None;
    };
    let path = module.replace('.', "/");
    files
        .get(&format!("{path}.py"))
        .or_else(|| files.get(&format!("{path}/__init__.py")))
        .map(String::as_str)
}

/// Give each task of `lowered` whose code is unchanged from the stored plan
/// `earlier` that plan's definition, so a run of an edited source can reuse
/// its accepted outcomes task by task. A task's code is its decorated
/// top-level function, and every other module byte is shared by all tasks:
/// the static `_task_changes` child (under `python`) compares the module
/// text a task ran in `earlier` with the new module text. With the same
/// code every same-named task keeps its stored definition. Tasks backed by
/// one function share its code: an edit to the function changes all of
/// them, an edit to one task's `name = function.bind(...)` statement only
/// that task, and a task that now runs another function always changes.
/// A module lowered from YAML is compared as its implementation file plus
/// each task's generated options: its manifest digest line is not shared.
///
/// A definition commits to its code identity, so a task that keeps an
/// earlier definition also keeps the earlier code it ran
/// (`PlanCode::kept`): it never runs new code under the earlier definition,
/// and an earlier run's results are reused only for the code that made
/// them. An installed module is compared by identity only.
pub(super) fn keep_definitions(lowered: &mut Lowered, earlier: &PlanSpec, python: Option<&Path>) {
    let Some(before) = earlier
        .code
        .as_deref()
        .and_then(|code| PlanCode::parse(code).ok())
    else {
        return;
    };
    let Some(after) = lowered
        .plan
        .code
        .as_deref()
        .and_then(|code| PlanCode::parse(code).ok())
    else {
        return;
    };
    // A resume, or a rerun of the parent's own code, keeps every task's
    // stored definition and code as they were.
    let same = before.code == after.code;
    let stored: BTreeMap<&str, &str> = earlier
        .tasks
        .iter()
        .map(|task| (task.task.as_str(), task.definition.as_str()))
        .collect();
    // The tasks both plans have, by the earlier code each ran.
    let mut ran: Vec<(&CodeRef, Vec<&str>)> = Vec::new();
    for task in &lowered.plan.tasks {
        let name = task.task.as_str();
        // A task that now runs another function is a new definition.
        if !stored.contains_key(name) || before.function(name) != after.function(name) {
            continue;
        }
        let code = before.for_task(name);
        match ran.iter_mut().find(|(group, _)| *group == code) {
            Some((_, names)) => names.push(name),
            None => ran.push((code, vec![name])),
        }
    }
    let mut keep: BTreeMap<String, String> = BTreeMap::new();
    let mut kept = Vec::new();
    for (code, names) in ran {
        let unchanged: Vec<bool> = if same || *code == after.code {
            vec![true; names.len()]
        } else if let (Some(python), Some(earlier_text), Some(text)) =
            (python, module_text(code), module_text(&after.code))
        {
            super::child::unchanged_tasks(python, earlier_text, text, &names, &after.functions)
        } else {
            vec![false; names.len()]
        };
        let names: Vec<&str> = names
            .into_iter()
            .zip(unchanged)
            .filter_map(|(name, same)| same.then_some(name))
            .collect();
        for name in &names {
            keep.insert((*name).to_owned(), stored[name].to_owned());
        }
        if *code != after.code && !names.is_empty() {
            let mut tasks: Vec<String> = names.into_iter().map(str::to_owned).collect();
            tasks.sort_unstable();
            kept.push(KeptCode {
                code: code.clone(),
                tasks,
            });
        }
    }
    for task in &mut lowered.plan.tasks {
        if let Some(definition) = keep.get(&task.task) {
            task.definition.clone_from(definition);
        }
    }
    if !kept.is_empty() {
        // One order for one set of groups, so a resume reproduces the revision.
        kept.sort_unstable_by(|a, b| a.tasks[0].cmp(&b.tasks[0]));
        let code = PlanCode {
            code: after.code,
            kept,
            functions: after.functions,
        }
        .to_code();
        lowered.plan.code = Some(code.clone());
        lowered.code = code;
    }
}

/// The stored plan of `run`, if the run and its plan exist.
pub(super) fn run_plan<S: Store>(engine: &mut Engine<S>, run: &str) -> Result<Option<PlanSpec>> {
    let Some(summary) = engine.run_summary(run).map_err(engine_error)? else {
        return Ok(None);
    };
    Ok(engine
        .plan_document(&summary.run.revision)
        .map_err(engine_error)?
        .and_then(|document| PlanSpec::parse(&document)))
}

/// What a task's inputs digest covers. A task with bound parameters also
/// covers each binding and the whole role map of each bound asset, so a
/// change to any role of a bound asset recomputes the task on a linked
/// rerun, and a change to another asset does not. A task without bindings
/// keeps the digest it had before structural columns existed.
fn task_inputs(plan: &Plan, task: &wire::Task) -> Value {
    let mut inputs = json!({"inputs": task.inputs, "optional": task.optional_inputs});
    if !task.bind.is_empty() {
        let bound: serde_json::Map<String, Value> = task
            .bind
            .iter()
            .map(|(parameter, bind)| {
                (
                    parameter.clone(),
                    json!({
                        "asset": bind.asset,
                        "roles": plan.assets.get(&bind.asset).map(|asset| &asset.roles),
                        "uses": bind.uses,
                    }),
                )
            })
            .collect();
        inputs["bound"] = Value::Object(bound);
    }
    inputs
}

/// The structure part of the plan revision: every binding, and the roles
/// of each asset some task binds. Declared but unbound assets are checked
/// ([`structure_refusals`]) and left out.
pub fn structure(plan: &Plan) -> flow_engine::plan::Structure {
    use flow_engine::plan::{AssetBinding, Structure};
    let mut structure = Structure::default();
    for task in &plan.tasks {
        if task.bind.is_empty() {
            continue;
        }
        let bindings = task
            .bind
            .iter()
            .map(|(parameter, bind)| AssetBinding {
                parameter: parameter.clone(),
                asset: bind.asset.clone(),
                uses: bind.uses.clone(),
                uses_origin: bind.uses_origin,
            })
            .collect();
        structure.bindings.insert(task.name.clone(), bindings);
        for bind in task.bind.values() {
            if let Some(asset) = plan.assets.get(&bind.asset) {
                structure.assets.insert(bind.asset.clone(), asset.clone());
            }
        }
    }
    // A produced asset that says what it is (a description, owners, tags or
    // its physical dataset) keeps that in the plan too.
    for task in &plan.tasks {
        for key in &task.assets {
            if let Some(asset) = plan.assets.get(key).filter(|a| a.is_described()) {
                structure.assets.insert(key.clone(), asset.clone());
            }
        }
    }
    structure
}

/// Every structure refusal of a plan: each declared asset, bound or not,
/// and each binding, and a bound parameter that is also a data input.
pub fn structure_refusals(plan: &Plan) -> Vec<flow_engine::structure::Refusal> {
    use flow_engine::structure::{
        Refusal, asset_problem, dataset_conflict, metadata_problem, validate,
    };
    let mut found: Vec<Refusal> = Vec::new();
    if let Some(message) = dataset_conflict(&plan.assets) {
        found.push(Refusal {
            code: "INVALID_ASSET_METADATA",
            task: None,
            message,
        });
    }
    for (key, asset) in &plan.assets {
        for (code, problem) in [
            ("INVALID_ASSET_STRUCTURE", asset_problem(key, asset)),
            ("INVALID_ASSET_METADATA", metadata_problem(key, asset)),
        ] {
            if let Some(message) = problem {
                found.push(Refusal {
                    code,
                    task: None,
                    message,
                });
            }
        }
    }
    for task in &plan.tasks {
        for parameter in task.bind.keys() {
            if task.inputs.contains_key(parameter) || task.resources.contains_key(parameter) {
                found.push(Refusal {
                    code: "INVALID_ASSET_BINDING",
                    task: Some(task.name.clone()),
                    message: format!(
                        "parameter {parameter} is bound to an asset and also to an input"
                    ),
                });
            }
        }
    }
    let structure = structure(plan);
    found.extend(
        validate(&structure, plan.tasks.iter().map(|task| task.name.as_str()))
            .into_iter()
            .filter(|refusal| {
                !matches!(
                    refusal.code,
                    "INVALID_ASSET_STRUCTURE" | "INVALID_ASSET_METADATA"
                )
            }),
    );
    found
}

/// The structure of a stored plan revision for `inspect`: per asset, its
/// roles, the parameters bound to it and, when declared, its physical
/// `dataset`. `None` when it declares none.
pub fn structure_json(structure: &flow_engine::plan::Structure) -> Option<Value> {
    if structure.is_empty() {
        return None;
    }
    let mut assets = serde_json::Map::new();
    for (key, asset) in &structure.assets {
        let bound: Vec<Value> = structure
            .bindings
            .iter()
            .flat_map(|(task, bindings)| {
                bindings
                    .iter()
                    .filter(|binding| &binding.asset == key)
                    .map(move |binding| {
                        let mut row = json!({
                            "task": task,
                            "parameter": binding.parameter,
                            "uses_origin": binding.uses_origin.as_str(),
                        });
                        if !binding.uses.is_empty() {
                            row["uses"] = json!(binding.uses);
                        }
                        row
                    })
            })
            .collect();
        let mut entry = json!({"roles": asset.roles, "bound": bound});
        if let Some(dataset) = &asset.dataset {
            entry["dataset"] = json!(dataset);
        }
        assets.insert(key.clone(), entry);
    }
    Some(Value::Object(assets))
}

/// The module a plan names when the SDK did not name one (a hand-written
/// plan frame).
pub const DEFAULT_MODULE: &str = "flow_plan";

/// The plan's code reference: its installed module, or its source as a
/// one-file bundle of the module the SDK named. A task's definition digest
/// commits to the reference's identity, so a changed source or module is a
/// new definition.
pub fn code_ref(plan: &Plan) -> CodeRef {
    match &plan.code {
        Some(wire::CodeName {
            module,
            installed: Some(installed),
            ..
        }) => CodeRef::Installed {
            module: module.clone(),
            sha256: installed.sha256.clone(),
            distribution: installed.distribution.clone(),
        },
        Some(name) => CodeRef::single_file(&name.module, &plan.source),
        None => CodeRef::single_file(DEFAULT_MODULE, &plan.source),
    }
}

/// Where an engine deployment lives.
pub enum Target {
    Sqlite(PathBuf),
    Postgres(Box<SocketEndpoint>),
}

impl Target {
    fn from_backend(sqlite: Option<PathBuf>, postgres: bool) -> Result<Self> {
        match (sqlite, postgres) {
            (Some(path), false) => Ok(Self::Sqlite(path)),
            (None, true) => Ok(Self::Postgres(Box::new(SocketEndpoint::from_env()?))),
            _ => Err(Error::Usage),
        }
    }
}

fn store_error(error: StoreError) -> Error {
    match error {
        StoreError::Format { found } => Error::Engine(format!(
            "ENGINE_STORE_FORMAT: this store holds {found}, not an execution-engine deployment. \
             A run whose plan uses a feature the execution engine does not run yet is \
             written in another format, and stores are never converted. Use that run's own \
             commands (recovery-status, rerun --from-db) on this store, or give an \
             execution-engine command a new --db path or a database without schema {SCHEMA}; \
             nothing was written"
        )),
        StoreError::Denied(message) => Error::Engine(format!(
            "DEPLOY_PERMISSION: {message}: this login may not do that; a login that runs \
             work needs the deployment's runtime role (the schema owner runs `rflow deploy \
             grants --apply`, an administrator grants the role to the login); nothing was \
             written"
        )),
        other => Error::Engine(format!("ENGINE_STORE: {other}")),
    }
}

/// What a rejected command means, in words an operator reads.
fn rejection_text(reason: flow_model::native_task::Rejection) -> &'static str {
    use flow_model::native_task::Rejection;
    match reason {
        Rejection::Invalid => "the command's arguments are not valid for this deployment",
        Rejection::Conflict => "the command conflicts with what the deployment already recorded",
        Rejection::Stale => "the state the command expected has changed since it was read",
        Rejection::Inactive => "the deployment is inactive (a copy not activated, or deactivated)",
    }
}

/// Why a worker may not claim, in words an operator reads.
fn refusal_text(refusal: &flow_engine::Refusal) -> String {
    use flow_engine::Refusal;
    match refusal {
        Refusal::DeploymentInactive => "the deployment is inactive".to_owned(),
        Refusal::WorkerNotRegistered => "this worker is not registered".to_owned(),
        Refusal::WorkerOfOtherIncarnation => {
            "this worker registered with another deployment incarnation".to_owned()
        }
        Refusal::WorkerDraining => "this worker is draining and admits no new work".to_owned(),
        Refusal::WorkerExited => "this worker exited and admits no new work".to_owned(),
        Refusal::Ineligible(reasons) => format!(
            "this worker is not eligible for the task: {}",
            reasons
                .iter()
                .map(|reason| match reason.detail() {
                    Some(detail) => format!("{} ({detail})", reason.code()),
                    None => reason.code().to_owned(),
                })
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Refusal::NotDomainOwner {
            domain,
            generation,
            owner,
        } => format!(
            "domain {domain} is owned by {} (generation {}), not this worker",
            owner.as_deref().unwrap_or("no worker"),
            generation.map_or("none".to_owned(), |g| g.to_string())
        ),
        Refusal::NotPreferred { fallback_at_ms } => {
            format!("the task prefers other workers until {fallback_at_ms} (ms since the epoch)")
        }
        Refusal::InputUnreachable => {
            "an input is in an artifact store this worker does not register".to_owned()
        }
    }
}

fn engine_error(error: flow_engine::Error) -> Error {
    let text = refused_text(&error);
    Error::Engine(match error {
        flow_engine::Error::Store(error) => return store_error(error),
        flow_engine::Error::CommitUnknown => "ENGINE_COMMIT_UNKNOWN: the outcome is unknown; repeat the same command (it is idempotent) or inspect the run".to_owned(),
        flow_engine::Error::Invalid(_) => format!("ENGINE_PLAN_INVALID: {text}; nothing was written"),
        flow_engine::Error::Rejected(_) => format!("ENGINE_REJECTED: {text}; nothing was written"),
        flow_engine::Error::Refused(_) => format!("ENGINE_CLAIM_REFUSED: {text}; nothing was written"),
        flow_engine::Error::StoreAgain(_) => format!("ENGINE_STORE_AGAIN: {text}; nothing was written"),
        flow_engine::Error::SourceSuperseded(_) => text,
    })
}

/// Why the engine refused a command, in words an operator reads.
pub(super) fn refused_text(error: &flow_engine::Error) -> String {
    match error {
        flow_engine::Error::Invalid(found) => found
            .iter()
            .map(|d| format!("[{}] {}", d.code, d.message))
            .collect::<Vec<_>>()
            .join(" "),
        flow_engine::Error::Rejected(reason) => rejection_text(*reason).to_owned(),
        flow_engine::Error::Refused(refusal) => refusal_text(refusal),
        flow_engine::Error::StoreAgain(rows) => format!(
            "the orphan sweep is removing {}; store the objects again and repeat the command",
            rows.iter()
                .map(|row| format!("{} ({})", row.digest, row.state.as_str()))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        flow_engine::Error::CommitUnknown => {
            "the outcome is unknown; repeat the same command (it is idempotent)".to_owned()
        }
        flow_engine::Error::Store(error) => error.to_string(),
        flow_engine::Error::SourceSuperseded(message) => message.clone(),
    }
}

/// Open (or, when `create`, initialize) the deployment and evaluate `$body`
/// with `$engine: &mut Engine<_>` for whichever backend it is, as a `Result`.
macro_rules! with_engine {
    ($target:expr, $create:expr, |$engine:ident| $body:expr) => {
        match $target {
            Target::Sqlite(path) => (|| -> Result<_> {
                let store = open_sqlite(path, $create)?;
                let mut opened = Engine::open(store).map_err(engine_error)?;
                let $engine = &mut opened;
                Ok($body)
            })(),
            Target::Postgres(endpoint) => (|| -> Result<_> {
                let store = open_postgres(endpoint, $create)?;
                let mut opened = Engine::open(store).map_err(engine_error)?;
                let $engine = &mut opened;
                Ok($body)
            })(),
        }
    };
}

/// [`with_engine!`] over a read-only store: reads leave a SQLite deployment's
/// files (including its write-ahead log) unchanged.
macro_rules! with_reader {
    ($target:expr, |$engine:ident| $body:expr) => {
        match $target {
            Target::Sqlite(path) => (|| -> Result<_> {
                let store = open_sqlite_read(path)?;
                let mut opened = Engine::open(store).map_err(engine_error)?;
                let $engine = &mut opened;
                Ok($body)
            })(),
            Target::Postgres(endpoint) => (|| -> Result<_> {
                let store = open_postgres(endpoint, false)?;
                let mut opened = Engine::open(store).map_err(engine_error)?;
                let $engine = &mut opened;
                Ok($body)
            })(),
        }
    };
}

fn open_sqlite_read(path: &Path) -> Result<flow_store::v2::SqliteStore> {
    if !path.exists() {
        return Err(Error::Engine(format!(
            "ENGINE_STORE_MISSING: no execution deployment at {}",
            path.display()
        )));
    }
    flow_store::v2::SqliteStore::open_read_only(path).map_err(store_error)
}

pub fn open_sqlite(path: &Path, create: bool) -> Result<flow_store::v2::SqliteStore> {
    if create && !path.exists() {
        match flow_store::v2::SqliteStore::initialize(path, NAMESPACE) {
            Ok(store) => return Ok(store),
            // Another process created it first: open what it created.
            Err(StoreError::Backend(_)) if path.exists() => {}
            Err(error) => return Err(store_error(error)),
        }
    }
    if !path.exists() {
        return Err(Error::Engine(format!(
            "ENGINE_STORE_MISSING: no execution deployment at {}",
            path.display()
        )));
    }
    flow_store::v2::SqliteStore::open(path).map_err(store_error)
}

/// Whether the target holds a PreviewStore route's deployment and no
/// execution-engine deployment. Read only. A SQLite file that neither the
/// engine nor the PreviewStore route opens (an unknown or damaged format) is not the
/// PreviewStore route's: the engine refuses it by name with `ENGINE_STORE_FORMAT`.
fn old_route_store(target: &Target) -> Result<bool> {
    match target {
        Target::Sqlite(path) => Ok(path.exists()
            && matches!(
                flow_store::v2::SqliteStore::open_read_only(path),
                Err(StoreError::Format { .. })
            )
            && flow_store::native_task::SqliteTaskStore::open_read_only(path).is_ok()),
        Target::Postgres(endpoint) => {
            let row = endpoint
                .connect_engine(true)?
                .query_one(
                    &format!(
                        "SELECT {PROVISIONED} \
                         AND to_regclass(quote_ident($1) || '.deployment') IS NULL"
                    ),
                    &[&SCHEMA],
                )
                .map_err(|error| super::store::postgres_failure(&error))?;
            Ok(row.get(0))
        }
    }
}

/// Whether a PostgreSQL database was provisioned (`provision-postgres`) for
/// the PreviewStore route's pinned first plain run. Its plain runs and resumes are
/// that route's. Another PreviewStore deployment in schema `flow_native_v1`
/// (for example approved runs) does not hold plain runs, and the engine
/// deploys beside it in its own schema.
const PROVISIONED: &str = "to_regclass('flow_native_v1.preprovisioned_json_v1') IS NOT NULL";

pub fn open_postgres(
    endpoint: &SocketEndpoint,
    create: bool,
) -> Result<flow_store_postgres::v2::PostgresStore> {
    use flow_store_postgres::v2::PostgresStore;
    // A session lost mid-command (a dropped connection, a server restart) is
    // replaced: an uncommitted transaction is repeated, and a commit whose
    // answer was lost is decided by its identity, as on a shared worker.
    let opened = PostgresStore::open(endpoint.connect_engine(false)?, SCHEMA);
    let opened = opened.map(|store| store.reconnecting(endpoint.engine_connector()));
    match opened {
        Err(StoreError::Format { found })
            if create && found.starts_with("no execution deployment") =>
        {
            // A database provisioned for the PreviewStore route's pinned plain run is
            // not given a second, execution-engine deployment beside it.
            let provisioned: bool = endpoint
                .connect_engine(false)?
                .query_one(&format!("SELECT {PROVISIONED}"), &[])
                .map_err(|error| super::store::postgres_failure(&error))?
                .get(0);
            if provisioned {
                return Err(store_error(StoreError::Format {
                    found: "a deployment that provision-postgres prepared for a pinned \
                            first run (PostgreSQL schema flow_native_v1)"
                        .to_owned(),
                }));
            }
            match PostgresStore::initialize(endpoint.connect_engine(false)?, SCHEMA, NAMESPACE) {
                Ok(store) => Ok(store.reconnecting(endpoint.engine_connector())),
                // A concurrent first run created it: open what it created.
                Err(StoreError::Conflict(_)) => {
                    PostgresStore::open(endpoint.connect_engine(false)?, SCHEMA)
                        .map(|store| store.reconnecting(endpoint.engine_connector()))
                        .map_err(store_error)
                }
                Err(error) => Err(store_error(error)),
            }
        }
        other => other.map_err(store_error),
    }
}

/// How the worker loop is asked to drive a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobMode {
    /// After a submission by this command.
    Execute,
    /// An existing run; never submits, never reruns a success.
    Resume,
}

/// One request to the worker loop.
// Read by the worker loop once `executor()` links it; tests read it today.
#[cfg_attr(not(test), allow(dead_code))]
pub struct Job<'a> {
    pub target: &'a Target,
    pub run: &'a str,
    pub python: &'a Path,
    /// Concurrent task bodies, at least 1.
    pub slots: usize,
    /// Stop dispatching after this many attempts (`--max-attempts N`);
    /// the run stays resumable.
    pub stop_after_attempts: Option<u32>,
    pub mode: JobMode,
    /// The artifact stores the worker reads and publishes to.
    pub artifacts: flow_runtime::flow_artifacts::Stores,
    /// The trust policy: whether pickle and custom codecs may run.
    pub trusted: bool,
    /// The claim lease of this worker, from the plan's budgets
    /// ([`lease_ms`]); `None` keeps the worker loop's default.
    pub lease_ms: Option<u32>,
    /// Set when the command that started this one is gone
    /// (`--control-stdin`): the worker loop stops its bodies and returns.
    pub stop: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
}

/// The claim lease the worker of a `run`/`resume` (or linked rerun) of
/// `plan` requests: the plan's `budgets.exchange_ms` sets it to
/// `PreviewBudgets::LEASE_EXCHANGES` exchanges, as on the PreviewStore routes. A
/// lease is a worker setting, not part of any task's spec (an edited source
/// is still another revision through its text), and a shared deployment's
/// `rflow worker` keeps its own `--lease-ms`.
pub fn lease_ms(plan: &Plan) -> Option<u32> {
    plan.budgets.map(|budgets| budgets.lease_ms())
}

/// The boundary to the engine's worker loop. An implementation opens its own
/// engine on `job.target` (`with_engine!`), and calls
/// `flow_runtime::exec::{execute, resume}` with `PythonPrograms::new(python)`
/// and `ExecOptions { slots, .. }`. It returns when the run settled or
/// stopped; this module reads the outcome from the store afterwards.
pub trait Executor: Sync {
    fn run(&self, job: &Job<'_>) -> std::result::Result<(), String>;
}

/// The worker loop of `flow_runtime::exec`, in this process.
struct WorkerLoop;

impl Executor for WorkerLoop {
    fn run(&self, job: &Job<'_>) -> std::result::Result<(), String> {
        use flow_runtime::exec::{ExecOptions, StallHook, python::PythonPrograms};
        use std::sync::Arc;
        let programs = PythonPrograms::new(job.python).trusting(job.trusted);
        let options = ExecOptions {
            artifacts: job.artifacts.clone(),
            slots: job.slots,
            lease_ms: job
                .lease_ms
                .unwrap_or_else(|| ExecOptions::default().lease_ms),
            max_attempts: job.stop_after_attempts.map(u64::from),
            stop: job.stop.clone(),
            // A store that stops answering (a frozen backend) blocks the
            // coordinator in a call nothing can interrupt. Each body has
            // stopped at its lease end; end the command as a failure without
            // a report. The run stays resumable and its expired attempt goes
            // to the loss policy.
            on_stall: Some(StallHook(Arc::new(|| {
                eprintln!(
                    "rflow: ENGINE_EXECUTION: the execution store did not answer while \
                     this worker held a lease; its bodies were stopped (resume the run once \
                     the store answers)"
                );
                std::process::exit(2);
            }))),
            ..ExecOptions::default()
        };
        // The caller reads the outcome from the store afterwards.
        let driven = with_engine!(job.target, false, |engine| match job.mode {
            JobMode::Execute => {
                flow_runtime::exec::execute(engine, &programs, job.run, &options)
            }
            JobMode::Resume => flow_runtime::exec::resume(engine, &programs, job.run, &options),
        });
        match driven {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(error)) => Err(error.to_string()),
            Err(Error::Engine(message)) => Err(message),
            Err(_) => Err("the execution deployment could not be opened".to_owned()),
        }
    }
}

/// The linked worker loop.
pub fn executor() -> Option<&'static dyn Executor> {
    Some(&WorkerLoop)
}

/// Whether an execution command line asks for the engine explicitly.
pub fn requested(args: &[OsString]) -> bool {
    args.iter()
        .any(|arg| arg == "--slots" || arg == "--run" || arg == "--new-run")
}

/// Commands this module owns outright, before any PreviewStore parsing.
/// Every `run`/`resume` comes here first: a plan without legacy facets runs
/// on the engine, and [`Outcome::Legacy`] hands any other plan back to its
/// PreviewStore route. An old command form without `--run` (`inspect`, `cancel TASK`,
/// `cancel-run`) comes here when its backend holds an execution deployment.
/// A PostgreSQL session that cannot be opened fails here as it would on the
/// PreviewStore route, so the command does not connect twice.
pub fn owns(args: &[OsString]) -> Result<bool> {
    let rest = args.get(1..).unwrap_or_default();
    Ok(match args.first().and_then(|arg| arg.to_str()) {
        Some("runs" | "resume") => true,
        Some("run") => !rest.iter().any(|arg| arg == "--retained"),
        Some("inspect" | "explain" | "cancel") if rest.iter().any(|arg| arg == "--run") => true,
        // A deployment named by a profile (`--target`) is an engine's.
        Some("inspect" | "inspect-attempts" | "cancel-run") if profiled(rest) => true,
        Some("inspect" | "inspect-attempts" | "cancel-run") => holds_runs(rest)?,
        // An asset's latest materialization in an execution deployment.
        Some("inspect-materialization") => match rest.split_first() {
            // A deployment named by a profile (`--target`) is an engine's.
            Some((_, flags)) if profiled(flags) => true,
            Some((_, flags)) => holds_runs(flags)?,
            None => false,
        },
        Some("cancel") => match rest.split_first() {
            Some((task, flags)) if task.to_str().is_some_and(wire::task_name) => {
                profiled(flags) || holds_runs(flags)?
            }
            _ => false,
        },
        Some("recovery") => recovery::owns(rest),
        Some("rerun" | "restore") => rerun::owns(args),
        Some("artifact-restore") => artifact::owns(args),
        _ => false,
    })
}

/// Whether a command line names its deployment by `--backend` or
/// `--profile` (as `--target T` resolves to), which only the engine reads.
fn profiled(args: &[OsString]) -> bool {
    args.iter()
        .any(|arg| arg == "--backend" || arg == "--profile")
}

/// Whether an old command form's only flags (`--db PATH` or `--postgres`)
/// name an execution deployment holding at least one run.
fn holds_runs(args: &[OsString]) -> Result<bool> {
    match args {
        [flag, path] if flag == "--db" && !path.is_empty() && path != "--postgres" => {
            let path = Path::new(path);
            Ok(path.is_file()
                && flow_store::v2::SqliteStore::open_read_only(path)
                    .ok()
                    .and_then(|store| Engine::open(store).ok())
                    .and_then(|mut engine| engine.runs(None, 1).ok())
                    .is_some_and(|runs| !runs.is_empty()))
        }
        [flag] if flag == "--postgres" => {
            let client = SocketEndpoint::from_env()?.connect_engine(false)?;
            Ok(flow_store_postgres::v2::PostgresStore::open(client, SCHEMA)
                .ok()
                .and_then(|store| Engine::open(store).ok())
                .and_then(|mut engine| engine.runs(None, 1).ok())
                .is_some_and(|runs| !runs.is_empty()))
        }
        _ => Ok(false),
    }
}

/// One run's attempt history from the shared v2 reader (linked into the
/// installed binary only).
#[cfg(all(target_os = "linux", not(test)))]
fn attempt_history(source: &[OsString], run: &str) -> Result<Value> {
    super::engine_read::inspect_run(source, run).map_err(|error| Error::Engine(error.to_string()))
}

#[cfg(not(all(target_os = "linux", not(test))))]
fn attempt_history(_source: &[OsString], _run: &str) -> Result<Value> {
    Err(Error::Engine(
        "ENGINE_READ_UNAVAILABLE: the shared reader is not linked into this build".to_owned(),
    ))
}

/// Old-route verbs that read the history of an existing PostgreSQL
/// deployment and take no plan frame. (`resume-linked` and `rerun-postgres`
/// are checked by plan admission before they may reach the endpoint, so
/// they are not probed here.)
const HISTORY_VERBS: &[&str] = &[
    "recovery-status",
    "recovery-validate",
    "recovery-activate",
    "recovery-deactivate",
];

/// Refuse a PreviewStore command whose store is an execution-engine
/// deployment, before the PreviewStore route reads or writes it.
///
/// A SQLite file holds one format: any PreviewStore command naming an engine
/// file (`--db`, `--from-db`) is refused. A PostgreSQL database can hold the
/// old schema beside the engine's, so only the old verbs that read prior
/// history are refused, and only when the database holds engine runs and no
/// old schema.
pub fn refuse_engine_store(args: &[OsString]) -> Result<()> {
    let verb = args
        .first()
        .and_then(|arg| arg.to_str())
        .unwrap_or_default();
    // Plan admission, limits and explanation read no store (their storage
    // flags only select the admission rules of the request).
    if matches!(verb, "plan" | "limits" | "explain") {
        return Ok(());
    }
    let refusal = || {
        Err(Error::Engine(format!(
            "ENGINE_ROUTE_UNAVAILABLE: this form of `{verb}` does not address an \
             execution-engine deployment (rerun an engine run with `rerun --parent RUN`, \
             restore it with `restore`, resolve its holds with `recovery`); plans that \
             use a feature the execution engine does not run yet need their own store"
        )))
    };
    for pair in args.windows(2) {
        if pair[0] == "--db" || pair[0] == "--from-db" {
            let path = Path::new(&pair[1]);
            if path.is_file()
                && let Some(mut engine) = flow_store::v2::SqliteStore::open_read_only(path)
                    .ok()
                    .and_then(|store| Engine::open(store).ok())
            {
                if verb == "rerun" && pair[0] == "--from-db" {
                    return Err(linked_rerun_form(args, path, &mut engine));
                }
                if let Some(form) = replacement_form(args, &path.display().to_string(), &mut engine)
                {
                    return Err(form);
                }
                return refusal();
            }
        }
    }
    if HISTORY_VERBS.contains(&verb) && args.iter().any(|arg| arg == "--postgres") {
        let Ok(endpoint) = SocketEndpoint::from_env() else {
            return Ok(());
        };
        let Ok(mut client) = endpoint.connect_engine(false) else {
            return Ok(());
        };
        let schemas = client
            .query_one(
                "SELECT to_regnamespace($1) IS NOT NULL, \
                 to_regnamespace('flow_native_v1') IS NOT NULL",
                &[&SCHEMA],
            )
            .map(|row| (row.get::<_, bool>(0), row.get::<_, bool>(1)));
        if let Ok((true, false)) = schemas {
            return Err(recovery_form(args, "this PostgreSQL database")
                .unwrap_or_else(|| refusal().unwrap_err()));
        }
    }
    Ok(())
}

/// The refusal of an older command form that has an exact execution-engine
/// command, naming that command, or `None` when the form has none.
///
/// `recovery-status|deactivate|copy|validate|activate` become `restore
/// VERB` with the same deployment, target and expected incarnation (the
/// store options only where `restore` verifies values). `resume-linked`
/// becomes `resume --run-id RUN`: an engine linked run lives beside its
/// parent in the same deployment and continues like any other run.
fn replacement_form<S: Store>(
    args: &[OsString],
    location: &str,
    engine: &mut Engine<S>,
) -> Option<Error> {
    match args.first().and_then(|arg| arg.to_str()) {
        Some("resume-linked") => {
            let run = match all_runs(engine).ok().as_deref() {
                Some([only]) => only.run.clone(),
                _ => "RUN".to_owned(),
            };
            let mut command = format!("rflow resume SOURCE --db {location}");
            push_options(&mut command, args, &["--artifact-root", "--object-store"]);
            Some(Error::Engine(format!(
                "ENGINE_RESUME_FORM: {location} is an execution-engine deployment; a linked \
                 run continues in its parent's deployment by name. Run: {command} --run-id {run}; \
                 nothing was written"
            )))
        }
        _ => recovery_form(args, location),
    }
}

/// `recovery-VERB` against an engine deployment, naming `restore VERB`.
fn recovery_form(args: &[OsString], location: &str) -> Option<Error> {
    let verb = args.first()?.to_str()?.strip_prefix("recovery-")?;
    let kept: &[&str] = match verb {
        "status" => &["--db"],
        "deactivate" => &["--db", "--expect-incarnation"],
        "copy" => &["--db", "--target-db", "--expect-incarnation"],
        "validate" | "activate" => &[
            "--db",
            "--expect-incarnation",
            "--artifact-root",
            "--object-store",
        ],
        _ => return None,
    };
    let mut command = format!("rflow restore {verb}");
    if args.iter().any(|arg| arg == "--postgres") {
        command.push_str(" --postgres");
    }
    push_options(&mut command, args, kept);
    Some(Error::Engine(format!(
        "ENGINE_RECOVERY_FORM: {location} is an execution-engine deployment, restored with \
         `rflow restore` (its validation verifies stored values). Run: {command}; nothing was \
         written"
    )))
}

/// Append each `--flag VALUE` of `args` whose flag is in `kept`, in order.
fn push_options(command: &mut String, args: &[OsString], kept: &[&str]) {
    let mut args = args.iter().skip(1);
    while let Some(flag) = args.next() {
        let flag = flag.to_str().unwrap_or_default();
        if kept.contains(&flag)
            && let Some(value) = args.next()
        {
            command.push_str(&format!(" {flag} {}", value.to_string_lossy()));
        }
    }
}

/// The refusal of the route-based `rerun --from-db PARENT --task ...
/// (--db TARGET | --dry-run)` when PARENT is an execution-engine deployment,
/// naming the engine command that selects the same tasks. The old form
/// writes the linked run into a new TARGET database; an engine linked run
/// lives in its parent's deployment, beside the parent, so the form is not
/// translated silently.
fn linked_rerun_form<S: Store>(args: &[OsString], parent: &Path, engine: &mut Engine<S>) -> Error {
    let mut command = format!(
        "rflow rerun SOURCE --db {} --parent {}",
        parent.display(),
        match all_runs(engine).ok().as_deref() {
            Some([only]) => only.run.clone(),
            _ => "RUN".to_owned(),
        }
    );
    let mut dry_run = false;
    let mut args = args.iter().skip(1);
    while let Some(flag) = args.next() {
        match flag.to_str().unwrap_or_default() {
            "--task" => {
                if let Some(task) = args.next() {
                    command.push_str(&format!(" --from {}", task.to_string_lossy()));
                }
            }
            "--asset" => {
                if let Some(key) = args.next() {
                    command.push_str(&format!(" --asset {}", key.to_string_lossy()));
                }
            }
            "--include-downstream" => command.push_str(" --downstream"),
            "--include-upstream" => command.push_str(" --upstream"),
            "--dry-run" => dry_run = true,
            flag @ ("--artifact-root" | "--object-store") => {
                if let Some(value) = args.next() {
                    command.push_str(&format!(" {flag} {}", value.to_string_lossy()));
                }
            }
            _ => {}
        }
    }
    command.push_str(if dry_run {
        " --dry-run"
    } else {
        " --run-id NEW"
    });
    Error::Engine(format!(
        "ENGINE_RERUN_FORM: {} is an execution-engine deployment; its linked runs are \
         written beside the parent run in the same deployment, not into a new --db target. \
         Run: {command}; nothing was written",
        parent.display()
    ))
}

/// Most runs an `ENGINE_RUN_REQUIRED` refusal names.
const LISTED_RUNS: usize = 5;
/// Most runs read to choose the run of an old command form.
const SELECTION_SCAN: usize = 100_000;

/// Every run of the deployment, in run-key order (bounded).
pub(crate) fn all_runs<S: Store>(engine: &mut Engine<S>) -> Result<Vec<RunRow>> {
    let mut rows: Vec<RunRow> = Vec::new();
    loop {
        let after = rows.last().map(|row| row.run.clone());
        let page = engine
            .runs(after.as_deref(), MAX_DISCOVERY_PAGE)
            .map_err(engine_error)?;
        let full = page.len() == MAX_DISCOVERY_PAGE as usize;
        rows.extend(page);
        if !full || rows.len() >= SELECTION_SCAN {
            return Ok(rows);
        }
    }
}

/// The coded refusal of an old command form (no `--run`) against a
/// deployment whose runs it cannot choose between; lists the newest runs.
fn ambiguous(rows: &[RunRow], what: &str) -> Error {
    let rule = wire::rules::run_required();
    let mut recent: Vec<RunRow> = rows.to_vec();
    newest_first(&mut recent);
    let (mut listed, mut named) = (String::new(), 0);
    for row in recent.iter().take(LISTED_RUNS) {
        if listed.len() + row.run.len() > 280 {
            break;
        }
        if !listed.is_empty() {
            listed.push_str(", ");
        }
        listed.push_str(&row.run);
        named += 1;
    }
    Error::Engine(format!(
        "{}: {}: {} runs {what}; newest first: {listed}{more}; {}",
        rule.code,
        rule.message,
        rows.len(),
        rule.hint,
        more = if rows.len() > named { ", ..." } else { "" },
    ))
}

/// Whether a run has work left that a plain `run` or `resume` continues: it
/// is not being cancelled, and its submission is unfinished or one of its
/// invocations is waiting, ready, running, deferred, waiting to retry or
/// held. Succeeded, failed (terminal) and cancelled runs are finished. Reads
/// the run's per-state counts only.
pub(crate) fn unfinished<S: Store>(engine: &mut Engine<S>, row: &RunRow) -> Result<bool> {
    if row.cancel_requested_at_ms.is_some() {
        return Ok(false);
    }
    if !row.sealed {
        return Ok(true);
    }
    let Some(summary) = engine.run_summary(&row.run).map_err(engine_error)? else {
        return Ok(false);
    };
    Ok(summary.states.iter().any(|(state, count)| {
        *count > 0
            && matches!(
                state,
                InvocationState::Waiting
                    | InvocationState::Ready
                    | InvocationState::Running
                    | InvocationState::Deferred
                    | InvocationState::RetryWait
                    | InvocationState::Held
            )
    }))
}

/// Newest first, then by run key.
fn newest_first(rows: &mut [RunRow]) {
    rows.sort_by(|a, b| {
        b.created_at_ms
            .cmp(&a.created_at_ms)
            .then_with(|| a.run.cmp(&b.run))
    });
}

/// The runs of `revision` and which of them are unfinished (both newest
/// first), from every run of the deployment.
fn revision_runs<S: Store>(
    engine: &mut Engine<S>,
    rows: &[RunRow],
    revision: &str,
) -> Result<(Vec<RunRow>, Vec<RunRow>)> {
    if rows.len() >= SELECTION_SCAN {
        let rule = wire::rules::run_required();
        return Err(Error::Engine(format!(
            "{}: {}: the deployment holds at least {SELECTION_SCAN} runs; {} or start a              new run with --new-run",
            rule.code, rule.message, rule.hint,
        )));
    }
    let mut candidates: Vec<RunRow> = rows
        .iter()
        .filter(|row| row.revision == revision)
        .cloned()
        .collect();
    newest_first(&mut candidates);
    let mut open = Vec::new();
    for row in &candidates {
        if unfinished(engine, row)? {
            open.push(row.clone());
        }
    }
    Ok((candidates, open))
}

/// The coded refusal of a plain `run` or `resume` that finds several
/// unfinished runs of its revision (newest first); lists them.
fn several_unfinished(open: &[RunRow]) -> Error {
    let rule = wire::rules::runs_unfinished();
    let listed: Vec<&str> = open
        .iter()
        .take(LISTED_RUNS)
        .map(|row| row.run.as_str())
        .collect();
    Error::Engine(format!(
        "{}: {}: {} unfinished runs: {}{}; {}; nothing was written",
        rule.code,
        rule.message,
        open.len(),
        listed.join(", "),
        if open.len() > LISTED_RUNS {
            ", ..."
        } else {
            ""
        },
        rule.hint,
    ))
}

/// The request key of the `n`th plain run of a plan revision: the same for
/// every command that reads the same runs, so concurrent plain starts admit
/// (and then replay) one run.
fn plain_run_key(rows: &[RunRow], revision: &str) -> String {
    let digest = revision.strip_prefix("sha256:").unwrap_or(revision);
    let prefix = &digest[..digest.len().min(16)];
    let taken: std::collections::BTreeSet<&str> = rows.iter().map(|row| row.run.as_str()).collect();
    (1u64..)
        .map(|n| format!("run-{prefix}-{n}"))
        .find(|key| !taken.contains(key.as_str()))
        .expect("an unused key")
}

/// What a plain `run` (no `--run-id`, no `--new-run`) does.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Choice {
    /// Continue the one unfinished run of the revision.
    Continue(RunRow),
    /// Admit a new run under this request key.
    Start(String),
}

/// The plain `run` decision: continue the one unfinished run of `revision`,
/// start one when there is none, refuse when there are several.
#[cfg(test)]
pub(crate) fn choose_run<S: Store>(engine: &mut Engine<S>, revision: &str) -> Result<Choice> {
    choose_run_of(engine, revision, None)
}

/// [`choose_run`] among the runs of `revision` whose run context is
/// `context` when it is given: a run of other partitions is another run.
pub(crate) fn choose_run_of<S: Store>(
    engine: &mut Engine<S>,
    revision: &str,
    context: Option<&str>,
) -> Result<Choice> {
    let rows = all_runs(engine)?;
    let (_, mut open) = revision_runs(engine, &rows, revision)?;
    if let Some(context) = context {
        open.retain(|row| row.context.as_deref() == Some(context));
    }
    match open.len() {
        0 => Ok(Choice::Start(plain_run_key(&rows, revision))),
        1 => Ok(Choice::Continue(open.remove(0))),
        _ => Err(several_unfinished(&open)),
    }
}

/// The one run an old command form without `--run` addresses: the only run
/// of the deployment, or for `resume` the one unfinished run of this plan
/// revision (else its newest run, which then has nothing to do).
fn select_run<S: Store>(engine: &mut Engine<S>, revision: Option<&str>) -> Result<String> {
    let rows = all_runs(engine)?;
    let Some(revision) = revision else {
        return match rows.as_slice() {
            [] => Err(Error::Engine(
                "ENGINE_RUN_NOT_FOUND: this deployment holds no run".to_owned(),
            )),
            [only] => Ok(only.run.clone()),
            _ => Err(ambiguous(&rows, "in this deployment")),
        };
    };
    let (candidates, open) = revision_runs(engine, &rows, revision)?;
    match (open.as_slice(), candidates.first()) {
        ([only], _) => Ok(only.run.clone()),
        ([], Some(newest)) => Ok(newest.run.clone()),
        ([], None) => Err(Error::Engine(if rows.is_empty() {
            "ENGINE_RUN_NOT_FOUND: this deployment holds no run; nothing was written".to_owned()
        } else {
            "ENGINE_RESUME_MISMATCH: no run of this deployment retains this plan revision; \
             resume a run with its exact plan, or submit a new run"
                .to_owned()
        })),
        _ => Err(several_unfinished(&open)),
    }
}

/// Whether a `run`/`resume` command line (as `flow-local` receives it,
/// verb first) and its plan frame go to the execution engine.
#[cfg(test)]
pub fn routes_to_engine<'a>(args: impl Iterator<Item = &'a str>, frame: &[u8]) -> bool {
    // `plan check` flags (`--yaml`, `--config`) precede the verb.
    let args: Vec<&str> = args.skip_while(|arg| arg.starts_with("--")).collect();
    if !matches!(args.first(), Some(&("run" | "resume"))) {
        return false;
    }
    Plan::parse(frame)
        .map(|plan| legacy_facets(&plan, args.contains(&"--postgres")).is_empty())
        .unwrap_or(false)
}

/// What an owned command decided.
pub enum Outcome {
    Exit(u8),
    /// The JSON response and exit status, before it is written.
    Reply(Value, u8),
    /// The plan has legacy facets and no engine flag: the PreviewStore route runs it
    /// from these exact plan bytes and the unchanged command line.
    Legacy(Vec<u8>),
}

struct Options {
    sqlite: Option<PathBuf>,
    postgres: bool,
    python: Option<PathBuf>,
    slots: Option<usize>,
    stop_after_attempts: Option<u32>,
    run: Option<String>,
    /// `run --new-run`: admit a new run under a generated key.
    new_run: bool,
    task: Option<String>,
    worker: Option<String>,
    after: Option<String>,
    limit: Option<u32>,
    /// `runs list --flow NAME`: only the runs of this registered flow.
    flow: Option<String>,
    /// `runs list --newest`: newest first by creation time.
    newest: bool,
    /// `runs list --state STATE`: only the runs in this state.
    state: Option<RunState>,
    storage: Storage,
}

fn parse_options(
    args: impl Iterator<Item = OsString>,
    allowed: &[&str],
    positional: Option<&mut Option<String>>,
) -> Result<Options> {
    let mut args = args.peekable();
    let mut options = Options {
        sqlite: None,
        postgres: false,
        python: None,
        slots: None,
        stop_after_attempts: None,
        run: None,
        new_run: false,
        task: None,
        worker: None,
        after: None,
        limit: None,
        flow: None,
        newest: false,
        state: None,
        storage: Storage::default(),
    };
    let mut positional = positional;
    let key = |value: OsString| {
        value
            .into_string()
            .ok()
            .filter(|value| valid_key(value))
            .ok_or(Error::Usage)
    };
    let number = |value: OsString| -> Result<u64> {
        value
            .to_str()
            .and_then(|value| value.parse().ok())
            .ok_or(Error::Usage)
    };
    let mut seen = Vec::new();
    while let Some(flag) = args.next() {
        let Some(name) = flag.to_str().filter(|name| allowed.contains(name)) else {
            // One positional task name, for `cancel --run RUN TASK`.
            match positional.as_deref_mut() {
                Some(slot @ None) => {
                    *slot = Some(
                        flag.into_string()
                            .ok()
                            .filter(|name| wire::task_name(name))
                            .ok_or(Error::Usage)?,
                    );
                    continue;
                }
                _ => return Err(Error::Usage),
            }
        };
        if seen.contains(&name.to_owned()) {
            return Err(Error::Usage);
        }
        seen.push(name.to_owned());
        if name == "--postgres" {
            options.postgres = true;
            continue;
        }
        if name == "--trust-codecs" {
            options.storage.trusted = true;
            continue;
        }
        if name == "--new-run" {
            options.new_run = true;
            continue;
        }
        if name == "--newest" {
            options.newest = true;
            continue;
        }
        let value = args
            .next()
            .filter(|value| !value.is_empty())
            .ok_or(Error::Usage)?;
        match name {
            "--db" => options.sqlite = Some(PathBuf::from(value)),
            "--python" => {
                let path = PathBuf::from(value);
                if !path.is_absolute() {
                    return Err(Error::Usage);
                }
                options.python = Some(path);
            }
            // `--workers` is the old spelling of the slot count.
            "--slots" | "--workers" => {
                let slots = usize::try_from(number(value)?).map_err(|_| Error::Usage)?;
                if slots > MAX_SLOTS || options.slots.is_some() {
                    return Err(Error::Usage);
                }
                options.slots = Some(slots);
            }
            "--max-attempts" => {
                options.stop_after_attempts = Some(
                    u32::try_from(number(value)?)
                        .ok()
                        .filter(|n| *n >= 1)
                        .ok_or(Error::Usage)?,
                );
            }
            "--run" => options.run = Some(key(value)?),
            "--task" => {
                options.task = Some(
                    value
                        .into_string()
                        .ok()
                        .filter(|name| wire::task_name(name))
                        .ok_or(Error::Usage)?,
                );
            }
            "--worker" => options.worker = Some(key(value)?),
            "--after" => options.after = Some(key(value)?),
            "--flow" => options.flow = Some(key(value)?),
            "--state" => {
                options.state = Some(
                    value
                        .to_str()
                        .and_then(RunState::parse)
                        .ok_or(Error::Usage)?,
                );
            }
            "--limit" => {
                options.limit = Some(
                    u32::try_from(number(value)?)
                        .ok()
                        .filter(|n| (1..=MAX_DISCOVERY_PAGE).contains(n))
                        .ok_or(Error::Usage)?,
                );
            }
            "--artifact-root" | "--object-store" => {
                let path = PathBuf::from(value);
                if !path.is_absolute() {
                    return Err(Error::Usage);
                }
                if name == "--artifact-root" {
                    options.storage.artifact_root = Some(path);
                } else {
                    options.storage.object_store = Some(path);
                }
            }
            "--artifact-s3" => {
                options.storage.artifact_s3 = Some(value.into_string().map_err(|_| Error::Usage)?);
            }
            // The environment report is PreviewStore diagnostic metadata.
            "--environment-json" => {}
            _ => return Err(Error::Usage),
        }
    }
    Ok(options)
}

/// Execution flags that only the PreviewStore route reads; each takes one value.
const OLD_ROUTE_FLAGS: &[&str] = &["--expect-incarnation"];

const EXECUTE_FLAGS: &[&str] = &[
    "--db",
    "--postgres",
    "--python",
    "--slots",
    "--workers",
    "--max-attempts",
    "--run",
    "--new-run",
    "--artifact-root",
    "--object-store",
    "--artifact-s3",
    "--trust-codecs",
    "--environment-json",
];

/// `flow-local runs list | run | resume | inspect --run | explain --run |
/// cancel --run`, for the commands [`owns`] selected.
pub fn command(args: Vec<OsString>, stdin: impl Read) -> Result<Outcome> {
    let run = args.first().is_some_and(|verb| verb == "run");
    match dispatch(args, stdin, executor())? {
        Outcome::Reply(mut response, code) => {
            // The report keeps the shape `inspect` prints; what a `run` did
            // with an existing run is a note on stderr instead.
            let action = response
                .as_object_mut()
                .and_then(|reply| reply.remove("action"));
            let note = action
                .as_ref()
                .and_then(Value::as_str)
                .filter(|_| run)
                .and_then(|action| action_note(action, &response));
            // The store operation has committed: an undelivered reply is not
            // a rollback, so direct the operator to the retained state. A
            // reader that closed the pipe chose not to read it: that ends
            // quietly.
            write_response(&response).map_err(|error| match error {
                Error::ClosedOutput => error,
                _ => Error::Engine(
                    "ENGINE_REPLY_UNDELIVERED: the reply could not be written after the \
                     operation committed; inspect the run for its retained state"
                        .to_owned(),
                ),
            })?;
            if let Some(note) = note {
                // Advisory: the reply has been delivered.
                let _ = writeln!(io::stderr(), "rflow: {note}");
            }
            Ok(Outcome::Exit(code))
        }
        other => Ok(other),
    }
}

/// The stderr note for a `run` that did not start its run: it continued an
/// unfinished one, or found nothing it could move.
fn action_note(action: &str, report: &Value) -> Option<String> {
    let (run, state) = (report["run"].as_str()?, report["state"].as_str()?);
    match action {
        "continued" => Some(format!("continued unfinished run {run} (now {state})")),
        "none" => Some(format!("nothing to do: run {run} is {state}")),
        _ => None,
    }
}

/// [`command`] with an explicit executor, returning the response unwritten.
pub fn dispatch(
    args: Vec<OsString>,
    stdin: impl Read,
    linked: Option<&dyn Executor>,
) -> Result<Outcome> {
    let mut args = args.into_iter();
    let verb = args.next().and_then(|verb| verb.into_string().ok());
    match verb.as_deref() {
        Some("recovery") => recovery::dispatch(args.collect()),
        Some(verb @ ("rerun" | "restore")) => rerun::dispatch(verb, args.collect(), stdin, linked),
        Some("artifact-restore") => artifact::restore(args.collect()),
        Some("run") => execute(args, stdin, JobMode::Execute, linked),
        Some("resume") => execute(args, stdin, JobMode::Resume, linked),
        // Attempt history of an engine run is served by the shared v2 reader,
        // which names its run (`rflow inspect --run-id NAME --attempts`).
        // The old command form of attempt history: its deployment's only run,
        // served by the shared v2 reader (`rflow inspect --run-id NAME
        // --attempts` names the run of a deployment that holds several).
        Some("inspect-attempts") => {
            let raw: Vec<OsString> = args.collect();
            let run = match super::deployment::profile_args(raw.clone())? {
                (Some(profile), rest) => {
                    parse_options(rest.into_iter(), &[], None)?;
                    super::deployment::with_engine(&profile, OnRun::Only)?
                        .as_str()
                        .ok_or(Error::Output)?
                        .to_owned()
                }
                (None, rest) => {
                    let options = parse_options(rest.into_iter(), &["--db", "--postgres"], None)?;
                    let target = Target::from_backend(options.sqlite, options.postgres)?;
                    with_reader!(&target, |engine| select_run(engine, None)?)?
                }
            };
            let history = attempt_history(&raw, &run)?;
            Ok(Outcome::Reply(history, 0))
        }
        Some("runs") => {
            if args.next().as_deref() != Some(std::ffi::OsStr::new("list")) {
                return Err(Error::Usage);
            }
            const FLAGS: &[&str] = &["--after", "--limit", "--flow", "--newest", "--state"];
            let (profile, args) = super::deployment::profile_args(args.collect())?;
            if let Some(profile) = profile {
                let options = parse_options(args.into_iter(), FLAGS, None)?;
                let reply = super::deployment::with_engine(&profile, ListRuns(&options))?;
                return Ok(Outcome::Reply(reply, 0));
            }
            let allowed: Vec<&str> = ["--db", "--postgres"]
                .iter()
                .chain(FLAGS)
                .copied()
                .collect();
            let options = parse_options(args.into_iter(), &allowed, None)?;
            let target = Target::from_backend(options.sqlite.clone(), options.postgres)?;
            let reply = with_reader!(&target, |engine| list_runs(engine, &options)?)?;
            Ok(Outcome::Reply(reply, 0))
        }
        Some("inspect") => {
            let (profile, args) = super::deployment::profile_args(args.collect())?;
            if let Some(profile) = profile {
                let options = parse_options(args.into_iter(), &["--run"], None)?;
                let reply = super::deployment::with_engine(
                    &profile,
                    OnRun::Inspect(options.run.as_deref()),
                )?;
                return Ok(Outcome::Reply(reply, 0));
            }
            let options = parse_options(args.into_iter(), &["--db", "--postgres", "--run"], None)?;
            let target = Target::from_backend(options.sqlite, options.postgres)?;
            let run = match options.run.clone() {
                Some(run) => run,
                None => with_reader!(&target, |engine| select_run(engine, None)?)?,
            };
            Ok(Outcome::Reply(report(&target, &run)?.json, 0))
        }
        Some("inspect-materialization") => {
            let asset = args
                .next()
                .and_then(|asset| asset.into_string().ok())
                .ok_or(Error::Usage)?;
            let (profile, args) = super::deployment::profile_args(args.collect())?;
            let reply = match profile {
                Some(profile) => {
                    parse_options(args.into_iter(), &[], None)?;
                    super::deployment::with_engine(&profile, Materialization(&asset))?
                }
                None => {
                    let options = parse_options(args.into_iter(), &["--db", "--postgres"], None)?;
                    let target = Target::from_backend(options.sqlite, options.postgres)?;
                    with_reader!(&target, |engine| materialization_json(engine, &asset)?)?
                }
            };
            let found = !reply["materialization"].is_null();
            Ok(Outcome::Reply(reply, if found { 0 } else { 1 }))
        }
        Some("cancel-run") => {
            let (profile, args) = super::deployment::profile_args(args.collect())?;
            if let Some(profile) = profile {
                parse_options(args.into_iter(), &[], None)?;
                let reply = super::deployment::with_engine(
                    &profile,
                    OnRun::Cancel {
                        run: None,
                        task: None,
                    },
                )?;
                return Ok(Outcome::Reply(reply, 0));
            }
            let options = parse_options(args.into_iter(), &["--db", "--postgres"], None)?;
            let target = Target::from_backend(options.sqlite, options.postgres)?;
            let response = with_engine!(&target, false, |engine| {
                let run = select_run(engine, None)?;
                cancel(engine, &run, None)?
            })?;
            Ok(Outcome::Reply(response, 0))
        }
        Some("explain") => {
            let (profile, args) = super::deployment::profile_args(args.collect())?;
            let allowed: &[&str] = match profile {
                Some(_) => &["--run", "--task", "--worker"],
                None => &["--db", "--postgres", "--run", "--task", "--worker"],
            };
            let options = parse_options(args.into_iter(), allowed, None)?;
            let (run, task) = (
                options.run.clone().ok_or(Error::Usage)?,
                options.task.clone().ok_or(Error::Usage)?,
            );
            if let Some(profile) = profile {
                let reply = super::deployment::with_engine(
                    &profile,
                    OnRun::Explain {
                        run: &run,
                        task: &task,
                        worker: options.worker.as_deref(),
                    },
                )?;
                return Ok(Outcome::Reply(reply, 0));
            }
            let target = Target::from_backend(options.sqlite, options.postgres)?;
            let response = with_reader!(&target, |engine| explain(
                engine,
                &run,
                &task,
                options.worker.as_deref()
            )?)?;
            Ok(Outcome::Reply(response, 0))
        }
        Some("cancel") => {
            let mut task = None;
            let (profile, args) = super::deployment::profile_args(args.collect())?;
            let allowed: &[&str] = match profile {
                Some(_) => &["--run"],
                None => &["--db", "--postgres", "--run"],
            };
            let options = parse_options(args.into_iter(), allowed, Some(&mut task))?;
            // The old form `cancel TASK` addresses the deployment's one run.
            if options.run.is_none() && task.is_none() {
                return Err(Error::Usage);
            }
            if let Some(profile) = profile {
                let response = super::deployment::with_engine(
                    &profile,
                    OnRun::Cancel {
                        run: options.run.as_deref(),
                        task: task.as_deref(),
                    },
                )?;
                let found = response["found"].as_bool().unwrap_or(false);
                return Ok(Outcome::Reply(response, if found { 0 } else { 1 }));
            }
            let target = Target::from_backend(options.sqlite, options.postgres)?;
            let response = with_engine!(&target, false, |engine| {
                let run = match options.run.clone() {
                    Some(run) => run,
                    None => select_run(engine, None)?,
                };
                cancel(engine, &run, task.as_deref())?
            })?;
            let found = response["found"].as_bool().unwrap_or(false);
            Ok(Outcome::Reply(response, if found { 0 } else { 1 }))
        }
        _ => Err(Error::Usage),
    }
}

/// The plan frame of a `run` or `resume`: all of standard input, or with
/// `--control-stdin` its first line.
fn read_frame(stdin: impl Read, control: bool) -> Result<Vec<u8>> {
    let mut raw = Vec::new();
    let limited = stdin.take(wire::MAX_RUN_BYTES as u64 + 1);
    if control {
        io::BufReader::new(limited)
            .read_until(b'\n', &mut raw)
            .map_err(|_| Error::Contract)?;
        if raw.pop() != Some(b'\n') {
            return Err(Error::Contract);
        }
    } else {
        let mut limited = limited;
        limited.read_to_end(&mut raw).map_err(|_| Error::Contract)?;
    }
    Ok(raw)
}

/// A flag set once standard input ends after the plan frame: the `rflow`
/// command that started this process holds its other end as long as it
/// lives, so a killed command stops the worker loop with it (its bodies are
/// stopped and their attempts go to the loss policy), as the end of a
/// worker's control input does.
fn caller_watch() -> std::sync::Arc<std::sync::atomic::AtomicBool> {
    use std::os::fd::AsFd;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    let stop = Arc::new(AtomicBool::new(false));
    let flag = stop.clone();
    // A duplicate of the descriptor: the frame's reader may still hold the
    // standard input lock.
    match io::stdin().as_fd().try_clone_to_owned() {
        Ok(fd) => {
            std::thread::spawn(move || {
                let mut input = std::fs::File::from(fd);
                let mut sink = [0u8; 64];
                while matches!(input.read(&mut sink), Ok(read) if read > 0) {}
                flag.store(true, Ordering::SeqCst);
            });
        }
        Err(_) => flag.store(true, Ordering::SeqCst),
    }
    stop
}

fn execute(
    args: impl Iterator<Item = OsString>,
    stdin: impl Read,
    mode: JobMode,
    linked: Option<&dyn Executor>,
) -> Result<Outcome> {
    let args: Vec<OsString> = args.collect();
    // `--control-stdin`: the plan frame is the first line of standard input,
    // and the caller keeps the rest of it open while it lives.
    let control = args.iter().any(|arg| arg == "--control-stdin");
    let args: Vec<OsString> = args
        .into_iter()
        .filter(|arg| arg != "--control-stdin")
        .collect();
    // `--partition`, `--partitions` and `--dry-run` (engine runs only).
    let (selection, args) = if matches!(mode, JobMode::Execute) {
        partitions::Selection::take(args)?
    } else {
        (partitions::Selection::default(), args)
    };
    let explicit = requested(&args) || !selection.is_empty() || selection.dry_run;
    // Flags only the PreviewStore route reads (`--expect-incarnation ID`, a first run
    // pinned to a `provision-postgres` deployment) hand the plan back to the
    // PreviewStore route unchanged, with or without legacy facets: the engine has no
    // provisioned admission. With engine-only bounds they are usage errors.
    let old_route_only = args
        .iter()
        .any(|arg| OLD_ROUTE_FLAGS.contains(&arg.to_str().unwrap_or("")));

    let parsed = parse_options(
        args.iter()
            .scan(false, |skip, arg| {
                let drop = std::mem::take(skip);
                if OLD_ROUTE_FLAGS.contains(&arg.to_str().unwrap_or("")) {
                    *skip = true;
                    return Some(None);
                }
                Some((!drop).then(|| arg.clone()))
            })
            .flatten(),
        EXECUTE_FLAGS,
        None,
    );
    let options = match parsed {
        Ok(options) => options,
        // The PreviewStore route parses its own command line (and refuses it).
        Err(Error::Usage) if !explicit => {
            let raw = read_frame(stdin, control)?;
            let mut facets = Vec::new();
            let mut window = false;
            let _ = Plan::read_ordinary_routed(
                &raw[..],
                args.iter().any(|a| a == "--postgres"),
                |plan| {
                    facets = legacy_facets(plan, false);
                    window = old_command_form(plan);
                    facets.is_empty() && !window
                },
            );
            return if facets.is_empty() && !window {
                Err(Error::Usage)
            } else {
                Ok(Outcome::Legacy(raw))
            };
        }
        Err(error) => return Err(error),
    };
    let postgres = options.postgres;
    let raw = read_frame(stdin, control)?;
    let mut facets = Vec::new();
    let mut partitioned = false;
    let mut window = false;
    let routed = Plan::read_ordinary_routed(&raw[..], postgres, |plan| {
        facets = legacy_facets(plan, postgres);
        partitioned = plan.partitions.is_some();
        window = old_command_form(plan);
        facets.is_empty() && !window
    });
    // Partitions run only on the execution engine: the PreviewStore route would
    // ignore the facet and run the tasks unpartitioned.
    if partitioned && !facets.is_empty() {
        return Err(Error::Engine(format!(
            "ENGINE_ROUTE_UNAVAILABLE: a plan with partitioned assets cannot also use {}; \
             remove that option, or move the partitioned assets to another flow",
            facets
                .iter()
                .map(|facet| facet.name)
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    let old_bounds = options.slots.is_none_or(|slots| (1..=2).contains(&slots))
        && options
            .stop_after_attempts
            .is_none_or(|attempts| attempts == 1);
    // A monthly window plan is the old `rflow mapped run-window` form: the
    // PreviewStore route checks its own bindings and refuses a mismatched one.
    if window {
        return if !explicit && old_bounds {
            Ok(Outcome::Legacy(raw))
        } else {
            Err(Error::Engine(MONTHLY_WINDOW_REFUSED.to_owned()))
        };
    }
    if old_route_only && routed.is_ok() {
        return if !explicit && old_bounds {
            Ok(Outcome::Legacy(raw))
        } else {
            Err(Error::Usage)
        };
    }
    if !facets.is_empty() {
        if !explicit && old_bounds {
            return Ok(Outcome::Legacy(raw));
        }
        return Err(Error::Engine(format!(
            "ENGINE_ROUTE_UNAVAILABLE: the execution engine does not run this plan because of {}; \
             --slots, --run, more than 2 workers and --max-attempts above 1 apply only to \
             execution-engine plans",
            facets
                .iter()
                .map(|facet| facet.name)
                .collect::<Vec<_>>()
                .join(", ")
        )));
    }
    let (plan, _) = routed?;
    // Refused before anything is written or any endpoint is configured: a
    // codec the trust policy forbids, and a configured store this command
    // cannot use.
    refuse_untrusted(&plan, options.storage.trusted)?;
    let target = Target::from_backend(options.sqlite, postgres)?;
    // A store the PreviewStore route wrote (for example by a first run pinned to a
    // provisioned deployment) is that route's to continue or refuse, with
    // its own rows; the engine never converts it, and nothing is opened here.
    if !explicit && old_bounds && old_route_store(&target)? {
        return Ok(Outcome::Legacy(raw));
    }
    let python = options.python.as_deref().ok_or(Error::Usage)?;
    let artifacts = options.storage.stores()?;
    // The wire declarations must be exactly the source's, as on every route.
    // Unit tests send synthetic frames with no importable SDK; the installed
    // ordinary_repair lane checks this refusal on the wheel.
    if cfg!(not(test)) {
        super::child::verify_declarations(python, &plan)?;
    }
    if selection.dry_run {
        if options.new_run {
            return Err(Error::Usage);
        }
        let lowered = lower(&plan, options.run.as_deref())?;
        let request =
            partitions::with_selection(lowered.request, plan.partitions.as_ref(), &selection)?;
        let slices = dry_run(&target, &lowered.plan, &request)?;
        return Ok(Outcome::Reply(
            partitions::dry_run_json(&lowered.plan, &request, &slices),
            0,
        ));
    }
    let slots = options.slots.unwrap_or(1);
    if slots > 0 && linked.is_none() {
        return Err(Error::Engine(
            "ENGINE_NOT_LINKED: this build does not include the execution engine's worker loop; \
             submit with --slots 0, or run without --slots and --run"
                .to_owned(),
        ));
    }
    // A resume of a settled or blocked run, or a replayed submission of one,
    // has no work: it reports without registering a worker, so it leaves
    // the deployment unchanged.
    let (run, started) = match mode {
        JobMode::Execute => {
            if options.new_run && options.run.is_some() {
                return Err(Error::Usage);
            }
            let mut lowered = lower(&plan, options.run.as_deref())?;
            lowered.request =
                partitions::with_selection(lowered.request, plan.partitions.as_ref(), &selection)?;
            let context = lowered
                .request
                .context
                .clone()
                .filter(|_| !selection.is_empty());
            // Refuse an invalid plan, or an `--asset` selection it cannot
            // meet, before a new deployment is created.
            let mut found = flow_engine::plan::validate(
                &lowered.plan,
                &lowered.request,
                &flow_engine::Limits::default(),
            );
            if found.is_empty()
                && let Ok(Some(select)) = lowered.request.selected()
                && let Err(more) = flow_engine::link::select(&lowered.plan, &select)
            {
                found = more;
            }
            if !found.is_empty() {
                return Err(engine_error(flow_engine::Error::Invalid(found)));
            }
            let revision = lowered.plan.revision();
            with_engine!(&target, true, |engine| {
                // A plain run continues the one unfinished run of this plan
                // revision, or admits the next one under a key every
                // concurrent plain run of the same state also chooses.
                let sealed = match (&options.run, options.new_run) {
                    (None, false) => match choose_run_of(engine, &revision, context.as_deref())? {
                        Choice::Continue(row) => {
                            lowered.request.run = Some(row.run.clone());
                            row.sealed.then_some(row.run)
                        }
                        Choice::Start(key) => {
                            lowered.request.run = Some(key);
                            None
                        }
                    },
                    _ => None,
                };
                match sealed {
                    Some(run) => (run, false),
                    // An unsealed run's submission is continued by the same
                    // idempotent call that admits a new one.
                    None => {
                        let submitted = engine
                            .submit(&lowered.plan, &lowered.request)
                            .map_err(engine_error)?;
                        (submitted.run, !submitted.replayed)
                    }
                }
            })?
        }
        JobMode::Resume => {
            let run = match options.run.clone() {
                Some(run) => run,
                // The old form: the one unfinished run of this plan revision.
                None => {
                    let revision = lower(&plan, None)?.plan.revision();
                    with_reader!(&target, |engine| select_run(engine, Some(&revision))?)?
                }
            };
            let mut lowered = lower(&plan, Some(&run))?;
            // Read-only: a refused resume leaves the store's files unchanged.
            let (stored, earlier) = with_reader!(&target, |engine| (
                engine.run_page(&run, None, 1).map_err(engine_error)?.run,
                run_plan(engine, &run)?
            ))?;
            // A linked run keeps its parent's definitions for tasks whose
            // code did not change; the same source resumes it.
            if let Some(earlier) = &earlier {
                keep_definitions(&mut lowered, earlier, None);
            }
            match stored {
                Some(row) if row.revision == lowered.plan.revision() => {}
                Some(_) => {
                    return Err(Error::Engine(format!(
                        "ENGINE_RESUME_MISMATCH: run {run} retains another plan revision; \
                         resume it with its exact plan, or submit a new run"
                    )));
                }
                None => {
                    return Err(Error::Engine(format!(
                        "ENGINE_RUN_NOT_FOUND: no run {run} in this deployment; nothing was written"
                    )));
                }
            }
            (run, false)
        }
    };
    let settled = !with_reader!(&target, |engine| {
        let json = report_with(engine, &run)?.json;
        // Ready work blocked only by input bytes recorded unavailable is
        // resumed: the worker verifies them again first.
        json["state"] == "active"
            || json["state"] == "cancelling"
            || json["counts"].get("ready").is_some()
    })?;
    if let (Some(executor), true, false) = (linked, slots > 0, settled) {
        executor
            .run(&Job {
                target: &target,
                run: &run,
                python,
                slots,
                stop_after_attempts: options.stop_after_attempts,
                mode,
                artifacts,
                trusted: options.storage.trusted,
                lease_ms: lease_ms(&plan),
                stop: control.then(caller_watch),
            })
            .map_err(|message| Error::Engine(format!("ENGINE_EXECUTION: {message}")))?;
    }
    let mut report = report(&target, &run)?;
    let code = u8::from(slots > 0 && !report.all_succeeded);
    // What this command did with the run: admitted it, drove existing work,
    // or found nothing it could move. [`command`] removes it from the
    // written report and notes it on stderr.
    report.json["action"] = if started {
        "started"
    } else if settled || slots == 0 {
        "none"
    } else {
        "continued"
    }
    .into();
    Ok(Outcome::Reply(report.json, code))
}

/// The port slices a run of `plan` with `request` would have, writing
/// nothing. A deployment that does not exist yet has no registered
/// domains: the slices are those a first direct run would pin.
pub(crate) fn dry_run(
    target: &Target,
    plan: &PlanSpec,
    request: &flow_engine::RunRequest,
) -> Result<BTreeMap<String, flow_engine::partition::TaskSlices>> {
    if let Target::Sqlite(path) = target
        && !path.exists()
    {
        let store = flow_store_api::memory::MemoryStore::initialize(NAMESPACE);
        let mut engine = Engine::open(store).map_err(engine_error)?;
        return engine.plan_slices(plan, request).map_err(engine_error);
    }
    with_reader!(target, |engine| engine
        .plan_slices(plan, request)
        .map_err(engine_error)?)
}

fn run_json(row: &RunRow) -> Value {
    json!({
        "run": row.run,
        "revision": row.revision,
        "created_at_ms": row.created_at_ms,
        "task_count": row.tasks,
        "sealed": row.sealed,
        "cancel_requested": row.cancel_requested_at_ms.is_some(),
        "context": context_json(row),
    })
}

/// Why a run started: its stored context document (`automation`, `kind`,
/// `key`, `params` and the rest), or `null` for a run without one. The
/// engine validated it as a canonical JSON object when it stored it.
fn context_json(row: &RunRow) -> Value {
    row.context
        .as_deref()
        .and_then(|context| serde_json::from_str(context).ok())
        .unwrap_or(Value::Null)
}

pub struct Report {
    pub json: Value,
    pub all_succeeded: bool,
}

/// The run's whole state, page by page, with each success's inline value.
pub fn report(target: &Target, run: &str) -> Result<Report> {
    with_reader!(target, |engine| report_with(engine, run))?
}

pub fn report_with<S: Store>(engine: &mut Engine<S>, run: &str) -> Result<Report> {
    let mut row = None;
    let mut tasks = serde_json::Map::new();
    let mut counts: BTreeMap<&'static str, u64> = BTreeMap::new();
    // `counts` without failed hooks, which decide neither the run's state
    // nor the command's exit status.
    let mut outcome_counts: BTreeMap<&'static str, u64> = BTreeMap::new();
    let mut after: Option<String> = None;
    let mut all_succeeded = true;
    let unavailable = unavailable_inputs(engine, run)?;
    // Tasks a claim leaves waiting for a named limit, with its holders.
    let limit_waits: BTreeMap<String, Value> = engine
        .limit_waits(run)
        .map_err(engine_error)?
        .iter()
        .filter_map(|wait| {
            Some((
                wait.task.clone(),
                super::deployment::limits::waiting_on(&wait.wait)?,
            ))
        })
        .collect();
    let mut ready_blocked = 0;
    let mut json_codecs = JsonCodecs::default();
    loop {
        // Each page with the throttle waits of its tasks (how often, and
        // the latest), from the page's own snapshot: a task in
        // `retry_wait` after a `Throttled` always has its wait.
        let (page, throttles) = engine
            .run_page_throttles(run, after.as_deref(), MAX_DISCOVERY_PAGE)
            .map_err(engine_error)?;
        let throttles: BTreeMap<String, flow_store_api::limits::TaskThrottles> = throttles
            .into_iter()
            .map(|found| (found.last.task.clone(), found))
            .collect();
        let Some(found) = page.run else {
            if let Some(report) = tombstone_report(engine, run)? {
                return Ok(report);
            }
            return Err(Error::Engine(format!(
                "ENGINE_RUN_NOT_FOUND: no run {run} in this deployment"
            )));
        };
        row = row.or(Some(found));
        let full = page.tasks.len() == MAX_DISCOVERY_PAGE as usize;
        for (invocation, attempt) in &page.tasks {
            *counts.entry(invocation.state.as_str()).or_default() += 1;
            let hook = invocation.trigger_rule.is_hook();
            if !(hook && invocation.state == InvocationState::Failed) {
                *outcome_counts.entry(invocation.state.as_str()).or_default() += 1;
            }
            // A task the run's selection leaves out is not an incomplete
            // part of the run (`rflow run --asset`, `rflow materialize`),
            // and a hook that failed or did not apply is its own history.
            all_succeeded &= invocation.state == InvocationState::Succeeded
                || (invocation.state == InvocationState::Skipped
                    && invocation.failure.as_deref() == Some(flow_engine::link::NOT_SELECTED))
                || (hook
                    && matches!(
                        invocation.state,
                        InvocationState::Failed | InvocationState::Skipped
                    ));
            let mut task = task_json(engine, invocation, attempt.as_ref(), &mut json_codecs)?;
            if invocation.state == InvocationState::Ready
                && let Some(inputs) = unavailable.get(&invocation.id.task)
            {
                task["input_unavailable"] = inputs.clone().into();
                ready_blocked += 1;
            }
            if let Some(waiting_on) = limit_waits.get(&invocation.id.task) {
                task["waiting_on"] = waiting_on.clone();
            }
            if let Some(found) = throttles.get(&invocation.id.task) {
                task["throttles_used"] = found.used.into();
                task["throttled"] = json!({
                    "attempt": found.last.epoch,
                    "at_ms": found.last.at_ms,
                    "retry_after_ms": found.last.retry_after_ms,
                    "wake_at_ms": found.last.wake_at_ms,
                });
            }
            tasks.insert(invocation.id.task.clone(), task);
        }
        match page.tasks.last() {
            Some((last, _)) if full => after = Some(last.id.task.clone()),
            _ => break,
        }
    }
    // Read after the rows: a tombstone is never removed, and none existed
    // while the pages were read unless it exists now. A run being removed
    // answers from its tombstone, never from what is left of its rows.
    if let Some(report) = tombstone_report(engine, run)? {
        return Ok(report);
    }
    let row = row.expect("a found run");
    let mut json = run_json(&row);
    json["version"] = 1.into();
    json["route"] = "engine".into();
    // Ready work that only waits for input bytes to be put back is
    // blocked like work behind a hold: no worker moves it on.
    json["state"] = run_state(
        &outcome_counts,
        ready_blocked,
        row.cancel_requested_at_ms.is_some(),
    )
    .into();
    json["counts"] = serde_json::to_value(&counts).map_err(|_| Error::Output)?;
    json["tasks"] = Value::Object(tasks);
    // Each sealed expansion: the producer, the leaf it expanded and the
    // child task of every key. Absent while nothing is sealed.
    let expansions = engine.expansions(run).map_err(engine_error)?;
    if !expansions.is_empty() {
        let mut keyed = serde_json::Map::new();
        for expansion in expansions {
            let children =
                flow_engine::expansion::parse_manifest(&expansion.manifest).ok_or(Error::Output)?;
            keyed.insert(
                expansion.producer,
                json!({
                    "template": expansion.template,
                    "sealed_at_ms": expansion.sealed_at_ms,
                    "children": children,
                }),
            );
        }
        json["keyed_children"] = Value::Object(keyed);
    }
    // Structural columns of the stored revision: what `inspect` shows of each
    // asset's roles, read from the store with no process running.
    if let Some(assets) = engine
        .plan_document(&row.revision)
        .map_err(engine_error)?
        .and_then(|document| PlanSpec::parse(&document))
        .and_then(|plan| structure_json(&plan.structure))
    {
        json["assets"] = assets;
    }
    Ok(Report {
        json,
        all_succeeded: all_succeeded && row.sealed,
    })
}

/// What `inspect` answers for a run with a retention tombstone: the
/// tombstone's summary, with no tasks, and when the tombstone names a
/// history batch, the run's manifest from that batch's one file in the
/// history destination (`archive`; its `error` when it cannot be read).
fn tombstone_report<S: Store>(engine: &mut Engine<S>, run: &str) -> Result<Option<Report>> {
    let Some(tombstone) = engine.tombstone(run).map_err(engine_error)? else {
        return Ok(None);
    };
    let archive = match &tombstone.archive_batch {
        None => Value::Null,
        Some(batch) => {
            let (export, pin) = engine.history_archive(batch).map_err(engine_error)?;
            match (export, pin) {
                (Some(export), Some(pin)) => {
                    match super::destination::open(&export.location)
                        .map_err(|_| super::history_export::UNREACHABLE)
                        .and_then(|archive| {
                            super::history_export::archived_run(&archive, batch, &pin, run)
                        }) {
                        Ok(found) => {
                            let mut found = found;
                            found["batch"] = json!(batch);
                            found["destination"] = json!(export.destination);
                            found
                        }
                        Err(error) => json!({"batch": batch, "error": error.0}),
                    }
                }
                (None, _) => json!({"batch": batch, "error": "HISTORY_DESTINATION_UNAVAILABLE"}),
                (_, None) => json!({"batch": batch, "error": "HISTORY_BATCH_UNAVAILABLE"}),
            }
        }
    };
    Ok(Some(Report {
        json: json!({
            "version": 1,
            "route": "engine",
            "run": tombstone.run,
            "revision": tombstone.revision,
            "created_at_ms": tombstone.created_at_ms,
            "task_count": tombstone.tasks,
            "state": match tombstone.state {
                flow_store_api::TombstoneState::Expiring => "expiring",
                flow_store_api::TombstoneState::Removed => "removed",
            },
            "outcome": tombstone.outcome.as_str(),
            "tombstone": flow_engine::retention::tombstone_json(&tombstone),
            "archive": archive,
        }),
        all_succeeded: false,
    }))
}

/// The open input-unavailability records (guard 8) that consumers of `run`
/// reported, by consumer task: which committed output's bytes were found
/// missing or corrupt. Such a consumer stays `ready` and is not dispatched
/// until the bytes are back and a resume verified them.
fn unavailable_inputs<S: Store>(
    engine: &mut Engine<S>,
    run: &str,
) -> Result<BTreeMap<String, Vec<Value>>> {
    let mut by_task: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    let mut after: Option<(String, String)> = None;
    loop {
        let page = engine
            .unavailable_inputs(after.as_ref(), MAX_DISCOVERY_PAGE)
            .map_err(engine_error)?;
        for record in page.iter().filter(|record| record.run == run) {
            by_task.entry(record.task.clone()).or_default().push(json!({
                "commit": record.commit,
                "slot": record.slot,
                "fault": record.fault.as_str(),
            }));
        }
        match page.last() {
            Some(last) if page.len() == MAX_DISCOVERY_PAGE as usize => {
                after = Some((last.commit.clone(), last.slot.clone()));
            }
            _ => return Ok(by_task),
        }
    }
}

/// A run's state now, as `inspect` names it, from its summary (and, while
/// it has ready tasks, its open `input_unavailable` records); a removed
/// run's tombstone outcome. `None`: no such run.
pub(super) fn current_run_state<S: Store>(
    engine: &mut Engine<S>,
    run: &str,
) -> Result<Option<&'static str>> {
    let Some(summary) = engine.run_summary(run).map_err(engine_error)? else {
        return Ok(engine
            .tombstone(run)
            .map_err(engine_error)?
            .map(|tombstone| tombstone.outcome.as_str()));
    };
    if !summary.run.sealed {
        return Ok(Some(RunState::Active.as_str()));
    }
    // A failed hook is not the run's failure.
    let mut counts: BTreeMap<&'static str, u64> = BTreeMap::new();
    for (state, count) in &summary.outcome_states() {
        *counts.entry(state.as_str()).or_default() += u64::try_from(*count).unwrap_or(0);
    }
    let ready_blocked = if counts.contains_key(InvocationState::Ready.as_str()) {
        u64::try_from(unavailable_inputs(engine, run)?.len()).unwrap_or(u64::MAX)
    } else {
        0
    };
    Ok(Some(run_state(
        &counts,
        ready_blocked,
        summary.run.cancel_requested_at_ms.is_some(),
    )))
}

/// [`RunState::of`] over a run's invocation counts by state, where
/// `ready_blocked` ready tasks wait for an input's bytes.
fn run_state(
    counts: &BTreeMap<&'static str, u64>,
    ready_blocked: u64,
    cancel_requested: bool,
) -> &'static str {
    let ready = counts.get("ready").copied().unwrap_or(0);
    RunState::of(
        |state| counts.contains_key(state.as_str()),
        ready > 0 && ready == ready_blocked,
        cancel_requested,
    )
    .as_str()
}

/// `runs list` on one deployment: a page of runs, each naming its flow (or
/// null) and its state, and the key to continue after.
fn list_runs<S: Store>(engine: &mut Engine<S>, options: &Options) -> Result<Value> {
    let limit = options.limit.unwrap_or(MAX_DISCOVERY_PAGE);
    let rows = engine
        .list_runs(&flow_engine::RunListing {
            flow: options.flow.as_deref(),
            state: options.state,
            newest: options.newest,
            after: options.after.as_deref(),
            limit,
        })
        .map_err(|error| match (error, options.after.as_deref()) {
            (flow_engine::Error::Rejected(Rejection::Invalid), Some(after)) if options.newest => {
                Error::Engine(format!(
                    "ENGINE_RUN_NOT_FOUND: --after {after} names no run of this deployment; \
                     a newest-first page continues after a run a previous page listed"
                ))
            }
            (error, _) => engine_error(error),
        })?;
    let next = (rows.len() == limit as usize)
        .then(|| rows.last().map(|row| row.run.run.clone()))
        .flatten();
    Ok(json!({
        "version": 1,
        "route": "engine",
        // Each entry names the flow it was submitted as (or null) and its state.
        "runs": rows
            .iter()
            .map(|listed| {
                let mut json = run_json(&listed.run);
                json["flow"] = listed.run.flow.clone().into();
                json["state"] = listed.state.as_str().into();
                json
            })
            .collect::<Vec<_>>(),
        "next": next,
    }))
}

/// `runs list` on a profile's deployment.
struct ListRuns<'a>(&'a Options);

impl super::deployment::EngineJob for ListRuns<'_> {
    type Output = Value;

    fn run<S: Store>(self, engine: &mut Engine<S>) -> Result<Value> {
        list_runs(engine, self.0)
    }
}

/// A run command on a profile's deployment (`--target T`, `--backend NAME`
/// or `--profile FILE`); a command without `--run` addresses the
/// deployment's one run.
enum OnRun<'a> {
    /// The run's key, when the deployment holds one run.
    Only,
    /// `inspect [--run RUN]`: the run report.
    Inspect(Option<&'a str>),
    /// `explain --run RUN --task T [--worker W]`.
    Explain {
        run: &'a str,
        task: &'a str,
        worker: Option<&'a str>,
    },
    /// `cancel [TASK] [--run RUN]` and `cancel-run`.
    Cancel {
        run: Option<&'a str>,
        task: Option<&'a str>,
    },
}

impl super::deployment::EngineJob for OnRun<'_> {
    type Output = Value;

    fn run<S: Store>(self, engine: &mut Engine<S>) -> Result<Value> {
        let only = |engine: &mut Engine<S>, run: Option<&str>| match run {
            Some(run) => Ok(run.to_owned()),
            None => select_run(engine, None),
        };
        match self {
            Self::Only => only(engine, None).map(Value::from),
            Self::Inspect(run) => {
                let run = only(engine, run)?;
                Ok(report_with(engine, &run)?.json)
            }
            Self::Explain { run, task, worker } => explain(engine, run, task, worker),
            Self::Cancel { run, task } => {
                let run = only(engine, run)?;
                cancel(engine, &run, task)
            }
        }
    }
}

/// `inspect-materialization ASSET` on a profile's deployment.
struct Materialization<'a>(&'a str);

impl super::deployment::EngineJob for Materialization<'_> {
    type Output = Value;

    fn run<S: Store>(self, engine: &mut Engine<S>) -> Result<Value> {
        materialization_json(engine, self.0)
    }
}

/// `inspect-materialization ASSET` on an execution deployment: the asset's
/// newest materialization, the run and task that recorded it, its check
/// verdicts and, for a small plain value, the value itself.
fn materialization_json<S: Store>(engine: &mut Engine<S>, asset: &str) -> Result<Value> {
    if !flow_engine::structure::valid_asset_key(asset) {
        return Err(Error::Engine(format!(
            "ENGINE_ASSET_INVALID: {asset:?} is not an asset key; name one as `namespace:name`"
        )));
    }
    let found = engine.latest_materialization(asset).map_err(engine_error)?;
    let Some((row, checks)) = found else {
        return Ok(
            json!({"version": 1, "route": "engine", "asset": asset, "materialization": null}),
        );
    };
    let mut materialization = json!({
        "run": row.run,
        "task": row.task,
        "commit": row.commit,
        "partition": row.partition,
        "slot": row.slot,
        "size": row.size,
        "digest": row.digest,
        "accepted_at_ms": row.accepted_at_ms,
        "checks": checks.iter().map(|check| (check.check.clone(), json!({
            "verdict": check.verdict.as_str(),
            "severity": check.severity.as_str(),
        }))).collect::<serde_json::Map<_, _>>(),
    });
    let default = default_codec_contract();
    if let Some(output) = engine
        .outputs(&row.commit)
        .map_err(engine_error)?
        .into_iter()
        .find(|output| output.slot == row.slot)
        && output.codec_contract == default
        && output.representation == flow_store_api::Representation::Inline
        && output.bytes.first() != Some(&0)
        && let Ok(value) = serde_json::from_slice::<Value>(&output.bytes)
        && !tagged(&value)
    {
        materialization["value"] = value;
    }
    Ok(json!({"version": 1, "route": "engine", "asset": asset, "materialization": materialization}))
}

/// The codec contracts of each plan revision whose descriptor is the plain
/// built-in JSON codec (`output_codec="json"`): their bytes are JSON text.
#[derive(Default)]
struct JsonCodecs(BTreeMap<String, std::collections::BTreeSet<String>>);

impl JsonCodecs {
    fn contains<S: Store>(
        &mut self,
        engine: &mut Engine<S>,
        revision: &str,
        contract: &str,
    ) -> Result<bool> {
        if !self.0.contains_key(revision) {
            let plain = engine
                .plan_document(revision)
                .map_err(engine_error)?
                .and_then(|document| PlanSpec::parse(&document))
                .map(|plan| {
                    plan.codecs
                        .into_iter()
                        .filter(|(_, text)| {
                            serde_json::from_str::<Value>(text)
                                .is_ok_and(|descriptor| descriptor["id"] == "json")
                        })
                        .map(|(contract, _)| contract)
                        .collect()
                })
                .unwrap_or_default();
            self.0.insert(revision.to_owned(), plain);
        }
        Ok(self.0[revision].contains(contract))
    }
}

/// The asset materializations and check verdicts an accepted success
/// recorded, by asset key; `None` when it recorded none.
/// The report entry of one asset, or of one slice of a partitioned asset.
fn asset_entry<'a>(
    assets: &'a mut serde_json::Map<String, Value>,
    asset: &str,
    partition: Option<&str>,
) -> &'a mut Value {
    let entry = assets
        .entry(asset.to_owned())
        .or_insert_with(|| json!({"checks": {}}));
    let Some(key) = partition else {
        return entry;
    };
    if entry.get("partitions").is_none() {
        entry["partitions"] = json!({});
    }
    let slices = &mut entry["partitions"];
    if slices.get(key).is_none() {
        slices[key] = json!({"checks": {}});
    }
    &mut slices[key]
}

fn materializations_json<S: Store>(engine: &mut Engine<S>, commit: &str) -> Result<Option<Value>> {
    let (materializations, checks) = engine.asset_records(commit).map_err(engine_error)?;
    if materializations.is_empty() && checks.is_empty() {
        return Ok(None);
    }
    // An unpartitioned asset is one entry; a partitioned one lists each
    // slice the commit recorded under "partitions", by key, with its
    // coverage (`value` or `empty`) and per-slice checks.
    let mut assets = serde_json::Map::new();
    for row in &materializations {
        let entry = asset_entry(&mut assets, &row.asset, row.partition.as_deref());
        entry["partition"] = json!(row.partition);
        entry["coverage"] = json!(row.coverage.as_str());
        entry["accepted_at_ms"] = json!(row.accepted_at_ms);
        // An empty slice stores no value.
        if row.coverage == flow_store_api::partitions::Coverage::Value {
            entry["slot"] = json!(row.slot);
            entry["size"] = json!(row.size);
            entry["digest"] = json!(row.digest);
        }
    }
    for check in &checks {
        let entry = asset_entry(&mut assets, &check.asset, check.partition.as_deref());
        entry["checks"][&check.check] = json!({
            "verdict": check.verdict.as_str(),
            "severity": check.severity.as_str(),
        });
    }
    Ok(Some(Value::Object(assets)))
}

fn task_json<S: Store>(
    engine: &mut Engine<S>,
    invocation: &InvocationRow,
    attempt: Option<&AttemptRow>,
    json_codecs: &mut JsonCodecs,
) -> Result<Value> {
    let mut task = json!({
        "state": invocation.state.as_str(),
        "attempts": invocation.epoch,
        "retries_used": invocation.retries_used,
        "trigger_rule": invocation.trigger_rule.as_str(),
    });
    if let Some(failure) = &invocation.failure {
        task["failure"] = failure.clone().into();
    }
    if invocation.cancel_requested {
        task["cancel_requested"] = true.into();
    }
    // The plan's `budgets.task_ms`, as persisted with the invocation.
    if let Some(timeout) = invocation.attempt_timeout_ms {
        task["attempt_timeout_ms"] = timeout.into();
    }
    // The persisted time a scheduled retry, or a deferral's continuation
    // (its wake), becomes claimable. Never the checkpoint bytes.
    if matches!(
        invocation.state,
        InvocationState::RetryWait | InvocationState::Deferred
    ) {
        task["eligible_at_ms"] = invocation.not_before_ms.into();
    }
    // A linked run's bound success has no attempt of its own.
    let bound = match attempt {
        None if invocation.state == InvocationState::Succeeded => {
            rerun::bound_commit(engine, invocation)?
        }
        _ => None,
    };
    if let Some(class) = attempt.and_then(|attempt| attempt.failure_class.as_ref()) {
        task["failure_class"] = class.clone().into();
    }
    // The current attempt's retained, redacted failure message.
    if invocation.state != InvocationState::Succeeded
        && let Some(attempt) = attempt
        && let Ok(report) = serde_json::from_slice::<Value>(&attempt.report)
        && let Some(message) = report.get("failure_message").and_then(Value::as_str)
    {
        task["failure_message"] = message.into();
    }
    // What the latest attempt's body spent itself of the limits it paced
    // its calls by (`rflow.local.limit`), and how long it waited for them.
    if let Some(attempt) = attempt
        && let Ok(report) = serde_json::from_slice::<Value>(&attempt.report)
        && let Some(spent) = report.get("limits").and_then(Value::as_array)
    {
        let limits: serde_json::Map<String, Value> = spent
            .iter()
            .filter_map(|spent| {
                Some((
                    spent.get("limit")?.as_str()?.to_owned(),
                    json!({
                        "units": spent.get("units")?.as_i64()?,
                        "waited_ms": spent.get("waited_ms")?.as_i64()?,
                    }),
                ))
            })
            .collect();
        if !limits.is_empty() {
            task["limits"] = limits.into();
        }
    }
    if invocation.state == InvocationState::Succeeded
        && let Some(commit) = attempt
            .and_then(|attempt| attempt.commit.as_ref())
            .or(bound.as_ref())
    {
        let outputs = engine.outputs(commit).map_err(engine_error)?;
        // A plain value of the default registry, or a value of the built-in
        // JSON codec, inline, is shown as itself; every slot's metadata is
        // shown as stored (passive: no codec runs).
        let default = default_codec_contract();
        if let Some(output) = outputs.iter().find(|output| {
            output.slot == RETURN_SLOT
                && output.representation == flow_store_api::Representation::Inline
        }) {
            let value = if output.codec_contract == default {
                (output.bytes.first() != Some(&0))
                    .then(|| serde_json::from_slice::<Value>(&output.bytes).ok())
                    .flatten()
                    .filter(|value| !tagged(value))
            } else if json_codecs.contains(
                engine,
                &invocation.id.revision,
                &output.codec_contract,
            )? {
                serde_json::from_slice::<Value>(&output.bytes).ok()
            } else {
                None
            };
            if let Some(value) = value {
                task["value"] = value;
            }
        }
        if let Some(assets) = materializations_json(engine, commit)? {
            task["materializations"] = assets;
        }
        task["outputs"] = outputs
            .iter()
            .map(|output| {
                let mut row = json!({
                    "codec_contract": output.codec_contract,
                    "representation": match output.representation {
                        flow_store_api::Representation::Inline => "inline",
                        flow_store_api::Representation::External => "external",
                    },
                    "size": output.size,
                    "digest": output.digest,
                });
                if let Some(store) = &output.store {
                    row["store"] = store.clone().into();
                }
                (output.slot.clone(), row)
            })
            .collect::<serde_json::Map<_, _>>()
            .into();
    }
    Ok(task)
}

/// Whether a default-registry JSON value holds a tagged (non-JSON) value.
fn tagged(value: &Value) -> bool {
    match value {
        Value::Array(items) => items.iter().any(tagged),
        Value::Object(map) => map.contains_key("$") || map.values().any(tagged),
        _ => false,
    }
}

fn invocation<S: Store>(engine: &mut Engine<S>, run: &str, task: &str) -> Result<InvocationId> {
    let row = engine
        .run_page(run, None, 1)
        .map_err(engine_error)?
        .run
        .ok_or_else(|| {
            Error::Engine(format!(
                "ENGINE_RUN_NOT_FOUND: no run {run} in this deployment"
            ))
        })?;
    Ok(InvocationId {
        run: run.to_owned(),
        revision: row.revision,
        task: task.to_owned(),
    })
}

/// `explain --run RUN --task TASK [--worker WORKER_INCARNATION]`: the claim
/// guards' own verdicts. Without a worker, guards 1, 5 and 6 (the worker,
/// its eligibility and its owned domain) are not evaluated, so the decisive
/// guard is the first that does not admit the task for any worker.
fn explain<S: Store>(
    engine: &mut Engine<S>,
    run: &str,
    task: &str,
    worker: Option<&str>,
) -> Result<Value> {
    let id = invocation(engine, run, task)?;
    let Some(explanation) = engine
        .explain(&id, worker.unwrap_or("-"))
        .map_err(engine_error)?
    else {
        return Err(Error::Engine(format!(
            "ENGINE_TASK_NOT_FOUND: run {run} has no task {task}"
        )));
    };
    let guards: Vec<Value> = explanation
        .guards
        .iter()
        .map(|(guard, verdict)| {
            let of_worker = guard.starts_with("1 ")
                || (["5 ", "6 "].iter().any(|n| guard.starts_with(n))
                    && *verdict
                        == flow_engine::Verdict::Refuse(flow_engine::Refusal::WorkerNotRegistered));
            if worker.is_none() && of_worker {
                json!({"guard": guard, "verdict": "not_evaluated", "detail": "no --worker given"})
            } else {
                json!({"guard": guard, "verdict": verdict_name(verdict), "detail": verdict_detail(verdict)})
            }
        })
        .collect();
    let decisive = guards
        .iter()
        .find(|guard| !matches!(guard["verdict"].as_str(), Some("admit" | "not_evaluated")))
        .cloned();
    let mut found = json!({
        "version": 1,
        "route": "engine",
        "run": run,
        "revision": id.revision,
        "task": task,
        "state": explanation.invocation.state.as_str(),
        "trigger_rule": explanation.invocation.trigger_rule.as_str(),
        "predecessors": explanation
            .predecessors
            .iter()
            .map(|(name, state)| json!({"task": name, "state": state.as_str()}))
            .collect::<Vec<_>>(),
        "guards": guards,
        "decisive": decisive,
        "partitions": explanation.partitions.as_ref().map(slices_json),
    });
    // Guard 7's full named limit, with who holds its slots.
    if let Some(waiting_on) = explanation
        .guards
        .iter()
        .find_map(|(_, verdict)| match verdict {
            flow_engine::Verdict::Wait(wait) => super::deployment::limits::waiting_on(wait),
            _ => None,
        })
    {
        found["waiting_on"] = waiting_on;
    }
    // Guard 9's evaluated gate tree, for a task that declares one.
    if let Some(gate) = explanation.gate {
        found["gate"] = gate.json;
    }
    if let Some(code) = explanation.hazard {
        found["hazard"] = json!({
            "code": code,
            "message": "this run waits for its flow's max-active-runs while an active run \
                of the flow waits on an order or a gate: a repair run queues behind it; \
                repair with `rflow rerun` (a linked rerun is not limited), cancel the \
                waiting run, or raise max-active-runs",
        });
    }
    Ok(found)
}

/// Most slices of one port `explain` lists; `count` and `states` cover all.
const EXPLAIN_SLICES: usize = 16;

/// A task's port slices, for `explain` and a `--dry-run`.
pub(crate) fn slices_json(slices: &flow_engine::partition::TaskSlices) -> Value {
    json!({
        "outputs": slices.outputs.values().map(port_slices).collect::<Vec<_>>(),
        "inputs": slices
            .inputs
            .iter()
            .map(|(parameter, port)| {
                let mut value = port_slices(port);
                value["parameter"] = json!(parameter);
                value
            })
            .collect::<Vec<_>>(),
    })
}

/// One port's slices at the run's pins, for `explain`.
fn port_slices(port: &flow_engine::partition::PortSlices) -> Value {
    json!({
        "asset": port.asset,
        "domain": port.domain,
        "mapping": port.mapping,
        "reported": port.reported,
        "count": port.slices.len(),
        "states": port
            .counts()
            .into_iter()
            .map(|(state, count)| (state.as_str().to_owned(), json!(count)))
            .collect::<serde_json::Map<_, _>>(),
        "slices": port
            .slices
            .iter()
            .take(EXPLAIN_SLICES)
            .map(|slice| json!({"key": slice.key, "state": slice.state.as_str()}))
            .collect::<Vec<_>>(),
        "more": port.slices.len() > EXPLAIN_SLICES,
    })
}

/// One guard verdict's detail as JSON with stable snake_case words: `{}`
/// for an admission, the wait (see [`wait_json`]), the refusal (`code` and
/// its fields) or `{"settlement": WORD}`.
pub(super) fn verdict_detail(verdict: &flow_engine::Verdict) -> Value {
    match verdict {
        flow_engine::Verdict::Admit => json!({}),
        flow_engine::Verdict::Wait(wait) => wait_json(wait),
        flow_engine::Verdict::Refuse(refusal) => {
            super::deployment::eligibility::refusal_json(refusal)
        }
        flow_engine::Verdict::Settle(settlement) => {
            json!({"settlement": settlement_name(*settlement)})
        }
    }
}

/// The word of a claim-time settlement.
pub(super) fn settlement_name(settlement: flow_engine::Settlement) -> &'static str {
    use flow_engine::Settlement;
    match settlement {
        Settlement::DeadlinePassed => "deadline_passed",
        Settlement::Skipped => "skipped",
        Settlement::UpstreamFailed => "upstream_failed",
        Settlement::GateSkipped => "gate_skipped",
        Settlement::GateFailed => "gate_failed",
        Settlement::InputMissing => "input_missing",
        Settlement::NothingPending => "nothing_pending",
    }
}

/// Why a claim waits, as JSON: `reason` (a stable word) and the wait's
/// fields. A named limit's wait is `limits::waiting_on`'s.
pub(super) fn wait_json(wait: &flow_engine::Wait) -> Value {
    use flow_engine::Wait;
    let scope = |scope: &flow_store_api::ScopeKey| json!({"kind": scope.kind.as_str(), "name": scope.name, "slice": scope.slice});
    match wait {
        Wait::RunNotSealed => json!({"reason": "run_not_sealed"}),
        Wait::RunCancelled => json!({"reason": "run_cancelled"}),
        Wait::CancelRequested => json!({"reason": "cancel_requested"}),
        Wait::State(state) => json!({"reason": "state", "state": state.as_str()}),
        Wait::NotBefore(at_ms) => json!({"reason": "not_before", "not_before_ms": at_ms}),
        Wait::Predecessors => json!({"reason": "predecessors"}),
        Wait::RunBudget { running, limit } => {
            json!({"reason": "run_budget", "running": running, "limit": limit})
        }
        Wait::RunLimit {
            flow,
            active,
            limit,
        } => json!({"reason": "run_limit", "flow": flow, "active": active, "limit": limit}),
        Wait::RunLimitBusy => json!({"reason": "run_limit_busy"}),
        Wait::LimitBusy => json!({"reason": "limit_busy"}),
        Wait::ScopeBusy => json!({"reason": "scope_busy"}),
        Wait::ConsumerHeld {
            consumer,
            run,
            task,
        } => json!({"reason": "consumer_held", "consumer": consumer, "run": run, "task": task}),
        Wait::ScopeReserved {
            scope: key,
            run,
            task,
            held,
        } => json!({
            "reason": "scope_reserved",
            "scope": scope(key),
            "run": run,
            "task": task,
            "held": held,
        }),
        Wait::OnceAdmitted {
            scope: key,
            run,
            task,
        } => json!({"reason": "once_admitted", "scope": scope(key), "run": run, "task": task}),
        Wait::InputUnavailable {
            predecessor,
            slot,
            commit,
            fault,
        } => json!({
            "reason": "input_unavailable",
            "predecessor": predecessor,
            "slot": slot,
            "commit": commit,
            "fault": fault.as_str(),
        }),
        Wait::Gate {
            subject,
            reason,
            held,
        } => json!({"reason": "gate", "subject": subject, "gate": reason, "held": held}),
        Wait::InputMissing {
            parameter,
            asset,
            keys,
            count,
        } => json!({
            "reason": "input_missing",
            "parameter": parameter,
            "asset": asset,
            "keys": keys,
            "count": count,
        }),
        Wait::Limit { .. } | Wait::LimitRate { .. } | Wait::LimitPaused { .. } => {
            super::deployment::limits::waiting_on(wait).unwrap_or_default()
        }
    }
}

fn verdict_name(verdict: &flow_engine::Verdict) -> &'static str {
    match verdict {
        flow_engine::Verdict::Admit => "admit",
        flow_engine::Verdict::Wait(_) => "wait",
        flow_engine::Verdict::Refuse(_) => "refuse",
        flow_engine::Verdict::Settle(_) => "settle",
    }
}

fn cancellation_name(outcome: &Cancellation) -> &'static str {
    match outcome {
        Cancellation::NotFound => "not_found",
        Cancellation::AlreadyAccepted => "already_accepted",
        Cancellation::CancelledBeforeDispatch => "cancelled_before_dispatch",
        Cancellation::HeldForRecovery => "held_for_recovery",
        Cancellation::ExclusionReleased => "exclusion_released",
    }
}

/// A control command that meets a busy store (a lock wait that timed out, a
/// deadlock victim, a lost session) is repeated: cancellation must make
/// progress while the run's own workers commit. `repeatable` also repeats a
/// commit whose answer was lost, for a command that decides it on repeat.
fn persistent<T>(
    repeatable: bool,
    mut command: impl FnMut() -> flow_engine::Result<T>,
) -> flow_engine::Result<T> {
    let mut delay = std::time::Duration::from_millis(10);
    let mut tries = 0;
    loop {
        match command() {
            Err(flow_engine::Error::Store(StoreError::Transient(_))) if tries < 100 => {}
            Err(flow_engine::Error::CommitUnknown) if repeatable && tries < 100 => {}
            other => return other,
        }
        tries += 1;
        std::thread::sleep(delay);
        delay = (delay * 2).min(std::time::Duration::from_millis(500));
    }
}

/// `cancel --run RUN [TASK]`: the durable intent and each task's resolution.
pub(super) fn cancel<S: Store>(
    engine: &mut Engine<S>,
    run: &str,
    task: Option<&str>,
) -> Result<Value> {
    let exists = persistent(false, || engine.run_page(run, None, 1))
        .map_err(engine_error)?
        .run
        .is_some();
    if !exists {
        return Ok(json!({"version": 1, "route": "engine", "run": run, "found": false}));
    }
    if let Some(task) = task {
        let id = invocation(engine, run, task)?;
        let outcome = persistent(false, || engine.cancel(&id)).map_err(engine_error)?;
        let mut reply = json!({
            "version": 1,
            "route": "engine",
            "run": run,
            "task": task,
            "found": outcome != Cancellation::NotFound,
            "outcome": cancellation_name(&outcome),
        });
        if outcome == Cancellation::HeldForRecovery {
            reply["next"] = held_after_cancel(run, 1).into();
        }
        return Ok(reply);
    }
    // Repeating a run cancellation finishes its sweep and reports the same
    // per-task results, so a lost commit answer is decided by repeating it.
    let cancellation = persistent(true, || engine.cancel_run(run)).map_err(engine_error)?;
    let summary = match cancellation.outcome() {
        RunCancellationOutcome::Cancelled => "cancelled",
        RunCancellationOutcome::Unresolved => "unresolved",
        RunCancellationOutcome::PartiallyCompleted => "partially_completed",
        RunCancellationOutcome::AlreadyCompleted => "already_completed",
    };
    let held = cancellation
        .tasks
        .values()
        .filter(|outcome| **outcome == Cancellation::HeldForRecovery)
        .count();
    let mut reply = json!({
        "version": 1,
        "route": "engine",
        "run": run,
        "found": true,
        "outcome": summary,
        "tasks": cancellation
            .tasks
            .iter()
            .map(|(task, outcome)| (task.clone(), Value::from(cancellation_name(outcome))))
            .collect::<serde_json::Map<_, _>>(),
    });
    if held > 0 {
        reply["next"] = held_after_cancel(run, held).into();
    }
    Ok(reply)
}

/// What to do about tasks a cancellation found dispatched: each is held,
/// because its body may have had effects, and the run stays active.
fn held_after_cancel(run: &str, held: usize) -> String {
    format!(
        "{held} dispatched task(s) of run {run} are held for recovery, not settled: their \
         bodies may already have had effects. The run stays blocked, and counts against its \
         flow's max-active-runs, until you record a decision for each hold with `rflow \
         recovery resolve` (see `rflow recovery list`); `--action abandon` settles a task \
         that should not run again"
    )
}

/// `flow-local plan route --json [--postgres] [--artifact-root X] [--object-store X]`:
/// where `run` would send this plan, and why.
pub fn route_command(args: impl Iterator<Item = OsString>, stdin: impl Read) -> Result<u8> {
    let options = parse_options(
        args,
        &["--postgres", "--artifact-root", "--object-store"],
        None,
    )?;
    let plan = Plan::parse(stdin)?;
    let facets = legacy_facets(&plan, options.postgres);
    write_response(&json!({
        "version": 1,
        "route": if facets.is_empty() && !old_command_form(&plan) { "engine" } else { "legacy" },
        "facets": facets,
        "executor_linked": executor().is_some(),
    }))?;
    Ok(0)
}

#[path = "engine_artifact.rs"]
pub(crate) mod artifact;
#[path = "engine_partitions.rs"]
pub(crate) mod partitions;
#[path = "engine_recovery.rs"]
mod recovery;
#[path = "engine_rerun.rs"]
mod rerun;

#[cfg(test)]
#[path = "engine_tests.rs"]
mod tests;
