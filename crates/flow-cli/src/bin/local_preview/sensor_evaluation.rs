//! Explicit owner-driven Linux sensor evaluation, without trigger delivery.

use super::{
    AttemptResult, Entry, Graph, Plan, Preparation, PreparedRoot, WireValue, child, execute,
    failed_outcome,
};
use crate::private_operator_config::{
    read_private_config, read_private_file, validate_private_database,
};
use crate::runner::mapped::operator::{ConditionExplanation, PREPARED_WORKSPACE_PROFILE};
use flow_model::{
    Error,
    identity::{blob_digest, is_event_id},
    native_task::{Completion, Invocation, OutcomeStatus, Receipt, Rejection, TaskCommands},
    native_trigger::TriggerCursor,
    profile,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        CommandError, MAX_CATALOG_SENSOR_TARGETS, MappedSensorTarget, SensorEvaluationOrigin,
        SensorTargetSlice, SqliteTaskStore,
    },
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const CONFIG: Error = Error("INVALID_SENSOR_CONFIG");
const BINDING: Error = Error("SENSOR_BINDING_MISMATCH");
const NATIVE: Error = Error("SENSOR_NATIVE_UNCONFIRMED");
const UNAVAILABLE: Error = Error("SENSOR_EVALUATOR_NOT_CLAIMABLE");
const PLAN_BYTES: u64 = 512 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u8,
    database: PathBuf,
    artifact_root: PathBuf,
    namespace: String,
    incarnation: String,
    trigger: String,
    occurrence: String,
    evaluator_plan: PathBuf,
    evaluator_task: String,
    source: PathBuf,
    target_plan: Option<PathBuf>,
    target_task: Option<String>,
    target_inputs: Option<PathBuf>,
    targets: Option<Vec<TargetConfig>>,
    mapped_condition: Option<PathBuf>,
    target_slice: Option<TargetSliceConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TargetSliceConfig {
    asset: String,
    partition: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TargetConfig {
    plan: PathBuf,
    task: String,
    inputs: PathBuf,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResetConfig {
    version: u8,
    database: PathBuf,
    namespace: String,
    incarnation: String,
    trigger: String,
    reset_id: String,
    expected_revision: i64,
    expected_cursor: Vec<u8>,
}

pub(crate) fn command(args: &[OsString]) -> Result<Value, Error> {
    match args {
        [mode, db, namespace] if mode == "initialize" => {
            initialize(Path::new(db), namespace.to_str().ok_or(CONFIG)?)
        }
        [mode, config, flag, python] if mode == "evaluate" && flag == "--python" => {
            evaluate(Path::new(config), Path::new(python))
        }
        [mode, config] if mode == "reset-cursor" => reset_cursor(Path::new(config)),
        _ => Err(CONFIG),
    }
}

fn reset_cursor(profile: &Path) -> Result<Value, Error> {
    let uid = rustix::process::geteuid().as_raw();
    let config: ResetConfig = read_private_config(profile, uid, 32 * 1024).map_err(|_| CONFIG)?;
    if config.version != 1 || !is_event_id("workspace", &config.namespace) {
        return Err(CONFIG);
    }
    validate_private_database(&config.database, uid).map_err(|_| CONFIG)?;
    let mut store = SqliteTaskStore::open(&config.database).map_err(|_| NATIVE)?;
    let deployment = store.deployment();
    if deployment.namespace != config.namespace || deployment.incarnation != config.incarnation {
        return Err(BINDING);
    }
    let cursor = store
        .reset_catalog_sensor_cursor(
            &config.trigger,
            &config.reset_id,
            &TriggerCursor {
                revision: config.expected_revision,
                value: config.expected_cursor,
            },
        )
        .map_err(native_error)?;
    Ok(json!({"revision":cursor.revision,"cursor":cursor.value}))
}

fn initialize(db: &Path, namespace: &str) -> Result<Value, Error> {
    if !is_event_id("workspace", namespace) {
        return Err(CONFIG);
    }
    let uid = rustix::process::geteuid().as_raw();
    flow_runtime::operator_recovery::unix_inbox::trusted_parents(db, uid).map_err(|_| CONFIG)?;
    let parent = fs::symlink_metadata(db.parent().ok_or(CONFIG)?).map_err(|_| CONFIG)?;
    if parent.uid() != uid || parent.mode() & 0o077 != 0 {
        return Err(CONFIG);
    }
    let store = SqliteTaskStore::initialize(db, namespace).map_err(native_error)?;
    Ok(
        json!({"namespace":store.deployment().namespace,"incarnation":store.deployment().incarnation}),
    )
}

fn evaluate(path: &Path, python: &Path) -> Result<Value, Error> {
    let uid = rustix::process::geteuid().as_raw();
    let config: Config = read_private_config(path, uid, 8192).map_err(|_| CONFIG)?;
    if !python.is_absolute() || !is_event_id("workspace", &config.namespace) {
        return Err(CONFIG);
    }
    let target_configs = match (
        config.version,
        config.target_plan,
        config.target_task,
        config.target_inputs,
        config.targets,
        config.mapped_condition.as_ref(),
        config.target_slice.as_ref(),
    ) {
        (1, Some(plan), Some(task), Some(inputs), None, None, None)
        | (3, Some(plan), Some(task), Some(inputs), None, Some(_), None)
        | (4, Some(plan), Some(task), Some(inputs), None, Some(_), Some(_)) => {
            vec![TargetConfig { plan, task, inputs }]
        }
        (2, None, None, None, Some(targets), None, None)
            if (2..=MAX_CATALOG_SENSOR_TARGETS).contains(&targets.len()) =>
        {
            targets
        }
        _ => return Err(CONFIG),
    };
    validate_private_database(&config.database, uid).map_err(|_| CONFIG)?;
    let read = |path: &Path, cap| read_private_file(path, uid, cap).map_err(|_| CONFIG);
    let evaluator =
        Plan::read(read(&config.evaluator_plan, PLAN_BYTES)?.as_slice()).map_err(|_| BINDING)?;
    let graph = Graph::new(&evaluator).map_err(|_| BINDING)?;
    let entry = graph
        .by_name
        .get(config.evaluator_task.as_str())
        .map(|index| &graph.entries[*index])
        .ok_or(BINDING)?;
    // One virtual upstream transports the poll bytes. The worker invokes
    // only the selected ordinary task; there is no native predecessor edge.
    if evaluator.artifacts
        || evaluator.repair_source.is_some()
        || evaluator.monthly_window.is_some()
        || evaluator.requested_asset.is_some()
        || evaluator.requested_assets.is_some()
        || evaluator.completed_empty
        || evaluator.empty_asset.is_some()
        || !evaluator.codec_origins.is_empty()
        || evaluator.has_objects()
        || evaluator.has_deadlines()
        || evaluator.has_all_done()
        || evaluator.tasks.len() != 2
        || evaluator.tasks.iter().any(|task| {
            task.retry.is_some()
                || task.loss_policy.is_some()
                || task.deferral.is_some()
                || task.subsettable
                || !task.assets.is_empty()
                || !task.after.is_empty()
        })
        || entry.task.inputs.len() != 1
        || entry.predecessors.len() != 1
    {
        return Err(BINDING);
    }
    let mut targets = Vec::with_capacity(target_configs.len());
    for target in target_configs {
        let target = PreparedRoot::parse_sensor(
            &read(&target.plan, PLAN_BYTES)?,
            &target.task,
            &read(&target.inputs, super::MAX_RETAINED_BYTES as u64)?,
        )
        .map_err(|_| BINDING)?;
        targets.push(target);
    }
    let cuts: Vec<_> = targets.iter().map(PreparedRoot::catalog_cut).collect();
    let source = read(&config.source, 2048)?;
    let source = std::str::from_utf8(&source).map_err(|_| CONFIG)?;
    let source_pin = blob_digest(source.as_bytes());
    let scope = config
        .target_slice
        .as_ref()
        .map(|scope| SensorTargetSlice::new(&scope.asset, &scope.partition))
        .transpose()
        .map_err(|_| CONFIG)?;

    let selection = config
        .mapped_condition
        .as_deref()
        .map(|path| -> Result<_, Error> {
            Ok((
                read_private_config::<ConditionExplanation>(path, uid, 4096).map_err(|_| CONFIG)?,
                profile::parse(PREPARED_WORKSPACE_PROFILE, true)?,
            ))
        })
        .transpose()?;
    // Use short readers at the two trust boundaries. Do not hold the
    // workspace reader's guard or consume its lifetime during user code or
    // the durable native commit: completion consumes the second reader and
    // closes it once its cut-pinned evidence is read.
    let open_mapped = || {
        selection
            .as_ref()
            .map(|(selection, profile)| -> Result<_, Error> {
                let [target] = cuts.as_slice() else {
                    return Err(CONFIG);
                };
                let target = scope.as_ref().map_or_else(
                    || MappedSensorTarget::from(*target),
                    |scope| MappedSensorTarget::from((*target, scope)),
                );
                Ok((selection.open(uid, profile)?, selection.query()?, target))
            })
            .transpose()
    };

    let mut store = SqliteTaskStore::open(&config.database).map_err(|_| NATIVE)?;
    let deployment = store.deployment().clone();
    if deployment.namespace != config.namespace || deployment.incarnation != config.incarnation {
        return Err(BINDING);
    }
    let (cursor, retained) = store
        .catalog_sensor_cursor(&config.trigger, &config.occurrence)
        .map_err(native_error)?;
    let origin = SensorEvaluationOrigin {
        deployment: &deployment,
        trigger: &config.trigger,
        occurrence: &config.occurrence,
        cursor: &cursor,
        source_input: &source_pin,
    };
    let task = &config.evaluator_task;
    let definition = &entry.invocation.definition;
    let (invocation, permitted) = if let Some((snapshot, query, target)) = open_mapped()? {
        origin
            .mapped_catalog_invocation(task, definition, &snapshot, query, target)
            .map_err(native_error)?
    } else {
        (
            origin
                .catalog_invocation(task, definition, &cuts)
                .map_err(native_error)?,
            None,
        )
    };
    let accept = |store: &mut SqliteTaskStore,
                  completion: &Completion,
                  bundle: &ResultBundle,
                  verified| {
        let (receipt, condition) = if let Some((snapshot, query, target)) = open_mapped()? {
            let (receipt, report) = store
                .complete_mapped_catalog_sensor(
                    &origin,
                    (snapshot, query, target),
                    &invocation,
                    completion,
                    bundle,
                    verified,
                )
                .map_err(native_error)?;
            (receipt, Some(report))
        } else {
            let receipt = store
                .complete_catalog_sensor(&origin, &cuts, &invocation, completion, bundle, verified)
                .map_err(native_error)?;
            (receipt, None)
        };
        accepted_report(store, &origin, &receipt, condition)
    };
    if let Some(receipt) = retained {
        let bundle = store
            .lookup_bundle(&receipt.completion.commit)
            .map_err(native_error)?
            .ok_or(NATIVE)?;
        return accept(&mut store, &receipt.completion, &bundle, None);
    }

    let mut packet = json!({
        "revision":cursor.revision,
        "cursor":cursor.value,
        "source":source,
    });
    let pins = cuts
        .iter()
        .map(|cut| cut.digest().ok_or(BINDING))
        .collect::<Result<Vec<_>, _>>()?;
    if let [pin] = pins.as_slice() {
        packet["catalog_cut"] = json!(pin);
    } else {
        packet["catalog_cuts"] = json!(pins);
    }
    if selection.is_some() {
        packet["mapped_request"] = match permitted {
            Some(request) => {
                let cut = request.catalog_cut().map_err(|_| NATIVE)?.ok_or(NATIVE)?;
                json!({"key":request.key,"catalog_cut":cut})
            }
            None => Value::Null,
        };
    }
    let packet = serde_json::to_vec(&packet).map_err(|_| CONFIG)?;
    let poll = WireValue::bytes(&packet).map_err(|_| CONFIG)?;
    child::verify_declarations(python, &evaluator).map_err(|_| BINDING)?;
    for target in &targets {
        target.verify_declarations(python).map_err(|_| BINDING)?;
    }
    let cas = LocalArtifacts::initialize(&config.artifact_root, &deployment.namespace)
        .map_err(|_| NATIVE)?;
    std::env::set_current_dir(config.database.parent().ok_or(CONFIG)?).map_err(|_| CONFIG)?;
    let (completion, bundle) = run(&mut store, entry, &invocation, python, &cas, poll)?;
    match bundle {
        Some(bundle) => accept(
            &mut store,
            &completion,
            &bundle,
            Some((&cas, Instant::now() + Duration::from_secs(5))),
        ),
        None => {
            let receipt = store.complete(&completion).map_err(native_error)?;
            Ok(json!({"status":"failed","receipt":receipt}))
        }
    }
}

fn accepted_report(
    store: &SqliteTaskStore,
    origin: &SensorEvaluationOrigin<'_>,
    receipt: &Receipt,
    condition: Option<Value>,
) -> Result<Value, Error> {
    // The successful receipt has already been bound to this evaluation by
    // the native writer. Read the immutable requests, including after ACK.
    let evaluation = store
        .lookup_trigger_evaluation(origin.trigger, origin.occurrence)
        .map_err(native_error)?
        .ok_or(NATIVE)?;
    let requests = evaluation
        .requests
        .iter()
        .map(|request| {
            let cut = request.catalog_cut().map_err(|_| NATIVE)?.ok_or(NATIVE)?;
            Ok(json!({"key":request.key,"catalog_cut":cut}))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let mut report = json!({"status":"accepted","receipt":receipt,"requests":requests});
    if let Some(condition) = condition {
        report["condition"] = condition;
    }
    Ok(report)
}

fn run(
    store: &mut SqliteTaskStore,
    entry: &Entry<'_>,
    invocation: &Invocation,
    python: &Path,
    cas: &LocalArtifacts,
    poll: WireValue,
) -> Result<(Completion, Option<ResultBundle>), Error> {
    store.submit(invocation).map_err(native_error)?;
    let worker = store
        .register_worker("ordinary-catalog-sensor")
        .map_err(native_error)?;
    let started = Instant::now();
    let claim = store
        .claim(&invocation.id, &worker, child::LEASE_MS)
        .map_err(native_error)?
        .ok_or(UNAVAILABLE)?;
    let entry = Entry {
        task: entry.task,
        source: entry.source,
        invocation: invocation.clone(),
        predecessors: vec![],
        retained: BTreeMap::from([(entry.predecessors[0].clone(), poll)]),
        retained_objects: BTreeMap::new(),
    };
    let bundle = match execute(
        store,
        child::Launch::Direct(python),
        &entry,
        &claim,
        Preparation::Legacy(started),
        Some(cas.into()),
        None,
    )
    .map_err(|_| NATIVE)?
    {
        AttemptResult::Finished(returned @ ReturnValue::Artifact(_), None) => Some(
            ResultBundle::new(
                &claim.fence.deployment.namespace,
                ProposedOutcome::Succeeded {
                    returned: Some(returned),
                    outputs: vec![],
                    checks: vec![],
                },
            )
            .map_err(|_| NATIVE)?,
        ),
        AttemptResult::Failed(None) | AttemptResult::Finished(_, None) => None,
        _ => return Err(NATIVE),
    };
    let completion = Completion {
        commit: format!("local:{}", claim.fence.attempt),
        fence: claim.fence,
        outcome: bundle
            .as_ref()
            .map_or_else(failed_outcome, ResultBundle::outcome_digest),
        status: if bundle.is_some() {
            OutcomeStatus::Succeeded
        } else {
            OutcomeStatus::Failed
        },
    };
    Ok((completion, bundle))
}

fn native_error(err: CommandError) -> Error {
    match err {
        CommandError::Rejected(Rejection::Stale) => Error("SENSOR_CURSOR_OR_FENCE_STALE"),
        CommandError::Rejected(Rejection::Conflict) => Error("SENSOR_CONFLICT"),
        CommandError::Rejected(Rejection::Invalid) => BINDING,
        CommandError::Selection(error) => error,
        _ => NATIVE,
    }
}
