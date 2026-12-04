//! Owner-provisioned installed caller for one exact retained SDK pair.

use crate::private_operator_config::{read_private_file, validate_private_database};
use flow_model::{
    Error, identity,
    native_task::{Deployment, InvocationId, TaskCommands},
    profile,
    result_bundle::{ProposedOutcome, ReturnValue},
    workflow::partitions::ports::{TaskOwner, TaskPort},
};
use flow_runtime::{
    operator_recovery::unix_inbox::trusted_parents,
    task_worker::sdk_named::{
        PreparedSdkNamedProducer, SdkNamedRole as Role, SdkNamedRun, installed_named_image_digest,
    },
};
use flow_store::{
    Snapshot,
    native_artifacts::LocalArtifacts,
    native_task::{SdkNamedOrigin, SqliteTaskStore, local_preview},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

#[path = "named_operator/approval.rs"]
mod approval;
use approval::PendingApproval;

const CONFIG: Error = Error("INVALID_NAMED_OPERATOR_CONFIG");
const NATIVE: Error = Error("NAMED_OPERATOR_NATIVE_REFUSED");

/// Observe an owner's already-retained binding. Do not take the launch
/// config here: even its construction selector requires opening source.
pub(crate) fn status(args: &[OsString]) -> Result<Value, Error> {
    const ARGUMENTS: Error = Error("INVALID_ARGUMENTS");
    let [
        db,
        namespace,
        incarnation,
        run,
        revision,
        producer_task,
        consumer_task,
    ] = args
    else {
        return Err(ARGUMENTS);
    };
    let text = |arg: &OsString| arg.to_str().map(str::to_owned).ok_or(ARGUMENTS);
    let expected = Deployment {
        namespace: text(namespace)?,
        incarnation: text(incarnation)?,
    };
    if expected.namespace != local_preview::NAMESPACE {
        return Err(NATIVE);
    }
    // Both retained IDs have the same run and revision for this bounded route.
    let producer = InvocationId {
        run: text(run)?,
        revision: text(revision)?,
        task: text(producer_task)?,
    };
    let consumer = InvocationId {
        task: text(consumer_task)?,
        ..producer.clone()
    };
    let db = Path::new(db);
    let uid = rustix::process::geteuid().as_raw();
    validate_private_database(db, uid).map_err(|_| CONFIG)?;
    private_directory(db.parent().ok_or(CONFIG)?, uid)?;
    let native = SqliteTaskStore::open_read_only(db).map_err(|_| NATIVE)?;
    let status = native
        .read_sdk_named_status(&expected, &producer, &consumer)
        .map_err(|_| NATIVE)?;
    let outputs = status.producer.as_ref().map(|(_, bundle)| {
        bundle
            .proposal()
            .slots()
            .iter()
            .map(|(slot, reference)| (slot.clone(), reference.to_value()))
            .collect::<serde_json::Map<_, _>>()
    });
    let result = status
        .consumer
        .as_ref()
        .map(|(_, bundle)| -> Result<Value, Error> {
            let reference = managed_reference(bundle.proposal())?;
            Ok(json!({"codec": status.consumer_codec, "reference": reference}))
        })
        .transpose()?;
    Ok(json!({
        "deployment": expected,
        "producer_invocation": producer,
        "consumer_invocation": consumer,
        "producer": status.producer.map(|(receipt, _)| receipt),
        "consumer": status.consumer.map(|(receipt, _)| receipt),
        "edge": {"slot": status.input.slot(), "parameter": status.input.parameter()},
        "outputs": outputs,
        "result": result,
    }))
}

fn managed_reference(proposal: &ProposedOutcome) -> Result<Value, Error> {
    let ProposedOutcome::Succeeded {
        returned: Some(ReturnValue::Artifact(result)),
        ..
    } = proposal
    else {
        return Err(NATIVE);
    };
    Ok(result.to_value())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u8,
    workspace: PathBuf,
    profile: PathBuf,
    interpreter: PathBuf,
    native_db: PathBuf,
    artifact_root: PathBuf,
    incarnation: String,
    construction_id: String,
    request_digest: String,
    cut: i64,
    definition_id: String,
    producer: String,
    slot: String,
    consumer: String,
    parameter: String,
}

fn private_directory(path: &Path, uid: u32) -> Result<(), Error> {
    trusted_parents(path, uid).map_err(|_| CONFIG)?;
    let metadata = fs::symlink_metadata(path).map_err(|_| CONFIG)?;
    if !metadata.is_dir() || metadata.uid() != uid || metadata.mode() & 0o077 != 0 {
        return Err(CONFIG);
    }
    Ok(())
}

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let [path] = args else {
        return Err(Error("INVALID_ARGUMENTS"));
    };
    let uid = rustix::process::geteuid().as_raw();
    let config_bytes = read_private_file(Path::new(path), uid, 16 * 1024).map_err(|_| CONFIG)?;
    if config_bytes.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
        return Err(CONFIG);
    }
    let config: Config = serde_json::from_slice(&config_bytes).map_err(|_| CONFIG)?;
    if config.version != 2 || !config.interpreter.is_absolute() {
        return Err(CONFIG);
    }
    private_directory(&config.workspace, uid)?;
    private_directory(&config.artifact_root, uid)?;
    validate_private_database(&config.native_db, uid).map_err(|_| CONFIG)?;
    if fs::symlink_metadata(&config.native_db)
        .map_err(|_| CONFIG)?
        .nlink()
        != 1
    {
        return Err(CONFIG);
    }
    let cwd = config.native_db.parent().ok_or(CONFIG)?;
    private_directory(cwd, uid)?;
    let profile_bytes = read_private_file(&config.profile, uid, 64 * 1024)?;
    let profile = profile::parse(&profile_bytes, true)?;
    let producer = TaskOwner::new(&config.definition_id, &config.producer, profile.limits)?;
    let consumer = TaskOwner::new(&config.definition_id, &config.consumer, profile.limits)?;
    let slot = TaskPort::named_output(&producer, &config.slot, profile.limits)?;
    let input = TaskPort::input(&consumer, &config.parameter, profile.limits)?;
    let proof = Snapshot::open(&config.workspace, &profile)?.read_constructed_named_plan(
        &config.construction_id,
        &config.request_digest,
        config.cut,
        &slot,
        &input,
    )?;
    let plan = proof.plan(&profile)?;
    let origin = SdkNamedOrigin::new(&proof, &profile).map_err(|_| NATIVE)?;
    // The installed native binary owns the embedded bootstrap and decorator
    // bundle. Use only the exact wheel-installed JSON codec beside it.
    let executable = std::env::current_exe().map_err(|_| CONFIG)?;
    if !executable.ends_with("flow_sdk/_bin/flow-local") {
        return Err(CONFIG);
    }
    let installed = executable.ancestors().nth(3).ok_or(CONFIG)?;
    let preparation = || {
        PreparedSdkNamedProducer::prepare_installed(
            &proof,
            &profile,
            &config.interpreter,
            installed,
        )
    };
    let expected = Deployment {
        namespace: local_preview::NAMESPACE.into(),
        incarnation: config.incarnation,
    };
    let mut native = SqliteTaskStore::open(&config.native_db).map_err(|_| NATIVE)?;
    if native.deployment() != &expected {
        return Err(NATIVE);
    }
    let approval = PendingApproval::load(
        &config.native_db,
        uid,
        &approval::Binding {
            deployment: expected.clone(),
            producer: origin.producer().0.id.clone(),
            consumer: origin.consumer().0.id.clone(),
            config_digest: identity::blob_digest(&config_bytes),
            profile_digest: identity::blob_digest(&profile_bytes),
            native_digest: installed_named_image_digest()?,
        },
    )?;
    if !native
        .verify_sdk_named_origin(&expected, &origin)
        .map_err(|_| NATIVE)?
    {
        return Err(NATIVE);
    }
    let producer = preparation()?;
    let consumer = preparation()?;
    let mut execution = approval.redeem()?;
    let cas = LocalArtifacts::initialize(&config.artifact_root, &expected.namespace)?;
    let run = |deadline| SdkNamedRun {
        interpreter: &config.interpreter,
        cwd,
        profile: &profile,
        cas: &cas,
        deadline,
    };
    execution.check_current(Role::Producer)?;
    let attempt = native
        .claim_sdk_named_producer(&expected, &origin, execution.worker(), 15_000)
        .map_err(|_| NATIVE)?
        .ok_or(NATIVE)?;
    let producer_deadline = Instant::now() + Duration::from_secs(10);
    let staged = producer.bind(&native, attempt)?.run_approved_producer(
        &native,
        run(producer_deadline),
        |release| execution.consume(release),
    )?;
    let producer_receipt = native
        .complete_sdk_named_producer(&staged, &cas, producer_deadline)
        .map_err(|_| NATIVE)?;
    execution.check_current(Role::Consumer)?;
    let attempt = native
        .claim_sdk_named_consumer(
            &expected,
            &origin,
            &producer_receipt,
            execution.worker(),
            15_000,
        )
        .map_err(|_| NATIVE)?
        .ok_or(NATIVE)?;
    let consumer_deadline = Instant::now() + Duration::from_secs(10);
    let staged =
        consumer.run_approved_consumer(&native, attempt, run(consumer_deadline), |release| {
            execution.consume(release)
        })?;
    let consumer_receipt = native
        .complete_sdk_named_consumer(&staged, &cas, consumer_deadline)
        .map_err(|_| NATIVE)?;
    let (_, named) = native
        .lookup_named_bundle(&producer_receipt.completion.commit)
        .map_err(|_| NATIVE)?
        .ok_or(NATIVE)?;
    let (_, result) = native
        .lookup_sdk_named_consumer(&expected, &origin, &consumer_receipt.completion.commit)
        .map_err(|_| NATIVE)?
        .ok_or(NATIVE)?;
    let result = managed_reference(result.proposal())?;
    let outputs = named
        .proposal()
        .slots()
        .iter()
        .map(|(slot, artifact)| {
            (
                slot.clone(),
                json!({"codec": plan.slots[slot.as_str()], "reference": artifact.to_value()}),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    Ok(json!({
        "producer": producer_receipt, "consumer": consumer_receipt,
        "outputs": outputs, "edge": {"slot": plan.selected_slot, "parameter": plan.parameter},
        "result": {"codec": plan.consumer_result, "reference": result},
    }))
}
