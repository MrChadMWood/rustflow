//! Owner-private ordinary roots on the existing schedule and native launch ports.
#[path = "schedule_backfill.rs"]
mod backfill;
use crate::{
    partition_registry,
    private_operator_config::read_private_file,
    runner::trigger_launch::{MAX_RETAINED_BYTES, PreparedRoot, Scalar},
    schedule_operator::{self, Config, RegisteredLanding, read_profile, with_retained_admission},
};
use flow_core::schedule::{DailyCivilSchedule, PendingScheduleOccurrence};
use flow_model::{
    Error,
    identity::is_event_id,
    native_task::{InvocationId, OutcomeStatus, Receipt, TaskCommands, valid_key},
};
use flow_store::{
    native_task::{CatalogInvocationEvidence, CatalogRecoveryHold, SqliteTaskStore},
    schedule_wake::{OccurrenceCommand, RetainedWakeAdmission},
};
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path};

const CONFIG: Error = Error("INVALID_DAILY_TASK_CONFIG");
const BINDING: Error = Error("DAILY_TASK_BINDING_MISMATCH");
const NATIVE: Error = Error("DAILY_TASK_NATIVE_UNCONFIRMED");
const NOT_CLAIMABLE: Error = Error("DAILY_TASK_NOT_CLAIMABLE");

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    match args {
        [mode, rest @ ..]
            if matches!(
                mode.to_str(),
                Some(
                    "backfill-select"
                        | "backfill-inspect"
                        | "backfill-launch"
                        | "backfill-skip"
                        | "backfill-cancel"
                )
            ) =>
        {
            backfill::execute(mode, rest)
        }
        [mode, profile, flag, python] if mode == "provision-task" && flag == "--python" => {
            let config = read_profile(Path::new(profile))?;
            let root = read_root(&config)?.ok_or(CONFIG)?;
            root.verify_declarations(Path::new(python))
                .map_err(|_| BINDING)?;
            schedule_operator::provision_root(config, root.catalog_cut().clone())
        }
        [mode, profile, evaluation, request, flag, python]
            if mode == "launch-task" && flag == "--python" =>
        {
            operate(profile, evaluation, request, Some(Path::new(python)))
        }
        [mode, profile, evaluation, request] if mode == "resolve-task" => {
            operate(profile, evaluation, request, None)
        }
        _ => schedule_operator::execute_with_cut(
            args,
            |config| Ok(read_root(config)?.map(|root| root.catalog_cut().clone())),
            Some(verify_registered_landing),
        ),
    }
}

fn verify_registered_landing(landing: &RegisteredLanding, day: i64) -> Result<(), Error> {
    const REFUSED: Error = Error("DAILY_OPERATOR_REGISTERED_LANDING_REFUSED");
    let space = partition_registry::read_space(
        &landing.registry,
        &landing.workspace_id,
        &landing.space_revision,
    )
    .map_err(|_| REFUSED)?;
    let member = [("utc_day".into(), RegisteredLanding::day_value(day))].into();
    if space.axes != ["utc_day"]
        || !space.axis_definitions.is_empty()
        || !space.members.contains(&member)
    {
        return Err(REFUSED);
    }
    Ok(())
}

fn read_root(config: &Config) -> Result<Option<PreparedRoot>, Error> {
    let Some(root) = &config.ordinary_root else {
        return Ok(None);
    };
    if !is_event_id("workspace", &config.deployment().namespace) {
        return Err(CONFIG);
    }
    let uid = rustix::process::geteuid().as_raw();
    let plan = read_private_file(&root.plan, uid, 512 * 1024).map_err(|_| CONFIG)?;
    let inputs = read_private_file(&root.retained_inputs, uid, MAX_RETAINED_BYTES as u64)
        .map_err(|_| CONFIG)?;
    PreparedRoot::parse(&plan, &config.task, &inputs)
        .map(Some)
        .map_err(|_| BINDING)
}

fn operate(
    profile: &OsString,
    evaluation: &OsString,
    request: &OsString,
    python: Option<&Path>,
) -> Result<Value, Error> {
    let evaluation = evaluation
        .to_str()
        .filter(|key| valid_key(key))
        .ok_or(CONFIG)?;
    let request = request
        .to_str()
        .filter(|key| valid_key(key))
        .ok_or(CONFIG)?;
    let config = read_profile(Path::new(profile))?;
    let root = read_root(&config)?.ok_or(CONFIG)?;
    with_retained_admission(
        config,
        Some(root.catalog_cut().clone()),
        Box::new(|db, read, schedule, admitted| {
            let Some(admitted) = admitted else {
                if python.is_some() {
                    return Err(NOT_CLAIMABLE);
                }
                return Ok(json!({"status":"inconclusive","invocation":null}));
            };
            if admitted.evaluation_id != evaluation || admitted.request_key != request {
                return Err(BINDING);
            }
            run(&root, db, read, schedule, admitted, python)
        }),
    )
}

fn run(
    root: &PreparedRoot,
    db: &Path,
    read: &SqliteTaskStore,
    schedule: &DailyCivilSchedule<'_>,
    admitted: RetainedWakeAdmission,
    python: Option<&Path>,
) -> Result<Value, Error> {
    let deployment = read.deployment();
    let trigger_run = read
        .lookup_trigger_run(schedule.trigger(), &admitted.request_key)
        .map_err(|_| NATIVE)?
        .ok_or(BINDING)?;
    let occurrence = OccurrenceCommand::from_retained(
        deployment,
        *schedule.pin(),
        PendingScheduleOccurrence {
            evaluation_id: admitted.evaluation_id,
            request: trigger_run.request,
        },
    );
    let id = &admitted.invocation;
    let resolved = root
        .resolve(read, deployment, schedule, &occurrence, id)
        .map_err(|_| BINDING)?
        .ok_or(BINDING)?;
    let evidence = read_evidence(read, id)?;
    let Some(python) = python else {
        return read_result(read, evidence);
    };
    if evidence.accepted.is_some() || evidence.recovery_hold.is_some() {
        return Err(NOT_CLAIMABLE);
    }
    root.verify_declarations(python).map_err(|_| BINDING)?;
    std::env::set_current_dir(db.parent().ok_or(CONFIG)?).map_err(|_| CONFIG)?;
    let mut writer = SqliteTaskStore::open(db).map_err(|_| NATIVE)?;
    if writer.deployment() != deployment {
        return Err(BINDING);
    }
    let worker = writer
        .register_worker("daily-ordinary-root")
        .map_err(|_| NATIVE)?;
    let envelope = resolved
        .prepare_attempt(&mut writer, &worker, python)
        .map_err(|_| NATIVE)?
        .ok_or(NOT_CLAIMABLE)?;
    let receipt = envelope.accept(&mut writer).map_err(|_| NATIVE)?;
    accepted(&writer, id, receipt)
}

fn read_evidence(
    store: &SqliteTaskStore,
    id: &InvocationId,
) -> Result<CatalogInvocationEvidence, Error> {
    store
        .read_catalog_invocation(id)
        .map_err(|_| NATIVE)?
        .ok_or(NATIVE)
}

fn read_result(
    store: &SqliteTaskStore,
    evidence: CatalogInvocationEvidence,
) -> Result<Value, Error> {
    let id = &evidence.invocation;
    match (evidence.accepted, evidence.recovery_hold) {
        (Some(receipt), None) => accepted(store, id, receipt),
        (None, None) => Ok(json!({"status":"inconclusive","invocation":id})),
        (None, Some(CatalogRecoveryHold::Unscoped { attempt, epoch, .. })) => {
            Ok(json!({"status":"held","invocation":id,"hold":{"attempt":attempt,"epoch":epoch}}))
        }
        _ => Err(NATIVE),
    }
}

fn accepted(store: &SqliteTaskStore, id: &InvocationId, receipt: Receipt) -> Result<Value, Error> {
    let completion = &receipt.completion;
    let fence = &completion.fence;
    if &fence.invocation != id
        || &fence.deployment != store.deployment()
        || fence.epoch != 1
        || completion.commit != format!("local:{}", fence.attempt)
    {
        return Err(NATIVE);
    }
    let scalar = if completion.status == OutcomeStatus::Succeeded {
        let bundle = store
            .lookup_bundle(&completion.commit)
            .map_err(|_| NATIVE)?
            .ok_or(NATIVE)?;
        if bundle.outcome_digest() != completion.outcome {
            return Err(NATIVE);
        }
        Some(Scalar::from_bundle(&bundle).map_err(|_| NATIVE)?)
    } else {
        None
    };
    Ok(json!({"status":"accepted","receipt":receipt,"returned":scalar}))
}
