//! Explicit dispatch of one accepted local sensor request using its exact plan.
use super::{PreparedRoot, ResolvedRoot};
use crate::private_operator_config::{
    read_private_config, read_private_file, validate_private_database,
};
use flow_model::{
    Error,
    identity::is_event_id,
    native_task::{OutcomeStatus, Receipt, TaskCommands},
    result_bundle::{ProposedOutcome, ReturnValue},
};
use flow_store::native_task::SqliteTaskStore;
use serde::Deserialize;
use serde_json::{Value, json};
use std::path::{Path, PathBuf};

const CONFIG: Error = Error("INVALID_SENSOR_DISPATCH_CONFIG");
const BINDING: Error = Error("SENSOR_DISPATCH_BINDING_MISMATCH");
const NATIVE: Error = Error("SENSOR_DISPATCH_UNCONFIRMED");

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u8,
    database: PathBuf,
    namespace: String,
    incarnation: String,
    trigger: String,
    request: String,
    target_plan: PathBuf,
    target_task: String,
    target_inputs: PathBuf,
}

pub(super) fn execute(profile: &Path, python: &Path) -> Result<Value, Error> {
    let uid = rustix::process::geteuid().as_raw();
    let config: Config = read_private_config(profile, uid, 8192).map_err(|_| CONFIG)?;
    if config.version != 1 || !python.is_absolute() || !is_event_id("workspace", &config.namespace)
    {
        return Err(CONFIG);
    }
    validate_private_database(&config.database, uid).map_err(|_| CONFIG)?;
    let read = |path: &Path, cap| read_private_file(path, uid, cap).map_err(|_| CONFIG);
    let prepared = PreparedRoot::parse(
        &read(&config.target_plan, 512 * 1024)?,
        &config.target_task,
        &read(&config.target_inputs, super::MAX_RETAINED_BYTES as u64)?,
    )
    .map_err(|_| BINDING)?;
    if prepared.plan.monthly_window.is_some()
        || prepared.plan.requested_asset.is_some()
        || prepared.plan.requested_assets.is_some()
        || prepared.plan.completed_empty
        || prepared.plan.empty_asset.is_some()
        || !prepared.plan.codec_origins.is_empty()
        || prepared
            .plan
            .tasks
            .iter()
            .any(|task| task.loss_policy.is_some() || task.deferral.is_some() || task.subsettable)
    {
        return Err(BINDING);
    }

    let reader = SqliteTaskStore::open_read_only(&config.database).map_err(|_| NATIVE)?;
    let deployment = reader.deployment().clone();
    if deployment.namespace != config.namespace || deployment.incarnation != config.incarnation {
        return Err(BINDING);
    }
    let request = reader
        .lookup_catalog_sensor_request(&config.trigger, &config.request)
        .map_err(|_| NATIVE)?
        .ok_or(Error("SENSOR_REQUEST_NOT_FOUND"))?;
    let cut = prepared.catalog_cut();
    let pin = cut.digest().ok_or(BINDING)?;
    if request.catalog_cut().map_err(|_| NATIVE)? != Some(pin.as_str()) {
        return Err(BINDING);
    }
    let run_id = flow_model::native_task::trigger_run_id(
        &deployment.namespace,
        &config.trigger,
        &request.key,
    )
    .ok_or(BINDING)?;
    let invocation = cut.invocation(&run_id).ok_or(BINDING)?;
    let settled = || {
        if let Some(stored) = reader
            .read_catalog_invocation(&invocation.id)
            .map_err(|_| NATIVE)?
        {
            if let Some(receipt) = stored.accepted {
                return report(&reader, &receipt).map(Some);
            }
            if stored.recovery_hold.is_some() {
                return Ok(Some(json!({"status":"held","invocation":invocation.id})));
            }
        }
        Ok(None)
    };
    if let Some(report) = settled()? {
        return Ok(report);
    }

    prepared.verify_declarations(python).map_err(|_| BINDING)?;
    let mut store = SqliteTaskStore::open(&config.database).map_err(|_| NATIVE)?;
    if store.deployment() != &deployment {
        return Err(BINDING);
    }
    let run = store
        .create_or_get_trigger_run(&config.trigger, &request)
        .map_err(|_| NATIVE)?;
    let planned = store.plan_catalog_trigger_task(&run).map_err(|_| NATIVE)?;
    if planned.as_ref() != Some(&invocation) {
        return Err(NATIVE);
    }
    store
        .acknowledge_trigger_request(&run)
        .map_err(|_| NATIVE)?;
    store.recover_expired(&invocation.id).map_err(|_| NATIVE)?;
    if let Some(report) = settled()? {
        return Ok(report);
    }
    std::env::set_current_dir(config.database.parent().ok_or(CONFIG)?).map_err(|_| CONFIG)?;
    let worker = store
        .register_worker("ordinary-sensor-dispatch")
        .map_err(|_| NATIVE)?;
    let resolved = ResolvedRoot {
        prepared: &prepared,
        deployment,
        invocation: invocation.clone(),
    };
    let Some(result) = resolved
        .prepare_attempt(&mut store, &worker, python)
        .map_err(|_| NATIVE)?
    else {
        return Ok(
            settled()?.unwrap_or_else(|| json!({"status":"waiting","invocation":invocation.id}))
        );
    };
    report(&reader, &result.accept(&mut store).map_err(|_| NATIVE)?)
}

fn report(store: &SqliteTaskStore, receipt: &Receipt) -> Result<Value, Error> {
    let completion = &receipt.completion;
    if completion.status != OutcomeStatus::Succeeded {
        return Ok(json!({"status":"failed","receipt":receipt}));
    }
    let bundle = store
        .lookup_bundle(&completion.commit)
        .map_err(|_| NATIVE)?
        .ok_or(NATIVE)?;
    let ProposedOutcome::Succeeded {
        returned,
        outputs,
        checks,
    } = bundle.proposal()
    else {
        return Err(NATIVE);
    };
    if !outputs.is_empty() || !checks.is_empty() || bundle.outcome_digest() != completion.outcome {
        return Err(NATIVE);
    }
    let value = match returned {
        Some(ReturnValue::Integer(value)) => json!(value),
        Some(ReturnValue::Bool(value)) => json!(value),
        Some(ReturnValue::Null) => Value::Null,
        _ => return Err(NATIVE),
    };
    Ok(json!({"status":"accepted","receipt":receipt,"value":value}))
}
