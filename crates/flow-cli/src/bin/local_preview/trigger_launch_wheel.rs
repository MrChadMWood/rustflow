//! Installed development fixture, not a launcher for caller-supplied code.

#[path = "trigger_launch_wheel/empty_capture.rs"]
mod empty_capture;

use crate::private_operator_config::{read_private_config, read_private_file};
use crate::runner::trigger_launch::{MAX_RETAINED_BYTES, PreparedRoot, Scalar};
use crate::schedule_operator::with_retained_admission;
use flow_core::schedule::{DailyCivilSchedule, PendingScheduleOccurrence};
use flow_model::{
    Error,
    native_task::{InvocationId, OutcomeStatus, Receipt, TaskCommands, valid_key},
};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use flow_store::{
    native_task::SqliteTaskStore,
    schedule_wake::{OccurrenceCommand, RetainedWakeAdmission},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
};

const CONFIG: Error = Error("INVALID_DAILY_ROOT_FIXTURE_CONFIG");
const BINDING: Error = Error("DAILY_ROOT_FIXTURE_BINDING_MISMATCH");
const NATIVE: Error = Error("DAILY_ROOT_FIXTURE_NATIVE_UNCONFIRMED");
const NOT_CLAIMABLE: Error = Error("DAILY_ROOT_FIXTURE_NOT_CLAIMABLE");
const NAMESPACE: &str = "workspace:r128:921aff948744423cb1710b8034272dee";
const KEY: &str = "schedule-tick-v1:86400";
const SOURCE: &str = r#"from flow_sdk.local import task

@task
def prior():
    raise AssertionError("retained inputs must not be recomputed")

@task(inputs={"value": "prior"})
def work(value):
    from pathlib import Path
    with Path("scheduled-root.entered").open("x") as marker:
        marker.write(str(value))
    assert value == -47
    return False
"#;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    version: u8,
    schedule_profile: PathBuf,
    retained_inputs: PathBuf,
    evaluation_id: String,
    request_key: String,
}

impl Binding {
    fn read(path: &Path) -> Result<Self, Error> {
        let binding: Self = read_private_config(path, uid(), 4096).map_err(|_| CONFIG)?;
        if binding.version != 1 || !valid_key(&binding.evaluation_id) || binding.request_key != KEY
        {
            return Err(CONFIG);
        }
        Ok(binding)
    }
}

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    match args {
        [mode, path] if mode == "cut" => cut(Path::new(path)),
        [mode, path] if mode == "cut-empty" => empty_capture::cut(Path::new(path)),
        [mode, path] if mode == "launch-empty" || mode == "resolve-empty" => {
            empty_capture::execute(Path::new(path), mode == "launch-empty")
        }
        [mode, path] if mode == "launch" || mode == "resolve" => {
            let binding = Binding::read(Path::new(path))?;
            with_retained_admission(
                &binding.schedule_profile,
                Box::new(|db, store, schedule, admitted| {
                    let admitted = admitted.ok_or(Error("DAILY_ROOT_FIXTURE_NO_ADMISSION"))?;
                    run(&binding, mode == "launch", db, store, schedule, admitted)
                }),
            )
        }
        _ => Err(Error("INVALID_ARGUMENTS")),
    }
}

fn uid() -> u32 {
    rustix::process::geteuid().as_raw()
}

fn private_db_directory(db: &Path) -> Result<&Path, Error> {
    let root = db.parent().ok_or(CONFIG)?;
    let meta = fs::symlink_metadata(root).map_err(|_| CONFIG)?;
    if !meta.is_dir() || meta.uid() != uid() || meta.mode() & 0o777 != 0o700 {
        return Err(CONFIG);
    }
    Ok(root)
}

// Provisioning must install an exact wheel in a dedicated, trusted venv.
// The caller chooses neither a Python executable nor a module search path.
fn wheel_python() -> Result<PathBuf, Error> {
    let exe = std::env::current_exe().map_err(|_| CONFIG)?;
    trusted_parents(&exe, uid()).map_err(|_| CONFIG)?;
    let venv = exe.ancestors().nth(6).ok_or(CONFIG)?;
    let payload = exe.strip_prefix(venv).map_err(|_| CONFIG)?;
    if !["3.13", "3.14"].iter().any(|minor| {
        payload
            == Path::new(&format!(
                "lib/python{minor}/site-packages/flow_sdk/_bin/flow-local"
            ))
    }) {
        return Err(CONFIG);
    }
    Ok(venv.join("bin/python"))
}

fn verify_python(python: &Path) -> Result<(), Error> {
    let venv = python.ancestors().nth(2).ok_or(CONFIG)?;
    let cfg_path = venv.join("pyvenv.cfg");
    let cfg = fs::symlink_metadata(&cfg_path).map_err(|_| CONFIG)?;
    if !cfg.is_file() || cfg.uid() != uid() || cfg.mode() & 0o022 != 0 || cfg.len() > 4096 {
        return Err(CONFIG);
    }
    let body = fs::read_to_string(cfg_path).map_err(|_| CONFIG)?;
    if !body
        .lines()
        .filter_map(|line| line.split_once('='))
        .filter(|(key, _)| {
            key.trim()
                .eq_ignore_ascii_case("include-system-site-packages")
        })
        .map(|(_, value)| value.trim())
        .eq(["false"])
    {
        return Err(CONFIG);
    }
    trusted_parents(python, uid()).map_err(|_| CONFIG)?;
    let interpreter = fs::symlink_metadata(python).map_err(|_| CONFIG)?;
    if !interpreter.is_file() || interpreter.uid() != uid() || interpreter.mode() & 0o122 != 0o100 {
        return Err(CONFIG);
    }
    Ok(())
}

fn fixed_plan() -> Vec<u8> {
    json!({
        "version": 1, "source": SOURCE, "tasks": [
            {"name": "prior", "inputs": {}},
            {"name": "work", "inputs": {"value": "prior"}}
        ],
    })
    .to_string()
    .into_bytes()
}

fn retained(path: &Path) -> Result<Vec<u8>, Error> {
    read_private_file(path, uid(), MAX_RETAINED_BYTES as u64).map_err(|_| CONFIG)
}

/// Inert provisioner preflight: derive the fixed plan's pins, not a grant.
fn cut(path: &Path) -> Result<Value, Error> {
    let python = wheel_python()?;
    verify_python(&python)?;
    let prepared = PreparedRoot::prepare(&python, &fixed_plan(), "work", &retained(path)?)
        .map_err(|_| BINDING)?;
    let cut = prepared.catalog_cut();
    Ok(json!({
        "task": cut.task, "definition": cut.definition,
        "inputs": cut.inputs, "output_contract": cut.output_contract,
    }))
}

fn run(
    binding: &Binding,
    launch: bool,
    db: &Path,
    read: &SqliteTaskStore,
    schedule: &DailyCivilSchedule<'_>,
    admitted: RetainedWakeAdmission,
) -> Result<Value, Error> {
    let root = private_db_directory(db)?;
    let deployment = read.deployment();
    if deployment.namespace != NAMESPACE
        || schedule.trigger() != "daily"
        || admitted.evaluation_id != binding.evaluation_id
        || admitted.request_key != binding.request_key
    {
        return Err(BINDING);
    }
    let python = wheel_python()?;
    let prepared = PreparedRoot::parse(
        &python,
        &fixed_plan(),
        "work",
        &retained(&binding.retained_inputs)?,
    )
    .map_err(|_| BINDING)?;
    let trigger_run = read
        .lookup_trigger_run(schedule.trigger(), &binding.request_key)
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
    let resolved = prepared
        .resolve(read, deployment, schedule, &occurrence, id)
        .map_err(|_| BINDING)?
        .ok_or(BINDING)?;
    let evidence = read
        .read_catalog_invocation(id)
        .map_err(|_| NATIVE)?
        .ok_or(NATIVE)?;
    if !launch {
        return match evidence.accepted {
            Some(receipt) => accepted(read, id, receipt),
            None => Ok(json!({"status":"inconclusive","invocation":id})),
        };
    }
    if evidence.accepted.is_some() || evidence.recovery_hold.is_some() {
        return Err(NOT_CLAIMABLE);
    }

    verify_python(&python)?;
    std::env::set_current_dir(root).map_err(|_| CONFIG)?;
    prepared.verify_declarations().map_err(|_| BINDING)?;
    let mut writer = SqliteTaskStore::open(db).map_err(|_| NATIVE)?;
    if writer.deployment() != deployment {
        return Err(BINDING);
    }
    let worker = writer
        .register_worker("daily-root-wheel-fixture")
        .map_err(|_| NATIVE)?;
    let envelope = resolved
        .prepare_attempt(&mut writer, &worker)
        .map_err(|_| NATIVE)?
        .ok_or(NOT_CLAIMABLE)?;
    let receipt = envelope.accept(&mut writer).map_err(|_| NATIVE)?;
    accepted(&writer, id, receipt)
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
