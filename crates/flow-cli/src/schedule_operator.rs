//! One trusted operator invocation, no clock discovery, scheduler or worker.
use crate::private_operator_config::{read_private_config, validate_private_database};
use crate::trigger_launch_wheel as wheel;
use flow_core::schedule::{
    DailyCivilSchedule, DailyCivilSpec, MAX_SCHEDULE_DISCOVERY_EVALUATIONS, ScheduleAdmission,
    ScheduleWake,
};
use flow_model::{
    Error, Limits,
    calendar::PinnedCalendar,
    native_task::{Deployment, InvocationId, TaskCommands, valid_key},
    native_trigger::{CatalogTaskCut, MAX_TRIGGER_REQUESTS},
};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use flow_store::{
    native_task::SqliteTaskStore,
    schedule_wake::{CallerCommandFiles, WakeError, WakeInput, WakeProgress, prepare_wake},
};
use rustix::fs::{self, FlockOperation, Mode, OFlags};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

const INVALID: Error = Error("INVALID_DAILY_OPERATOR_CONFIG");
const INSPECTION_FAILED: Error = Error("DAILY_OPERATOR_INSPECTION_FAILED");
const MAX_CONFIG: u64 = 64 * 1024;
const LIMITS: Limits = Limits {
    bytes: 16 * 1024,
    depth: 32,
    nodes: 4096,
    integer_digits: 64,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    version: u8,
    native_db: PathBuf,
    commands_dir: PathBuf,
    namespace: String,
    incarnation: String,
    trigger: String,
    first_day: i64,
    last_day: i64,
    second_of_day: u32,
    max_lateness_seconds: u32,
    tzif: Vec<u8>,
    horizon_start_utc: i64,
    horizon_end_utc: i64,
    task: String,
    definition: String,
    inputs: String,
    output_contract: String,
    wake: Option<Wake>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Wake {
    observed_utc: i64,
    page_days: usize,
    after_revision: i64,
    evaluation_limit: u32,
    // Optional for manual callers; a one-shot owner pins the revision at
    // designation time. This narrows the manual command, not its authority.
    expected_cursor_revision: Option<i64>,
}

enum Operation<'a> {
    Wake,
    Resolve,
    Inspect {
        evaluation_id: &'a str,
        request_key: &'a str,
    },
    RootFixture {
        binding: &'a wheel::Binding,
        launch: bool,
    },
}

pub(crate) fn root_fixture(args: &[OsString]) -> Result<Value, Error> {
    match args {
        [mode, path] if mode == "cut" => wheel::cut(Path::new(path)),
        [mode, path] if mode == "launch" || mode == "resolve" => {
            let binding = wheel::Binding::read(Path::new(path))?;
            execute_operation(
                &binding.schedule_profile,
                Operation::RootFixture {
                    binding: &binding,
                    launch: mode == "launch",
                },
            )
        }
        _ => Err(Error("INVALID_ARGUMENTS")),
    }
}

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let (operation, path) = match args {
        [mode, path] if mode == "wake-once" => (Operation::Wake, path),
        [mode, path] if mode == "resolve" => (Operation::Resolve, path),
        [mode, path, evaluation_id, request_key] if mode == "inspect" => {
            let evaluation_id = evaluation_id
                .to_str()
                .filter(|key| valid_key(key))
                .ok_or(Error("INVALID_ARGUMENTS"))?;
            let request_key = request_key
                .to_str()
                .filter(|key| valid_key(key))
                .ok_or(Error("INVALID_ARGUMENTS"))?;
            (
                Operation::Inspect {
                    evaluation_id,
                    request_key,
                },
                path,
            )
        }
        _ => return Err(Error("INVALID_ARGUMENTS")),
    };
    execute_operation(Path::new(path), operation)
}

fn execute_operation(path: &Path, operation: Operation<'_>) -> Result<Value, Error> {
    let wake = matches!(operation, Operation::Wake);
    let uid = rustix::process::geteuid().as_raw();
    let config: Config = read_private_config(path, uid, MAX_CONFIG).map_err(|_| INVALID)?;
    if config.version != 1
        || !valid_key(&config.namespace)
        || !valid_key(&config.incarnation)
        || (wake && config.wake.is_none())
        || config.tzif.len() > LIMITS.bytes
        || (wake
            && config.wake.as_ref().is_some_and(|wake| {
                !(1..=MAX_TRIGGER_REQUESTS).contains(&wake.page_days)
                    || wake.after_revision < 0
                    || !(1..=MAX_SCHEDULE_DISCOVERY_EVALUATIONS).contains(&wake.evaluation_limit)
                    || wake
                        .expected_cursor_revision
                        .is_some_and(|revision| revision < 0)
            }))
    {
        return Err(INVALID);
    }
    let deployment = Deployment {
        namespace: config.namespace,
        incarnation: config.incarnation,
    };
    let mut budget = 1_000_000usize;
    let mut meter = |n| {
        budget = budget.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    };
    let calendar = PinnedCalendar::from_tzif(
        &config.tzif,
        config.horizon_start_utc,
        config.horizon_end_utc,
        LIMITS,
        &mut meter,
    )?;
    let schedule = DailyCivilSchedule::new(
        &config.trigger,
        DailyCivilSpec {
            first_day: config.first_day,
            last_day: config.last_day,
            second_of_day: config.second_of_day,
            max_lateness_seconds: config.max_lateness_seconds,
        },
        &calendar,
        &CatalogTaskCut {
            task: config.task,
            definition: config.definition,
            inputs: config.inputs,
            output_contract: config.output_contract,
        },
        LIMITS,
        &mut meter,
    )?;

    validate_private_database(&config.native_db, uid).map_err(|_| INVALID)?;
    if let Operation::Inspect {
        evaluation_id,
        request_key,
    } = operation
    {
        let store = SqliteTaskStore::open_read_only(&config.native_db)
            .map_err(|_| Error("DAILY_OPERATOR_STORE_OPEN"))?;
        if store.deployment() != &deployment {
            return Err(INVALID);
        }
        let (target, observed_utc) = store
            .inspect_daily_schedule_occurrence(&schedule, evaluation_id, request_key, &mut meter)
            .map_err(|_| INSPECTION_FAILED)?;
        return Ok(json!({
            "evaluation_id": evaluation_id,
            "request_key": request_key,
            "observed_utc": observed_utc,
            "catalog_cut_digest": schedule.target_digest(),
            "target": {
                "task": target.task,
                "definition": target.definition,
                "inputs": target.inputs,
                "output_contract": target.output_contract,
            },
        }));
    }
    trusted_parents(&config.commands_dir.join("wake.command"), uid).map_err(|_| INVALID)?;
    let directory = fs::open(
        &config.commands_dir,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|_| INVALID)?;
    // Serialize this entry in the same handoff directory, never a
    // deployment-wide scheduler lock. No waiting or creation of a lock file.
    fs::flock(
        &directory,
        if wake {
            FlockOperation::NonBlockingLockExclusive
        } else {
            FlockOperation::NonBlockingLockShared
        },
    )
    .map_err(|_| Error("DAILY_OPERATOR_HANDOFF_BUSY"))?;
    let mut files = CallerCommandFiles::open(&config.commands_dir)?;
    let mut store = if wake {
        SqliteTaskStore::open(&config.native_db)
    } else {
        SqliteTaskStore::open_read_only(&config.native_db)
    }
    .map_err(|_| Error("DAILY_OPERATOR_STORE_OPEN"))?;
    if store.deployment() != &deployment {
        return Err(INVALID);
    }
    if let Operation::RootFixture { binding, launch } = operation {
        let admitted = files
            .resolve_admission(&deployment, &schedule, &store, &mut meter)
            .map_err(wake_error)?
            .ok_or(Error("DAILY_ROOT_FIXTURE_NO_ADMISSION"))?;
        return wheel::run(
            binding,
            launch,
            &config.native_db,
            &store,
            &schedule,
            admitted,
        );
    }
    let data = if !wake {
        let accepted = files
            .resolve_acceptance(&deployment, &schedule, &store, &mut meter)
            .map_err(wake_error)?;
        let admitted = files
            .resolve_admission(&deployment, &schedule, &store, &mut meter)
            .map_err(wake_error)?;
        json!({
            "acceptance": resolution(accepted.map(|result| {
                evaluation(&result.id, result.observed_utc)
            })),
            "admission": resolution(admitted.map(|result| {
                selection(&result.evaluation_id, &result.request_key, Some(&result.invocation))
            })),
        })
    } else {
        let input = config.wake.ok_or(INVALID)?;
        let cursor = store
            .trigger_cursor(schedule.trigger())
            .map_err(|_| Error("DAILY_OPERATOR_CURSOR_READ"))?;
        if input
            .expected_cursor_revision
            .is_some_and(|revision| revision != cursor.revision)
        {
            return Err(Error("DAILY_OPERATOR_STALE_CURSOR"));
        }
        let page = schedule.prepare(&cursor, input.observed_utc, input.page_days, &mut meter)?;
        let id = match &page {
            ScheduleWake::Prepared(page) => Some(page.evaluation.id.as_str()),
            // Without a page there is no native compare-and-accept. A pinned
            // wake must not discover work after an advisory cursor read alone.
            _ if input.expected_cursor_revision.is_some() => {
                return Ok(json!({
                    "status": "no_candidate", "evaluation": null, "selected": null, "next": null,
                }));
            }
            _ => None,
        };
        let wake = prepare_wake(
            &deployment,
            &schedule,
            WakeInput {
                original_cursor: &cursor,
                observed_utc: input.observed_utc,
                page_days: input.page_days,
                evaluation_id: id,
            },
            &mut meter,
        )?;
        let accepted = wake
            .evaluation()
            .map(|page| evaluation(&page.id, input.observed_utc));
        match files
            .wake(
                &wake,
                &mut store,
                &schedule,
                input.after_revision,
                input.evaluation_limit,
                &mut meter,
            )
            .map_err(wake_error)?
        {
            WakeProgress::EvaluationReplay => json!({
                "status": "evaluation_replay", "evaluation": accepted, "selected": null, "next": null,
            }),
            WakeProgress::Discovery { next, selected } => {
                let (status, selected) = if let Some(command) = selected {
                    let occurrence = command.occurrence();
                    let (status, invocation) = match files
                        .admit(&command, &mut store, &schedule, &mut meter)
                        .map_err(wake_error)?
                    {
                        ScheduleAdmission::Waiting => ("waiting", None),
                        ScheduleAdmission::Admitted(invocation) => ("admitted", Some(invocation)),
                    };
                    (
                        status,
                        Some(selection(
                            &occurrence.evaluation_id,
                            &occurrence.request.key,
                            invocation.as_ref(),
                        )),
                    )
                } else {
                    ("no_candidate", None)
                };
                json!({"status":status,"evaluation":accepted,"selected":selected,"next":next})
            }
        }
    };
    Ok(data)
}

fn evaluation(id: &str, observed_utc: i64) -> Value {
    json!({"id": id, "observed_utc": observed_utc})
}

fn selection(evaluation_id: &str, request_key: &str, invocation: Option<&InvocationId>) -> Value {
    json!({
        "evaluation_id": evaluation_id,
        "request_key": request_key,
        "invocation": invocation.map(|id| json!({"run": id.run, "revision": id.revision, "task": id.task})),
    })
}

fn resolution(result: Option<Value>) -> Value {
    let status = if result.is_some() {
        "retained"
    } else {
        "inconclusive"
    };
    json!({"status": status, "result": result})
}

fn wake_error<E>(error: WakeError<E>) -> Error {
    match error {
        WakeError::Input(error) | WakeError::Retention(error) => error,
        WakeError::Acceptance(_) => Error("DAILY_OPERATOR_ACCEPTANCE_UNCONFIRMED"),
        WakeError::Admission(_) => Error("DAILY_OPERATOR_ADMISSION_UNCONFIRMED"),
        WakeError::Discovery(_) => Error("DAILY_OPERATOR_DISCOVERY_FAILED"),
        WakeError::Lookup(_) => Error("DAILY_OPERATOR_RESOLUTION_FAILED"),
    }
}
