//! One trusted operator invocation, no clock discovery, scheduler or worker.
#[path = "schedule_orders.rs"]
mod orders_capture;
#[path = "schedule_profile.rs"]
mod schedule_profile;
use flow_core::schedule::{DailyCivilSchedule, ScheduleAdmission, ScheduleWake};
use flow_model::{
    Error,
    native_task::{InvocationId, TaskCommands, valid_key},
};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use flow_store::{
    native_task::SqliteTaskStore,
    schedule_wake::{
        CallerCommandFiles, RetainedWakeAdmission, WakeError, WakeInput, WakeProgress, prepare_wake,
    },
};
use rustix::fs::{self, FlockOperation, Mode, OFlags};
use schedule_profile::{Config, INVALID, Wake};
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path};

const INSPECTION_FAILED: Error = Error("DAILY_OPERATOR_INSPECTION_FAILED");

enum Operation<'a> {
    ProvisionEmpty,
    Wake,
    Resolve(Option<Box<AdmissionReader<'a>>>),
    Inspect {
        evaluation_id: &'a str,
        request_key: &'a str,
    },
}

type AdmissionReader<'a> = dyn FnOnce(
        &Path,
        &SqliteTaskStore,
        &DailyCivilSchedule<'_>,
        Option<RetainedWakeAdmission>,
    ) -> Result<Value, Error>
    + 'a;

/// Internal consumer of the same read-only, original handoff resolution.
#[allow(dead_code, reason = "used by flow-local, not the legacy flow binary")]
pub(crate) fn with_retained_admission(
    path: &Path,
    read: Box<AdmissionReader<'_>>,
) -> Result<Value, Error> {
    execute_operation(path, Operation::Resolve(Some(read)))
}

pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    let (operation, path) = match args {
        [mode, path] if mode == "provision-empty" => (Operation::ProvisionEmpty, path),
        [mode, path] if mode == "wake-once" => (Operation::Wake, path),
        [mode, path] if mode == "resolve" => (Operation::Resolve(None), path),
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
    let provision = matches!(operation, Operation::ProvisionEmpty);
    let uid = rustix::process::geteuid().as_raw();
    let config = Config::read(path, uid)?;
    let request_key = config.empty_request_key();
    if (wake && !config.wake.as_ref().is_some_and(Wake::is_valid))
        || (provision && request_key.is_none())
    {
        return Err(INVALID);
    }
    let deployment = config.deployment();
    let typed = config
        .empty_orders
        .as_ref()
        .map(schedule_profile::EmptyOrders::prepare)
        .transpose()?;
    let derived = if let Some(key) = request_key {
        Some(
            typed
                .as_ref()
                .ok_or(INVALID)?
                .operands()
                .cut(
                    &deployment,
                    &config.trigger,
                    key,
                    &config.task,
                    &config.definition,
                )
                .map_err(|_| INVALID)?,
        )
    } else {
        None
    };
    let mut budget = 1_000_000usize;
    let mut meter = |n| {
        budget = budget.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    };
    let calendar = config.calendar(&mut meter)?;
    let schedule = config.schedule(&calendar, derived, &mut meter)?;
    config.validate_database(uid)?;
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
    let mut store = if wake || provision {
        SqliteTaskStore::open(&config.native_db)
    } else {
        SqliteTaskStore::open_read_only(&config.native_db)
    }
    .map_err(|_| Error("DAILY_OPERATOR_STORE_OPEN"))?;
    if store.deployment() != &deployment {
        return Err(INVALID);
    }
    if provision {
        let request_key = request_key.ok_or(INVALID)?;
        let typed = typed.as_ref().ok_or(INVALID)?;
        store
            .provision_daily_empty_capture_schedule(
                &schedule,
                request_key,
                &typed.operands(),
                &mut meter,
            )
            .map_err(|_| Error("DAILY_OPERATOR_PROVISION_REFUSED"))?;
        return Ok(json!({
            "status": "provisioned",
            "request_key": request_key,
            "catalog_cut_digest": schedule.target_digest(),
        }));
    }
    if wake && let (Some(orders), Some(typed)) = (&config.empty_orders, &typed) {
        orders.verify(typed)?;
    }
    let mut capture_receipt = None;
    let mut data = if !wake {
        let admitted = if let Some(typed) = &typed {
            files.resolve_empty_capture_admission(
                &deployment,
                &schedule,
                &store,
                &typed.operands(),
                &mut meter,
            )
        } else {
            files.resolve_admission(&deployment, &schedule, &store, &mut meter)
        }
        .map_err(wake_error)?;
        if let Operation::Resolve(Some(read)) = operation {
            return read(&config.native_db, &store, &schedule, admitted);
        }
        if let (Some(typed), Some(admission)) = (&typed, &admitted) {
            capture_receipt = typed.resolve(&store, &admission.invocation)?;
        }
        let accepted = files
            .resolve_acceptance(&deployment, &schedule, &store, &mut meter)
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
        let input = config.wake.as_ref().ok_or(INVALID)?;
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
                    let admission = if let Some(typed) = &typed {
                        files.admit_empty_capture(
                            &command,
                            &mut store,
                            &schedule,
                            &typed.operands(),
                            &mut meter,
                        )
                    } else {
                        files.admit(&command, &mut store, &schedule, &mut meter)
                    }
                    .map_err(wake_error)?;
                    let (status, invocation) = match admission {
                        ScheduleAdmission::Waiting => ("waiting", None),
                        ScheduleAdmission::Admitted(invocation) => {
                            if let Some(typed) = &typed {
                                capture_receipt = Some(typed.finish(&mut store, &invocation)?);
                            }
                            ("admitted", Some(invocation))
                        }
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
    if typed.is_some() {
        data["capture_receipt"] = json!(capture_receipt);
    }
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
