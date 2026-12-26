//! One trusted operator invocation, no clock discovery, scheduler or worker.
#[path = "schedule_orders.rs"]
pub(crate) mod orders_capture;
#[path = "schedule_landing.rs"]
mod schedule_landing;
#[path = "schedule_profile.rs"]
mod schedule_profile;
use flow_core::schedule::{
    DailyCivilSchedule, PendingScheduleOccurrence, ScheduleAdmission, ScheduleWake, TickDecision,
};
use flow_model::native_trigger::CatalogTaskCut;
use flow_model::{
    Error,
    identity::blob_digest,
    native_task::{InvocationId, Rejection, TaskCommands, valid_key},
};
use flow_runtime::operator_recovery::unix_inbox::trusted_parents;
use flow_store::{
    native_task::{CommandError, SqliteTaskStore},
    schedule_wake::{
        CallerCommandFiles, DailyWakeStore, RetainedWakeAdmission, WakeError, WakeInput,
        WakeProgress, prepare_wake,
    },
};
use rustix::fs::{self, FlockOperation, Mode, OFlags};
use schedule_profile::INVALID;
pub(crate) use schedule_profile::{Config, RegisteredLanding};
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path};

const INSPECTION_FAILED: Error = Error("DAILY_OPERATOR_INSPECTION_FAILED");

enum Operation<'a> {
    Provision {
        batch: bool,
    },
    ProvisionRoot,
    Wake {
        evaluate_only: bool,
    },
    Resolve(Option<Box<AdmissionReader<'a>>>),
    Inspect {
        evaluation_id: &'a str,
        request_key: &'a str,
    },
    InspectPeriod {
        evaluation_id: &'a str,
        period: i64,
        hourly: bool,
    },
    Pending {
        after: &'a str,
        limit: u32,
    },
    Skip {
        evaluation_id: &'a str,
        request_key: &'a str,
        reason: &'a str,
    },
}

impl Operation<'_> {
    fn uses_pinned_cut(&self, config: &Config) -> bool {
        config.has_target_pins()
            && matches!(
                self,
                Self::Pending { .. }
                    | Self::InspectPeriod { hourly: true, .. }
                    | Self::Resolve(None)
                    | Self::Wake {
                        evaluate_only: true
                    }
            )
    }
}

type AdmissionReader<'a> = dyn FnOnce(
        &Path,
        &SqliteTaskStore,
        &DailyCivilSchedule<'_>,
        Option<RetainedWakeAdmission>,
    ) -> Result<Value, Error>
    + 'a;
type LandingRegistry = fn(&RegisteredLanding, i64) -> Result<(), Error>;
/// Ordinary-root refusal of one selected, not yet admitted request, checked
/// immediately before its native admission.
pub(crate) type AdmissionGuard<'a> =
    dyn Fn(&SqliteTaskStore, &DailyCivilSchedule<'_>, &str) -> Result<(), Error> + 'a;

/// Internal consumer of the same read-only, original handoff resolution.
#[allow(dead_code, reason = "used by flow-local, not the legacy rflow binary")]
pub(crate) fn with_retained_admission(
    config: Config,
    ordinary_cut: Option<CatalogTaskCut>,
    read: Box<AdmissionReader<'_>>,
) -> Result<Value, Error> {
    execute_operation(
        config,
        Operation::Resolve(Some(read)),
        ordinary_cut,
        None,
        None,
    )
}

#[allow(
    dead_code,
    reason = "the legacy rflow binary has no ordinary root loader"
)]
pub(crate) fn execute(args: &[OsString]) -> Result<Value, Error> {
    execute_with_cut(args, |_| Ok(None), None, None)
}

pub(crate) fn execute_with_cut(
    args: &[OsString],
    ordinary_cut: impl FnOnce(&Config) -> Result<Option<CatalogTaskCut>, Error>,
    landing_registry: Option<LandingRegistry>,
    admission_guard: Option<&AdmissionGuard<'_>>,
) -> Result<Value, Error> {
    let (operation, path) = match args {
        [mode, path] if mode == "provision-empty" => (Operation::Provision { batch: false }, path),
        [mode, path] if mode == "provision-batch" => (Operation::Provision { batch: true }, path),
        [mode, path] if mode == "wake-once" => (
            Operation::Wake {
                evaluate_only: false,
            },
            path,
        ),
        [mode, path, flag] if mode == "wake-once" && flag == "--evaluate-only" => (
            Operation::Wake {
                evaluate_only: true,
            },
            path,
        ),
        [mode, path] if mode == "resolve" => (Operation::Resolve(None), path),
        [mode, path, after, limit] if mode == "pending" => {
            let after = after.to_str().ok_or(Error("INVALID_ARGUMENTS"))?;
            let limit = limit
                .to_str()
                .and_then(|limit| limit.parse().ok())
                .ok_or(Error("INVALID_ARGUMENTS"))?;
            (Operation::Pending { after, limit }, path)
        }
        [mode, path, evaluation_id, period] if mode == "inspect-day" || mode == "inspect-hour" => {
            let evaluation_id = evaluation_id
                .to_str()
                .filter(|key| valid_key(key))
                .ok_or(Error("INVALID_ARGUMENTS"))?;
            let period = period
                .to_str()
                .and_then(|day| day.parse().ok())
                .ok_or(Error("INVALID_ARGUMENTS"))?;
            (
                Operation::InspectPeriod {
                    evaluation_id,
                    period,
                    hourly: mode == "inspect-hour",
                },
                path,
            )
        }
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
        [mode, path, evaluation_id, request_key, flag, reason]
            if mode == "skip-task" && flag == "--reason" =>
        {
            (
                Operation::Skip {
                    evaluation_id: evaluation_id.to_str().ok_or(INVALID)?,
                    request_key: request_key.to_str().ok_or(INVALID)?,
                    reason: reason.to_str().ok_or(INVALID)?,
                },
                path,
            )
        }
        _ => return Err(Error("INVALID_ARGUMENTS")),
    };
    let config = read_profile(Path::new(path))?;
    let cut = if operation.uses_pinned_cut(&config) {
        None
    } else {
        ordinary_cut(&config)?
    };
    execute_operation(config, operation, cut, landing_registry, admission_guard)
}

pub(crate) fn read_profile(path: &Path) -> Result<Config, Error> {
    Config::read(path, rustix::process::geteuid().as_raw())
}

#[allow(dead_code, reason = "used only by the stock flow-local binary")]
pub(crate) fn provision_root(config: Config, cut: CatalogTaskCut) -> Result<Value, Error> {
    execute_operation(config, Operation::ProvisionRoot, Some(cut), None, None)
}

/// Shared owner operation for direct and selection-scoped ordinary skips.
pub(crate) fn skip_ordinary_occurrence(
    config: &Config,
    schedule: &DailyCivilSchedule<'_>,
    evaluation_id: &str,
    request_key: &str,
    reason: &str,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(), Error> {
    if config.ordinary_root.is_none() {
        return Err(INVALID);
    }
    let mut store =
        SqliteTaskStore::open(&config.native_db).map_err(|_| Error("DAILY_OPERATOR_STORE_OPEN"))?;
    if store.deployment() != &config.deployment() {
        return Err(INVALID);
    }
    store
        .skip_daily_schedule_occurrence(schedule, evaluation_id, request_key, reason, charge)
        .map_err(|error| match error {
            CommandError::Rejected(_) | CommandError::Schedule(_) => {
                Error("DAILY_OPERATOR_SKIP_REFUSED")
            }
            _ => Error("DAILY_OPERATOR_SKIP_UNCONFIRMED"),
        })
}

fn execute_operation(
    config: Config,
    operation: Operation<'_>,
    ordinary_cut: Option<CatalogTaskCut>,
    landing_registry: Option<LandingRegistry>,
    admission_guard: Option<&AdmissionGuard<'_>>,
) -> Result<Value, Error> {
    let wake = matches!(operation, Operation::Wake { .. });
    let evaluate_only = matches!(
        operation,
        Operation::Wake {
            evaluate_only: true
        }
    );
    let provision = matches!(
        operation,
        Operation::Provision { .. } | Operation::ProvisionRoot
    );
    let uid = rustix::process::geteuid().as_raw();
    let request_key = config.request_key();
    let pending = matches!(operation, Operation::Pending { .. });
    let hourly = config.hourly();
    let wake_input = if wake {
        let input = config.wake.as_ref().ok_or(INVALID)?;
        Some((input, input.page_periods(config.cadence())?))
    } else {
        None
    };
    if (matches!(operation, Operation::Provision { .. }) && request_key.is_none())
        || (pending && config.orders().is_some())
        || (!operation.uses_pinned_cut(&config)
            && config.ordinary_root.is_some() != ordinary_cut.is_some())
    {
        return Err(INVALID);
    }
    let deployment = config.deployment();
    let mut budget = 1_000_000usize;
    let mut meter = |n| {
        budget = budget.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    };
    let calendar = config.calendar(&mut meter)?;
    let landing = config.registered_landing();
    let slot = if let Some((landing, day)) = landing {
        let midnight = day.checked_mul(86_400).ok_or(INVALID)?;
        if calendar.resolve_local(midnight, &mut meter)? != [midnight] {
            return Err(INVALID);
        }
        Some(landing.slot(&deployment, day)?)
    } else {
        None
    };
    let typed = config
        .orders()
        .map(|orders| orders.prepare(&deployment.namespace, slot))
        .transpose()?;
    let derived = if let Some(key) = request_key {
        let typed = typed.as_ref().ok_or(INVALID)?;
        Some(if evaluate_only {
            typed.stock_cut(&config, &deployment, key)?
        } else {
            typed.cut(&config, &deployment, key)?
        })
    } else {
        if evaluate_only && !(config.ordinary_root.is_some() && config.has_target_pins()) {
            return Err(INVALID);
        }
        ordinary_cut
    };
    let schedule = config.schedule(&calendar, derived, &mut meter)?;
    if let Some((landing, day)) = landing {
        let verify = landing_registry.ok_or(INVALID)?;
        if provision || wake {
            verify(landing, day)?;
        }
    }
    config.validate_database(uid)?;
    if let Operation::Skip {
        evaluation_id,
        request_key,
        reason,
    } = operation
    {
        skip_ordinary_occurrence(
            &config,
            &schedule,
            evaluation_id,
            request_key,
            reason,
            &mut meter,
        )?;
        return Ok(json!({"status":"skipped","evaluation_id":evaluation_id,
            "request_key":request_key,"reason":reason}));
    }
    if matches!(
        operation,
        Operation::Inspect { .. } | Operation::InspectPeriod { .. } | Operation::Pending { .. }
    ) {
        let store = SqliteTaskStore::open_read_only(&config.native_db)
            .map_err(|_| Error("DAILY_OPERATOR_STORE_OPEN"))?;
        if store.deployment() != &deployment {
            return Err(INVALID);
        }
        if let Operation::Pending { after, limit } = operation {
            return pending_page(
                &store,
                &schedule,
                period_field(hourly),
                after,
                limit,
                &mut meter,
            );
        }
        if let Operation::InspectPeriod {
            evaluation_id,
            period,
            hourly: inspect_hour,
        } = operation
        {
            if config.ordinary_root.is_none() || inspect_hour != hourly {
                return Err(INVALID);
            }
            return inspect_period(
                &store,
                &schedule,
                evaluation_id,
                period_field(hourly),
                period,
                &mut meter,
            );
        }
        let Operation::Inspect {
            evaluation_id,
            request_key,
        } = operation
        else {
            unreachable!("inspection operation");
        };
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
    if matches!(operation, Operation::ProvisionRoot) {
        store
            .provision_daily_ordinary_schedule(&schedule)
            .map_err(|_| Error("DAILY_OPERATOR_PROVISION_REFUSED"))?;
        let target = schedule.target();
        return Ok(json!({
            "status": "provisioned",
            "catalog_cut_digest": schedule.target_digest(),
            "target": {
                "task": target.task, "definition": target.definition,
                "inputs": target.inputs, "output_contract": target.output_contract,
            },
        }));
    }
    if let Operation::Provision { batch } = operation {
        let request_key = request_key.ok_or(INVALID)?;
        let typed = typed.as_ref().ok_or(INVALID)?;
        if batch != typed.is_batch() {
            return Err(INVALID);
        }
        typed
            .provision(&mut store, &schedule, request_key, &mut meter)
            .map_err(|_| Error("DAILY_OPERATOR_PROVISION_REFUSED"))?;
        return Ok(json!({
            "status": "provisioned",
            "request_key": request_key,
            "catalog_cut_digest": schedule.target_digest(),
        }));
    }
    let verified = if wake
        && !evaluate_only
        && let (Some(orders), Some(typed)) = (config.orders(), &typed)
    {
        orders.verify(typed, &config.native_db, &deployment, uid)?
    } else {
        None
    };
    let mut capture_receipt = None;
    let mut data = if wake_input.is_none() {
        let admitted = if let Some(typed) = &typed {
            typed.lookup(&files, &deployment, &schedule, &store, &mut meter)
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
        let (input, page_periods) = wake_input.ok_or(INVALID)?;
        let cursor = store
            .trigger_cursor(schedule.trigger())
            .map_err(|_| Error("DAILY_OPERATOR_CURSOR_READ"))?;
        if input
            .expected_cursor_revision
            .is_some_and(|revision| revision != cursor.revision)
        {
            return Err(Error("DAILY_OPERATOR_STALE_CURSOR"));
        }
        let page = schedule.prepare(&cursor, input.observed_utc, page_periods, &mut meter)?;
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
                page_days: page_periods,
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
                let (status, selected) = if evaluate_only {
                    (
                        if accepted.is_some() {
                            "evaluated"
                        } else {
                            "no_candidate"
                        },
                        None,
                    )
                } else if let Some(command) = selected {
                    let occurrence = command.occurrence();
                    let admission = if let Some(typed) = &typed {
                        typed.admit(&mut files, &command, &mut store, &schedule, &mut meter)
                    } else {
                        if config.ordinary_root.is_some() {
                            // Never admit an occurrence that its own once
                            // scopes already refuse; it could not claim.
                            admission_guard.ok_or(INVALID)?(
                                &store,
                                &schedule,
                                &occurrence.request.key,
                            )?;
                        }
                        files.admit(&command, &mut store, &schedule, &mut meter)
                    }
                    .map_err(wake_error)?;
                    let (status, invocation) = match admission {
                        ScheduleAdmission::Waiting => ("waiting", None),
                        ScheduleAdmission::Skipped => ("skipped", None),
                        ScheduleAdmission::Admitted(invocation) => {
                            if let Some(typed) = &typed {
                                capture_receipt = Some(typed.finish(
                                    &mut store,
                                    &invocation,
                                    verified.as_ref(),
                                )?);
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

pub(super) fn period_field(hourly: bool) -> &'static str {
    if hourly { "hour" } else { "day" }
}

fn pending_page(
    store: &SqliteTaskStore,
    schedule: &DailyCivilSchedule<'_>,
    period_field: &str,
    after: &str,
    limit: u32,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Value, Error> {
    let deployment = store.deployment();
    let mut scope = b"rustflow/daily-pending-page/v1\0".to_vec();
    scope.extend_from_slice(schedule.pin());
    scope.extend_from_slice(deployment.namespace.as_bytes());
    scope.push(0);
    scope.extend_from_slice(deployment.incarnation.as_bytes());
    let binding = blob_digest(&scope);
    let after_revision = if after.is_empty() {
        0
    } else {
        let (bound, revision) = after
            .rsplit_once(':')
            .ok_or(Error("INVALID_DAILY_PENDING_CURSOR"))?;
        revision
            .parse::<i64>()
            .ok()
            .filter(|value| bound == binding && *value > 0 && value.to_string() == revision)
            .ok_or(Error("INVALID_DAILY_PENDING_CURSOR"))?
    };
    let page = store
        .inspect_pending_ordinary_daily_schedule(schedule, after_revision, limit, charge)
        .map_err(|_| INSPECTION_FAILED)?;
    let occurrences = page
        .occurrences
        .into_iter()
        .map(|row| {
            let period = schedule.occurrence_period(&row.request.key)?;
            Ok(json!({"evaluation_id":row.evaluation_id, "request_key":row.request.key, (period_field):period}))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    Ok(json!({
        "occurrences":occurrences,
        "next":page.next.map(|revision| format!("{binding}:{revision}")),
    }))
}

fn inspect_period(
    store: &SqliteTaskStore,
    schedule: &DailyCivilSchedule<'_>,
    evaluation_id: &str,
    period_field: &str,
    period: i64,
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<Value, Error> {
    let Some(evaluation) = store
        .lookup_daily_evaluation(schedule, evaluation_id)
        .map_err(|_| INSPECTION_FAILED)?
    else {
        return Ok(resolution(None));
    };
    let decision = match schedule.verify_period(&evaluation, period, charge)? {
        TickDecision::CivilGap { settled_utc } => {
            json!({"kind":"civil_gap", "settled_utc":settled_utc})
        }
        TickDecision::MissedDeadline { due_utc } => {
            json!({"kind":"missed_deadline", "due_utc":due_utc})
        }
        TickDecision::NotScheduled { settled_utc } => {
            json!({"kind":"not_scheduled", "settled_utc":settled_utc})
        }
        TickDecision::SkippedLate { due_utc } => json!({"kind":"skipped_late", "due_utc":due_utc}),
        TickDecision::Coalesced { due_utc } => json!({"kind":"coalesced", "due_utc":due_utc}),
        TickDecision::Request { due_utc } => {
            let request =
                schedule.occurrence_request(&schedule.period_request_key(period)?, charge)?;
            let occurrence = PendingScheduleOccurrence {
                evaluation_id: evaluation_id.into(),
                request,
            };
            let admission = store
                .lookup_daily_admission(schedule, &occurrence)
                .map_err(|_| INSPECTION_FAILED)?;
            let skip = store
                .lookup_daily_schedule_skip(schedule, &occurrence)
                .map_err(|_| INSPECTION_FAILED)?;
            if let Some(reason) = skip {
                json!({"kind":"skipped", "due_utc":due_utc, "request_key":occurrence.request.key,
                    "reason":reason, "invocation":null})
            } else {
                json!({"kind":"occurrence", "due_utc":due_utc, "request_key":occurrence.request.key,
                    "invocation":admission})
            }
        }
    };
    Ok(resolution(Some(
        json!({"evaluation_id":evaluation_id, (period_field):period, "decision":decision}),
    )))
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

fn wake_error(error: WakeError<CommandError>) -> Error {
    match error {
        WakeError::Input(error) | WakeError::Retention(error) => error,
        WakeError::Acceptance(_) => Error("DAILY_OPERATOR_ACCEPTANCE_UNCONFIRMED"),
        WakeError::Admission(error) => admission_error(&error),
        WakeError::Discovery(_) => Error("DAILY_OPERATOR_DISCOVERY_FAILED"),
        WakeError::Lookup(_) => Error("DAILY_OPERATOR_RESOLUTION_FAILED"),
    }
}

/// A domain rejection or schedule verification failure is returned from
/// inside the admission transaction before commit, so this call admitted
/// nothing. Storage, filesystem and integrity failures can follow or mask a
/// commit and stay unconfirmed: resolve the retained occurrence, never retry.
fn admission_error(error: &CommandError) -> Error {
    match error {
        CommandError::Rejected(Rejection::Stale) => Error("DAILY_OPERATOR_ADMISSION_STALE"),
        CommandError::Rejected(Rejection::Conflict) => Error("DAILY_OPERATOR_ADMISSION_CONFLICT"),
        CommandError::Rejected(Rejection::Invalid) => Error("DAILY_OPERATOR_ADMISSION_INVALID"),
        CommandError::Rejected(Rejection::Inactive) => Error("DAILY_OPERATOR_ADMISSION_INACTIVE"),
        CommandError::Schedule(_) => Error("DAILY_OPERATOR_ADMISSION_SCHEDULE_MISMATCH"),
        _ => Error("DAILY_OPERATOR_ADMISSION_UNCONFIRMED"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_refusals_are_precise_and_uncertainty_stays_unconfirmed() {
        let code = |error| wake_error(WakeError::Admission(error)).0;
        for (rejection, expected) in [
            (Rejection::Stale, "DAILY_OPERATOR_ADMISSION_STALE"),
            (Rejection::Conflict, "DAILY_OPERATOR_ADMISSION_CONFLICT"),
            (Rejection::Invalid, "DAILY_OPERATOR_ADMISSION_INVALID"),
            (Rejection::Inactive, "DAILY_OPERATOR_ADMISSION_INACTIVE"),
        ] {
            assert_eq!(code(CommandError::Rejected(rejection)), expected);
        }
        assert_eq!(
            code(CommandError::Schedule(Error("SCHEDULE_PIN_MISMATCH"))),
            "DAILY_OPERATOR_ADMISSION_SCHEDULE_MISMATCH"
        );
        // A failed SQLite commit (not constructible here), I/O or integrity
        // fault may follow or mask a commit.
        for uncertain in [
            CommandError::Io(std::io::Error::other("lost reply")),
            CommandError::Format,
            CommandError::Artifact(Error("x")),
            CommandError::Selection(Error("x")),
        ] {
            assert_eq!(code(uncertain), "DAILY_OPERATOR_ADMISSION_UNCONFIRMED");
        }
        assert_eq!(
            wake_error(WakeError::Acceptance(CommandError::Rejected(
                Rejection::Stale
            )))
            .0,
            "DAILY_OPERATOR_ACCEPTANCE_UNCONFIRMED"
        );
    }
}
