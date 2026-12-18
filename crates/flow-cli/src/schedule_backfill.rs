//! Bounded selections over the existing stock schedule queue.
use super::{
    BINDING, NATIVE, RootAction, read_evidence, read_profile, read_result, read_root,
    refuse_retained_once, run,
};
use crate::{
    private_operator_config::read_private_config,
    schedule_operator::{orders_capture::Prepared, period_field, skip_ordinary_occurrence},
};
use flow_core::schedule::{
    DailyCivilSchedule, MAX_SCHEDULE_BACKFILL_MEMBERS, PendingScheduleOccurrence, ScheduleAdmission,
};
use flow_model::{
    Error,
    identity::blob_digest,
    native_task::{Deployment, TaskCommands},
};
use flow_store::{
    native_task::{CatalogRecoveryHold, CommandError, SqliteTaskStore},
    schedule_wake::{DailyWakeStore, RetainedWakeAdmission},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path};

const FORMAT: &str = "rustflow/ordinary-daily-backfill/v1";
const HOURLY_FORMAT: &str = "rustflow/ordinary-hourly-backfill/v1";
const CAPTURE_FORMAT: &str = "rustflow/orders-capture-daily-backfill/v1";
const INVALID: Error = Error("INVALID_DAILY_BACKFILL_SELECTION");
const NOT_SELECTED: Error = Error("DAILY_BACKFILL_DAY_NOT_SELECTED");
const HOUR_NOT_SELECTED: Error = Error("HOURLY_BACKFILL_HOUR_NOT_SELECTED");
const CANCEL_REFUSED: Error = Error("DAILY_BACKFILL_CANCEL_REFUSED");
const CANCEL_UNCONFIRMED: Error = Error("DAILY_BACKFILL_CANCEL_UNCONFIRMED");

enum Action<'a> {
    Inspect,
    Member(i64, MemberAction<'a>),
    Cancel(&'a str),
}

enum MemberAction<'a> {
    Launch(&'a Path),
    Skip(&'a str),
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SelectionFile {
    pin: String,
    selection: Selection,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    format: String,
    deployment: Deployment,
    trigger: String,
    schedule_pin: [u8; 32],
    catalog_cut_digest: String,
    members: Vec<Member>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Member {
    #[serde(skip_serializing_if = "Option::is_none")]
    day: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    hour: Option<i64>,
    evaluation_id: String,
    request_key: String,
    due_utc: i64,
}

impl Member {
    fn period(&self, hourly: bool) -> Result<i64, Error> {
        match (hourly, self.day, self.hour) {
            (false, Some(day), None) => Ok(day),
            (true, None, Some(hour)) => Ok(hour),
            _ => Err(INVALID),
        }
    }
}

impl Selection {
    fn pin(&self) -> Result<String, Error> {
        Ok(blob_digest(&serde_json::to_vec(self).map_err(|_| INVALID)?))
    }

    fn check_order(&self, hourly: bool) -> Result<(), Error> {
        if !(1..=MAX_SCHEDULE_BACKFILL_MEMBERS).contains(&self.members.len()) {
            return Err(INVALID);
        }
        let mut previous = None;
        for member in &self.members {
            let period = member.period(hourly)?;
            if previous.is_some_and(|prior| prior >= period) {
                return Err(INVALID);
            }
            previous = Some(period);
        }
        Ok(())
    }
}

fn point(
    store: &SqliteTaskStore,
    schedule: &DailyCivilSchedule<'_>,
    evaluation: &str,
    period: i64,
    inspect_capture: bool,
    meter: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(PendingScheduleOccurrence, i64), Error> {
    if inspect_capture {
        store.inspect_capture_backfill_member(schedule, evaluation, period, meter)
    } else {
        store.inspect_daily_backfill_member(schedule, evaluation, period, meter)
    }
    .map_err(|_| INVALID)
}

pub(super) fn execute(mode: &OsString, args: &[OsString]) -> Result<Value, Error> {
    let [profile, operands @ ..] = args else {
        return Err(INVALID);
    };
    let config = read_profile(Path::new(profile))?;
    if config.registered_landing().is_some() {
        return Err(INVALID);
    }
    let deployment = config.deployment();
    let (capture, cut) = match (config.orders(), config.request_key()) {
        (Some(orders), Some(key)) => {
            let prepared = orders.prepare(&deployment.namespace, None)?;
            let cut = prepared.stock_cut(&config, &deployment, key)?;
            (Some((orders, key, prepared)), Some(cut))
        }
        (None, None) if config.ordinary_root.is_some() && config.has_target_pins() => (None, None),
        _ => return Err(INVALID),
    };
    let uid = rustix::process::geteuid().as_raw();
    config.validate_database(uid)?;
    let mut budget = 1_000_000usize;
    let mut meter = |units| {
        budget = budget.checked_sub(units).ok_or(Error("RESOURCE_LIMIT"))?;
        Ok(())
    };
    let calendar = config.calendar(&mut meter)?;
    let schedule = config.schedule(&calendar, cut, &mut meter)?;
    let hourly = schedule.cadence().is_hourly();
    let period_field = period_field(hourly);
    let format = match (hourly, capture.is_some()) {
        (true, false) => HOURLY_FORMAT,
        (false, true) => CAPTURE_FORMAT,
        (false, false) => FORMAT,
        (true, true) => return Err(INVALID),
    };
    let db = &config.native_db;
    let reader = SqliteTaskStore::open_read_only(db).map_err(|_| NATIVE)?;
    if reader.deployment() != &deployment {
        return Err(BINDING);
    }
    let exact_member = |evaluation: &str, period, meter: &mut _| {
        let (occurrence, due_utc) = point(
            &reader,
            &schedule,
            evaluation,
            period,
            mode == "backfill-inspect" && capture.is_some(),
            meter,
        )?;
        if capture
            .as_ref()
            .is_some_and(|(_, key, _)| *key != occurrence.request.key)
        {
            return Err(INVALID);
        }
        Ok((occurrence, due_utc))
    };
    if mode == "backfill-select" {
        if !(1..=MAX_SCHEDULE_BACKFILL_MEMBERS).contains(&operands.len()) {
            return Err(INVALID);
        }
        let mut members = Vec::with_capacity(operands.len());
        for operand in operands {
            let (evaluation, period) = operand
                .to_str()
                .and_then(|selector| selector.rsplit_once(':'))
                .ok_or(INVALID)?;
            let period = period.parse().map_err(|_| INVALID)?;
            let (occurrence, due_utc) = exact_member(evaluation, period, &mut meter)?;
            members.push(Member {
                day: (!hourly).then_some(period),
                hour: hourly.then_some(period),
                evaluation_id: occurrence.evaluation_id,
                request_key: occurrence.request.key,
                due_utc,
            });
        }
        members.sort_unstable_by_key(|member| (member.day, member.hour));
        let selection = Selection {
            format: format.into(),
            deployment,
            trigger: schedule.trigger().into(),
            schedule_pin: *schedule.pin(),
            catalog_cut_digest: schedule.target_digest().into(),
            members,
        };
        selection.check_order(hourly)?;
        return Ok(json!(SelectionFile {
            pin: selection.pin()?,
            selection
        }));
    }
    let (path, pin, action) = match operands {
        [path, pin] if mode == "backfill-inspect" => (path, pin, Action::Inspect),
        [path, pin, flag, reason] if mode == "backfill-cancel" && flag == "--reason" => {
            (path, pin, Action::Cancel(reason.to_str().ok_or(INVALID)?))
        }
        [path, pin, period, flag, value] => {
            let period = period
                .to_str()
                .and_then(|period| period.parse::<i64>().ok())
                .ok_or(INVALID)?;
            let action = match mode.to_str() {
                Some("backfill-launch") if flag == "--python" => {
                    MemberAction::Launch(Path::new(value))
                }
                Some("backfill-skip") if flag == "--reason" => {
                    MemberAction::Skip(value.to_str().ok_or(INVALID)?)
                }
                _ => return Err(INVALID),
            };
            (path, pin, Action::Member(period, action))
        }
        _ => return Err(INVALID),
    };
    let sealed: SelectionFile =
        read_private_config(Path::new(path), uid, 8192).map_err(|_| INVALID)?;
    let selection = &sealed.selection;
    selection.check_order(hourly)?;
    if pin.to_str() != Some(sealed.pin.as_str())
        || sealed.pin != selection.pin()?
        || selection.format != format
        || selection.deployment != deployment
        || selection.trigger != schedule.trigger()
        || &selection.schedule_pin != schedule.pin()
        || selection.catalog_cut_digest != schedule.target_digest()
    {
        return Err(INVALID);
    }
    let mut exact = Vec::with_capacity(selection.members.len());
    for member in &selection.members {
        let period = member.period(hourly)?;
        let (occurrence, due_utc) = exact_member(&member.evaluation_id, period, &mut meter)?;
        if occurrence.request.key != member.request_key || due_utc != member.due_utc {
            return Err(INVALID);
        }
        exact.push((period, occurrence));
    }
    let (period, action) = match action {
        Action::Inspect => {
            let progress = exact
                .iter()
                .map(|(period, occurrence)| {
                    let execution = if let Some((_, _, typed)) = &capture {
                        capture_progress(typed, &reader, &schedule, occurrence)?
                            .unwrap_or_else(not_observed_admitted)
                    } else {
                        progress(&reader, &schedule, occurrence)?
                    };
                    Ok(json!({(period_field):period, "execution":execution}))
                })
                .collect::<Result<Vec<_>, Error>>()?;
            return Ok(json!({"pin":sealed.pin, "selection":selection, "progress":progress}));
        }
        Action::Cancel(reason) => {
            let members: Vec<_> = exact
                .into_iter()
                .map(|(_, occurrence)| occurrence)
                .collect();
            let mut writer = SqliteTaskStore::open(db).map_err(|_| CANCEL_UNCONFIRMED)?;
            if writer.deployment() != &deployment {
                return Err(BINDING);
            }
            let result = if let Some((_, _, typed)) = &capture {
                let [occurrence] = members.as_slice() else {
                    return Err(CANCEL_REFUSED);
                };
                typed.cancel_selected(
                    &mut writer,
                    &deployment,
                    &schedule,
                    occurrence,
                    reason,
                    &mut meter,
                )
            } else {
                writer.cancel_pending_schedule_backfill(&schedule, &members, reason, &mut meter)
            };
            result.map_err(|error| match error {
                CommandError::Rejected(_) | CommandError::Schedule(_) => CANCEL_REFUSED,
                _ => CANCEL_UNCONFIRMED,
            })?;
            return Ok(json!({
                "status":"cancelled","pin":sealed.pin,"members":selection.members,"reason":reason
            }));
        }
        Action::Member(period, action) => (period, action),
    };
    let (_, occurrence) = exact
        .into_iter()
        .find(|(member, _)| *member == period)
        .ok_or(if hourly {
            HOUR_NOT_SELECTED
        } else {
            NOT_SELECTED
        })?;
    let python = match action {
        MemberAction::Launch(python) => python,
        MemberAction::Skip(reason) => {
            if capture.is_some() {
                return Err(Error("DAILY_OPERATOR_SKIP_REFUSED"));
            }
            skip_ordinary_occurrence(
                &config,
                &schedule,
                &occurrence.evaluation_id,
                &occurrence.request.key,
                reason,
                &mut meter,
            )?;
            return Ok(
                json!({"status":"skipped", "invocation":null, "pin":sealed.pin, (period_field):period,
                "evaluation_id":occurrence.evaluation_id, "request_key":occurrence.request.key,
                "reason":reason}),
            );
        }
    };
    if let Some((orders, _, typed)) = &capture {
        // Any retained admission, even without a receipt, belongs to the
        // original caller. Only a fresh acknowledgment can start capture.
        if let Some(status) = capture_progress(typed, &reader, &schedule, &occurrence)? {
            return Ok(status);
        }
        let verified = orders.verify(typed, db, &deployment, uid)?;
        let mut writer = SqliteTaskStore::open(db).map_err(|_| NATIVE)?;
        let invocation = match typed.admit_selected(
            &mut writer,
            &deployment,
            &schedule,
            &occurrence,
            &mut meter,
        )? {
            ScheduleAdmission::Waiting => return Ok(json!({"status":"waiting","invocation":null})),
            ScheduleAdmission::Admitted(invocation) => invocation,
            ScheduleAdmission::Skipped => {
                return capture_progress(typed, &reader, &schedule, &occurrence)?.ok_or(NATIVE);
            }
        };
        let receipt = typed.finish(&mut writer, &invocation, verified.as_ref())?;
        return Ok(json!({"status":"accepted","receipt":receipt}));
    }
    // Check the exact retained plan before admitting. Inspection and settled
    // readback need only the pinned profile and native store.
    let status = progress(&reader, &schedule, &occurrence)?;
    let state = status["status"].as_str();
    if matches!(state, Some("accepted" | "skipped")) {
        return Ok(status);
    }
    let root = read_root(&config)?.ok_or(INVALID)?;
    // A held once root is never relaunched by a backfill: the exact launch
    // below refuses with the once code unless a recorded deliberate repeat
    // of this hold exists. Other held roots keep their readback.
    if state == Some("held") && !root.has_once() {
        return Ok(status);
    }
    if root.catalog_cut() != schedule.target() || !python.is_absolute() {
        return Err(BINDING);
    }
    if state == Some("not_observed_admitted") {
        // Do not admit an occurrence whose once scope another invocation
        // already retains; the selection may skip it instead.
        refuse_retained_once(&root, &reader, &schedule, &occurrence.request.key)?;
    }
    let mut writer = SqliteTaskStore::open(db).map_err(|_| NATIVE)?;
    if writer.deployment() != &deployment {
        return Err(BINDING);
    }
    let admission = writer
        .admit_daily(&schedule, &occurrence, &mut meter)
        .map_err(|_| NATIVE)?;
    drop(writer);
    let invocation = match admission {
        ScheduleAdmission::Waiting => return Ok(json!({"status":"waiting","invocation":null})),
        ScheduleAdmission::Skipped => return progress(&reader, &schedule, &occurrence),
        ScheduleAdmission::Admitted(invocation) => invocation,
    };
    run(
        &root,
        db,
        &reader,
        &schedule,
        RetainedWakeAdmission {
            evaluation_id: occurrence.evaluation_id,
            request_key: occurrence.request.key,
            invocation,
        },
        RootAction::Launch(python),
    )
}

fn capture_progress(
    typed: &Prepared,
    store: &SqliteTaskStore,
    schedule: &DailyCivilSchedule<'_>,
    occurrence: &PendingScheduleOccurrence,
) -> Result<Option<Value>, Error> {
    if let Some(reason) = store
        .lookup_daily_schedule_skip(schedule, occurrence)
        .map_err(|_| NATIVE)?
    {
        return Ok(Some(
            json!({"status":"cancelled","invocation":null,"reason":reason}),
        ));
    }
    let Some(id) = typed.lookup_selected(store, schedule, occurrence)? else {
        return Ok(None);
    };
    let evidence = read_evidence(store, &id)?;
    let progress = match (evidence.accepted, evidence.recovery_hold) {
        (Some(receipt), None) => {
            let receipt = typed.resolve_receipt(store, &id, receipt)?;
            json!({"status":"accepted","receipt":receipt})
        }
        (None, None) => json!({"status":"inconclusive","invocation":id}),
        (None, Some(CatalogRecoveryHold::Unscoped { attempt, epoch, .. })) => {
            json!({"status":"held","invocation":id,"hold":{"attempt":attempt,"epoch":epoch}})
        }
        (None, Some(CatalogRecoveryHold::Scoped(hold))) => {
            json!({"status":"held","invocation":id,"hold":{
                "attempt":hold.summary.attempt, "epoch":hold.summary.epoch,
                "generation":hold.summary.generation
            }})
        }
        _ => return Err(NATIVE),
    };
    Ok(Some(progress))
}

fn not_observed_admitted() -> Value {
    json!({"status":"not_observed_admitted","invocation":null})
}

fn progress(
    store: &SqliteTaskStore,
    schedule: &DailyCivilSchedule<'_>,
    occurrence: &PendingScheduleOccurrence,
) -> Result<Value, Error> {
    if let Some(invocation) = store
        .lookup_daily_admission(schedule, occurrence)
        .map_err(|_| NATIVE)?
    {
        return read_result(store, read_evidence(store, &invocation)?, None);
    }
    if let Some(reason) = store
        .lookup_daily_schedule_skip(schedule, occurrence)
        .map_err(|_| NATIVE)?
    {
        return Ok(json!({"status":"skipped","invocation":null,"reason":reason}));
    }
    Ok(not_observed_admitted())
}
