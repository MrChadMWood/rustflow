//! Bounded selections over the existing stock daily queue.
use super::{BINDING, NATIVE, read_evidence, read_profile, read_result, read_root, run};
use crate::{
    private_operator_config::read_private_config,
    schedule_operator::{orders_capture::Prepared, skip_ordinary_occurrence},
};
use flow_core::schedule::{DailyCivilSchedule, PendingScheduleOccurrence, ScheduleAdmission};
use flow_model::{
    Error,
    identity::blob_digest,
    native_task::{Deployment, TaskCommands},
};
use flow_store::{
    native_task::{CatalogRecoveryHold, SqliteTaskStore},
    schedule_wake::{DailyWakeStore, RetainedWakeAdmission},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{ffi::OsString, path::Path};

const MAX_MEMBERS: usize = 4;
const FORMAT: &str = "rustflow/ordinary-daily-backfill/v1";
const CAPTURE_FORMAT: &str = "rustflow/orders-capture-daily-backfill/v1";
const INVALID: Error = Error("INVALID_DAILY_BACKFILL_SELECTION");
const NOT_SELECTED: Error = Error("DAILY_BACKFILL_DAY_NOT_SELECTED");

enum Action<'a> {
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
    day: i64,
    evaluation_id: String,
    request_key: String,
    due_utc: i64,
}

impl Selection {
    fn pin(&self) -> Result<String, Error> {
        Ok(blob_digest(&serde_json::to_vec(self).map_err(|_| INVALID)?))
    }

    fn check_order(&self) -> Result<(), Error> {
        if !(1..=MAX_MEMBERS).contains(&self.members.len())
            || !self
                .members
                .windows(2)
                .all(|pair| pair[0].day < pair[1].day)
        {
            return Err(INVALID);
        }
        Ok(())
    }
}

fn point(
    store: &SqliteTaskStore,
    schedule: &DailyCivilSchedule<'_>,
    evaluation: &str,
    day: i64,
    meter: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<(PendingScheduleOccurrence, i64), Error> {
    store
        .inspect_daily_backfill_member(schedule, evaluation, day, meter)
        .map_err(|_| INVALID)
}

pub(super) fn execute(mode: &OsString, args: &[OsString]) -> Result<Value, Error> {
    let [profile, operands @ ..] = args else {
        return Err(INVALID);
    };
    let config = read_profile(Path::new(profile))?;
    let deployment = config.deployment();
    let (capture, cut) = match (config.orders(), config.request_key()) {
        (Some(orders), Some(key)) => {
            let prepared = orders.prepare(&deployment.namespace)?;
            let cut = prepared.stock_cut(&config, &deployment, key)?;
            (Some((orders, key, prepared)), Some(cut))
        }
        (None, None) if config.ordinary_root.is_some() && config.has_target_pins() => (None, None),
        _ => return Err(INVALID),
    };
    let format = if capture.is_some() {
        CAPTURE_FORMAT
    } else {
        FORMAT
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
    let db = &config.native_db;
    let reader = SqliteTaskStore::open_read_only(db).map_err(|_| NATIVE)?;
    if reader.deployment() != &deployment {
        return Err(BINDING);
    }
    let exact_member = |evaluation: &str, day, meter: &mut _| {
        let (occurrence, due_utc) = point(&reader, &schedule, evaluation, day, meter)?;
        if capture
            .as_ref()
            .is_some_and(|(_, key, _)| *key != occurrence.request.key)
        {
            return Err(INVALID);
        }
        Ok((occurrence, due_utc))
    };
    if mode == "backfill-select" {
        if !(1..=MAX_MEMBERS).contains(&operands.len()) {
            return Err(INVALID);
        }
        let mut members = Vec::with_capacity(operands.len());
        for operand in operands {
            let (evaluation, day) = operand
                .to_str()
                .and_then(|selector| selector.rsplit_once(':'))
                .ok_or(INVALID)?;
            let day = day.parse().map_err(|_| INVALID)?;
            let (occurrence, due_utc) = exact_member(evaluation, day, &mut meter)?;
            members.push(Member {
                day,
                evaluation_id: occurrence.evaluation_id,
                request_key: occurrence.request.key,
                due_utc,
            });
        }
        members.sort_unstable_by_key(|member| member.day);
        let selection = Selection {
            format: format.into(),
            deployment,
            trigger: schedule.trigger().into(),
            schedule_pin: *schedule.pin(),
            catalog_cut_digest: schedule.target_digest().into(),
            members,
        };
        selection.check_order()?;
        return Ok(json!(SelectionFile {
            pin: selection.pin()?,
            selection
        }));
    }
    let (path, pin, selected_action) = match operands {
        [path, pin] if mode == "backfill-inspect" => (path, pin, None),
        [path, pin, day, flag, value] => {
            let day = day
                .to_str()
                .and_then(|day| day.parse::<i64>().ok())
                .ok_or(INVALID)?;
            let action = match mode.to_str() {
                Some("backfill-launch") if flag == "--python" => Action::Launch(Path::new(value)),
                Some("backfill-skip") if flag == "--reason" => {
                    Action::Skip(value.to_str().ok_or(INVALID)?)
                }
                _ => return Err(INVALID),
            };
            (path, pin, Some((day, action)))
        }
        _ => return Err(INVALID),
    };
    let sealed: SelectionFile =
        read_private_config(Path::new(path), uid, 8192).map_err(|_| INVALID)?;
    let selection = &sealed.selection;
    selection.check_order()?;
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
        let (occurrence, due_utc) = exact_member(&member.evaluation_id, member.day, &mut meter)?;
        if occurrence.request.key != member.request_key || due_utc != member.due_utc {
            return Err(INVALID);
        }
        exact.push((member.day, occurrence));
    }
    let Some((day, action)) = selected_action else {
        let progress = exact
            .iter()
            .map(|(day, occurrence)| {
                let execution = if let Some((_, _, typed)) = &capture {
                    capture_progress(typed, &reader, &schedule, occurrence)?
                        .unwrap_or_else(not_observed_admitted)
                } else {
                    progress(&reader, &schedule, occurrence)?
                };
                Ok(json!({"day":day, "execution":execution}))
            })
            .collect::<Result<Vec<_>, Error>>()?;
        return Ok(json!({"pin":sealed.pin, "selection":selection, "progress":progress}));
    };
    let (_, occurrence) = exact
        .into_iter()
        .find(|(member, _)| *member == day)
        .ok_or(NOT_SELECTED)?;
    let python = match action {
        Action::Launch(python) => python,
        Action::Skip(reason) => {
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
                json!({"status":"skipped", "invocation":null, "pin":sealed.pin, "day":day,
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
            ScheduleAdmission::Skipped => return Err(NATIVE),
        };
        let receipt = typed.finish(&mut writer, &invocation, verified.as_ref())?;
        return Ok(json!({"status":"accepted","receipt":receipt}));
    }
    // Check the exact retained plan before admitting. Inspection and settled
    // readback need only the pinned profile and native store.
    let status = progress(&reader, &schedule, &occurrence)?;
    if matches!(
        status["status"].as_str(),
        Some("accepted" | "skipped" | "held")
    ) {
        return Ok(status);
    }
    let root = read_root(&config)?.ok_or(INVALID)?;
    if root.catalog_cut() != schedule.target() || !python.is_absolute() {
        return Err(BINDING);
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
        Some(python),
    )
}

fn capture_progress(
    typed: &Prepared,
    store: &SqliteTaskStore,
    schedule: &DailyCivilSchedule<'_>,
    occurrence: &PendingScheduleOccurrence,
) -> Result<Option<Value>, Error> {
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
        return read_result(store, read_evidence(store, &invocation)?);
    }
    if let Some(reason) = store
        .lookup_daily_schedule_skip(schedule, occurrence)
        .map_err(|_| NATIVE)?
    {
        return Ok(json!({"status":"skipped","invocation":null,"reason":reason}));
    }
    Ok(not_observed_admitted())
}
