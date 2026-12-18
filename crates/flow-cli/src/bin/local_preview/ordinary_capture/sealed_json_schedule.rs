//! Explicit enrollment, wake, and one typed SQLite capture handoff.
use super::*;
use flow_core::schedule::{
    DailyCivilSchedule, DailyCivilSpec, PendingScheduleOccurrence, SCHEDULE_TICK_KEY_PREFIX,
    ScheduleWake,
};
use flow_model::{
    calendar::PinnedCalendar,
    native_task::{Rejection, trigger_run_id},
    native_trigger::TriggerCursor,
};
use flow_store::{
    native_task::{CommandError, SealedJsonSchedule, sealed_json_schedule_trigger},
    schedule_wake::{BatchOperands, DailyWakeStore, WakeInput, prepare_wake},
};
use std::io::Read;

const DAY: i64 = 86_400;
const LIMITS: Limits = Limits {
    bytes: 4096,
    depth: 8,
    nodes: 32,
    integer_digits: 20,
};

pub(in crate::runner) fn selects_sqlite(args: &[String], uid: u32) -> Result<bool> {
    let plan = args.first().ok_or(Error::Usage)?;
    let value: Value = read_private_json(plan.as_ref(), uid)?;
    Ok(value["mode"].as_str() == Some(MODE))
}

pub(in crate::runner) fn execute(
    operation: &str,
    root: &Path,
    args: &[String],
    input: impl Read,
    uid: u32,
    reader: SqliteTaskStore,
) -> Result<u8> {
    let (plan, args) = args.split_first().ok_or(Error::Usage)?;
    let issued = Issued::new(read_private_json(plan.as_ref(), uid)?, reader.deployment())?;
    let day = issued.plan.scheduled_day.ok_or(Error::CaptureConfig)?;
    let deployment = reader.deployment().clone();
    let trigger = sealed_json_schedule_trigger(&issued.capture.source, issued.predecessor.revision)
        .ok_or(Error::CaptureConfig)?;
    let operands = SealedJsonSchedule {
        predecessor: &issued.predecessor,
        capture: &issued.capture,
        batch: issued.batch.as_ref().map(|batch| BatchOperands {
            predecessor: &issued.predecessor,
            capture: &issued.capture,
            outputs: &batch.outputs,
            bundle: &batch.bundle,
        }),
    };
    let calendar = one_day_utc_calendar(day, LIMITS)?;
    let spec = DailyCivilSpec {
        first_day: day,
        last_day: day,
        second_of_day: 0,
        max_lateness_seconds: DAY as u32,
    };
    let midnight = day.checked_mul(DAY).ok_or(Error::CaptureConfig)?;
    let key = format!("{SCHEDULE_TICK_KEY_PREFIX}{midnight}");
    let cut = operands.cut(&deployment, &trigger, &key)?;
    let schedule =
        DailyCivilSchedule::new(&trigger, spec, &calendar, &cut, LIMITS, &mut |_| Ok(()))
            .map_err(|_| Error::CaptureConfig)?;
    if schedule
        .day_request_key(day)
        .map_err(|_| Error::CaptureConfig)?
        != key
    {
        return Err(Error::CaptureConfig);
    }
    let db = root.join("native.sqlite");
    match (operation, args) {
        ("scheduled-register", []) => {
            drop(reader);
            let mut writer = store::open_sqlite_worker(&db, &deployment)?;
            writer.provision_sealed_json_schedule(&schedule, &key, &operands)?;
            write_response(&json!({"version": 1, "status": "registered", "trigger": trigger}))?;
        }
        ("scheduled-wake", [observed]) => {
            let observed_utc = observed.parse().map_err(|_| Error::Usage)?;
            let cursor = TriggerCursor::default();
            let ScheduleWake::Prepared(page) = schedule
                .prepare(&cursor, observed_utc, 1, &mut |_| Ok(()))
                .map_err(|_| Error::CaptureConfig)?
            else {
                return Err(Error::CaptureConfig);
            };
            let evaluation_id = &page.evaluation.id;
            let wake = prepare_wake(
                &deployment,
                &schedule,
                WakeInput {
                    original_cursor: &cursor,
                    observed_utc,
                    page_days: 1,
                    evaluation_id: Some(evaluation_id),
                },
                &mut |_| Ok(()),
            )
            .map_err(|_| Error::CaptureConfig)?;
            drop(reader);
            let mut writer = store::open_sqlite_worker(&db, &deployment)?;
            let fresh = writer.accept_daily_wake(&schedule, &wake)?;
            write_response(&json!({
                "version": 1, "status": if fresh { "evaluated" } else { "evaluation-replay" },
                "evaluation": evaluation_id, "requests": page.evaluation.requests.len(),
            }))?;
        }
        ("scheduled-poll", [evaluation, snapshot, mode @ ..]) => {
            let declaration = match mode {
                [] => None,
                [mode] if mode == "sealed-json-declaration" => Some(Declaration::SealedJson(
                    super::super::super::read_declaration_bytes(input)?,
                )),
                _ => return Err(Error::CaptureConfig),
            };
            issued.check_request(snapshot.as_ref(), declaration.as_ref())?;
            let occurrence = PendingScheduleOccurrence {
                evaluation_id: evaluation.clone(),
                request: schedule
                    .occurrence_request(&key, &mut |_| Ok(()))
                    .map_err(|_| Error::CaptureConfig)?,
            };
            let run = trigger_run_id(&deployment.namespace, &trigger, &key)
                .ok_or(Error::CaptureConfig)?;
            let invocation = cut.invocation(&run).ok_or(Error::CaptureConfig)?;
            let state = reader.read_sealed_json_occurrence(&schedule, &occurrence, &operands)?;
            let status = match state {
                SealedJsonCaptureState::Accepted(receipt, records) => {
                    return report_receipt(&issued.capture, &receipt, &records);
                }
                SealedJsonCaptureState::Held => "held",
                SealedJsonCaptureState::Unsettled => "unsettled",
                SealedJsonCaptureState::Unissued => "unissued",
            };
            if declaration.is_none() {
                return report_status(&issued.capture, &invocation.id, status);
            }
            // An unsettled or held occurrence already has its one attempt.
            if status != "unissued" {
                return Err(Error::HandoffClaimed(status));
            }
            drop(reader);
            let mut writer = store::open_sqlite_worker(&db, &deployment)?;
            let admitted =
                match writer.claim_sealed_json_occurrence(&schedule, &occurrence, &operands) {
                    Ok(admitted) => admitted,
                    // A concurrent handoff of this occurrence may have claimed it
                    // first. Report its retained outcome exactly as a repeat would:
                    // the original receipt, or the definite conflict.
                    Err(CommandError::Rejected(Rejection::Conflict)) => {
                        drop(writer);
                        let reader = store::open_sqlite_read_only(&db)?;
                        return match reader.read_sealed_json_occurrence(
                            &schedule,
                            &occurrence,
                            &operands,
                        )? {
                            SealedJsonCaptureState::Accepted(receipt, records) => {
                                report_receipt(&issued.capture, &receipt, &records)
                            }
                            SealedJsonCaptureState::Unsettled => {
                                Err(Error::HandoffClaimed("unsettled"))
                            }
                            SealedJsonCaptureState::Held => Err(Error::HandoffClaimed("held")),
                            // Not this occurrence's admission (for example another
                            // owner of the source position): the original refusal.
                            SealedJsonCaptureState::Unissued => Err(Error::Native),
                        };
                    }
                    Err(error) => return Err(error.into()),
                };
            check_admission(&invocation, &admitted, &deployment)?;
            let receipt = complete_sqlite_claim(
                &mut writer,
                &issued.capture,
                &issued.predecessor,
                &format!("{run}:accepted"),
                admitted,
                |deadline| issued.prepare(&root.join("cas"), uid, deadline),
            )?;
            drop(writer);
            let reader = store::open_sqlite_read_only(&db)?;
            let SealedJsonCaptureState::Accepted(original, records) =
                reader.read_sealed_json_occurrence(&schedule, &occurrence, &operands)?
            else {
                return Err(Error::CompletionUnknown);
            };
            if receipt != *original {
                return Err(Error::CompletionUnknown);
            }
            return report_receipt(&issued.capture, &original, &records);
        }
        _ => return Err(Error::Usage),
    }
    Ok(0)
}

pub(in crate::runner) fn one_day_utc_calendar(day: i64, limits: Limits) -> Result<PinnedCalendar> {
    let midnight = day.checked_mul(DAY).ok_or(Error::CaptureConfig)?;
    let end = midnight.checked_add(2 * DAY).ok_or(Error::CaptureConfig)?;
    // One UTC type, with no transitions, leap records, or external TZ data.
    let mut utc = b"TZif\0".to_vec();
    utc.extend_from_slice(&[0; 15]);
    for count in [0u32, 0, 0, 0, 1, 4] {
        utc.extend_from_slice(&count.to_be_bytes());
    }
    utc.extend_from_slice(&[0; 6]);
    utc.extend_from_slice(b"UTC\0");
    PinnedCalendar::from_tzif(&utc, midnight, end, limits, &mut |_| Ok(()))
        .map_err(|_| Error::CaptureConfig)
}
