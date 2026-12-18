//! Explicit one-day wake and exact handoff for a dedicated stock capture.

use super::*;
use flow_core::schedule::{DailyCivilSchedule, DailyCivilSpec, ScheduleAdmission, ScheduleWake};
use flow_model::{Limits, calendar::PinnedCalendar, native_task::trigger_run_id};
use flow_store::schedule_wake::{DailyWakeStore, WakeInput, prepare_wake};
use flow_store_postgres::{
    CatalogTaskCut, SCHEDULED_ORDERS_TASK, TriggerCursor, scheduled_orders_trigger,
};

const DAY: i64 = 86_400;
const LIMITS: Limits = Limits {
    bytes: 4096,
    depth: 8,
    nodes: 32,
    integer_digits: 20,
};

struct Window {
    day: i64,
    trigger: String,
    calendar: PinnedCalendar,
    cut: CatalogTaskCut,
}

impl Window {
    fn new(issued: &Issued, day: i64) -> Result<Self> {
        let midnight = day.checked_mul(DAY).ok_or(Error::CaptureConfig)?;
        let end = midnight.checked_add(2 * DAY).ok_or(Error::CaptureConfig)?;
        // One fixed UTC type (no transitions, leap records, or external TZ data).
        let mut utc = b"TZif\0".to_vec();
        utc.extend_from_slice(&[0; 15]);
        for count in [0u32, 0, 0, 0, 1, 4] {
            utc.extend_from_slice(&count.to_be_bytes());
        }
        utc.extend_from_slice(&[0; 6]);
        utc.extend_from_slice(b"UTC\0");
        let calendar = PinnedCalendar::from_tzif(&utc, midnight, end, LIMITS, &mut |_| Ok(()))
            .map_err(|_| Error::CaptureConfig)?;
        Ok(Self {
            day,
            trigger: scheduled_orders_trigger(issued.predecessor.revision),
            calendar,
            cut: CatalogTaskCut {
                task: SCHEDULED_ORDERS_TASK.into(),
                definition: issued.invocation.definition.clone(),
                inputs: issued.invocation.inputs.clone(),
                output_contract: issued.invocation.output_contract.clone(),
            },
        })
    }

    fn schedule(&self) -> Result<DailyCivilSchedule<'_>> {
        DailyCivilSchedule::new(
            &self.trigger,
            DailyCivilSpec {
                first_day: self.day,
                last_day: self.day,
                second_of_day: 0,
                max_lateness_seconds: DAY as u32,
            },
            &self.calendar,
            &self.cut,
            LIMITS,
            &mut |_| Ok(()),
        )
        .map_err(|_| Error::CaptureConfig)
    }
}

pub(super) fn bind(issued: &mut Issued, day: i64) -> Result<()> {
    let window = Window::new(issued, day)?;
    let schedule = window.schedule()?;
    let key = schedule
        .day_request_key(day)
        .map_err(|_| Error::CaptureConfig)?;
    let run = trigger_run_id(&issued.plan.deployment.namespace, schedule.trigger(), &key)
        .ok_or(Error::CaptureConfig)?;
    issued.invocation = window.cut.invocation(&run).ok_or(Error::CaptureConfig)?;
    issued.commit = format!("{run}:accepted");
    Ok(())
}

pub(super) fn execute(
    operation: &str,
    root: &Path,
    args: &[String],
    input: impl Read,
    endpoint: &SocketEndpoint,
    uid: u32,
) -> Result<u8> {
    let (plan, rest) = args.split_first().ok_or(Error::Usage)?;
    let issued = load(plan.as_ref(), uid)?;
    let day = issued.plan.scheduled_day.ok_or(Error::CaptureConfig)?;
    let window = Window::new(&issued, day)?;
    let schedule = window.schedule()?;
    let mut store =
        PostgresTasks::attach(endpoint.connect(false)?, issued.plan.deployment.clone())?;
    match (operation, rest) {
        ("scheduled-register", []) => {
            store.publish_catalog_task_cut(schedule.target())?;
            store.register_daily_schedule(&schedule)?;
            write_response(
                &json!({"version": 1, "status": "registered", "trigger": schedule.trigger()}),
            )?;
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
                store.deployment(),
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
            let fresh = store.accept_daily_wake(&schedule, &wake)?;
            write_response(&json!({
                "version": 1, "status": if fresh { "evaluated" } else { "evaluation-replay" },
                "evaluation": evaluation_id, "requests": page.evaluation.requests.len(),
            }))?;
        }
        ("scheduled-poll", [evaluation, snapshot, mode @ ..]) => {
            let declaration = super::super::super::read_declaration(mode, input)?;
            issued.check_declaration(declaration.as_deref())?;
            let key = schedule
                .day_request_key(day)
                .map_err(|_| Error::CaptureConfig)?;
            let admission = store.admit_scheduled_local_orders(
                &schedule,
                evaluation,
                &key,
                &issued.predecessor,
                &issued.capture,
                &mut |_| Ok(()),
            )?;
            if admission != ScheduleAdmission::Admitted(issued.invocation.id.clone()) {
                return Err(Error::CompletionUnknown);
            }
            let state = store.read_local_owned_orders_capture(
                &issued.invocation,
                &issued.predecessor,
                &issued.capture,
            )?;
            if let Some((receipt, records)) = state.accepted() {
                return issued.report(receipt, records);
            }
            // The request's one attempt is already unsettled or held: a
            // definite owner, never a second capture. `ordinary-receipt`
            // reads it without a handoff.
            if state.is_unissued() {
                return Err(Error::CompletionUnknown);
            }
            if !state.is_ready() {
                return Err(Error::HandoffClaimed(state.status()));
            }
            issued.require_declaration(declaration.as_deref())?;
            return execute_claim(store, &issued, snapshot.as_ref(), &root.join("cas"), uid);
        }
        _ => return Err(Error::Usage),
    }
    Ok(0)
}
