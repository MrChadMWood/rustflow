use flow_core::schedule::{
    CivilCadence, DailyCivilSchedule, HourlyFold, HourlySpec, PreparedSchedulePage, ScheduleWake,
    TickDecision,
};
use flow_model::{
    Error, Limits,
    calendar::PinnedCalendar,
    identity::blob_digest,
    native_trigger::{CatalogTaskCut, TriggerCursor},
};

const LIMITS: Limits = Limits {
    bytes: 16 * 1024,
    depth: 32,
    nodes: 4096,
    integer_digits: 64,
};
const HOUR: i64 = 3600;
const SPRING: i64 = 19_792 * 24;
const AUTUMN: i64 = 20_030 * 24;

fn calendar() -> PinnedCalendar {
    PinnedCalendar::from_tzif_with_future_rules(
        include_bytes!("../../../tests/fixtures/calendar/monthly/America_Havana.tzif"),
        1_704_067_200,
        1_735_689_600,
        LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap()
}

fn schedule(calendar: &PinnedCalendar, first_hour: i64) -> DailyCivilSchedule<'_> {
    DailyCivilSchedule::with_hourly_cadence(
        "havana",
        HourlySpec {
            first_hour,
            last_hour: first_hour + 2,
            second_of_hour: 0,
            max_lateness_seconds: 0,
        },
        CivilCadence::HourlyCivil {
            fold: HourlyFold::First,
        },
        calendar,
        &CatalogTaskCut {
            task: "work".to_owned(),
            definition: blob_digest(b"definition"),
            inputs: blob_digest(b"inputs"),
            output_contract: blob_digest(b"output"),
        },
        LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap()
}

fn initial() -> TriggerCursor {
    TriggerCursor {
        revision: 0,
        value: vec![],
    }
}

fn prepared(wake: ScheduleWake) -> PreparedSchedulePage {
    let ScheduleWake::Prepared(page) = wake else {
        panic!("expected a prepared schedule page, got {wake:?}");
    };
    page
}

fn retained(page: &PreparedSchedulePage) -> TriggerCursor {
    TriggerCursor {
        revision: page.evaluation.expected_revision + 1,
        value: page.evaluation.next_cursor.clone(),
    }
}

#[test]
fn gap_tie_on_or_across_pages_preserves_the_request_and_rejects_changed_entry() {
    let calendar = calendar();
    let schedule = schedule(&calendar, SPRING);
    let cut = (SPRING + 5) * HOUR;
    let mut charge = |_| Ok(());
    assert_eq!(
        schedule.prepare(&initial(), cut - 1, 2, &mut charge),
        Ok(ScheduleWake::NotDue {
            eligible_at_utc: cut
        })
    );
    let tied = prepared(schedule.prepare(&initial(), cut, 2, &mut charge).unwrap());
    assert_eq!(
        tied.decisions,
        [
            TickDecision::CivilGap { settled_utc: cut },
            TickDecision::Request { due_utc: cut }
        ]
    );
    let gap = prepared(schedule.prepare(&initial(), cut, 1, &mut charge).unwrap());
    assert!(gap.evaluation.requests.is_empty());
    let split = prepared(
        schedule
            .prepare(&retained(&gap), cut, 1, &mut charge)
            .unwrap(),
    );
    assert_eq!(split.first_period, SPRING + 1);
    assert_eq!(tied.evaluation.requests, split.evaluation.requests);
    let key = &tied.evaluation.requests[0].key;
    assert_eq!(key, &format!("schedule-tick-v1:{}", (SPRING + 1) * HOUR));
    assert!(schedule.occurrence_day(key).is_err());
    assert_eq!(
        schedule.prepare(&retained(&tied), cut - 1, 1, &mut charge),
        Err(Error("SCHEDULE_WAKE_REGRESSED"))
    );
    let next = prepared(
        schedule
            .prepare(&retained(&tied), cut + HOUR, 1, &mut charge)
            .unwrap(),
    );
    assert_eq!(next.first_period, SPRING + 2);

    // Preserve ordering and page shape while forging either a tag or the
    // gap's settlement second. Neither can advance the retained cursor.
    let end = tied.evaluation.next_cursor.len();
    let mut wrong_tag = retained(&tied);
    wrong_tag.value[end - 18] = 2;
    let mut wrong_time = retained(&tied);
    wrong_time.value[end - 17..end - 9].copy_from_slice(&(cut - 1).to_be_bytes());
    for forged in [wrong_tag, wrong_time] {
        assert_eq!(
            schedule.prepare(&forged, cut + HOUR, 1, &mut charge),
            Err(Error("INVALID_SCHEDULE_CURSOR"))
        );
    }
}

#[test]
fn later_fold_instant_does_not_refresh_an_already_missed_cutoff() {
    let calendar = calendar();
    let schedule = schedule(&calendar, AUTUMN);
    let first = (AUTUMN + 4) * HOUR;
    let page = prepared(
        schedule
            .prepare(&initial(), first + HOUR, 2, &mut |_| Ok(()))
            .unwrap(),
    );
    assert_eq!(
        page.decisions,
        [TickDecision::MissedDeadline { due_utc: first }]
    );
    assert!(page.evaluation.requests.is_empty());
}
