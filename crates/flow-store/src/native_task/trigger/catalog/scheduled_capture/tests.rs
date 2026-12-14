use super::*;
use crate::{
    native_task::{Completion, OutcomeStatus},
    schedule_wake::{WakeInput, WakeProgress, prepare_wake},
    test_scratch::Scratch,
};
use flow_core::{
    capture_order::InitialBoundary,
    schedule::{DailyCivilSpec, ScheduleWake},
};
use flow_model::{
    calendar::PinnedCalendar,
    native_task::TaskCommands,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};

use super::super::scheduled_batch::tests::{LIMITS, calendar};

const NAMESPACE: &str = "workspace:r128:921aff948744423cb1710b8034272dee";
const TRIGGER: &str = "daily-empty";
const KEY: &str = "schedule-tick-v1:86400";
const SOURCE: &str = "orders";
const TASK: &str = "poll-orders";

fn capture(expected_revision: i64) -> EmptyCapture {
    EmptyCapture {
        source: SOURCE.into(),
        expected_revision,
        next_cursor: blob_digest(format!("cursor:{expected_revision}").as_bytes()),
        window: blob_digest(format!("window:{expected_revision}").as_bytes()),
        schema: blob_digest(b"orders schema"),
    }
}

fn accept_other_writer(store: &mut SqliteTaskStore, revision: i64) {
    let capture = capture(revision);
    let invocation = CatalogTaskCut {
        task: TASK.into(),
        definition: blob_digest(b"legacy source reader"),
        inputs: blob_digest(&revision.to_be_bytes()),
        output_contract: capture.contract_digest().unwrap(),
    }
    .invocation(&format!("other-writer:{revision}"))
    .unwrap();
    store.submit(&invocation).unwrap();
    let worker = store.register_worker("other-writer").unwrap();
    let attempt = store
        .claim(&invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    store
        .complete_empty_capture(
            &Completion {
                fence: attempt.fence,
                commit: format!("other-commit:{revision}"),
                status: OutcomeStatus::Succeeded,
                outcome: capture.outcome_digest().unwrap(),
            },
            &capture,
        )
        .unwrap();
}

fn wake(
    store: &mut SqliteTaskStore,
    schedule: &DailyCivilSchedule<'_>,
    observed_utc: i64,
) -> PendingScheduleOccurrence {
    store.publish_catalog_task_cut(schedule.target()).unwrap();
    store.register_daily_schedule(schedule).unwrap();
    let cursor = store.trigger_cursor(TRIGGER).unwrap();
    let ScheduleWake::Prepared(page) = schedule
        .prepare(&cursor, observed_utc, 1, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("expected a due tick")
    };
    let wake = prepare_wake(
        store.deployment(),
        schedule,
        WakeInput {
            original_cursor: &cursor,
            observed_utc,
            page_days: 1,
            evaluation_id: Some(&page.evaluation.id),
        },
        &mut |_| Ok(()),
    )
    .unwrap();
    let WakeProgress::Discovery {
        selected: Some(command),
        ..
    } = wake.wake(store, schedule, 0, 2, &mut |_| Ok(())).unwrap()
    else {
        panic!("expected the original pending occurrence")
    };
    command.occurrence().clone()
}

fn schedule<'a>(calendar: &'a PinnedCalendar, cut: &'a CatalogTaskCut) -> DailyCivilSchedule<'a> {
    DailyCivilSchedule::new(
        TRIGGER,
        DailyCivilSpec {
            first_day: 1,
            last_day: 2,
            second_of_day: 0,
            max_lateness_seconds: 60,
        },
        calendar,
        cut,
        LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap()
}

fn conflict<T>(result: Result<T>) {
    assert!(matches!(
        result,
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
}

#[test]
fn sealed_json_lost_admission_is_neither_ordinary_ready_nor_repeatable() {
    use super::super::scheduled_sealed_json::{SealedJsonSchedule, sealed_json_schedule_trigger};
    use crate::{
        native_task::capture_order::{SealedJsonCaptureState, sealed_json_capture_invocation},
        schedule_wake::DailyWakeStore,
    };

    let scratch = Scratch::new("sealed-json-lost-admission");
    let path = scratch.path().join("store");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let deployment = store.deployment().clone();
    let capture = EmptyCapture {
        source: "sealed-json:inventory".into(),
        ..capture(0)
    };
    let operands = SealedJsonSchedule {
        predecessor: &Checkpoint::default(),
        capture: &capture,
        batch: None,
    };
    let trigger = sealed_json_schedule_trigger(&capture.source, 0).unwrap();
    let cut = operands.cut(&deployment, &trigger, KEY).unwrap();
    let calendar = calendar();
    let schedule = DailyCivilSchedule::new(
        &trigger,
        DailyCivilSpec {
            first_day: 1,
            last_day: 1,
            second_of_day: 0,
            max_lateness_seconds: 60,
        },
        &calendar,
        &cut,
        LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap();
    let mut meter = |_| Ok(());
    store
        .provision_sealed_json_schedule(&schedule, KEY, &operands)
        .unwrap();
    let cursor = TriggerCursor::default();
    let ScheduleWake::Prepared(page) = schedule.prepare(&cursor, 86_400, 1, &mut meter).unwrap()
    else {
        panic!("expected one due tick")
    };
    let wake = prepare_wake(
        &deployment,
        &schedule,
        WakeInput {
            original_cursor: &cursor,
            observed_utc: 86_400,
            page_days: 1,
            evaluation_id: Some(&page.evaluation.id),
        },
        &mut meter,
    )
    .unwrap();
    let WakeProgress::Discovery {
        selected: Some(command),
        ..
    } = wake.wake(&mut store, &schedule, 0, 1, &mut meter).unwrap()
    else {
        panic!("expected one pending request")
    };
    let occurrence = command.occurrence();
    conflict(store.admit_daily(&schedule, occurrence, &mut meter));
    let empty = ScheduledEmptyCapture {
        predecessor: operands.predecessor,
        capture: &capture,
    };
    let ScheduleAdmission::Admitted(id) = store
        .admit_occurrence(
            &schedule,
            &occurrence.evaluation_id,
            KEY,
            OccurrenceRoot::Empty {
                deployment: &deployment,
                request: &occurrence.request,
                capture: &empty,
            },
            &mut meter,
        )
        .unwrap()
    else {
        panic!("expected one new admission")
    };
    drop(store); // Lose the admission before the typed claim.

    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert!(matches!(
        reader
            .read_sealed_json_occurrence(&schedule, occurrence, &operands)
            .unwrap(),
        SealedJsonCaptureState::Unsettled
    ));
    assert!(!reader.ready(None, 4).unwrap().ready.contains(&id));
    let mut store = SqliteTaskStore::open(&path).unwrap();
    let worker = store.register_worker("ordinary").unwrap();
    assert!(store.claim(&id, &worker, 60_000).unwrap().is_none());
    conflict(store.claim_sealed_json_occurrence(&schedule, occurrence, &operands));
    conflict(store.submit(&Invocation {
        id: sealed_json_capture_invocation(&capture.source, 0).unwrap(),
        definition: capture.window.clone(),
        inputs: capture.outcome_digest().unwrap(),
        output_contract: capture.contract_digest().unwrap(),
        loss_policy: flow_model::native_task::LossPolicy::Hold,
    }));
    assert_eq!(
        reader.checkpoint(&capture.source).unwrap(),
        Checkpoint::default()
    );
}

#[test]
fn provisioning_cannot_adopt_an_ordinary_trigger_or_leave_its_cut_published() {
    let scratch = Scratch::new("typed-empty-provision");
    let mut store = SqliteTaskStore::initialize(&scratch.path().join("store"), NAMESPACE).unwrap();
    let deployment = store.deployment().clone();
    let empty = capture(0);
    let operands = ScheduledEmptyCapture {
        predecessor: &Checkpoint::default(),
        capture: &empty,
    };
    let cut = operands
        .cut(
            &deployment,
            TRIGGER,
            KEY,
            TASK,
            &blob_digest(b"typed reader"),
        )
        .unwrap();
    let calendar = calendar();
    let schedule = schedule(&calendar, &cut);
    let evaluation = TriggerEvaluation {
        trigger: TRIGGER.into(),
        id: "ordinary-evaluation".into(),
        expected_revision: 0,
        next_cursor: b"ordinary cursor".to_vec(),
        requests: vec![],
    };
    let original = store.accept_trigger_evaluation(&evaluation).unwrap();
    conflict(
        store.provision_daily_empty_capture_schedule(&schedule, KEY, &operands, &mut |_| Ok(())),
    );
    assert_eq!(store.trigger_cursor(TRIGGER).unwrap(), original);
    assert!(
        read_cut(&store.conn, schedule.target_digest())
            .unwrap()
            .is_none()
    );
    assert!(read_registration(&store.conn, TRIGGER).unwrap().is_none());
}

#[test]
fn native_empty_admission_and_completion_replay_exactly_after_source_progress() {
    let scratch = Scratch::new("typed-empty-schedule");
    let path = scratch.path().join("store");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    accept_other_writer(&mut store, 0);
    let deployment = store.deployment().clone();
    let predecessor = store.checkpoint(SOURCE).unwrap();
    let empty = capture(1);
    let operands = ScheduledEmptyCapture {
        predecessor: &predecessor,
        capture: &empty,
    };
    let cut = operands
        .cut(
            &deployment,
            TRIGGER,
            KEY,
            TASK,
            &blob_digest(b"typed reader"),
        )
        .unwrap();
    let calendar = calendar();
    let schedule = schedule(&calendar, &cut);
    let occurrence = wake(&mut store, &schedule, 86_400);
    assert_eq!(occurrence.request.key, KEY);
    let ordinary = cut.invocation("forged-scalar-root").unwrap();
    assert!(matches!(
        store.submit(&ordinary),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let admit = |store: &mut SqliteTaskStore, occurrence, operands| {
        store.admit_scheduled_empty_capture(
            &deployment,
            &schedule,
            occurrence,
            operands,
            &mut |_| Ok(()),
        )
    };
    let resolve = |store: &SqliteTaskStore, occurrence, operands| {
        store.lookup_scheduled_empty_capture_admission(&deployment, &schedule, occurrence, operands)
    };
    let mut crossed = occurrence.clone();
    crossed.request.payload.push(0);
    conflict(admit(&mut store, &crossed, &operands));
    conflict(resolve(&store, &crossed, &operands));
    conflict(store.admit_daily_schedule_occurrence(
        &schedule,
        &occurrence.evaluation_id,
        KEY,
        &mut |_| Ok(()),
    ));
    assert_eq!(resolve(&store, &occurrence, &operands).unwrap(), None);

    let wrong = EmptyCapture {
        window: blob_digest(b"wrong window"),
        ..empty.clone()
    };
    let wrong_operands = ScheduledEmptyCapture {
        capture: &wrong,
        ..operands
    };
    conflict(admit(&mut store, &occurrence, &wrong_operands));
    store.conn.execute_batch(
        "CREATE TEMP TRIGGER empty_ack_abort BEFORE UPDATE OF latest_request ON daily_schedule_registration
         BEGIN SELECT RAISE(ABORT, 'fixture: empty acknowledgement aborted'); END;",
    ).unwrap();
    assert!(matches!(
        admit(&mut store, &occurrence, &operands),
        Err(CommandError::Sqlite(rusqlite::Error::SqliteFailure(_, Some(message))))
            if message == "fixture: empty acknowledgement aborted"
    ));
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert!(reader.lookup_trigger_run(TRIGGER, KEY).unwrap().is_none());
    assert_eq!(resolve(&reader, &occurrence, &operands).unwrap(), None);
    assert_eq!(reader.checkpoint(SOURCE).unwrap(), predecessor);
    assert!(reader.ready(None, 2).unwrap().ready.is_empty());
    store
        .conn
        .execute_batch("DROP TRIGGER empty_ack_abort;")
        .unwrap();

    let ScheduleAdmission::Admitted(id) = admit(&mut store, &occurrence, &operands).unwrap() else {
        panic!("expected fresh admission")
    };
    assert_eq!(
        resolve(&reader, &occurrence, &operands).unwrap(),
        Some(id.clone())
    );
    conflict(admit(
        &mut SqliteTaskStore::open(&path).unwrap(),
        &occurrence,
        &operands,
    ));
    let worker = store.register_worker("empty-reader").unwrap();
    let attempt = store.claim(&id, &worker, 60_000).unwrap().unwrap();
    let completion = Completion {
        fence: attempt.fence,
        commit: "scheduled-empty-commit".into(),
        status: OutcomeStatus::Succeeded,
        outcome: empty.outcome_digest().unwrap(),
    };
    conflict(store.complete(&completion));
    let scalar = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    conflict(store.complete_bundle(
        &Completion {
            outcome: scalar.outcome_digest(),
            ..completion.clone()
        },
        &scalar,
    ));
    conflict(
        store.complete_prepared(
            &Completion {
                outcome: empty
                    .batch_outcome_digest(&scalar.outcome_digest())
                    .unwrap(),
                ..completion.clone()
            },
            Some(&scalar),
            Some(&empty),
        ),
    );
    conflict(store.complete_empty_capture(
        &Completion {
            outcome: wrong.outcome_digest().unwrap(),
            ..completion.clone()
        },
        &wrong,
    ));
    conflict(store.complete_prepared(&completion, None, Some(&wrong)));
    assert!(store.lookup(&completion.commit).unwrap().is_none());
    assert_eq!(store.checkpoint(SOURCE).unwrap(), predecessor);
    let receipt = store.complete_empty_capture(&completion, &empty).unwrap();
    accept_other_writer(&mut store, 2);
    drop(store);

    assert_eq!(reader.checkpoint(SOURCE).unwrap().revision, 3);
    assert_eq!(
        resolve(&reader, &occurrence, &operands).unwrap(),
        Some(id.clone())
    );
    conflict(resolve(&reader, &occurrence, &wrong_operands));
    let retained = reader
        .read_completed_empty_capture(
            SOURCE,
            InitialBoundary {
                revision: 2,
                commit: &completion.commit,
            },
            &empty.window,
        )
        .unwrap();
    assert_eq!(retained, Some(receipt.clone()));
    assert!(
        reader
            .capture_batches(SOURCE, 3, 0, 4)
            .unwrap()
            .batches
            .is_empty()
    );
    let mut store = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(
        store.complete_empty_capture(&completion, &empty).unwrap(),
        receipt
    );
    assert!(store.claim(&id, &worker, 60_000).unwrap().is_none());
    let later_occurrence = wake(&mut store, &schedule, 2 * 86_400);
    assert_ne!(later_occurrence.request.key, KEY);
    conflict(admit(&mut store, &later_occurrence, &operands));
    assert!(
        store
            .lookup_trigger_run(TRIGGER, &later_occurrence.request.key)
            .unwrap()
            .is_none()
    );
    assert_eq!(resolve(&reader, &occurrence, &operands).unwrap(), Some(id));
}

#[test]
fn fresh_admission_refuses_a_pinned_wrong_cursor_at_the_current_revision() {
    let scratch = Scratch::new("typed-empty-stale-checkpoint");
    let mut store = SqliteTaskStore::initialize(&scratch.path().join("store"), NAMESPACE).unwrap();
    accept_other_writer(&mut store, 0);
    let deployment = store.deployment().clone();
    let live = store.checkpoint(SOURCE).unwrap();
    let predecessor = Checkpoint {
        cursor: Some(blob_digest(b"substituted cursor")),
        ..live.clone()
    };
    let empty = capture(live.revision);
    let operands = ScheduledEmptyCapture {
        predecessor: &predecessor,
        capture: &empty,
    };
    let cut = operands
        .cut(
            &deployment,
            TRIGGER,
            KEY,
            TASK,
            &blob_digest(b"typed reader"),
        )
        .unwrap();
    let calendar = calendar();
    let schedule = schedule(&calendar, &cut);
    let occurrence = wake(&mut store, &schedule, 86_400);
    assert!(matches!(
        store.admit_scheduled_empty_capture(
            &deployment,
            &schedule,
            &occurrence,
            &operands,
            &mut |_| Ok(())
        ),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(store.lookup_trigger_run(TRIGGER, KEY).unwrap().is_none());
    assert!(store.ready(None, 2).unwrap().ready.is_empty());
    assert_eq!(store.checkpoint(SOURCE).unwrap(), live);
    assert_eq!(
        store
            .pending_daily_schedule_occurrences(&schedule, 0, 2, &mut |_| Ok(()))
            .unwrap()
            .occurrences,
        vec![occurrence],
    );
}
