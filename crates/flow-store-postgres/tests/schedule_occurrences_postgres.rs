use std::{sync::Barrier, thread, time::Duration};

use flow_core::schedule::{
    DailyCivilSchedule, DailyCivilSpec, PreparedSchedulePage, SCHEDULE_REQUEST_PREFIX,
    SCHEDULE_TICK_KEY_PREFIX, ScheduleAdmission, ScheduleWake, TickDecision,
};
use flow_model::{
    Limits,
    calendar::PinnedCalendar,
    identity::blob_digest,
    native_task::{
        Cancellation, Completion, Deployment, OutcomeStatus, Rejection, TaskCommands,
        trigger_run_id,
    },
};
use flow_store_postgres::{
    CatalogTaskCut, Error, PostgresTasks, TaskPlacement, TriggerCursor, TriggerEvaluation,
    TriggerRequest, TriggerRun,
};
use postgres::{Client, Config, NoTls};

const TRIGGER: &str = "daily";
const DAY: i64 = 86_400;
const CUT: i64 = 7 * DAY + 1800;
const LIMITS: Limits = Limits {
    bytes: 16_384,
    depth: 32,
    nodes: 4096,
    integer_digits: 64,
};

fn deployment() -> Deployment {
    Deployment {
        namespace: "daily-occurrences-test".into(),
        incarnation: "schedule-fixture-v1".into(),
    }
}

fn session() -> Client {
    session_from("RUSTFLOW_TEST_POSTGRES_SCHEDULE")
}

fn session_from(variable: &str) -> Client {
    session_profile(variable).connect(NoTls).unwrap()
}

fn session_profile(variable: &str) -> Config {
    let mut profile: Config = std::env::var(variable)
        .expect("fresh disposable schedule PostgreSQL database required")
        .parse()
        .unwrap();
    profile.connect_timeout(Duration::from_secs(5));
    profile.options("-c statement_timeout=15000 -c idle_in_transaction_session_timeout=20000");
    profile
}

fn attach() -> PostgresTasks {
    PostgresTasks::attach(session(), deployment()).unwrap()
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires an independent fresh disposable PostgreSQL database"]
fn stock_schedule_and_manual_share_one_source_position() {
    use flow_model::native_task::{Checkpoint, EmptyCapture, InvocationId, STOCK_ORDERS_STREAM};
    use flow_store_postgres::{SCHEDULED_ORDERS_TASK, scheduled_orders_trigger};

    let connect = || session_from("RUSTFLOW_TEST_POSTGRES_STOCK_SCHEDULE");
    let deployment = Deployment {
        namespace: format!("workspace:r128:{}", "0".repeat(32)),
        incarnation: "stock-schedule-fixture".into(),
    };
    PostgresTasks::initialize(&mut connect(), &deployment).unwrap();
    let mut store = PostgresTasks::attach(connect(), deployment.clone()).unwrap();
    let calendar = calendar();
    let charge = &mut |_| Ok(());
    let mut predecessor = Checkpoint::default();
    for revision in 0..=1 {
        let trigger = scheduled_orders_trigger(revision);
        let capture = EmptyCapture {
            source: STOCK_ORDERS_STREAM.into(),
            expected_revision: revision,
            next_cursor: blob_digest(&revision.to_be_bytes()),
            window: blob_digest(b"stock window"),
            schema: blob_digest(b"stock schema"),
        };
        let cut = CatalogTaskCut {
            task: SCHEDULED_ORDERS_TASK.into(),
            definition: blob_digest(b"stock definition"),
            inputs: PostgresTasks::owned_orders_inputs(&predecessor, &capture).unwrap(),
            output_contract: capture.contract_digest().unwrap(),
        };
        let manual = cut
            .invocation("manual")
            .map(|mut invocation| {
                invocation.id = InvocationId::stock_ordinary_orders(revision);
                invocation
            })
            .unwrap();
        let schedule = DailyCivilSchedule::new(
            &trigger,
            DailyCivilSpec {
                first_day: 3,
                last_day: 3,
                second_of_day: 0,
                max_lateness_seconds: 3600,
            },
            &calendar,
            &cut,
            LIMITS,
            charge,
        )
        .unwrap();
        store.publish_catalog_task_cut(&cut).unwrap();
        store.register_daily_schedule(&schedule).unwrap();
        let ScheduleWake::Prepared(page) = schedule
            .prepare(&TriggerCursor::default(), 3 * DAY, 1, charge)
            .unwrap()
        else {
            panic!("expected a wake")
        };
        let key = &page.evaluation.requests[0].key;
        let admit = |db: &PostgresTasks, plan, charge: &mut _| {
            db.admit_scheduled_local_orders(
                &schedule,
                &page.evaluation.id,
                key,
                &predecessor,
                plan,
                charge,
            )
        };
        assert!(admit(&store, &capture, charge).is_err());
        store.accept_trigger_evaluation(&page.evaluation).unwrap();
        let crossed = EmptyCapture {
            window: blob_digest(b"different window"),
            ..capture.clone()
        };
        assert!(admit(&store, &crossed, charge).is_err());
        if revision == 1 {
            store.submit(&manual).unwrap();
            assert!(matches!(
                admit(&store, &capture, charge),
                Err(Error::Rejected(Rejection::Conflict))
            ));
            assert!(store.lookup_trigger_run(&trigger, key).unwrap().is_none());
            assert_eq!(store.checkpoint(STOCK_ORDERS_STREAM).unwrap(), predecessor);
            break;
        }
        assert!(
            store
                .admit_daily_schedule_occurrence(&schedule, &page.evaluation.id, key, charge)
                .is_err()
        );
        let original = admit(&store, &capture, charge).unwrap();
        let ScheduleAdmission::Admitted(id) = &original else {
            panic!("expected admission")
        };
        assert_eq!(admit(&store, &capture, charge).unwrap(), original);
        assert_eq!(store.checkpoint(STOCK_ORDERS_STREAM).unwrap(), predecessor);
        assert!(matches!(
            store.submit(&manual),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        let worker = store.register_worker("stock-test").unwrap();
        let activation = store.claim(id, &worker, 60_000).unwrap().unwrap();
        assert_eq!(admit(&store, &capture, charge).unwrap(), original);
        assert!(store.claim(id, &worker, 60_000).unwrap().is_none());
        let completion = Completion {
            fence: activation.fence,
            commit: format!("{}:accepted", id.run),
            status: OutcomeStatus::Succeeded,
            outcome: capture.outcome_digest().unwrap(),
        };
        assert!(store.complete_empty_capture(&completion, &capture).is_err());
        let original_receipt = store
            .complete_local_owned_orders_capture(
                &completion,
                &predecessor,
                &capture,
                None,
                std::time::Instant::now(),
            )
            .unwrap();
        assert_eq!(admit(&store, &capture, charge).unwrap(), original);
        let retained = store
            .read_local_owned_orders_capture(&activation.invocation, &predecessor, &capture)
            .unwrap();
        assert_eq!(
            retained.accepted(),
            Some((&original_receipt, [].as_slice()))
        );
        assert!(admit(&store, &crossed, charge).is_err());
        predecessor = store.checkpoint(STOCK_ORDERS_STREAM).unwrap();
        assert_eq!(predecessor.revision, revision + 1);
    }
}

#[test]
#[ignore = "requires an independent fresh disposable PostgreSQL database"]
fn explicit_wake_and_exact_continuation_postgres() {
    use flow_store::schedule_wake::{WakeInput, WakeProgress, prepare_wake};
    let connect = || session_from("RUSTFLOW_TEST_POSTGRES_SCHEDULE_WAKE");
    let deployment = deployment();
    PostgresTasks::initialize(&mut connect(), &deployment).unwrap();
    let mut store = PostgresTasks::attach(connect(), deployment.clone()).unwrap();
    let cal = calendar();
    let schedule = planner(&cal);
    store.publish_catalog_task_cut(&target()).unwrap();
    store.register_daily_schedule(&schedule).unwrap();
    let initial = TriggerCursor::default();
    let ScheduleWake::Prepared(page) = schedule.prepare(&initial, DAY, 2, &mut |_| Ok(())).unwrap()
    else {
        panic!("expected page")
    };
    let wake = prepare_wake(
        &deployment,
        &schedule,
        WakeInput {
            original_cursor: &initial,
            observed_utc: DAY,
            page_days: 2,
            evaluation_id: Some(&page.evaluation.id),
        },
        &mut |_| Ok(()),
    )
    .unwrap();
    let WakeProgress::Discovery {
        selected: Some(selected),
        ..
    } = wake
        .wake(&mut store, &schedule, 0, 1, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("expected selection")
    };
    assert!(
        selected
            .resolve_admission(&store, &schedule)
            .unwrap()
            .is_none()
    );
    assert_eq!(store.ready(None, 2).unwrap().scanned, 0);
    drop(store);
    let mut store = PostgresTasks::attach(connect(), deployment).unwrap();
    assert!(wake.resolve_acceptance(&store, &schedule).unwrap());
    assert!(matches!(
        wake.wake(&mut store, &schedule, 0, 1, &mut |_| Ok(()))
            .unwrap(),
        WakeProgress::EvaluationReplay
    ));
    let ScheduleAdmission::Admitted(id) = selected
        .admit(&mut store, &schedule, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("expected admission")
    };
    assert_eq!(
        selected.resolve_admission(&store, &schedule).unwrap(),
        Some(id)
    );
    assert_eq!(store.trigger_cursor(TRIGGER).unwrap().revision, 1);
}

#[test]
#[ignore = "requires an independent fresh disposable PostgreSQL database"]
fn restart_discovers_verified_pending_schedule_pages() {
    let connect = || session_from("RUSTFLOW_TEST_POSTGRES_SCHEDULE_DISCOVERY");
    PostgresTasks::initialize(&mut connect(), &deployment()).unwrap();
    let writer = PostgresTasks::attach(connect(), deployment()).unwrap();
    let cal = calendar();
    let schedule = planner(&cal);
    writer.publish_catalog_task_cut(&target()).unwrap();
    writer.register_daily_schedule(&schedule).unwrap();
    let prepare = |cursor: &TriggerCursor, wake| {
        let ScheduleWake::Prepared(p) = schedule.prepare(cursor, wake, 1, &mut |_| Ok(())).unwrap()
        else {
            panic!("expected a page")
        };
        p.evaluation
    };
    let gap = prepare(&TriggerCursor::default(), 1800);
    let cursor = writer.accept_trigger_evaluation(&gap).unwrap();
    let opaque = TriggerRequest {
        key: "opaque".into(),
        payload: b"test".to_vec(),
    };
    let mut foreign = TriggerEvaluation {
        trigger: TRIGGER.into(),
        id: "foreign".into(),
        expected_revision: cursor.revision,
        next_cursor: cursor.value,
        requests: vec![opaque],
    };
    let cursor = writer.accept_trigger_evaluation(&foreign).unwrap();
    let accepted = prepare(&cursor, DAY);
    let head = writer.accept_trigger_evaluation(&accepted).unwrap();
    foreign.trigger = "ordinary".into();
    foreign.expected_revision = 0;
    foreign.next_cursor.clear();
    writer.accept_trigger_evaluation(&foreign).unwrap();
    drop(writer);

    let reopened = PostgresTasks::attach(connect(), deployment()).unwrap();
    let discover = |after| {
        reopened
            .pending_daily_schedule_occurrences(&schedule, after, 1, &mut |_| Ok(()))
            .unwrap()
    };
    for after in 0..2 {
        let skipped = discover(after);
        assert!(skipped.occurrences.is_empty());
        assert_eq!(skipped.next, Some(after + 1));
    }
    let found = discover(2);
    assert_eq!(found, discover(2));
    assert_eq!(found.next, Some(3));
    assert_eq!(discover(3).next, None);
    assert_eq!(found.occurrences.len(), 1);
    let hint = &found.occurrences[0];
    assert_eq!(hint.evaluation_id, accepted.id);
    assert_eq!(hint.request, accepted.requests[0]);
    assert_eq!(reopened.trigger_cursor(TRIGGER).unwrap(), head);
    assert!(
        reopened
            .lookup_trigger_run(TRIGGER, &hint.request.key)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        reopened.pending_trigger_requests(1).unwrap()[0].trigger,
        "ordinary"
    );
    assert!(reopened.ready(None, 1).unwrap().ready.is_empty());
    assert!(matches!(
        reopened
            .admit_daily_schedule_occurrence(
                &schedule,
                &hint.evaluation_id,
                &hint.request.key,
                &mut |_| Ok(())
            )
            .unwrap(),
        ScheduleAdmission::Admitted(_)
    ));
    assert!(discover(2).occurrences.is_empty());
}

#[test]
#[ignore = "requires an independent fresh disposable PostgreSQL database"]
fn ordinary_pending_skips_schedules_before_limit() {
    let connect = || session_from("RUSTFLOW_TEST_POSTGRES_SCHEDULE_PENDING");
    PostgresTasks::initialize(&mut connect(), &deployment()).unwrap();
    let mut store = PostgresTasks::attach(connect(), deployment()).unwrap();
    let cal = calendar();
    let schedule = planner(&cal);
    store.publish_catalog_task_cut(&target()).unwrap();
    store.register_daily_schedule(&schedule).unwrap();
    let ScheduleWake::Prepared(page) = schedule
        .prepare(
            &TriggerCursor::default(),
            2 * DAY - 1800,
            3,
            &mut |_| Ok(()),
        )
        .unwrap()
    else {
        panic!("expected a page")
    };
    let evaluation = page.evaluation;
    let cursor = store.accept_trigger_evaluation(&evaluation).unwrap();
    let admit = |store: &PostgresTasks, index: usize| {
        store.admit_daily_schedule_occurrence(
            &schedule,
            &evaluation.id,
            &evaluation.requests[index].key,
            &mut |_| Ok(()),
        )
    };
    let ScheduleAdmission::Admitted(first) = admit(&store, 0).unwrap() else {
        panic!("first occurrence")
    };
    let waiting = &evaluation.requests[1];
    assert_eq!(admit(&store, 1).unwrap(), ScheduleAdmission::Waiting);

    let markerless = TriggerRequest {
        key: "ordinary-looking".into(),
        payload: b"opaque".to_vec(),
    };
    let key_only = TriggerRequest {
        key: format!("{SCHEDULE_TICK_KEY_PREFIX}42"),
        payload: b"opaque".to_vec(),
    };
    let payload_only = TriggerRequest {
        key: "payload-only".into(),
        payload: SCHEDULE_REQUEST_PREFIX.to_vec(),
    };
    let ordinary = ["z-next", "a-first"].map(|key| TriggerRequest {
        key: key.into(),
        payload: b"opaque".to_vec(),
    });
    for (trigger, revision, requests) in [
        (TRIGGER, cursor.revision, vec![markerless.clone()]),
        ("marked", 0, vec![key_only.clone(), payload_only.clone()]),
        ("ordinary", 0, ordinary.to_vec()),
    ] {
        store
            .accept_trigger_evaluation(&TriggerEvaluation {
                trigger: trigger.into(),
                id: "intents".into(),
                expected_revision: revision,
                next_cursor: if trigger == TRIGGER {
                    cursor.value.clone()
                } else {
                    vec![]
                },
                requests,
            })
            .unwrap();
    }
    let before = store.trigger_cursor(TRIGGER).unwrap();
    for expected in ordinary.iter().rev() {
        let pending = store.pending_trigger_requests(1).unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(
            (&*pending[0].trigger, &pending[0].request),
            ("ordinary", expected)
        );
        let run = store
            .create_or_get_trigger_run("ordinary", expected)
            .unwrap();
        assert_eq!(store.pending_trigger_requests(1).unwrap(), pending);
        store.acknowledge_trigger_request(&run).unwrap();
    }
    assert!(store.pending_trigger_requests(1).unwrap().is_empty());
    let scheduled_run = store
        .lookup_trigger_run(TRIGGER, &evaluation.requests[0].key)
        .unwrap()
        .unwrap();
    assert!(matches!(
        store.acknowledge_trigger_request(&scheduled_run),
        Err(Error::Rejected(Rejection::Conflict))
    ));

    for (trigger, request) in [
        (TRIGGER, waiting),
        (TRIGGER, &markerless),
        ("marked", &key_only),
        ("marked", &payload_only),
    ] {
        assert!(matches!(
            store.create_or_get_trigger_run(trigger, request),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        assert!(
            store
                .lookup_trigger_run(trigger, &request.key)
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(store.trigger_cursor(TRIGGER).unwrap(), before);
    assert_eq!(
        store
            .lookup_trigger_evaluation(TRIGGER, &evaluation.id)
            .unwrap()
            .as_ref(),
        Some(&evaluation)
    );
    assert!(
        store
            .discover_trigger_requests(None, 10)
            .unwrap()
            .iter()
            .any(|entry| entry.trigger == TRIGGER && entry.request == *waiting)
    );
    assert_eq!(
        store.ready(None, 1).unwrap().ready,
        std::slice::from_ref(&first)
    );
    assert_eq!(admit(&store, 1).unwrap(), ScheduleAdmission::Waiting);
    assert_eq!(
        store.cancel(&first).unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    let ScheduleAdmission::Admitted(next) = admit(&store, 1).unwrap() else {
        panic!("waiting intent must still be unacknowledged")
    };
    assert_ne!(next, first);

    // This disposable database is quarantined; exercise the inactive restore
    // gate without staging or activating a live source.
    let mut fixture = connect();
    fixture
        .batch_execute("UPDATE flow_native_v1.deployment SET active = false")
        .unwrap();
    PostgresTasks::validate_restore(&mut fixture, &deployment()).unwrap();
    fixture.batch_execute("ALTER TABLE flow_native_v1.daily_schedule_admission RENAME TO missing_schedule_admission").unwrap();
    assert!(matches!(
        PostgresTasks::attach(connect(), deployment()),
        Err(Error::UnsupportedFormat)
    ));
}

#[test]
#[ignore = "requires an independent fresh disposable PostgreSQL database"]
fn scheduled_restore_validates_order_and_preserves_slot() {
    let profile = || session_profile("RUSTFLOW_TEST_POSTGRES_SCHEDULE_RESTORE");
    let connect = || profile().connect(NoTls).unwrap();
    let mut fixture = connect();
    let old = deployment();
    PostgresTasks::initialize(&mut fixture, &old).unwrap();
    let mut store = PostgresTasks::attach(connect(), old.clone()).unwrap();
    let cal = calendar();
    let schedule = planner(&cal);
    store.publish_catalog_task_cut(&target()).unwrap();
    store.register_daily_schedule(&schedule).unwrap();
    let ScheduleWake::Prepared(gap) = schedule
        .prepare(&TriggerCursor::default(), 1800, 1, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("expected gap")
    };
    let mut cursor = store.accept_trigger_evaluation(&gap.evaluation).unwrap();
    let prepare = |cursor: &TriggerCursor| {
        let ScheduleWake::Prepared(page) = schedule
            .prepare(cursor, 3 * DAY + 1800, 3, &mut |_| Ok(()))
            .unwrap()
        else {
            panic!("expected page")
        };
        page.evaluation
    };
    let eval = prepare(&cursor);
    cursor.revision = store.accept_trigger_evaluation(&eval).unwrap().revision;
    let other = prepare(&cursor);
    assert_ne!(eval.id, other.id);
    assert_eq!(eval.requests, other.requests);
    store.accept_trigger_evaluation(&other).unwrap();
    let admit = |db: &PostgresTasks, index: usize| {
        db.admit_daily_schedule_occurrence(
            &schedule,
            &eval.id,
            &eval.requests[index].key,
            &mut |_| Ok(()),
        )
    };
    let ScheduleAdmission::Admitted(first) = admit(&store, 2).unwrap() else {
        panic!("first root")
    };
    let worker = store.register_worker("worker").unwrap();
    let grant = store.claim(&first, &worker, 60_000).unwrap().unwrap();
    let completion = Completion {
        fence: grant.fence,
        commit: "schedule-prior".into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"settled"),
    };
    let receipt = store.complete(&completion).unwrap();
    assert!(matches!(
        store.admit_daily_schedule_occurrence(
            &schedule,
            &other.id,
            &eval.requests[2].key,
            &mut |_| Ok(())
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let original: Vec<u8> = fixture
        .query_one(
            "SELECT evidence FROM flow_native_v1.daily_schedule_admission WHERE ordinal = 1",
            &[],
        )
        .unwrap()
        .get(0);
    fixture
        .execute(
            "UPDATE flow_native_v1.daily_schedule_admission SET evidence = $1 WHERE ordinal = 1",
            &[&&[0u8; 32][..]],
        )
        .unwrap();
    assert!(matches!(admit(&store, 2), Err(Error::Invariant)));
    assert!(matches!(admit(&store, 0), Err(Error::Invariant)));
    assert!(
        store
            .lookup_trigger_run(TRIGGER, &eval.requests[0].key)
            .unwrap()
            .is_none()
    );
    fixture
        .execute(
            "UPDATE flow_native_v1.daily_schedule_admission SET evidence = $1 WHERE ordinal = 1",
            &[&original],
        )
        .unwrap();
    fixture.execute("DELETE FROM flow_native_v1.trigger_evaluation_request WHERE trigger_key = $1 AND evaluation_id = $2 AND ordinal = 2", &[&TRIGGER, &eval.id]).unwrap();
    assert!(matches!(
        store.admit_daily_schedule_occurrence(
            &schedule,
            &other.id,
            &eval.requests[0].key,
            &mut |_| Ok(())
        ),
        Err(Error::Invariant)
    ));
    fixture.execute("INSERT INTO flow_native_v1.trigger_evaluation_request (trigger_key, evaluation_id, ordinal, request_key) VALUES ($1, $2, 2, $3)", &[&TRIGGER, &eval.id, &eval.requests[1].key]).unwrap();
    assert_eq!(
        admit(&store, 2).unwrap(),
        ScheduleAdmission::Admitted(first.clone())
    );
    let ScheduleAdmission::Admitted(next) = admit(&store, 0).unwrap() else {
        panic!("next root")
    };
    let held = store.claim(&next, &worker, 60_000).unwrap().unwrap();
    // Copy only after all source sessions have stopped. No worker can access
    // this private cluster and the old source is never used again.
    let clone_sql: String = fixture.query_one(
        "SELECT format('CREATE DATABASE rf_schedule_restore_copy TEMPLATE %I', current_database())", &[],
    ).unwrap().get(0);
    drop(store);
    drop(fixture);
    profile()
        .dbname("template1")
        .connect(NoTls)
        .unwrap()
        .batch_execute(&clone_sql)
        .unwrap();
    let connect_copy = || {
        profile()
            .dbname("rf_schedule_restore_copy")
            .connect(NoTls)
            .unwrap()
    };
    let mut fixture = connect_copy();
    let store = PostgresTasks::attach(connect_copy(), old.clone()).unwrap();
    PostgresTasks::stage_restore(&mut fixture, &old).unwrap();
    let fresh = Deployment {
        incarnation: "schedule-restore-fresh".into(),
        ..old.clone()
    };
    fixture
        .execute(
            "UPDATE flow_native_v1.daily_schedule_registration SET latest_request = $1",
            &[&eval.requests[2].key],
        )
        .unwrap();
    assert!(matches!(
        PostgresTasks::activate_restore(&mut fixture, &old, &fresh),
        Err(Error::Invariant)
    ));
    fixture
        .execute(
            "UPDATE flow_native_v1.daily_schedule_registration SET latest_request = $1",
            &[&eval.requests[0].key],
        )
        .unwrap();
    let evidence: Vec<u8> = fixture
        .query_one(
            "SELECT evidence FROM flow_native_v1.daily_schedule_admission WHERE ordinal = 2",
            &[],
        )
        .unwrap()
        .get(0);
    fixture
        .execute(
            "UPDATE flow_native_v1.daily_schedule_admission SET evidence = $1 WHERE ordinal = 2",
            &[&&[0u8; 32][..]],
        )
        .unwrap();
    assert!(matches!(
        PostgresTasks::validate_restore(&mut fixture, &old),
        Err(Error::Invariant)
    ));
    fixture
        .execute(
            "UPDATE flow_native_v1.daily_schedule_admission SET evidence = $1 WHERE ordinal = 2",
            &[&evidence],
        )
        .unwrap();
    PostgresTasks::validate_restore(&mut fixture, &old).unwrap();
    PostgresTasks::activate_restore(&mut fixture, &old, &fresh).unwrap();
    assert!(matches!(
        admit(&store, 1),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let mut fresh_store = PostgresTasks::attach(connect_copy(), fresh).unwrap();
    assert_eq!(
        fresh_store.lookup(&completion.commit).unwrap(),
        Some(receipt)
    );
    assert!(fresh_store.ready(None, 4).unwrap().ready.is_empty());
    assert_eq!(
        fresh_store.recover_expired(&next).unwrap(),
        flow_model::native_task::Recovery::Held
    );
    assert_eq!(admit(&fresh_store, 1).unwrap(), ScheduleAdmission::Waiting);
    assert_eq!(
        admit(&fresh_store, 2).unwrap(),
        ScheduleAdmission::Admitted(first)
    );
    assert!(
        fresh_store
            .complete(&Completion {
                fence: held.fence,
                commit: "stale".into(),
                ..completion
            })
            .is_err()
    );
}

#[test]
#[ignore = "requires an independent fresh disposable PostgreSQL database"]
fn scheduled_admission_contends_and_releases_only_on_settlement() {
    let mut initializer = session_from("RUSTFLOW_TEST_POSTGRES_SCHEDULE_ADMISSION");
    PostgresTasks::initialize(&mut initializer, &deployment()).unwrap();
    let connect = || {
        PostgresTasks::attach(
            session_from("RUSTFLOW_TEST_POSTGRES_SCHEDULE_ADMISSION"),
            deployment(),
        )
        .unwrap()
    };
    let mut store = connect();
    let cal = calendar();
    let cut = target();
    let schedule = planner(&cal);
    assert!(matches!(
        store.register_daily_schedule(&schedule),
        Err(Error::Rejected(Rejection::Stale))
    ));
    store.publish_catalog_task_cut(&cut).unwrap();
    let wake = |cursor: &TriggerCursor, time, cap| {
        let ScheduleWake::Prepared(p) = schedule
            .prepare(cursor, time, cap, &mut |_| Ok(()))
            .unwrap()
        else {
            panic!("expected a page")
        };
        p.evaluation
    };
    let first = wake(&TriggerCursor::default(), DAY, 2);
    let cursor = store.accept_trigger_evaluation(&first).unwrap();
    let next = wake(&cursor, 5 * DAY + 1800, 4);
    let admit = |db: &PostgresTasks, e: &TriggerEvaluation, i: usize| {
        db.admit_daily_schedule_occurrence(&schedule, &e.id, &e.requests[i].key, &mut |_| Ok(()))
    };
    assert!(matches!(
        admit(&store, &first, 0),
        Err(Error::Rejected(Rejection::Stale))
    ));
    store.register_daily_schedule(&schedule).unwrap();
    store.register_daily_schedule(&schedule).unwrap();
    let changed = DailyCivilSchedule::new(
        TRIGGER,
        DailyCivilSpec {
            first_day: 0,
            last_day: 6,
            second_of_day: 1800,
            max_lateness_seconds: (4 * DAY) as u32,
        },
        &cal,
        &cut,
        LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap();
    assert!(matches!(
        store.register_daily_schedule(&changed),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.admit_daily_schedule_occurrence(
            &changed,
            &first.id,
            &first.requests[0].key,
            &mut |_| Ok(())
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        admit(&store, &next, 0),
        Err(Error::Rejected(Rejection::Stale))
    ));
    store.accept_trigger_evaluation(&next).unwrap();

    let barrier = Barrier::new(2);
    let race = |e: &TriggerEvaluation| {
        let db = connect();
        barrier.wait();
        admit(&db, e, 0).unwrap()
    };
    let results = thread::scope(|scope| {
        let a = scope.spawn(|| race(&first));
        let b = scope.spawn(|| race(&next));
        (a.join().unwrap(), b.join().unwrap())
    });
    let (id, winner, loser) = match results {
        (ScheduleAdmission::Admitted(id), ScheduleAdmission::Waiting) => (id, &first, &next),
        (ScheduleAdmission::Waiting, ScheduleAdmission::Admitted(id)) => (id, &next, &first),
        other => panic!("expected one winner: {other:?}"),
    };
    assert_eq!(
        store.ready(None, 8).unwrap().ready,
        std::slice::from_ref(&id)
    );
    assert!(store.pending_trigger_requests(8).unwrap().is_empty());
    assert!(
        store
            .lookup_trigger_run(TRIGGER, &loser.requests[0].key)
            .unwrap()
            .is_none()
    );
    let run = store
        .lookup_trigger_run(TRIGGER, &winner.requests[0].key)
        .unwrap()
        .unwrap();
    assert_eq!(id.run, run.id);
    assert!(matches!(
        store.acknowledge_trigger_request(&run),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let ordinary = TriggerRequest::for_catalog_task("ordinary-key", &cut).unwrap();
    store
        .accept_trigger_evaluation(&flow_store_postgres::TriggerEvaluation {
            trigger: TRIGGER.into(),
            id: "foreign-eval".into(),
            expected_revision: 2,
            next_cursor: vec![],
            requests: vec![ordinary.clone()],
        })
        .unwrap();
    assert!(matches!(
        store.create_or_get_trigger_run(TRIGGER, &ordinary),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.admit_daily_schedule_occurrence(
            &schedule,
            "foreign-eval",
            &ordinary.key,
            &mut |_| Ok(())
        ),
        Err(Error::Schedule(_))
    ));

    let worker = store.register_worker("worker").unwrap();
    let grant = store.claim(&id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(admit(&store, loser, 0).unwrap(), ScheduleAdmission::Waiting);
    store
        .complete(&Completion {
            fence: grant.fence,
            commit: "scheduled-completion".into(),
            status: OutcomeStatus::Succeeded,
            outcome: blob_digest(b"done"),
        })
        .unwrap();
    let ScheduleAdmission::Admitted(second) = admit(&store, loser, 0).unwrap() else {
        panic!("receipt releases slot")
    };
    assert_eq!(
        store.cancel(&second).unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    let ScheduleAdmission::Admitted(third) = admit(&store, &next, 1).unwrap() else {
        panic!("pre-dispatch cancel releases slot")
    };
    assert!(store.claim(&third, &worker, 60_000).unwrap().is_some());
    assert_eq!(store.cancel(&third).unwrap(), Cancellation::HeldForRecovery);
    assert_eq!(admit(&store, &next, 2).unwrap(), ScheduleAdmission::Waiting);
    assert_eq!(
        admit(&store, winner, 0).unwrap(),
        ScheduleAdmission::Admitted(id)
    );
    assert_eq!(store.ready(None, 8).unwrap().scanned, 0);
    assert!(store.pending_trigger_requests(8).unwrap().is_empty());

    // First registration also competes with delivery that started while this
    // was only a generic trigger. Exactly one side can establish its route.
    let other_trigger = "registration-race";
    let other_schedule = DailyCivilSchedule::new(
        other_trigger,
        DailyCivilSpec {
            first_day: 0,
            last_day: 3,
            max_lateness_seconds: 0,
            second_of_day: 1800,
        },
        &cal,
        &cut,
        LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap();
    store
        .accept_trigger_evaluation(&TriggerEvaluation {
            trigger: other_trigger.into(),
            id: "generic-before-registration".into(),
            expected_revision: 0,
            next_cursor: vec![],
            requests: vec![ordinary.clone()],
        })
        .unwrap();
    let registration_barrier = Barrier::new(2);
    let (register, generic) = thread::scope(|scope| {
        let register = scope.spawn(|| {
            let db = connect();
            registration_barrier.wait();
            db.register_daily_schedule(&other_schedule)
        });
        let generic = scope.spawn(|| {
            let db = connect();
            registration_barrier.wait();
            db.create_or_get_trigger_run(other_trigger, &ordinary)
        });
        (register.join().unwrap(), generic.join().unwrap())
    });
    match (register, generic) {
        (Ok(()), Err(Error::Rejected(Rejection::Conflict))) => {
            assert!(
                store
                    .lookup_trigger_run(other_trigger, &ordinary.key)
                    .unwrap()
                    .is_none()
            );
        }
        (Err(Error::Rejected(Rejection::Conflict)), Ok(run)) => {
            assert_eq!(
                store
                    .lookup_trigger_run(other_trigger, &ordinary.key)
                    .unwrap(),
                Some(run)
            );
            assert!(matches!(
                store.register_daily_schedule(&other_schedule),
                Err(Error::Rejected(Rejection::Conflict))
            ));
        }
        other => panic!("registration and generic delivery crossed: {other:?}"),
    }
}

fn calendar() -> PinnedCalendar {
    // Entirely pinned explicit transitions: gap on day 0; fold on day 2.
    let mut raw = b"TZif\0".to_vec();
    raw.extend_from_slice(&[0; 15]);
    for n in [0u32, 0, 0, 4, 2, 8] {
        raw.extend_from_slice(&n.to_be_bytes());
    }
    for n in [-2 * DAY, 0, 2 * DAY, 10 * DAY] {
        raw.extend_from_slice(&(n as i32).to_be_bytes());
    }
    raw.extend_from_slice(&[0, 1, 0, 0]);
    raw.extend_from_slice(&0i32.to_be_bytes());
    raw.extend_from_slice(&[0, 0]);
    raw.extend_from_slice(&3600i32.to_be_bytes());
    raw.extend_from_slice(&[1, 4]);
    raw.extend_from_slice(b"STD\0DST\0");
    PinnedCalendar::from_tzif(&raw, -2 * DAY, 10 * DAY, LIMITS, &mut |_| Ok(())).unwrap()
}

fn target() -> CatalogTaskCut {
    CatalogTaskCut {
        task: "load".into(),
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"outputs"),
    }
}

fn planner(calendar: &PinnedCalendar) -> DailyCivilSchedule<'_> {
    DailyCivilSchedule::new(
        TRIGGER,
        DailyCivilSpec {
            first_day: 0,
            last_day: 7,
            second_of_day: 1800,
            max_lateness_seconds: (4 * DAY) as u32,
        },
        calendar,
        &target(),
        LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap()
}

fn page(
    planner: &DailyCivilSchedule<'_>,
    cursor: &TriggerCursor,
    cap: usize,
) -> PreparedSchedulePage {
    let ScheduleWake::Prepared(page) = planner.prepare(cursor, CUT, cap, &mut |_| Ok(())).unwrap()
    else {
        panic!("expected bounded catch-up page");
    };
    assert!(page.decisions.len() <= cap);
    page
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_POSTGRES_SCHEDULE, a fresh disposable PostgreSQL 16+ database"]
fn schedule_wakes_race_and_leave_a_bounded_backlog() {
    PostgresTasks::initialize(&mut session(), &deployment()).unwrap();
    let store = attach();
    let calendar = calendar();
    let planner = planner(&calendar);
    let initial = store.trigger_cursor(TRIGGER).unwrap();
    assert_eq!(initial, TriggerCursor::default());
    let first = page(&planner, &initial, 2);
    assert_eq!(
        first.decisions,
        [
            TickDecision::CivilGap { settled_utc: 1800 },
            TickDecision::MissedDeadline {
                due_utc: DAY - 1800
            }
        ]
    );
    assert!(first.evaluation.requests.is_empty());
    let head = store.accept_trigger_evaluation(&first.evaluation).unwrap();
    let wakes = [
        page(&planner, &head, 3).evaluation,
        page(&planner, &head, 4).evaluation,
    ];
    assert_eq!(wakes[0].expected_revision, 1);
    assert_eq!(wakes[1].expected_revision, 1);
    assert_ne!(wakes[0].id, wakes[1].id);
    assert_eq!(wakes[0].requests, wakes[1].requests[..2]);
    assert_eq!(store.trigger_cursor(TRIGGER).unwrap(), head);
    assert!(
        store
            .discover_trigger_requests(None, 10)
            .unwrap()
            .is_empty()
    );

    let barrier = Barrier::new(2);
    let left = attach();
    let right = attach();
    let results = thread::scope(|scope| {
        let submit = |store: PostgresTasks, wake| {
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                store.accept_trigger_evaluation(wake)
            })
        };
        let left = submit(left, &wakes[0]);
        let right = submit(right, &wakes[1]);
        [left.join().unwrap(), right.join().unwrap()]
    });
    let winner = match results {
        [Ok(_), Err(Error::Rejected(Rejection::Stale))] => 0,
        [Err(Error::Rejected(Rejection::Stale)), Ok(_)] => 1,
        unexpected => panic!("one acceptance and one stale wake required: {unexpected:?}"),
    };
    // Discard the winning ACK; another process after a server restart must
    // recover the exact winner from native state, not from this test process.
    assert_eq!(store.trigger_cursor(TRIGGER).unwrap().revision, 2);
    assert_eq!(
        store
            .lookup_trigger_evaluation(TRIGGER, &wakes[1 - winner].id)
            .unwrap(),
        None
    );
    assert_eq!(requests(&store), wakes[winner].requests);
}

fn requests(store: &PostgresTasks) -> Vec<TriggerRequest> {
    store
        .discover_trigger_requests(None, 32)
        .unwrap()
        .into_iter()
        .map(|row| {
            assert_eq!(row.trigger, TRIGGER);
            row.request
        })
        .collect()
}

#[test]
#[ignore = "run after schedule_wakes_race_and_leave_a_bounded_backlog and PostgreSQL restart"]
fn schedule_restarts_replays_and_finishes_without_runnable_work() {
    let mut store = attach();
    let calendar = calendar();
    let planner = planner(&calendar);
    let initial = page(&planner, &TriggerCursor::default(), 2).evaluation;
    let live = store.trigger_cursor(TRIGGER).unwrap();
    assert_eq!(live.revision, 2);
    let historical = store.accept_trigger_evaluation(&initial).unwrap();
    assert_eq!(historical.revision, 1);
    assert_eq!(
        store
            .lookup_trigger_evaluation(TRIGGER, &initial.id)
            .unwrap(),
        Some(initial)
    );
    assert_eq!(store.trigger_cursor(TRIGGER).unwrap(), live);

    // Reconstruct both original envelopes without a surviving evaluator, and
    // locate the one whose entire ordered intent list was accepted.
    let wakes = [
        page(&planner, &historical, 3).evaluation,
        page(&planner, &historical, 4).evaluation,
    ];
    let [a, b] = wakes
        .each_ref()
        .map(|wake| store.lookup_trigger_evaluation(TRIGGER, &wake.id).unwrap());
    let (winner, loser) = match (a, b) {
        (Some(a), None) => {
            assert_eq!(a, wakes[0]);
            (&wakes[0], &wakes[1])
        }
        (None, Some(b)) => {
            assert_eq!(b, wakes[1]);
            (&wakes[1], &wakes[0])
        }
        _ => panic!("exactly one durable wake required"),
    };
    assert_eq!(store.accept_trigger_evaluation(winner).unwrap(), live);
    assert!(matches!(
        store.accept_trigger_evaluation(loser),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(requests(&store), winner.requests);
    let mut changed = winner.clone();
    changed.requests[0].payload.push(0);
    assert!(matches!(
        store.accept_trigger_evaluation(&changed),
        Err(Error::Rejected(Rejection::Conflict))
    ));

    let mut cursor = live.clone();
    let mut expected = winner.requests.clone();
    for day in (2 + if winner == &wakes[0] { 3 } else { 4 })..=7 {
        let next = page(&planner, &cursor, 1);
        assert_eq!(next.first_period, day);
        assert_eq!(
            next.decisions,
            [TickDecision::Request {
                due_utc: day * DAY + 1800
            }]
        );
        expected.extend(next.evaluation.requests.iter().cloned());
        cursor = store.accept_trigger_evaluation(&next.evaluation).unwrap();
    }
    assert_eq!(
        planner.prepare(&cursor, CUT, 1, &mut |_| Ok(())).unwrap(),
        ScheduleWake::Exhausted
    );
    assert_eq!(store.accept_trigger_evaluation(winner).unwrap(), live);
    assert_eq!(store.trigger_cursor(TRIGGER).unwrap(), cursor);
    assert_eq!(requests(&store), expected);
    assert_eq!(
        expected.iter().map(|r| r.key.clone()).collect::<Vec<_>>(),
        (3..=7)
            .map(|day| format!("schedule-tick-v1:{}", day * DAY + 1800))
            .collect::<Vec<_>>()
    );

    // A registered cut is the strongest negative control: absence is not the
    // reason planning refuses. Native logical run metadata is not a task.
    let cut = target();
    assert_eq!(
        store.publish_catalog_task_cut(&cut).unwrap(),
        cut.digest().unwrap()
    );
    let request = &expected[0];
    assert_eq!(request.catalog_cut(), Ok(None));
    assert_eq!(
        store.lookup_trigger_run(TRIGGER, &request.key).unwrap(),
        None
    );
    assert!(matches!(
        store.create_or_get_trigger_run(TRIGGER, request),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let run = TriggerRun {
        id: trigger_run_id(&deployment().namespace, TRIGGER, &request.key).unwrap(),
        trigger: TRIGGER.into(),
        request: request.clone(),
    };
    assert!(matches!(
        store.plan_catalog_trigger_task(&run),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    let disguised = TriggerRun {
        request: TriggerRequest::for_catalog_task(&request.key, &cut).unwrap(),
        ..run.clone()
    };
    assert!(matches!(
        store.plan_catalog_trigger_task(&disguised),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let invocation = cut.invocation(&run.id).unwrap();
    let placement = TaskPlacement {
        runtime: None,
        task: cut.task,
        capabilities: Default::default(),
    };
    for submission in [
        store.submit(&invocation),
        store.submit_placed(&invocation, &placement),
        store.submit_after(&invocation, Some(&placement), &[]),
    ] {
        assert!(matches!(
            submission,
            Err(Error::Rejected(Rejection::Invalid))
        ));
    }
    assert_eq!(store.ready(None, 10).unwrap().scanned, 0);
    assert!(store.pending_trigger_requests(32).unwrap().is_empty());
}
