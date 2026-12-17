use flow_core::schedule::{
    CivilCadence, DailyCivilSchedule, DailyCivilSpec, PreparedSchedulePage,
    SCHEDULE_REQUEST_PREFIX, SCHEDULE_TICK_KEY_PREFIX, ScheduleAdmission, ScheduleWake,
    TickDecision,
};
use flow_model::{
    Error, Limits,
    calendar::PinnedCalendar,
    identity::{blob_digest, sha256_bytes},
    native_task::{
        Cancellation, Completion, OutcomeStatus, Recovery, Rejection, TaskCommands, trigger_run_id,
    },
    native_trigger::{
        CatalogTaskCut, MAX_TRIGGER_REQUESTS, TriggerCursor, TriggerEvaluation, TriggerRequest,
        TriggerRun,
    },
    partition::window::WeekStart,
};
use flow_store::native_task::{CommandError, SqliteTaskStore, TaskPlacement};
use std::{
    fs,
    path::PathBuf,
    sync::Barrier,
    thread,
    time::{SystemTime, UNIX_EPOCH},
};

const DAY: i64 = 86_400;
const LIMITS: Limits = Limits {
    bytes: 16_384,
    depth: 32,
    nodes: 4096,
    integer_digits: 64,
};

fn calendar(offset: i32) -> PinnedCalendar {
    // Synthetic, entirely pinned TZif v1: forward at epoch, back at day 2.
    let mut raw = b"TZif\0".to_vec();
    raw.extend_from_slice(&[0; 15]);
    for n in [0u32, 0, 0, 4, 2, 8] {
        raw.extend_from_slice(&n.to_be_bytes());
    }
    for n in [-2 * DAY, 0, 2 * DAY, 400 * DAY] {
        raw.extend_from_slice(&(n as i32).to_be_bytes());
    }
    raw.extend_from_slice(&[0, 1, 0, 0]);
    raw.extend_from_slice(&0i32.to_be_bytes());
    raw.extend_from_slice(&[0, 0]);
    raw.extend_from_slice(&offset.to_be_bytes());
    raw.extend_from_slice(&[1, 4]);
    raw.extend_from_slice(b"STD\0DST\0");
    PinnedCalendar::from_tzif(&raw, -2 * DAY, 400 * DAY, LIMITS, &mut |_| Ok(())).unwrap()
}

fn target(definition: &[u8]) -> CatalogTaskCut {
    CatalogTaskCut {
        task: "sync".into(),
        definition: blob_digest(definition),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"outputs"),
    }
}

fn spec() -> DailyCivilSpec {
    DailyCivilSpec {
        first_day: 0,
        last_day: 3,
        second_of_day: 1800,
        max_lateness_seconds: 90_000,
    }
}

fn page(wake: ScheduleWake) -> PreparedSchedulePage {
    match wake {
        ScheduleWake::Prepared(page) => page,
        other => panic!("expected a prepared schedule page, got {other:?}"),
    }
}

// Model an ACK only in pure planner tests; the SQLite test below uses the
// actual native compare/write and retained envelope.
fn accepted(page: &PreparedSchedulePage) -> TriggerCursor {
    TriggerCursor {
        revision: page.evaluation.validated_next_revision().unwrap(),
        value: page.evaluation.next_cursor.clone(),
    }
}

#[test]
fn weekly_cadence_binds_the_existing_request_and_cursor_frames_without_changing_daily_v1() {
    let calendar = calendar(0);
    let target = target(b"cadence");
    let spec = DailyCivilSpec {
        first_day: 3,
        last_day: 10,
        second_of_day: 0,
        max_lateness_seconds: DAY as u32,
    };
    let daily =
        DailyCivilSchedule::new("same", spec, &calendar, &target, LIMITS, &mut |_| Ok(())).unwrap();
    let weekly = DailyCivilSchedule::with_cadence(
        "same",
        spec,
        CivilCadence::Weekly {
            weekday: WeekStart::Sunday,
        },
        &calendar,
        &target,
        LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap();
    let target_digest = target.digest().unwrap();
    let descriptor_tail = format!(
        "same\0{}\0{target_digest}\0{}\0{}\0{}\0{}",
        calendar.contract_id(),
        spec.first_day,
        spec.last_day,
        spec.second_of_day,
        spec.max_lateness_seconds,
    );
    let due = 3 * DAY;
    let prepare = |schedule: &DailyCivilSchedule<'_>| {
        page(
            schedule
                .prepare(&TriggerCursor::default(), due, 1, &mut |_| Ok(()))
                .unwrap(),
        )
    };
    let daily_page = prepare(&daily);
    let weekly_page = prepare(&weekly);
    for (schedule, prepared, domain) in [
        (&daily, &daily_page, "rustflow/daily-civil-schedule/v1"),
        (
            &weekly,
            &weekly_page,
            concat!("rustflow/weekly-civil-schedule/v1\0", "3"),
        ),
    ] {
        let descriptor = format!("{domain}\0{descriptor_tail}");
        assert_eq!(*schedule.pin(), sha256_bytes(descriptor.as_bytes()));
        let mut raw = b"rustflow/daily-civil-cursor/v1\0".to_vec();
        raw.extend_from_slice(schedule.pin());
        raw.extend_from_slice(&due.to_be_bytes());
        raw.extend_from_slice(&3i64.to_be_bytes());
        raw.push(2);
        raw.extend_from_slice(&due.to_be_bytes());
        let mut id_material = 0i64.to_be_bytes().to_vec();
        id_material.extend_from_slice(&raw);
        assert_eq!(
            prepared.evaluation.id,
            format!("schedule-eval-v1:{}", blob_digest(&id_material))
        );
        assert_eq!(prepared.evaluation.next_cursor, raw);
        let mut payload = b"rustflow/daily-civil-request/v1\0".to_vec();
        payload.extend_from_slice(schedule.pin());
        payload.extend_from_slice(&due.to_be_bytes());
        payload.extend_from_slice(&due.to_be_bytes());
        payload.extend_from_slice(target_digest.as_bytes());
        assert_eq!(
            prepared.evaluation.requests,
            [TriggerRequest {
                key: format!("schedule-tick-v1:{due}"),
                payload,
            }]
        );
    }
    let daily_request = &daily_page.evaluation.requests[0];
    let weekly_request = &weekly_page.evaluation.requests[0];
    assert_eq!(daily_request.key, weekly_request.key);
    assert_ne!(daily_request.payload, weekly_request.payload);
    assert_ne!(daily_page.evaluation.id, weekly_page.evaluation.id);
    assert!(
        weekly
            .prepare(&accepted(&daily_page), due, 1, &mut |_| Ok(()))
            .is_err()
    );
    assert!(
        daily
            .verify_occurrence_content(
                &weekly_page.evaluation,
                &weekly_request.key,
                &mut |_| Ok(()),
            )
            .is_err()
    );
    assert!(weekly.day_request_key(4).is_err());
}

#[test]
#[cfg(target_os = "linux")]
fn monthly_cadence_matches_actual_civil_dates_and_binds_its_day() {
    // February 1972 and 2000 have day 29; February 1900 and 1970 do not.
    use flow_model::calendar::day_of_month;
    for (epoch_day, day) in [
        (-25_509, 28), // 1900-02-28
        (-25_508, 1),  // 1900-03-01
        (-1, 31),      // 1969-12-31
        (0, 1),        // 1970-01-01
        (58, 28),      // 1970-02-28
        (59, 1),       // 1970-03-01
        (119, 30),     // 1970-04-30
        (120, 1),      // 1970-05-01
        (789, 29),     // 1972-02-29
        (11_016, 29),  // 2000-02-29
    ] {
        assert_eq!(day_of_month(epoch_day), day);
    }

    let calendar = calendar(0);
    let mut target = target(b"monthly");
    target.output_contract = flow_store::native_task::local_preview::output_contract();
    let spec = DailyCivilSpec {
        first_day: 119,
        last_day: 150,
        second_of_day: 0,
        max_lateness_seconds: 0,
    };
    let build = |day| {
        DailyCivilSchedule::with_cadence(
            "monthly",
            spec,
            CivilCadence::Monthly { day },
            &calendar,
            &target,
            LIMITS,
            &mut |_| Ok(()),
        )
    };
    for invalid in [0, 32] {
        assert_eq!(
            build(invalid).err(),
            Some(Error("INVALID_MONTHLY_SCHEDULE_DAY"))
        );
    }
    let monthly = build(31).unwrap();
    let scratch = join_scratch();
    let path = scratch.0.join("native.sqlite");
    let mut store = SqliteTaskStore::initialize(&path, "monthly-occurrences").unwrap();
    store.provision_daily_ordinary_schedule(&monthly).unwrap();
    let descriptor = format!(
        "rustflow/monthly-civil-schedule/v1\0{}\0monthly\0{}\0{}\0{}\0{}\0{}\0{}",
        31,
        calendar.contract_id(),
        target.digest().unwrap(),
        119,
        150,
        0,
        0
    );
    assert_eq!(*monthly.pin(), sha256_bytes(descriptor.as_bytes()));
    let first = page(
        monthly
            .prepare(&TriggerCursor::default(), 120 * DAY, 2, &mut |_| Ok(()))
            .unwrap(),
    );
    assert!(first.evaluation.requests.is_empty());
    for (index, decision) in first.decisions.iter().enumerate() {
        let day = 119 + index as i64;
        assert_eq!(
            *decision,
            TickDecision::NotScheduled {
                settled_utc: day * DAY
            }
        );
        assert!(
            monthly
                .occurrence_request(&format!("schedule-tick-v1:{}", day * DAY), &mut |_| Ok(()))
                .is_err()
        );
    }
    let cursor = store.accept_trigger_evaluation(&first.evaluation).unwrap();
    let changed = build(30).unwrap();
    assert_eq!(
        changed.prepare(&cursor, 150 * DAY, 32, &mut |_| Ok(())),
        Err(Error("SCHEDULE_PIN_MISMATCH"))
    );
    let last = page(
        monthly
            .prepare(&cursor, 150 * DAY, 32, &mut |_| Ok(()))
            .unwrap(),
    );
    assert_eq!(last.evaluation.requests.len(), 1);
    let request = &last.evaluation.requests[0];
    assert_eq!(monthly.occurrence_day(&request.key).unwrap(), 150);
    assert_eq!(
        monthly
            .occurrence_request(&request.key, &mut |_| Ok(()))
            .unwrap(),
        *request
    );
    let retained = store.accept_trigger_evaluation(&last.evaluation).unwrap();
    assert_eq!(
        monthly.prepare(&retained, 150 * DAY, 1, &mut |_| Ok(())),
        Ok(ScheduleWake::Exhausted)
    );
    let admit = |store: &mut SqliteTaskStore| {
        store.admit_daily_schedule_occurrence(
            &monthly,
            &last.evaluation.id,
            &request.key,
            &mut |_| Ok(()),
        )
    };
    let skip = |store: &mut SqliteTaskStore| {
        store.skip_daily_schedule_occurrence(
            &monthly,
            &last.evaluation.id,
            &request.key,
            "Owner skip",
            &mut |_| Ok(()),
        )
    };
    let barrier = Barrier::new(2);
    let (admission, disposition) = thread::scope(|scope| {
        let skipper = scope.spawn(|| {
            let mut contender = SqliteTaskStore::open(&path).unwrap();
            barrier.wait();
            skip(&mut contender)
        });
        barrier.wait();
        (admit(&mut store).unwrap(), skipper.join().unwrap())
    });
    let run = store.lookup_trigger_run("monthly", &request.key).unwrap();
    match &admission {
        ScheduleAdmission::Admitted(id) => {
            assert_eq!(run.unwrap().id, id.run);
            assert!(matches!(
                disposition,
                Err(CommandError::Rejected(Rejection::Conflict))
            ));
        }
        ScheduleAdmission::Skipped => {
            assert!(run.is_none());
            disposition.unwrap();
            skip(&mut store).unwrap();
        }
        other => panic!("unexpected admission: {other:?}"),
    }
    assert_eq!(admit(&mut store).unwrap(), admission);
    assert_eq!(
        store.accept_trigger_evaluation(&last.evaluation).unwrap(),
        retained
    );
}

#[test]
fn civil_gap_fold_and_deadline_boundaries_are_explicit() {
    let calendar = calendar(3600);
    let mut meter = |_| Ok(());
    let planner = DailyCivilSchedule::new(
        "daily",
        spec(),
        &calendar,
        &target(b"v1"),
        LIMITS,
        &mut meter,
    )
    .unwrap();
    let initial = TriggerCursor::default();
    let prep = |cursor: &TriggerCursor, cut, cap| {
        planner.prepare(cursor, cut, cap, &mut |_| Ok(())).unwrap()
    };
    assert_eq!(
        prep(&initial, 1799, 1),
        ScheduleWake::NotDue {
            eligible_at_utc: 1800
        }
    );
    let gap = page(prep(&initial, 1800, 4));
    assert_eq!(
        gap.decisions,
        [TickDecision::CivilGap { settled_utc: 1800 }]
    );
    assert!(gap.evaluation.requests.is_empty());
    let gap_cursor = accepted(&gap);
    assert_eq!(
        prep(&gap_cursor, 1800, 2),
        ScheduleWake::NotDue {
            eligible_at_utc: DAY - 1800
        }
    );

    let fold_first = 2 * DAY - 1800;
    let fold_second = 2 * DAY + 1800;
    let earlier = page(prep(&gap_cursor, fold_first, 3));
    assert_eq!(
        earlier.decisions,
        [
            TickDecision::Request {
                due_utc: DAY - 1800
            },
            TickDecision::Request {
                due_utc: fold_first
            },
        ]
    );
    let later = page(prep(&gap_cursor, fold_second, 3));
    assert_ne!(earlier.evaluation.id, later.evaluation.id);
    assert_eq!(earlier.evaluation.requests, later.evaluation.requests);
    assert_eq!(
        later.evaluation.requests[1].key,
        format!("schedule-tick-v1:{fold_second}")
    );
    assert_eq!(
        prep(&accepted(&earlier), fold_second, 1),
        ScheduleWake::NotDue {
            eligible_at_utc: 3 * DAY + 1800
        }
    );
    let one_past_deadline = page(prep(&gap_cursor, fold_second + 1, 3));
    assert_eq!(
        one_past_deadline.decisions,
        [
            TickDecision::MissedDeadline {
                due_utc: DAY - 1800
            },
            TickDecision::Request {
                due_utc: fold_first
            },
        ]
    );
    assert_eq!(
        one_past_deadline.evaluation.requests,
        [earlier.evaluation.requests[1].clone()]
    );
    assert_eq!(initial, TriggerCursor::default());
}

#[test]
fn bounded_downtime_drains_explicit_misses_then_one_current_tick() {
    let calendar = calendar(3600);
    let first_day = 4;
    let last_day = 399;
    let spec = DailyCivilSpec {
        first_day,
        last_day,
        max_lateness_seconds: 0,
        ..spec()
    };
    let planner = DailyCivilSchedule::new(
        "daily",
        spec,
        &calendar,
        &target(b"v1"),
        LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap();
    let cut = last_day * DAY + 1800;
    let mut cursor = TriggerCursor::default();
    let mut next = first_day;
    let mut prepared_requests = Vec::new();
    while next <= last_day {
        let mut budget = 45_000usize;
        let plan = page(
            planner
                .prepare(&cursor, cut, MAX_TRIGGER_REQUESTS, &mut |n| {
                    budget = budget.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
                    Ok(())
                })
                .unwrap(),
        );
        assert_eq!(plan.first_period, next);
        assert_eq!(
            plan.decisions.len(),
            ((last_day - next + 1) as usize).min(MAX_TRIGGER_REQUESTS)
        );
        for decision in &plan.decisions {
            let due_utc = next * DAY + 1800;
            assert_eq!(
                *decision,
                if due_utc == cut {
                    TickDecision::Request { due_utc }
                } else {
                    TickDecision::MissedDeadline { due_utc }
                }
            );
            next += 1;
        }
        prepared_requests.extend(plan.evaluation.requests.iter().cloned());
        cursor = accepted(&plan);
    }
    assert_eq!(prepared_requests.len(), 1);
    assert_eq!(
        planner
            .prepare(&cursor, i64::MAX, 1, &mut |_| Ok(()))
            .unwrap(),
        ScheduleWake::Exhausted
    );
}

#[test]
fn refuses_bad_cursor_horizon_configuration_and_insufficient_work() {
    let zone = calendar(3600);
    let wide = calendar(DAY as i32);
    let mut meter = |_| Ok(());
    let original = target(b"v1");
    let create = |zone, spec, target| {
        DailyCivilSchedule::new("daily", spec, zone, target, LIMITS, &mut |_| Ok(()))
    };
    assert_eq!(
        create(
            &wide,
            DailyCivilSpec {
                first_day: 1,
                ..spec()
            },
            &original
        )
        .err(),
        Some(Error("UNSUPPORTED_SCHEDULE_OFFSET_SPAN"))
    );
    assert_eq!(
        create(
            &zone,
            DailyCivilSpec {
                last_day: 400,
                ..spec()
            },
            &original
        )
        .err(),
        Some(Error("CALENDAR_HORIZON_UNPROVEN"))
    );
    assert_eq!(
        create(
            &zone,
            DailyCivilSpec {
                first_day: 4,
                ..spec()
            },
            &original
        )
        .err(),
        Some(Error("INVALID_SCHEDULE_RANGE"))
    );
    assert_eq!(
        create(
            &zone,
            DailyCivilSpec {
                second_of_day: DAY as u32,
                ..spec()
            },
            &original
        )
        .err(),
        Some(Error("INVALID_DAILY_SCHEDULE"))
    );
    let planner = create(&zone, spec(), &original).unwrap();
    let replacement = create(&zone, spec(), &target(b"v2")).unwrap();
    let initial = TriggerCursor::default();
    assert_eq!(
        planner.prepare(&initial, DAY, 0, &mut meter),
        Err(Error("INVALID_SCHEDULE_PAGE_SIZE"))
    );
    assert_eq!(
        planner.prepare(&initial, DAY, MAX_TRIGGER_REQUESTS + 1, &mut meter),
        Err(Error("INVALID_SCHEDULE_PAGE_SIZE"))
    );
    let cut = DAY;
    let mut measured = 0;
    let prior = page(
        planner
            .prepare(&initial, cut, 2, &mut |n| {
                measured += n;
                Ok(())
            })
            .unwrap(),
    );
    let mut one_short = measured - 1;
    assert_eq!(
        planner.prepare(&initial, cut, 2, &mut |n| {
            one_short = one_short.checked_sub(n).ok_or(Error("RESOURCE_LIMIT"))?;
            Ok(())
        }),
        Err(Error("RESOURCE_LIMIT"))
    );
    let cursor = accepted(&prior);
    assert_eq!(
        replacement.prepare(&cursor, cut, 2, &mut meter),
        Err(Error("SCHEDULE_PIN_MISMATCH"))
    );
    let changed = page(replacement.prepare(&initial, cut, 2, &mut meter).unwrap());
    assert_eq!(
        prior.evaluation.requests[0].key,
        changed.evaluation.requests[0].key
    );
    assert_ne!(
        prior.evaluation.requests[0].payload,
        changed.evaluation.requests[0].payload
    );
    assert_eq!(
        planner.prepare(&cursor, cut - 1, 2, &mut meter),
        Err(Error("SCHEDULE_WAKE_REGRESSED"))
    );
    for broken in [
        TriggerCursor {
            revision: 1,
            value: vec![],
        },
        TriggerCursor {
            revision: 0,
            value: cursor.value.clone(),
        },
        TriggerCursor {
            revision: 1,
            value: cursor.value[..cursor.value.len() - 1].to_vec(),
        },
    ] {
        assert_eq!(
            planner.prepare(&broken, cut, 2, &mut meter),
            Err(Error("INVALID_SCHEDULE_CURSOR"))
        );
    }
}

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn join_scratch() -> Scratch {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("schedule-join-{}-{nonce}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    Scratch(dir)
}

#[test]
fn schedule_target_join_requires_retained_evaluation_and_exact_published_cut() {
    let scratch = join_scratch();
    let path = scratch.0.join("native.sqlite");
    let mut writer = SqliteTaskStore::initialize(&path, "schedule-join").unwrap();
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let cal = calendar(3600);
    let exact = target(b"v1");
    let mut config = exact.clone();
    let bind = |trigger, daily, target: &CatalogTaskCut| {
        DailyCivilSchedule::new(trigger, daily, &cal, target, LIMITS, &mut |_| Ok(())).unwrap()
    };
    let schedule = bind("daily", spec(), &config);
    config.definition = blob_digest(b"v2");
    writer.publish_catalog_task_cut(&config).unwrap();

    let gap = page(
        schedule
            .prepare(&TriggerCursor::default(), 1800, 1, &mut |_| Ok(()))
            .unwrap(),
    )
    .evaluation;
    let cursor = writer.accept_trigger_evaluation(&gap).unwrap();
    let earliest_fold = 2 * DAY - 1800;
    let proposed = page(
        schedule
            .prepare(&cursor, earliest_fold, 2, &mut |_| Ok(()))
            .unwrap(),
    )
    .evaluation;
    let request = &proposed.requests[1];
    let resolve = |binding: &DailyCivilSchedule<'_>, id: &str, key: &str| {
        reader.resolve_schedule_occurrence_target(binding, id, key, &mut |_| Ok(()))
    };
    assert!(matches!(
        resolve(&schedule, &proposed.id, &request.key),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    writer.accept_trigger_evaluation(&proposed).unwrap();
    assert_eq!(
        resolve(&schedule, &proposed.id, &request.key).unwrap(),
        None
    );
    writer.publish_catalog_task_cut(&exact).unwrap();
    assert_eq!(
        resolve(&schedule, &proposed.id, &request.key).unwrap(),
        Some(exact.clone())
    );
    assert!(matches!(
        resolve(&schedule, "not-accepted", &request.key),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        resolve(
            &bind("other-trigger", spec(), &exact),
            &proposed.id,
            &request.key
        ),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let changed_spec = DailyCivilSpec {
        max_lateness_seconds: 90_001,
        ..spec()
    };
    for changed in [
        bind("daily", spec(), &config),
        bind("daily", changed_spec, &exact),
    ] {
        assert!(matches!(
            resolve(&changed, &proposed.id, &request.key),
            Err(CommandError::Schedule(Error("SCHEDULE_PIN_MISMATCH")))
        ));
    }
    assert!(matches!(
        resolve(&schedule, &gap.id, "schedule-tick-v1:1800"),
        Err(CommandError::Schedule(Error(
            "SCHEDULE_OCCURRENCE_MISMATCH"
        )))
    ));
    assert!(matches!(
        reader.resolve_schedule_occurrence_target(
            &schedule,
            &proposed.id,
            &request.key,
            &mut |_| { Err(Error("RESOURCE_LIMIT")) }
        ),
        Err(CommandError::Schedule(Error("RESOURCE_LIMIT")))
    ));
    assert!(
        reader
            .lookup_trigger_run("daily", &request.key)
            .unwrap()
            .is_none()
    );
    assert!(reader.pending_trigger_requests(4).unwrap().is_empty());
    assert_eq!(reader.discover_trigger_requests(0, 4).unwrap().len(), 2);
    assert_eq!(reader.ready(None, 1).unwrap().scanned, 0);
}

#[test]
fn schedule_target_join_refuses_retained_later_fold_and_gap_requests() {
    let cal = calendar(3600);
    let exact = target(b"v1");
    let schedule =
        DailyCivilSchedule::new("daily", spec(), &cal, &exact, LIMITS, &mut |_| Ok(())).unwrap();
    let later_fold = 2 * DAY + 1800;
    let canonical = page(
        schedule
            .prepare(&TriggerCursor::default(), later_fold, 3, &mut |_| Ok(()))
            .unwrap(),
    )
    .evaluation;
    for (namespace, gap) in [("fold-join", false), ("gap-join", true)] {
        let scratch = join_scratch();
        let mut store =
            SqliteTaskStore::initialize(&scratch.0.join("native.sqlite"), namespace).unwrap();
        store.publish_catalog_task_cut(&exact).unwrap();
        store.register_daily_schedule(&schedule).unwrap();

        let mut evaluation = canonical.clone();
        let last = evaluation.requests.last_mut().unwrap();
        let due_end = last.payload.len() - schedule.target_digest().len();
        let due = if gap {
            // Invent a UTC instant for the gap and keep the target pin.
            last.key = "schedule-tick-v1:1800".into();
            last.payload[due_end - 16..due_end - 8].copy_from_slice(&1800_i64.to_be_bytes());
            1800
        } else {
            later_fold
        };
        last.payload[due_end - 8..due_end].copy_from_slice(&due.to_be_bytes());
        let key = last.key.clone();
        // Generic acceptance retains opaque bytes; it knows neither the fold
        // rule nor the gap. Even an exact evaluation ID and cut cannot bless it.
        store.accept_trigger_evaluation(&evaluation).unwrap();
        assert!(matches!(
            store.resolve_schedule_occurrence_target(&schedule, &evaluation.id, &key, &mut |_| Ok(
                ()
            )),
            Err(CommandError::Schedule(Error(
                "SCHEDULE_OCCURRENCE_MISMATCH"
            )))
        ));
        assert!(matches!(
            store.admit_daily_schedule_occurrence(&schedule, &evaluation.id, &key, &mut |_| Ok(())),
            Err(CommandError::Schedule(Error(
                "SCHEDULE_OCCURRENCE_MISMATCH"
            )))
        ));
        assert!(store.lookup_trigger_run("daily", &key).unwrap().is_none());
        assert!(store.pending_trigger_requests(4).unwrap().is_empty());
        assert_eq!(store.discover_trigger_requests(0, 4).unwrap().len(), 2);
    }
}

#[test]
#[cfg(target_os = "linux")]
fn restrictive_umask_blocks_both_caller_native_writes() {
    use flow_store::schedule_wake::{
        CallerCommandFiles, WakeError, WakeInput, WakeProgress, prepare_wake,
    };
    use rustix::{fs::Mode, process::umask};
    use std::os::unix::fs::PermissionsExt;

    const CHILD: &str = "RUSTFLOW_SCHEDULE_RETENTION_UMASK_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "restrictive_umask_blocks_both_caller_native_writes",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "child failed: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }

    // Only this exact subprocess changes its mask. Preserve owner read so
    // the test exercises Root's metadata check, even when run as root.
    umask(Mode::from_raw_mode(0o077));
    fn restrictive<T>(run: impl FnOnce() -> T) -> T {
        let prior = umask(Mode::from_raw_mode(0o277));
        let result = run();
        umask(prior);
        result
    }

    let scratch = join_scratch();
    let path = scratch.0.join("umask.sqlite");
    let mut store = SqliteTaskStore::initialize(&path, "umask-caller").unwrap();
    let cal = calendar(3600);
    let cut = target(b"v1");
    let mut meter = |_| Ok(());
    let schedule =
        DailyCivilSchedule::new("daily", spec(), &cal, &cut, LIMITS, &mut meter).unwrap();
    store.publish_catalog_task_cut(&cut).unwrap();
    store.register_daily_schedule(&schedule).unwrap();
    let deployment = store.deployment().clone();
    let initial = TriggerCursor::default();
    let prepared = page(schedule.prepare(&initial, DAY, 2, &mut meter).unwrap());
    let wake = prepare_wake(
        &deployment,
        &schedule,
        WakeInput {
            original_cursor: &initial,
            observed_utc: DAY,
            page_days: 2,
            evaluation_id: Some(&prepared.evaluation.id),
        },
        &mut meter,
    )
    .unwrap();
    let directory = |name: &str| {
        let dir = scratch.0.join(name);
        fs::create_dir(&dir).unwrap();
        dir
    };

    let wake_dir = directory("masked-wake");
    let mut files = CallerCommandFiles::open(&wake_dir).unwrap();
    let result = restrictive(|| files.wake(&wake, &mut store, &schedule, 0, 1, &mut meter));
    assert!(
        matches!(
            result,
            Err(WakeError::Retention(Error("UNSAFE_WORKSPACE_PATH")))
        ),
        "{result:?}"
    );
    assert_eq!(
        fs::metadata(wake_dir.join("wake.command"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o400
    );
    assert_eq!(store.trigger_cursor("daily").unwrap(), initial);
    assert!(
        store
            .lookup_trigger_evaluation("daily", &prepared.evaluation.id)
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        CallerCommandFiles::open(&wake_dir)
            .unwrap()
            .resolve_acceptance(&deployment, &schedule, &store, &mut meter),
        Err(WakeError::Retention(Error("UNSAFE_WORKSPACE_PATH")))
    ));

    let positive_dir = directory("normal");
    let mut positive = CallerCommandFiles::open(&positive_dir).unwrap();
    let WakeProgress::Discovery {
        selected: Some(selected),
        ..
    } = positive
        .wake(&wake, &mut store, &schedule, 0, 1, &mut meter)
        .unwrap()
    else {
        panic!("normal retained wake must accept")
    };
    assert!(
        CallerCommandFiles::open(&positive_dir)
            .unwrap()
            .resolve_acceptance(&deployment, &schedule, &store, &mut meter)
            .unwrap()
            .is_some()
    );
    let key = &selected.occurrence().request.key;
    let admission_dir = directory("masked-admission");
    let mut files = CallerCommandFiles::open(&admission_dir).unwrap();
    let result = restrictive(|| files.admit(&selected, &mut store, &schedule, &mut meter));
    assert!(
        matches!(
            result,
            Err(WakeError::Retention(Error("UNSAFE_WORKSPACE_PATH")))
        ),
        "{result:?}"
    );
    assert_eq!(
        fs::metadata(admission_dir.join("occurrence.command"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o400
    );
    assert!(store.lookup_trigger_run("daily", key).unwrap().is_none());
    assert!(store.ready(None, 1).unwrap().ready.is_empty());
    assert!(matches!(
        CallerCommandFiles::open(&admission_dir)
            .unwrap()
            .resolve_admission(&deployment, &schedule, &store, &mut meter),
        Err(WakeError::Retention(Error("UNSAFE_WORKSPACE_PATH")))
    ));

    let ScheduleAdmission::Admitted(id) = positive
        .admit(&selected, &mut store, &schedule, &mut meter)
        .unwrap()
    else {
        panic!("normal retained occurrence must admit")
    };
    assert_eq!(
        CallerCommandFiles::open(&positive_dir)
            .unwrap()
            .resolve_admission(&deployment, &schedule, &store, &mut meter)
            .unwrap()
            .unwrap()
            .invocation,
        id
    );
}

#[test]
#[cfg(target_os = "linux")]
fn caller_files_reopen_exact_commands_without_resuming_writes() {
    use flow_store::schedule_wake::{
        CallerCommandFiles, WakeError, WakeInput, WakeProgress, prepare_wake,
    };
    use std::os::unix::fs::DirBuilderExt;

    let scratch = join_scratch();
    let path = scratch.0.join("caller.sqlite");
    let mut store = SqliteTaskStore::initialize(&path, "caller-files").unwrap();
    let cal = calendar(3600);
    let cut = target(b"v1");
    let schedule =
        DailyCivilSchedule::new("daily", spec(), &cal, &cut, LIMITS, &mut |_| Ok(())).unwrap();
    let deployment = store.deployment().clone();
    let mut meter = |_| Ok(());
    let initial = TriggerCursor::default();
    let expected = page(schedule.prepare(&initial, DAY, 2, &mut meter).unwrap());
    let wake = prepare_wake(
        &deployment,
        &schedule,
        WakeInput {
            original_cursor: &initial,
            observed_utc: DAY,
            page_days: 2,
            evaluation_id: Some(&expected.evaluation.id),
        },
        &mut meter,
    )
    .unwrap();
    let directory = |name: &str| {
        let path = scratch.0.join(name);
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        path
    };

    store.publish_catalog_task_cut(&cut).unwrap();
    let miss = directory("not-accepted");
    assert!(matches!(
        CallerCommandFiles::open(&miss)
            .unwrap()
            .wake(&wake, &mut store, &schedule, 0, 1, &mut meter),
        Err(WakeError::Acceptance(CommandError::Rejected(
            Rejection::Stale
        )))
    ));
    // A native refusal still leaves the original command, written first.
    assert!(miss.join("wake.command").is_file());
    store.register_daily_schedule(&schedule).unwrap();
    let mut files = CallerCommandFiles::open(&miss).unwrap();
    assert!(
        files
            .resolve_acceptance(&deployment, &schedule, &store, &mut meter)
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        files.wake(&wake, &mut store, &schedule, 0, 1, &mut meter),
        Err(WakeError::Retention(_))
    ));
    assert_eq!(store.trigger_cursor("daily").unwrap(), initial);

    let dir = directory("retained-wake");
    let mut files = CallerCommandFiles::open(&dir).unwrap();
    let WakeProgress::Discovery {
        selected: Some(selected),
        ..
    } = files
        .wake(&wake, &mut store, &schedule, 0, 1, &mut meter)
        .unwrap()
    else {
        panic!("expected retained occurrence")
    };
    drop(files);
    drop(store);
    let mut store = SqliteTaskStore::open(&path).unwrap();
    let files = CallerCommandFiles::open(&dir).unwrap();
    assert!(
        files
            .resolve_acceptance(&deployment, &schedule, &store, &mut meter)
            .unwrap()
            .is_some()
    );
    assert!(
        files
            .resolve_admission(&deployment, &schedule, &store, &mut meter)
            .unwrap()
            .is_none()
    );
    assert_eq!(store.ready(None, 4).unwrap().scanned, 0);

    let no_page_dir = directory("read-only-wake");
    let cursor = store.trigger_cursor("daily").unwrap();
    let no_page = prepare_wake(
        &deployment,
        &schedule,
        WakeInput {
            original_cursor: &cursor,
            observed_utc: DAY + 1,
            page_days: 1,
            evaluation_id: None,
        },
        &mut meter,
    )
    .unwrap();
    let mut files = CallerCommandFiles::open(&no_page_dir).unwrap();
    assert!(matches!(
        files
            .wake(&no_page, &mut store, &schedule, 0, 1, &mut meter)
            .unwrap(),
        WakeProgress::Discovery {
            selected: Some(_),
            ..
        }
    ));
    assert_eq!(fs::read_dir(&no_page_dir).unwrap().count(), 0);
    assert_eq!(store.trigger_cursor("daily").unwrap(), cursor);
    let interrupted = directory("interrupted-retention");
    let pending = interrupted.join("wake.command.pending");
    use std::os::unix::fs::OpenOptionsExt;
    fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&pending)
        .unwrap();
    let mut interrupted = CallerCommandFiles::open(&interrupted).unwrap();
    assert!(
        interrupted
            .resolve_acceptance(&deployment, &schedule, &store, &mut meter)
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        interrupted.wake(&no_page, &mut store, &schedule, 0, 1, &mut meter),
        Err(WakeError::Retention(_))
    ));
    assert!(pending.is_file());

    let mut files = CallerCommandFiles::open(&dir).unwrap();
    let ScheduleAdmission::Admitted(id) = files
        .admit(&selected, &mut store, &schedule, &mut meter)
        .unwrap()
    else {
        panic!("expected admission")
    };
    drop(files);
    drop(store);
    let mut store = SqliteTaskStore::open(&path).unwrap();
    let mut files = CallerCommandFiles::open(&dir).unwrap();
    assert_eq!(
        files
            .resolve_admission(&deployment, &schedule, &store, &mut meter)
            .unwrap()
            .unwrap()
            .invocation,
        id
    );
    assert!(matches!(
        files.admit(&selected, &mut store, &schedule, &mut meter),
        Err(WakeError::Retention(_))
    ));
    let mut changed = deployment.clone();
    changed.incarnation = "other".into();
    assert!(matches!(
        files.resolve_acceptance(&changed, &schedule, &store, &mut meter),
        Err(WakeError::Retention(Error("DAILY_WAKE_BINDING_MISMATCH")))
    ));
    let changed = DailyCivilSchedule::new(
        "daily",
        DailyCivilSpec {
            max_lateness_seconds: 90_001,
            ..spec()
        },
        &cal,
        &cut,
        LIMITS,
        &mut meter,
    )
    .unwrap();
    assert!(matches!(
        files.resolve_admission(&deployment, &changed, &store, &mut meter),
        Err(WakeError::Retention(Error("DAILY_WAKE_BINDING_MISMATCH")))
    ));

    let command = dir.join("occurrence.command");
    let bytes = fs::read(&command).unwrap();
    fs::write(&command, &bytes[..bytes.len() - 1]).unwrap();
    assert!(matches!(
        files.resolve_admission(&deployment, &schedule, &store, &mut meter),
        Err(WakeError::Retention(_))
    ));
    let mut forged = bytes[..bytes.len() - 32].to_vec();
    *forged.last_mut().unwrap() ^= 1;
    let digest = flow_model::identity::sha256_bytes(&forged);
    forged.extend_from_slice(&digest);
    fs::write(&command, forged).unwrap();
    assert!(matches!(
        files.resolve_admission(&deployment, &schedule, &store, &mut meter),
        Err(WakeError::Retention(_))
    ));
    assert_eq!(store.ready(None, 4).unwrap().ready, [id]);
    let command = dir.join("wake.command");
    let bytes = fs::read(&command).unwrap();
    let mut trailing = bytes[..bytes.len() - 32].to_vec();
    trailing.push(0);
    let digest = flow_model::identity::sha256_bytes(&trailing);
    trailing.extend_from_slice(&digest);
    fs::write(command, trailing).unwrap();
    assert!(matches!(
        files.resolve_acceptance(&deployment, &schedule, &store, &mut meter),
        Err(WakeError::Retention(_))
    ));
}

#[test]
#[cfg(target_os = "linux")]
fn typed_empty_caller_files_retain_exact_occurrence_and_resolve_read_only() {
    use flow_model::native_task::{Checkpoint, EmptyCapture};
    use flow_store::{
        native_task::ScheduledEmptyCapture,
        schedule_wake::{CallerCommandFiles, WakeError, WakeInput, WakeProgress, prepare_wake},
    };
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};

    let scratch = join_scratch();
    let db = scratch.0.join("typed-empty.sqlite");
    let mut store = SqliteTaskStore::initialize(&db, "typed-empty-caller").unwrap();
    let deployment = store.deployment().clone();
    let head = Checkpoint::default();
    let empty = EmptyCapture {
        source: "orders".into(),
        expected_revision: 0,
        next_cursor: blob_digest(b"cursor"),
        window: blob_digest(b"window"),
        schema: blob_digest(b"schema"),
    };
    let capture = ScheduledEmptyCapture {
        predecessor: &head,
        capture: &empty,
    };
    // The key names the civil tick; the +01:00 offset makes it due at DAY UTC.
    let key = format!("{SCHEDULE_TICK_KEY_PREFIX}{}", DAY + 3600);
    let cut = capture
        .cut(&deployment, "daily", &key, "poll", &blob_digest(b"reader"))
        .unwrap();
    let cal = calendar(3600);
    let mut meter = |_| Ok(());
    let schedule = DailyCivilSchedule::new(
        "daily",
        DailyCivilSpec {
            first_day: 1,
            last_day: 1,
            second_of_day: 3600,
            ..spec()
        },
        &cal,
        &cut,
        LIMITS,
        &mut meter,
    )
    .unwrap();
    store.publish_catalog_task_cut(&cut).unwrap();
    store.register_daily_schedule(&schedule).unwrap();
    let initial = TriggerCursor::default();
    let page = page(schedule.prepare(&initial, DAY, 1, &mut meter).unwrap());
    let wake = prepare_wake(
        &deployment,
        &schedule,
        WakeInput {
            original_cursor: &initial,
            observed_utc: DAY,
            page_days: 1,
            evaluation_id: Some(&page.evaluation.id),
        },
        &mut meter,
    )
    .unwrap();
    let directory = |name: &str| {
        let path = scratch.0.join(name);
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        path
    };
    let caller = directory("caller");
    let mut files = CallerCommandFiles::open(&caller).unwrap();
    let WakeProgress::Discovery {
        selected: Some(command),
        ..
    } = files
        .wake(&wake, &mut store, &schedule, 0, 1, &mut meter)
        .unwrap()
    else {
        panic!("expected the exact occurrence");
    };
    assert_eq!(command.occurrence().request.key, key);
    assert!(
        files
            .resolve_empty_capture_admission(&deployment, &schedule, &store, &capture, &mut meter)
            .unwrap()
            .is_none()
    );

    let interrupted = directory("interrupted");
    let pending = interrupted.join("occurrence.command.pending");
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&pending)
        .unwrap();
    let mut interrupted_files = CallerCommandFiles::open(&interrupted).unwrap();
    assert!(matches!(
        interrupted_files
            .admit_empty_capture(&command, &mut store, &schedule, &capture, &mut meter),
        Err(WakeError::Retention(Error(
            "DAILY_CALLER_COMMAND_ALREADY_RETAINED"
        )))
    ));
    assert!(store.lookup_trigger_run("daily", &key).unwrap().is_none());
    assert!(!interrupted.join("occurrence.command").exists());

    let ScheduleAdmission::Admitted(id) = files
        .admit_empty_capture(&command, &mut store, &schedule, &capture, &mut meter)
        .unwrap()
    else {
        panic!("expected a fresh typed admission");
    };
    let retained_path = caller.join("occurrence.command");
    let retained_bytes = fs::read(&retained_path).unwrap();
    assert_eq!(fs::read_dir(&caller).unwrap().count(), 2);
    drop(files);
    drop(store);

    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let mut files = CallerCommandFiles::open(&caller).unwrap();
    let found = files
        .resolve_empty_capture_admission(&deployment, &schedule, &reader, &capture, &mut meter)
        .unwrap()
        .unwrap();
    assert_eq!(found.invocation, id);
    assert_eq!(found.request_key, key);
    assert_eq!(found.evaluation_id, page.evaluation.id);
    assert!(matches!(
        files.resolve_admission(&deployment, &schedule, &reader, &mut meter),
        Err(WakeError::Lookup(CommandError::Rejected(
            Rejection::Conflict
        )))
    ));
    let changed = EmptyCapture {
        window: blob_digest(b"other window"),
        ..empty.clone()
    };
    assert!(matches!(
        files.resolve_empty_capture_admission(
            &deployment,
            &schedule,
            &reader,
            &ScheduledEmptyCapture {
                capture: &changed,
                ..capture
            },
            &mut meter,
        ),
        Err(WakeError::Lookup(CommandError::Rejected(
            Rejection::Conflict
        )))
    ));
    // Even after the native acknowledgement exists, the interrupted caller
    // cannot recreate its selection from native history or the pending file.
    assert!(
        interrupted_files
            .resolve_empty_capture_admission(&deployment, &schedule, &reader, &capture, &mut meter)
            .unwrap()
            .is_none()
    );
    assert_eq!(fs::read(&pending).unwrap(), b"");
    assert_eq!(fs::read(&retained_path).unwrap(), retained_bytes);
    assert_eq!(reader.checkpoint("orders").unwrap(), head);
    assert!(reader.pending_outcomes(2).unwrap().is_empty());
    let mut writer = SqliteTaskStore::open(&db).unwrap();
    assert!(matches!(
        files.admit_empty_capture(&command, &mut writer, &schedule, &capture, &mut meter),
        Err(WakeError::Retention(Error(
            "DAILY_CALLER_COMMAND_ALREADY_RETAINED"
        )))
    ));
}

#[test]
fn explicit_wake_retains_exact_commands_across_unknown_replies() {
    use flow_core::schedule::{PendingScheduleOccurrence, PendingSchedulePage};
    use flow_model::native_task::{Deployment, InvocationId};
    use flow_store::schedule_wake::{
        DailyWakeStore, OccurrenceCommand, PreparedWake, WakeError, WakeInput, WakeProgress,
        prepare_wake,
    };

    struct LostReplies {
        native: SqliteTaskStore,
        discoveries: usize,
    }
    impl DailyWakeStore for LostReplies {
        type Error = CommandError;
        fn wake_deployment(&self) -> &Deployment {
            self.native.deployment()
        }
        fn accept_daily_wake(
            &mut self,
            s: &DailyCivilSchedule<'_>,
            wake: &PreparedWake,
        ) -> Result<bool, CommandError> {
            self.native.accept_daily_wake(s, wake)?;
            Err(CommandError::Io(std::io::ErrorKind::ConnectionReset.into()))
        }
        fn lookup_daily_evaluation(
            &self,
            schedule: &DailyCivilSchedule<'_>,
            id: &str,
        ) -> Result<Option<TriggerEvaluation>, CommandError> {
            self.native.lookup_daily_evaluation(schedule, id)
        }
        fn discover_daily(
            &self,
            _: &DailyCivilSchedule<'_>,
            _: i64,
            _: u32,
            _: &mut impl FnMut(usize) -> Result<(), Error>,
        ) -> Result<PendingSchedulePage, CommandError> {
            panic!("unknown acknowledgment must stop before discovery")
        }
        fn admit_daily(
            &mut self,
            s: &DailyCivilSchedule<'_>,
            occurrence: &PendingScheduleOccurrence,
            c: &mut impl FnMut(usize) -> Result<(), Error>,
        ) -> Result<ScheduleAdmission, CommandError> {
            self.discoveries += 1;
            self.native.admit_daily(s, occurrence, c)?;
            Err(CommandError::Io(std::io::ErrorKind::ConnectionReset.into()))
        }
        fn lookup_daily_admission(
            &self,
            s: &DailyCivilSchedule<'_>,
            occurrence: &PendingScheduleOccurrence,
        ) -> Result<Option<InvocationId>, CommandError> {
            self.native.lookup_daily_admission(s, occurrence)
        }
    }

    let scratch = join_scratch();
    let path = scratch.0.join("wake.sqlite");
    let mut native = SqliteTaskStore::initialize(&path, "wake-test").unwrap();
    let cal = calendar(3600);
    let target = target(b"v1");
    let schedule =
        DailyCivilSchedule::new("daily", spec(), &cal, &target, LIMITS, &mut |_| Ok(())).unwrap();
    native.publish_catalog_task_cut(&target).unwrap();
    let deployment = native.deployment().clone();
    let prepare = |cursor: &TriggerCursor, cut, days| {
        let expected = schedule
            .prepare(cursor, cut, days, &mut |_| Ok(()))
            .unwrap();
        let id = if let ScheduleWake::Prepared(ref page) = expected {
            Some(page.evaluation.id.as_str())
        } else {
            None
        };
        prepare_wake(
            &deployment,
            &schedule,
            WakeInput {
                original_cursor: cursor,
                observed_utc: cut,
                page_days: days,
                evaluation_id: id,
            },
            &mut |_| Ok(()),
        )
        .unwrap()
    };
    let initial = TriggerCursor::default();
    let wake = prepare(&initial, DAY, 2);
    assert!(matches!(
        wake.wake(&mut native, &schedule, 0, 1, &mut |_| Ok(())),
        Err(WakeError::Acceptance(CommandError::Rejected(
            Rejection::Stale
        )))
    ));
    native.register_daily_schedule(&schedule).unwrap();
    assert!(!wake.resolve_acceptance(&native, &schedule).unwrap());
    let mut lost = LostReplies {
        native,
        discoveries: 0,
    };
    assert!(matches!(
        wake.wake(&mut lost, &schedule, 0, 1, &mut |_| Ok(())),
        Err(WakeError::Acceptance(CommandError::Io(_)))
    ));
    assert_eq!(lost.native.ready(None, 4).unwrap().scanned, 0);
    assert!(
        lost.native
            .lookup_trigger_run("daily", &wake.evaluation().unwrap().requests[0].key)
            .unwrap()
            .is_none()
    );
    drop(lost);

    let mut native = SqliteTaskStore::open(&path).unwrap();
    let exact = prepare(&initial, DAY, 2);
    assert!(exact.resolve_acceptance(&native, &schedule).unwrap());
    assert!(matches!(
        exact
            .wake(&mut native, &schedule, 0, 1, &mut |_| Ok(()))
            .unwrap(),
        WakeProgress::EvaluationReplay
    ));
    assert_eq!(native.ready(None, 4).unwrap().scanned, 0);
    let cursor = native.trigger_cursor("daily").unwrap();
    // A later explicit wake (even before the next tick is due) may discover
    // what the prior notification failed to deliver.
    let wake = prepare(&cursor, DAY + 1, 1);
    assert!(wake.evaluation().is_none());
    let WakeProgress::Discovery {
        selected: Some(selected),
        ..
    } = wake
        .wake(&mut native, &schedule, 0, 1, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("retained occurrence")
    };
    assert!(
        selected
            .resolve_admission(&native, &schedule)
            .unwrap()
            .is_none()
    );
    let retained = selected.occurrence().clone();
    let mut lost = LostReplies {
        native,
        discoveries: 0,
    };
    assert!(matches!(
        selected.admit(&mut lost, &schedule, &mut |_| Ok(())),
        Err(WakeError::Admission(CommandError::Io(_)))
    ));
    assert_eq!(lost.discoveries, 1);
    drop(lost);

    let mut native = SqliteTaskStore::open(&path).unwrap();
    let selected = OccurrenceCommand::from_retained(&deployment, *schedule.pin(), retained);
    let first = selected
        .resolve_admission(&native, &schedule)
        .unwrap()
        .unwrap();
    assert_eq!(native.ready(None, 4).unwrap().ready, [first]);
    let wake = prepare(&cursor, 2 * DAY, 1);
    let WakeProgress::Discovery {
        selected: Some(next),
        ..
    } = wake
        .wake(&mut native, &schedule, 1, 1, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("next occurrence")
    };
    assert_eq!(
        next.admit(&mut native, &schedule, &mut |_| Ok(())).unwrap(),
        ScheduleAdmission::Waiting
    );
    assert_eq!(native.trigger_cursor("daily").unwrap().revision, 2);
    assert!(
        next.resolve_admission(&native, &schedule)
            .unwrap()
            .is_none()
    );
    assert_eq!(native.ready(None, 4).unwrap().scanned, 1);
}

#[test]
fn restart_discovers_verified_pending_schedule_pages() {
    let scratch = join_scratch();
    let path = scratch.0.join("discovery.sqlite");
    let mut writer = SqliteTaskStore::initialize(&path, "restart-discovery").unwrap();
    let cal = calendar(3600);
    let target = target(b"v1");
    let schedule =
        DailyCivilSchedule::new("daily", spec(), &cal, &target, LIMITS, &mut |_| Ok(())).unwrap();
    writer.publish_catalog_task_cut(&target).unwrap();
    assert!(matches!(
        writer.pending_daily_schedule_occurrences(&schedule, 0, 1, &mut |_| Ok(())),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    writer.register_daily_schedule(&schedule).unwrap();
    let gap = page(
        schedule
            .prepare(&TriggerCursor::default(), 1800, 1, &mut |_| Ok(()))
            .unwrap(),
    );
    let cursor = writer.accept_trigger_evaluation(&gap.evaluation).unwrap();
    let opaque = TriggerRequest {
        key: "opaque".into(),
        payload: b"test".to_vec(),
    };
    let mut foreign = TriggerEvaluation {
        trigger: "daily".into(),
        id: "foreign".into(),
        expected_revision: cursor.revision,
        next_cursor: cursor.value,
        requests: vec![opaque.clone()],
    };
    let cursor = writer.accept_trigger_evaluation(&foreign).unwrap();
    let accepted = page(schedule.prepare(&cursor, DAY, 1, &mut |_| Ok(())).unwrap()).evaluation;
    let head = writer.accept_trigger_evaluation(&accepted).unwrap();
    foreign.trigger = "ordinary".into();
    foreign.expected_revision = 0;
    foreign.next_cursor.clear();
    writer.accept_trigger_evaluation(&foreign).unwrap();
    drop(writer);

    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    let discover = |after, limit| {
        reader
            .pending_daily_schedule_occurrences(&schedule, after, limit, &mut |_| Ok(()))
            .unwrap()
    };
    let gap = discover(0, 1);
    assert!(gap.occurrences.is_empty());
    assert_eq!(gap.next, Some(1));
    let skipped = discover(1, 1);
    assert!(skipped.occurrences.is_empty());
    assert_eq!(skipped.next, Some(2));
    let found = discover(2, 1);
    assert_eq!(found, discover(2, 1));
    assert_eq!(found.next, Some(3));
    assert_eq!(discover(3, 1).next, None);
    assert_eq!(found.occurrences.len(), 1);
    let hint = &found.occurrences[0];
    assert_eq!(hint.evaluation_id, accepted.id);
    assert_eq!(hint.request, accepted.requests[0]);
    assert_eq!(reader.trigger_cursor("daily").unwrap(), head);
    assert!(
        reader
            .lookup_trigger_run("daily", &hint.request.key)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        reader.pending_trigger_requests(1).unwrap()[0].trigger,
        "ordinary"
    );
    assert!(reader.ready(None, 1).unwrap().ready.is_empty());
    assert!(matches!(
        reader.pending_daily_schedule_occurrences(&schedule, 2, 1, &mut |_| Err(Error(
            "RESOURCE_LIMIT"
        ))),
        Err(CommandError::Schedule(Error("RESOURCE_LIMIT")))
    ));
    let mut reopened = SqliteTaskStore::open(&path).unwrap();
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
    assert!(discover(2, 1).occurrences.is_empty());
}

#[test]
fn ordinary_pending_skips_schedules_before_limit() {
    let scratch = join_scratch();
    let mut store =
        SqliteTaskStore::initialize(&scratch.0.join("native.sqlite"), "pending").unwrap();
    let cal = calendar(3600);
    let cut = target(b"v1");
    let schedule =
        DailyCivilSchedule::new("daily", spec(), &cal, &cut, LIMITS, &mut |_| Ok(())).unwrap();
    store.publish_catalog_task_cut(&cut).unwrap();
    store.register_daily_schedule(&schedule).unwrap();
    let evaluation = page(
        schedule
            .prepare(
                &TriggerCursor::default(),
                2 * DAY - 1800,
                3,
                &mut |_| Ok(()),
            )
            .unwrap(),
    )
    .evaluation;
    let cursor = store.accept_trigger_evaluation(&evaluation).unwrap();
    let admit = |store: &mut SqliteTaskStore, index: usize| {
        store.admit_daily_schedule_occurrence(
            &schedule,
            &evaluation.id,
            &evaluation.requests[index].key,
            &mut |_| Ok(()),
        )
    };
    let ScheduleAdmission::Admitted(first) = admit(&mut store, 0).unwrap() else {
        panic!("first occurrence")
    };
    let waiting = &evaluation.requests[1];
    assert_eq!(admit(&mut store, 1).unwrap(), ScheduleAdmission::Waiting);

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
    let ordinary = ["z-first", "a-next"].map(|key| TriggerRequest {
        key: key.into(),
        payload: b"opaque".to_vec(),
    });
    for (trigger, revision, requests) in [
        ("daily", cursor.revision, vec![markerless.clone()]),
        ("marked", 0, vec![key_only.clone(), payload_only.clone()]),
        ("ordinary", 0, ordinary.to_vec()),
    ] {
        store
            .accept_trigger_evaluation(&TriggerEvaluation {
                trigger: trigger.into(),
                id: "intents".into(),
                expected_revision: revision,
                next_cursor: if trigger == "daily" {
                    cursor.value.clone()
                } else {
                    vec![]
                },
                requests,
            })
            .unwrap();
    }
    let before = store.trigger_cursor("daily").unwrap();
    for expected in &ordinary {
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
        .lookup_trigger_run("daily", &evaluation.requests[0].key)
        .unwrap()
        .unwrap();
    assert!(matches!(
        store.acknowledge_trigger_request(&scheduled_run),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));

    for (trigger, request) in [
        ("daily", waiting),
        ("daily", &markerless),
        ("marked", &key_only),
        ("marked", &payload_only),
    ] {
        assert!(matches!(
            store.create_or_get_trigger_run(trigger, request),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(
            store
                .lookup_trigger_run(trigger, &request.key)
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(store.trigger_cursor("daily").unwrap(), before);
    assert_eq!(
        store
            .lookup_trigger_evaluation("daily", &evaluation.id)
            .unwrap()
            .as_ref(),
        Some(&evaluation)
    );
    assert!(
        store
            .discover_trigger_requests(0, 10)
            .unwrap()
            .iter()
            .any(|entry| entry.trigger == "daily" && entry.request == *waiting)
    );
    assert_eq!(
        store.ready(None, 1).unwrap().ready,
        std::slice::from_ref(&first)
    );
    assert_eq!(admit(&mut store, 1).unwrap(), ScheduleAdmission::Waiting);
    assert_eq!(
        store.cancel(&first).unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    let ScheduleAdmission::Admitted(next) = admit(&mut store, 1).unwrap() else {
        panic!("waiting intent must still be unacknowledged")
    };
    assert_ne!(next, first);
}

#[cfg(target_os = "linux")]
#[test]
fn scheduled_restore_validates_order_and_preserves_slot() {
    let scratch = join_scratch();
    let path = scratch.0.join("source.sqlite");
    let mut store = SqliteTaskStore::initialize(&path, "schedule-restore").unwrap();
    let cal = calendar(3600);
    let cut = target(b"v1");
    let schedule = DailyCivilSchedule::new(
        "daily",
        DailyCivilSpec {
            last_day: 3,
            max_lateness_seconds: (4 * DAY) as u32,
            ..spec()
        },
        &cal,
        &cut,
        LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap();
    store.publish_catalog_task_cut(&cut).unwrap();
    store.register_daily_schedule(&schedule).unwrap();
    let initial = TriggerCursor::default();
    let gap = page(
        schedule
            .prepare(&initial, 1800, 1, &mut |_| Ok(()))
            .unwrap(),
    );
    let mut cursor = store.accept_trigger_evaluation(&gap.evaluation).unwrap();
    let eval = page(
        schedule
            .prepare(&cursor, 3 * DAY + 1800, 4, &mut |_| Ok(()))
            .unwrap(),
    )
    .evaluation;
    cursor.revision = store.accept_trigger_evaluation(&eval).unwrap().revision;
    // Generic evaluation acceptance can retain a second canonical page for
    // the same bytes; it is not an exact replay of the admitting evaluation.
    let other = page(
        schedule
            .prepare(&cursor, 3 * DAY + 1800, 3, &mut |_| Ok(()))
            .unwrap(),
    )
    .evaluation;
    assert_ne!(other.id, eval.id);
    assert_eq!(other.requests, eval.requests);
    let head = store.accept_trigger_evaluation(&other).unwrap();
    let pending_only = TriggerEvaluation {
        trigger: "daily".into(),
        id: "pending-only".into(),
        expected_revision: head.revision,
        next_cursor: head.value,
        requests: vec![TriggerRequest {
            key: "pending-only".into(),
            payload: b"opaque".to_vec(),
        }],
    };
    store.accept_trigger_evaluation(&pending_only).unwrap();
    let admit = |store: &mut SqliteTaskStore, index: usize| {
        store.admit_daily_schedule_occurrence(
            &schedule,
            &eval.id,
            &eval.requests[index].key,
            &mut |_| Ok(()),
        )
    };
    // Admit day 3 before day 1. Neither time nor key order is admission order.
    let ScheduleAdmission::Admitted(first) = admit(&mut store, 2).unwrap() else {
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
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let sql = rusqlite::Connection::open(&path).unwrap();
    let evidence: Vec<u8> = sql
        .query_row(
            "SELECT evidence FROM daily_schedule_admission WHERE ordinal = 1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    sql.execute(
        "UPDATE daily_schedule_admission SET evidence = zeroblob(32) WHERE ordinal = 1",
        [],
    )
    .unwrap();
    assert!(matches!(admit(&mut store, 2), Err(CommandError::Format)));
    assert!(matches!(admit(&mut store, 0), Err(CommandError::Format)));
    assert!(
        store
            .lookup_trigger_run("daily", &eval.requests[0].key)
            .unwrap()
            .is_none()
    );
    sql.execute(
        "UPDATE daily_schedule_admission SET evidence = ?1 WHERE ordinal = 1",
        [&evidence],
    )
    .unwrap();
    sql.execute("DELETE FROM trigger_evaluation_request WHERE trigger_key = 'daily' AND evaluation_id = ?1 AND ordinal = 1", [&eval.id]).unwrap();
    assert!(matches!(
        store.admit_daily_schedule_occurrence(
            &schedule,
            &other.id,
            &eval.requests[0].key,
            &mut |_| Ok(())
        ),
        Err(CommandError::Format)
    ));
    sql.execute("INSERT INTO trigger_evaluation_request (trigger_key, evaluation_id, ordinal, request_key) VALUES ('daily', ?1, 1, ?2)", rusqlite::params![eval.id, eval.requests[1].key]).unwrap();
    assert_eq!(
        admit(&mut store, 2).unwrap(),
        ScheduleAdmission::Admitted(first.clone())
    );
    let ScheduleAdmission::Admitted(queued) = admit(&mut store, 0).unwrap() else {
        panic!("queued root")
    };
    store.deactivate().unwrap();

    let old = store.deployment().clone();
    let invalid = scratch.0.join("invalid.sqlite");
    sql.execute(
        "UPDATE daily_schedule_registration SET latest_request = ?1",
        [&eval.requests[2].key],
    )
    .unwrap();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &invalid),
        Err(CommandError::Format)
    ));
    assert!(!invalid.exists());
    sql.execute(
        "UPDATE daily_schedule_registration SET latest_request = ?1",
        [&eval.requests[0].key],
    )
    .unwrap();
    sql.execute(
        "UPDATE trigger_request_intent SET pending = 0 WHERE request_key = ?1",
        [&eval.requests[1].key],
    )
    .unwrap();
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &invalid),
        Err(CommandError::Format)
    ));
    sql.execute(
        "UPDATE trigger_request_intent SET pending = 1 WHERE request_key = ?1",
        [&eval.requests[1].key],
    )
    .unwrap();
    // This link is not part of an admitted page checksum.
    assert_eq!(sql.execute("DELETE FROM trigger_evaluation_request WHERE trigger_key = 'daily' AND request_key = 'pending-only'", []).unwrap(), 1);
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &invalid),
        Err(CommandError::Format)
    ));
    assert!(!invalid.exists());
    sql.execute("INSERT INTO trigger_evaluation_request (trigger_key, evaluation_id, ordinal, request_key) VALUES ('daily', 'pending-only', 0, 'pending-only')", []).unwrap();
    drop(sql);

    let copied = scratch.0.join("copy.sqlite");
    let mut copy = SqliteTaskStore::restore_inactive(&path, &copied).unwrap();
    assert_eq!(
        copy.lookup(&completion.commit).unwrap(),
        Some(receipt.clone())
    );
    let fresh = copy.activate_restored().unwrap();
    assert_ne!(fresh.incarnation, old.incarnation);
    assert!(matches!(
        admit(&mut copy, 1),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let mut copy = SqliteTaskStore::open(&copied).unwrap();
    assert_eq!(
        copy.ready(None, 4).unwrap().ready,
        std::slice::from_ref(&queued)
    );
    assert_eq!(admit(&mut copy, 1).unwrap(), ScheduleAdmission::Waiting);
    assert_eq!(
        admit(&mut copy, 2).unwrap(),
        ScheduleAdmission::Admitted(first)
    );
    let worker = copy.register_worker("worker").unwrap();
    let past_grant = copy.claim(&queued, &worker, 60_000).unwrap().unwrap();
    copy.deactivate().unwrap();
    let held = scratch.0.join("held.sqlite");
    SqliteTaskStore::restore_inactive(&copied, &held)
        .unwrap()
        .activate_restored()
        .unwrap();
    let mut held = SqliteTaskStore::open(&held).unwrap();
    assert!(held.ready(None, 4).unwrap().ready.is_empty());
    assert_eq!(held.recover_expired(&queued).unwrap(), Recovery::Held);
    assert_eq!(admit(&mut held, 1).unwrap(), ScheduleAdmission::Waiting);
    assert_eq!(held.lookup(&completion.commit).unwrap(), Some(receipt));
    assert!(
        held.complete(&Completion {
            fence: past_grant.fence,
            commit: "stale".into(),
            ..completion
        })
        .is_err()
    );
}

#[test]
fn schedule_admission_serializes_distinct_wakes_and_requires_durable_settlement() {
    let scratch = join_scratch();
    let path = scratch.0.join("native.sqlite");
    let mut store = SqliteTaskStore::initialize(&path, "admission").unwrap();
    let cal = calendar(3600);
    let cut = target(b"v1");
    let spec = DailyCivilSpec {
        last_day: 5,
        max_lateness_seconds: (7 * DAY) as u32,
        ..spec()
    };
    let bind = |spec, cut: &CatalogTaskCut| {
        DailyCivilSchedule::new("daily", spec, &cal, cut, LIMITS, &mut |_| Ok(())).unwrap()
    };
    let schedule = bind(spec, &cut);
    let prepare = |cursor: &TriggerCursor, wake, size| {
        page(
            schedule
                .prepare(cursor, wake, size, &mut |_| Ok(()))
                .unwrap(),
        )
        .evaluation
    };
    let first = prepare(&TriggerCursor::default(), DAY, 2);
    let cursor = store.accept_trigger_evaluation(&first).unwrap();
    let next = prepare(&cursor, 5 * DAY + 1800, 4);
    let admit = |store: &mut SqliteTaskStore,
                 evaluation: &flow_model::native_trigger::TriggerEvaluation,
                 index: usize| {
        store.admit_daily_schedule_occurrence(
            &schedule,
            &evaluation.id,
            &evaluation.requests[index].key,
            &mut |_| Ok(()),
        )
    };
    assert!(matches!(
        store.register_daily_schedule(&schedule),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    store.publish_catalog_task_cut(&cut).unwrap();
    assert!(matches!(
        admit(&mut store, &first, 0),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    store.register_daily_schedule(&schedule).unwrap();
    store.register_daily_schedule(&schedule).unwrap();
    assert!(matches!(
        admit(&mut store, &next, 0),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let changed_cut = target(b"v2");
    store.publish_catalog_task_cut(&changed_cut).unwrap();
    for changed in [
        bind(spec, &changed_cut),
        bind(
            DailyCivilSpec {
                last_day: 4,
                ..spec
            },
            &cut,
        ),
    ] {
        assert!(matches!(
            store.register_daily_schedule(&changed),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(matches!(
            store.admit_daily_schedule_occurrence(
                &changed,
                &first.id,
                &first.requests[0].key,
                &mut |_| Ok(())
            ),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    store.accept_trigger_evaluation(&next).unwrap();

    let barrier = Barrier::new(2);
    let race = |evaluation| {
        let mut contender = SqliteTaskStore::open(&path).unwrap();
        barrier.wait();
        admit(&mut contender, evaluation, 0).unwrap()
    };
    let (results, (winner, loser)) = thread::scope(|scope| {
        let a = scope.spawn(|| race(&first));
        let b = scope.spawn(|| race(&next));
        let results = (a.join().unwrap(), b.join().unwrap());
        let pair = if results.0 == ScheduleAdmission::Waiting {
            (&next, &first)
        } else {
            (&first, &next)
        };
        (results, pair)
    });
    let id = match results {
        (ScheduleAdmission::Admitted(id), ScheduleAdmission::Waiting)
        | (ScheduleAdmission::Waiting, ScheduleAdmission::Admitted(id)) => id,
        other => panic!("expected one winner: {other:?}"),
    };
    assert_eq!(
        store.ready(None, 8).unwrap().ready,
        std::slice::from_ref(&id)
    );
    assert!(store.pending_trigger_requests(8).unwrap().is_empty());
    assert!(
        store
            .lookup_trigger_run("daily", &loser.requests[0].key)
            .unwrap()
            .is_none()
    );
    let run = store
        .lookup_trigger_run("daily", &winner.requests[0].key)
        .unwrap()
        .unwrap();
    assert_eq!(id.run, run.id);
    assert!(matches!(
        store.acknowledge_trigger_request(&run),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.create_or_get_trigger_run("daily", &loser.requests[0]),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let worker = store.register_worker("worker").unwrap();
    let grant = store.claim(&id, &worker, 60_000).unwrap().unwrap();
    assert_eq!(
        admit(&mut store, loser, 0).unwrap(),
        ScheduleAdmission::Waiting
    );
    assert_eq!(
        admit(&mut store, winner, 0).unwrap(),
        ScheduleAdmission::Admitted(id.clone())
    );
    store
        .complete(&Completion {
            fence: grant.fence,
            commit: "scheduled-success".into(),
            status: OutcomeStatus::Succeeded,
            outcome: blob_digest(b"completed"),
        })
        .unwrap();
    let ScheduleAdmission::Admitted(second) = admit(&mut store, loser, 0).unwrap() else {
        panic!("receipt settles prior run")
    };
    assert_eq!(
        store.cancel(&second).unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    let ScheduleAdmission::Admitted(third) = admit(&mut store, &next, 1).unwrap() else {
        panic!("never-dispatched cancellation settles prior run")
    };
    let lost = store.claim(&third, &worker, 60_000).unwrap().unwrap();
    // Advance just the fixture's lease deadline; native recovery does the transition.
    assert_eq!(
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute(
                "UPDATE attempt SET deadline = 0 WHERE id = ?1",
                [&lost.fence.attempt],
            )
            .unwrap(),
        1
    );
    assert_eq!(
        admit(&mut store, &next, 2).unwrap(),
        ScheduleAdmission::Waiting
    );
    assert_eq!(store.recover_expired(&third).unwrap(), Recovery::Held);
    assert_eq!(
        admit(&mut store, &next, 2).unwrap(),
        ScheduleAdmission::Waiting
    );
    assert_eq!(store.cancel(&third).unwrap(), Cancellation::HeldForRecovery);
    assert_eq!(
        admit(&mut store, &next, 2).unwrap(),
        ScheduleAdmission::Waiting
    );
    assert_eq!(
        admit(&mut store, winner, 0).unwrap(),
        ScheduleAdmission::Admitted(id)
    );
    assert_eq!(store.ready(None, 8).unwrap().scanned, 0);
    assert!(store.pending_trigger_requests(8).unwrap().is_empty());
}

#[test]
fn native_sqlite_is_the_only_progress_boundary_and_replay_keeps_exact_intents() {
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!(
        "daily-civil-trigger-{}-{nonce}",
        std::process::id()
    ));
    fs::create_dir(&dir).unwrap();
    let scratch = Scratch(dir);
    let path = scratch.0.join("native.sqlite");
    let store = SqliteTaskStore::initialize(&path, "schedule-test").unwrap();
    let initial = store.trigger_cursor("daily").unwrap();
    let calendar = calendar(3600);
    let cut = 2 * DAY + 1800;
    let prepare = |cursor, cut, cap| {
        let mut meter = |_| Ok(());
        DailyCivilSchedule::new(
            "daily",
            DailyCivilSpec {
                last_day: 4,
                ..spec()
            },
            &calendar,
            &target(b"v1"),
            LIMITS,
            &mut meter,
        )
        .unwrap()
        .prepare(cursor, cut, cap, &mut meter)
        .unwrap()
    };
    let wakes = [cut, cut - 1].map(|cut| page(prepare(&initial, cut, 3)).evaluation);
    assert_eq!(wakes[0], page(prepare(&initial, cut, 3)).evaluation);
    assert_ne!(wakes[0].id, wakes[1].id);
    assert_eq!(wakes[0].requests, wakes[1].requests);
    assert_eq!(store.trigger_cursor("daily").unwrap(), initial);
    assert!(store.discover_trigger_requests(0, 10).unwrap().is_empty());
    let barrier = Barrier::new(2);
    let left = SqliteTaskStore::open(&path).unwrap();
    let right = SqliteTaskStore::open(&path).unwrap();
    let results = thread::scope(|scope| {
        let submit = |mut peer: SqliteTaskStore, wake| {
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                peer.accept_trigger_evaluation(wake)
            })
        };
        let left = submit(left, &wakes[0]);
        let right = submit(right, &wakes[1]);
        [left.join().unwrap(), right.join().unwrap()]
    });
    let winner = match results {
        [Ok(_), Err(CommandError::Rejected(Rejection::Stale))] => 0,
        [Err(CommandError::Rejected(Rejection::Stale)), Ok(_)] => 1,
        unexpected => panic!("one acceptance and one stale wake required: {unexpected:?}"),
    };
    let first = &wakes[winner];
    let competing = &wakes[1 - winner];
    drop(store);

    let mut store = SqliteTaskStore::open(&path).unwrap();
    let receipt = store.trigger_cursor("daily").unwrap();
    assert_eq!(receipt.revision, 1);
    assert_eq!(receipt.value, first.next_cursor);
    assert_eq!(
        store.lookup_trigger_evaluation("daily", &first.id).unwrap(),
        Some(first.clone())
    );
    assert_eq!(store.accept_trigger_evaluation(first).unwrap(), receipt);
    assert!(matches!(
        store.accept_trigger_evaluation(competing),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        store
            .lookup_trigger_evaluation("daily", &competing.id)
            .unwrap(),
        None
    );
    let mut changed = first.clone();
    changed.requests[0].payload.push(0);
    assert!(matches!(
        store.accept_trigger_evaluation(&changed),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let discovered = store.discover_trigger_requests(0, 10).unwrap();
    assert_eq!(
        discovered
            .iter()
            .map(|row| row.request.clone())
            .collect::<Vec<_>>(),
        first.requests
    );
    for request in &first.requests {
        assert_eq!(request.catalog_cut(), Ok(None));
        assert_eq!(
            store.lookup_trigger_run("daily", &request.key).unwrap(),
            None
        );
    }
    let target = target(b"v1");
    assert_eq!(
        store.publish_catalog_task_cut(&target).unwrap(),
        target.digest().unwrap()
    );
    let request = &first.requests[0];
    assert!(matches!(
        store.create_or_get_trigger_run("daily", request),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let run = TriggerRun {
        id: trigger_run_id("schedule-test", "daily", &request.key).unwrap(),
        trigger: "daily".into(),
        request: request.clone(),
    };
    assert!(matches!(
        store.plan_catalog_trigger_task(&run),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    let disguised = TriggerRun {
        request: TriggerRequest::for_catalog_task(&request.key, &target).unwrap(),
        ..run.clone()
    };
    assert!(matches!(
        store.plan_catalog_trigger_task(&disguised),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let invocation = target.invocation(&run.id).unwrap();
    let placement = TaskPlacement {
        runtime: None,
        task: target.task,
        capabilities: Default::default(),
    };
    for submission in [
        store.submit(&invocation),
        store.submit_placed(&invocation, &placement),
        store.submit_after(&invocation, Some(&placement), &[]),
    ] {
        assert!(matches!(
            submission,
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    assert!(store.ready(None, 10).unwrap().ready.is_empty());
    assert!(store.pending_trigger_requests(10).unwrap().is_empty());
    assert_eq!(store.discover_trigger_requests(0, 10).unwrap(), discovered);

    assert_eq!(
        prepare(&receipt, cut, 3),
        ScheduleWake::NotDue {
            eligible_at_utc: 3 * DAY + 1800
        }
    );
    assert_eq!(store.trigger_cursor("daily").unwrap(), receipt);
    let late = 3 * DAY + 1800 + 90_001;
    let missed = page(prepare(&receipt, late, 1));
    assert_eq!(
        missed.decisions,
        [TickDecision::MissedDeadline {
            due_utc: 3 * DAY + 1800
        }]
    );
    assert!(missed.evaluation.requests.is_empty());
    let progress = store.accept_trigger_evaluation(&missed.evaluation).unwrap();
    assert_eq!(progress.revision, 2);
    drop(store);
    let mut store = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(store.trigger_cursor("daily").unwrap(), progress);
    let last = page(prepare(&progress, late, 1));
    assert_eq!(last.first_period, 4);
    assert_eq!(
        last.decisions,
        [TickDecision::Request {
            due_utc: 4 * DAY + 1800
        }]
    );
    let end = store.accept_trigger_evaluation(&last.evaluation).unwrap();
    assert_eq!(prepare(&end, late, 3), ScheduleWake::Exhausted);
    assert_eq!(store.accept_trigger_evaluation(first).unwrap(), receipt);
    assert_eq!(store.trigger_cursor("daily").unwrap(), end);
    let final_requests = store.discover_trigger_requests(0, 10).unwrap();
    assert_eq!(final_requests[..2], discovered);
    assert_eq!(final_requests.len(), 3);
    assert_eq!(final_requests[2].request, last.evaluation.requests[0]);
    assert_eq!(store.ready(None, 10).unwrap().scanned, 0);
}
