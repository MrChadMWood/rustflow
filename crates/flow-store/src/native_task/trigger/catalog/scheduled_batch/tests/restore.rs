use super::*;
use crate::native_task::CatalogExactCheckSelection;
use crate::schedule_wake::{DailyWakeStore, PreparedWake};
use flow_core::schedule::DailyCivilSpec;
use flow_model::native_selection::CaptureSelectionRequest;
use std::{collections::BTreeMap, num::NonZeroU64};

fn schedule<'a>(
    trigger: &'a str,
    day: i64,
    calendar: &'a PinnedCalendar,
    cut: &CatalogTaskCut,
) -> DailyCivilSchedule<'a> {
    DailyCivilSchedule::new(
        trigger,
        DailyCivilSpec {
            first_day: day,
            last_day: day,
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

fn wake(
    store: &mut SqliteTaskStore,
    schedule: &DailyCivilSchedule<'_>,
    observed_utc: i64,
) -> (PreparedWake, OccurrenceCommand) {
    let original_cursor = TriggerCursor::default();
    let ScheduleWake::Prepared(page) = schedule
        .prepare(&original_cursor, observed_utc, 1, &mut |_| Ok(()))
        .unwrap()
    else {
        panic!("expected due tick")
    };
    let wake = prepare_wake(
        store.deployment(),
        schedule,
        WakeInput {
            original_cursor: &original_cursor,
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
    } = wake.wake(store, schedule, 0, 1, &mut |_| Ok(())).unwrap()
    else {
        panic!("expected one occurrence")
    };
    (wake, command)
}

#[test]
fn settled_stock_batch_and_later_empty_restore_as_original_history() {
    let scratch = Scratch::new("scheduled-capture-restore");
    let source = scratch.path().join("source.sqlite");
    let target = scratch.path().join("restored.sqlite");
    let mut writer = SqliteTaskStore::initialize(&source, NS).unwrap();
    let original = writer.deployment().clone();
    let capture = capture(SAMPLE);
    let bundle = bundle(ROWS);
    let batch = BatchOperands {
        predecessor: &Checkpoint::default(),
        capture: &capture,
        outputs: &MaterializedOutputContract::new(vec![slot()]).unwrap(),
        bundle: &bundle,
    };
    let calendar = calendar();
    let cut = batch.cut(&original, TRIGGER, KEY, TASK).unwrap();
    let daily = schedule(TRIGGER, 1, &calendar, &cut);
    writer
        .provision_daily_batch_capture_schedule(&daily, KEY, &batch, &mut |_| Ok(()))
        .unwrap();
    assert!(is_conflict(validate_schedule_history(&writer.conn, NS)));
    let (original_wake, command) = wake(&mut writer, &daily, 86_400);
    let ScheduleAdmission::Admitted(batch_id) = writer
        .admit_scheduled_batch_capture(&original, &daily, command.occurrence(), &batch, &mut |_| {
            Ok(())
        })
        .unwrap()
    else {
        panic!("expected fresh batch")
    };
    let worker = writer.register_worker("reader").unwrap();
    let claim = writer.claim(&batch_id, &worker, 60_000).unwrap().unwrap();
    let cas_path = scratch.path().join("cas");
    fs::DirBuilder::new().mode(0o700).create(&cas_path).unwrap();
    let cas = LocalArtifacts::initialize(&cas_path, NS).unwrap();
    let deadline = || Instant::now() + Duration::from_secs(5);
    cas.install(ROWS, MAX_BYTES, deadline()).unwrap();
    let batch_receipt = writer
        .complete_local_capture_batch(
            &Completion {
                fence: claim.fence,
                commit: "scheduled-batch".into(),
                status: OutcomeStatus::Succeeded,
                outcome: capture
                    .batch_outcome_digest(&bundle.outcome_digest())
                    .unwrap(),
            },
            &bundle,
            &capture,
            &cas,
            MAX_BYTES,
            deadline(),
        )
        .unwrap();

    let predecessor = writer.checkpoint(SOURCE).unwrap();
    let empty_capture = EmptyCapture {
        source: SOURCE.into(),
        expected_revision: 1,
        next_cursor: blob_digest(b"through-sequence:2"),
        window: blob_digest(b"sealed empty window"),
        schema: blob_digest(b"orders schema v2"),
    };
    let empty = scheduled_capture::ScheduledEmptyCapture {
        predecessor: &predecessor,
        capture: &empty_capture,
    };
    let empty_key = "schedule-tick-v1:172800";
    let empty_cut = empty
        .cut(
            &original,
            "later-empty",
            empty_key,
            TASK,
            &blob_digest(b"empty-reader"),
        )
        .unwrap();
    let later = schedule("later-empty", 2, &calendar, &empty_cut);
    writer
        .provision_daily_empty_capture_schedule(&later, empty_key, &empty, &mut |_| Ok(()))
        .unwrap();
    let (_, command) = wake(&mut writer, &later, 172_800);
    let ScheduleAdmission::Admitted(empty_id) = writer
        .admit_scheduled_empty_capture(&original, &later, command.occurrence(), &empty, &mut |_| {
            Ok(())
        })
        .unwrap()
    else {
        panic!("expected fresh empty capture")
    };
    let claim = writer.claim(&empty_id, &worker, 60_000).unwrap().unwrap();
    let empty_receipt = writer
        .complete_empty_capture(
            &Completion {
                fence: claim.fence,
                commit: "scheduled-empty".into(),
                status: OutcomeStatus::Succeeded,
                outcome: empty_capture.outcome_digest().unwrap(),
            },
            &empty_capture,
        )
        .unwrap();

    let ordinary_cut = CatalogTaskCut {
        task: "ordinary-task".into(),
        definition: blob_digest(b"ordinary task"),
        inputs: blob_digest(b"ordinary inputs"),
        output_contract: blob_digest(b"ordinary output"),
    };
    let request = TriggerRequest::for_catalog_task("ordinary-request", &ordinary_cut).unwrap();
    let evaluation = TriggerEvaluation {
        trigger: "ordinary-trigger".into(),
        id: "ordinary-evaluation".into(),
        expected_revision: 0,
        next_cursor: b"ordinary cursor".to_vec(),
        requests: vec![request.clone()],
    };
    writer.accept_trigger_evaluation(&evaluation).unwrap();
    assert!(is_conflict(validate_schedule_history(&writer.conn, NS)));
    let materialization = writer
        .materializations("scheduled-batch")
        .unwrap()
        .remove(0);
    let check = CatalogExactCheckSelection {
        subject_commit: batch_receipt.completion.commit.clone(),
        materialization_id: materialization.id.clone(),
        evaluation_commit: "absent-check".into(),
    };
    let point = writer
        .read_exact_version_check_point(&check)
        .unwrap()
        .unwrap();
    assert_eq!(point.evidence, (materialization, None));
    assert_eq!(
        point.stock_capture,
        Some((batch_receipt.clone(), slot().asset))
    );
    assert!(point.evaluation_materializations.is_empty());
    let mut crossed = batch_receipt.clone();
    crossed.completion.fence.attempt = empty_receipt.completion.fence.attempt.clone();
    let root = cut.invocation(&batch_id.run).unwrap();
    assert!(is_conflict(scheduled_capture::read_stock_batch_asset(
        &writer.conn,
        &crossed,
        &root,
    )));

    // A matching receipt and valid bundle are insufficient once the original
    // schedule's admission commitment no longer verifies.
    let admission: Vec<u8> = writer
        .conn
        .query_row(
            "SELECT evidence FROM daily_schedule_admission WHERE trigger_key = ?1",
            [TRIGGER],
            |r| r.get(0),
        )
        .unwrap();
    let replace_admission = |evidence: &[u8]| {
        writer
            .conn
            .execute(
                "UPDATE daily_schedule_admission SET evidence = ?2 WHERE trigger_key = ?1",
                params![TRIGGER, evidence],
            )
            .unwrap();
    };
    let mut corrupt = admission.clone();
    corrupt[0] ^= 1;
    replace_admission(&corrupt);
    assert!(matches!(
        writer.read_exact_version_check_point(&check),
        Err(CommandError::Format)
    ));
    replace_admission(&admission);

    writer.publish_catalog_task_cut(&ordinary_cut).unwrap();
    let run = writer
        .create_or_get_trigger_run(&evaluation.trigger, &request)
        .unwrap();
    let task = writer.plan_catalog_trigger_task(&run).unwrap().unwrap();
    writer.acknowledge_trigger_request(&run).unwrap();
    assert!(is_conflict(validate_schedule_history(&writer.conn, NS)));
    writer.cancel(&task.id).unwrap();

    let readers = BTreeMap::from([(capture.schema.clone(), blob_digest(b"reader"))]);
    let selection = CaptureSelectionRequest {
        consumer: "load",
        target: "warehouse",
        target_incarnation: "warehouse-v1",
        generation: NonZeroU64::MIN,
        policy: &blob_digest(b"policy"),
        source: SOURCE,
        cut: 2,
        after: 0,
        limit: 2,
        readers: &readers,
        exact_inputs: None,
    };
    let previous = writer.capture_batches(SOURCE, 1, 0, 2).unwrap();
    let head = writer.checkpoint(SOURCE).unwrap();
    assert_eq!(
        head,
        Checkpoint {
            revision: 2,
            cursor: Some(empty_capture.next_cursor.clone())
        }
    );
    writer.deactivate().unwrap();
    drop(cas);
    fs::remove_dir_all(cas_path).unwrap();

    // An internally consistent replacement capture and outcome still cannot
    // satisfy the input pin of the original occurrence.
    let replace_empty = |store: &SqliteTaskStore, capture: &EmptyCapture| {
        store
            .conn
            .execute(
                "UPDATE source_capture SET window = ?1 WHERE commit_id = 'scheduled-empty'",
                [&capture.window],
            )
            .unwrap();
        store
            .conn
            .execute(
                "UPDATE accepted SET digest = ?1 WHERE commit_id = 'scheduled-empty'",
                [capture.outcome_digest().unwrap()],
            )
            .unwrap();
    };
    let wrong = EmptyCapture {
        window: blob_digest(b"other window"),
        ..empty_capture.clone()
    };
    replace_empty(&writer, &wrong);
    assert!(is_conflict(SqliteTaskStore::restore_inactive(
        &source, &target
    )));
    assert!(!target.exists());
    replace_empty(&writer, &empty_capture);

    let mut stale = SqliteTaskStore::restore_inactive(&source, &target).unwrap();
    replace_empty(&stale, &wrong);
    assert!(is_conflict(stale.activate_restored()));
    replace_empty(&stale, &empty_capture);
    let fresh = stale.activate_restored().unwrap();
    assert_eq!(fresh.namespace, original.namespace);
    assert_ne!(fresh.incarnation, original.incarnation);
    for inactive in [&mut writer, &mut stale] {
        assert!(matches!(
            inactive.accept_daily_wake(&daily, &original_wake),
            Err(CommandError::Rejected(Rejection::Inactive))
        ));
        assert!(matches!(
            inactive.claim(&batch_id, &worker, 60_000),
            Err(CommandError::Rejected(Rejection::Inactive))
        ));
        assert!(matches!(
            inactive.complete_empty_capture(&empty_receipt.completion, &empty_capture),
            Err(CommandError::Rejected(Rejection::Inactive))
        ));
    }
    let mut live = SqliteTaskStore::open(&target).unwrap();
    validate_schedule_history(&live.conn, NS).unwrap();
    assert!(live.accept_daily_wake(&daily, &original_wake).is_err());
    assert!(live.claim(&batch_id, &worker, 60_000).is_err());
    let late = Completion {
        commit: "late-empty".into(),
        ..empty_receipt.completion.clone()
    };
    assert!(matches!(
        live.complete_empty_capture(&late, &empty_capture),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(live.lookup(&late.commit).unwrap().is_none());
    assert_eq!(live.checkpoint(SOURCE).unwrap(), head);
    assert_eq!(live.capture_batches(SOURCE, 1, 0, 2).unwrap(), previous);
    assert_eq!(
        live.capture_batches(SOURCE, 2, 0, 2).unwrap().batches,
        previous.batches
    );
    assert_eq!(
        live.plan_pending_capture_inputs(&selection)
            .unwrap()
            .batches()[0]
            .batch,
        previous.batches[0]
    );
    assert_eq!(live.lookup_bundle("scheduled-batch").unwrap(), Some(bundle));
    assert_eq!(
        checkpoint::lookup_capture(&live.conn, "scheduled-empty").unwrap(),
        Some(empty_capture)
    );
    for receipt in [batch_receipt, empty_receipt] {
        assert_eq!(
            live.lookup(&receipt.completion.commit).unwrap(),
            Some(receipt)
        );
    }
    assert_eq!(
        live.lookup_trigger_run(&evaluation.trigger, &request.key)
            .unwrap(),
        Some(run)
    );
    assert_eq!(
        live.lookup_trigger_evaluation(&evaluation.trigger, &evaluation.id)
            .unwrap(),
        Some(evaluation)
    );
    assert!(live.pending_trigger_requests(8).unwrap().is_empty());
}
