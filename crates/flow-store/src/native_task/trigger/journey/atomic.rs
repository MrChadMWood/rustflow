use super::*;
use crate::native_task::{FORMAT_VERSION, NativeSchema};
use flow_core::schedule::{DailyCivilSchedule, DailyCivilSpec};
use flow_model::{Limits, calendar::PinnedCalendar};
use std::path::PathBuf;

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

const CALENDAR_LIMITS: Limits = Limits {
    bytes: 1024,
    depth: 16,
    nodes: 1024,
    integer_digits: 20,
};

fn utc_calendar() -> PinnedCalendar {
    let mut bytes = b"TZif\0".to_vec();
    bytes.extend_from_slice(&[0; 15]);
    for n in [0u32, 0, 0, 0, 1, 4] {
        bytes.extend_from_slice(&n.to_be_bytes());
    }
    bytes.extend_from_slice(&[0; 6]); // One fixed, standard offset-0 type.
    bytes.extend_from_slice(b"UTC\0");
    PinnedCalendar::from_tzif(
        &bytes,
        -86_400,
        2 * 86_400,
        CALENDAR_LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap()
}

fn schedule(calendar: &PinnedCalendar) -> DailyCivilSchedule<'_> {
    DailyCivilSchedule::new(
        RESTART_TRIGGER,
        DailyCivilSpec {
            first_day: 0,
            last_day: 0,
            second_of_day: 0,
            max_lateness_seconds: 60,
        },
        calendar,
        &restart_cut(RESTART_ITEMS[0]),
        CALENDAR_LIMITS,
        &mut |_| Ok(()),
    )
    .unwrap()
}

pub(super) fn assert_schedule_reclassification_refused(store: &mut SqliteTaskStore) {
    assert!(matches!(
        store.register_daily_schedule(&schedule(&utc_calendar())),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
}

fn fixture(scratch: &Scratch) -> (PathBuf, SqliteTaskStore, LocalArtifacts, CatalogTaskCut) {
    let path = scratch.path().join("sensor.sqlite");
    let mut store = SqliteTaskStore::initialize_sensor_fixture(&path, RESTART_WORKSPACE).unwrap();
    let alternate = CatalogTaskCut {
        inputs: blob_digest(b"different-item"),
        ..restart_cut(RESTART_ITEMS[1])
    };
    for item in RESTART_ITEMS {
        store.publish_catalog_task_cut(&restart_cut(item)).unwrap();
    }
    store.publish_catalog_task_cut(&alternate).unwrap();
    let cas = LocalArtifacts::initialize(scratch.path(), RESTART_WORKSPACE).unwrap();
    (path, store, cas, alternate)
}

fn object_path(root: &Path, bundle: &ResultBundle) -> PathBuf {
    root.join(RESTART_WORKSPACE).join(
        crate::native_task::bundle::artifact_return(bundle)
            .unwrap()
            .local_blob_name()
            .unwrap(),
    )
}

fn replace_fixture_bytes(path: &Path, bytes: &[u8]) {
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(path, bytes).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o400)).unwrap();
}

fn assert_live_without_acceptance(path: &Path, completion: &Completion) {
    let reader = SqliteTaskStore::open_sensor_fixture(path, true).unwrap();
    assert_eq!(reader.lookup(&completion.commit).unwrap(), None);
    assert_eq!(reader.lookup_bundle(&completion.commit).unwrap(), None);
    assert!(reader.pending_outcomes(4).unwrap().is_empty());
    let counts: (i64, i64, i64, i64) = reader
        .conn
        .query_row(
            "SELECT (SELECT count(*) FROM accepted),
                    (SELECT count(*) FROM outcome_outbox),
                    (SELECT count(*) FROM sensor_acceptance),
                    (SELECT count(*) FROM attempt)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    assert_eq!(counts, (0, 0, 0, 1));
    let lifecycle: (String, String) = reader
        .conn
        .query_row(
            "SELECT a.state, i.state FROM attempt a JOIN invocation i USING (run, revision, task, epoch)
             WHERE a.id = ?1",
            [&completion.fence.attempt],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(lifecycle, ("dispatch".into(), "claimed".into()));
}

fn assert_no_trigger_progress(path: &Path) {
    let reader = SqliteTaskStore::open_sensor_fixture(path, true).unwrap();
    assert_eq!(
        reader.trigger_cursor(RESTART_TRIGGER).unwrap(),
        TriggerCursor::default()
    );
    assert_eq!(
        reader
            .lookup_trigger_evaluation(RESTART_TRIGGER, RESTART_EVALUATION)
            .unwrap(),
        None
    );
    assert!(reader.discover_trigger_requests(0, 3).unwrap().is_empty());
    assert!(reader.pending_trigger_requests(3).unwrap().is_empty());
    assert!(reader.ready(None, 4).unwrap().ready.is_empty());
}

#[test]
fn atomic_sensor_acceptance_recovers_both_requests_after_wal_commit_loss() {
    if NativeSchema::SensorFixture.version().is_err() {
        return;
    }
    let scratch = Scratch::new("sensor-atomic-wal");
    let (path, mut store, cas, alternate) = fixture(&scratch);
    let deployment = store.deployment().clone();
    let cursor = store.trigger_cursor(RESTART_TRIGGER).unwrap();
    let source = blob_digest(b"fixed input: item-1,item-2");
    let origin = evaluator_origin(&deployment, &cursor, &source);
    let invocation = evaluator_invocation(&origin);
    let (completion, bundle) = prepare_restart_result(&mut store, &invocation, &cas);
    assert_live_without_acceptance(&path, &completion);
    assert_no_trigger_progress(&path);
    assert!(matches!(
        store.replay_sensor_evaluation(&origin, &invocation, &completion, &bundle),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete_local_bundle(&completion, &bundle, &cas, 32 * 1024, deadline()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut wrong_fence = completion.clone();
    wrong_fence.fence.attempt = "substituted-attempt".into();
    assert!(matches!(
        store.complete_sensor_evaluation(
            &origin,
            &invocation,
            &wrong_fence,
            &bundle,
            &cas,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Stale))
    ));

    // A valid alternative wire of the same length at the supplied local
    // address cannot authorize any insert in the shared transaction.
    let object = object_path(scratch.path(), &bundle);
    let bytes = fs::read(&object).unwrap();
    let mut substitute: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    substitute["requests"][1]["key"] = serde_json::json!("item-9");
    let substitute = serde_json::to_vec(&substitute).unwrap();
    assert_eq!(substitute.len(), bytes.len());
    replace_fixture_bytes(&object, &substitute);
    assert!(matches!(
        store.complete_sensor_evaluation(
            &origin,
            &invocation,
            &completion,
            &bundle,
            &cas,
            deadline()
        ),
        Err(CommandError::Artifact(flow_model::Error(
            "ARTIFACT_DIGEST_MISMATCH"
        )))
    ));
    replace_fixture_bytes(&object, &bytes);
    assert_live_without_acceptance(&path, &completion);
    assert_no_trigger_progress(&path);

    // Fault only after all acceptance rows are visible to this writer. A
    // different SQL failure, or a trigger that fires too early, cannot pass.
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER abort_atomic_sensor BEFORE UPDATE OF state ON main.attempt
             WHEN NEW.state = 'accepted' BEGIN
                 SELECT CASE WHEN
                    (SELECT count(*) FROM accepted) = 1
                    AND (SELECT count(*) FROM outcome_outbox) = 1
                    AND (SELECT count(*) FROM sensor_acceptance) = 1
                    AND (SELECT count(*) FROM trigger_evaluation) = 1
                    AND (SELECT count(*) FROM trigger_evaluation_request) = 2
                    AND (SELECT count(*) FROM trigger_request_intent) = 2
                 THEN RAISE(ABORT, 'fixture: all sensor acceptance writes staged')
                 ELSE RAISE(ABORT, 'fixture: missing sensor acceptance writes') END;
             END",
        )
        .unwrap();
    assert!(matches!(
        store.complete_sensor_evaluation(&origin, &invocation, &completion, &bundle, &cas, deadline()),
        Err(CommandError::Sqlite(rusqlite::Error::SqliteFailure(_, Some(message))))
            if message == "fixture: all sensor acceptance writes staged"
    ));
    assert_live_without_acceptance(&path, &completion);
    assert_no_trigger_progress(&path);
    drop(store); // Removes only the injected failure; the original attempt lives.

    let expected_receipt = Receipt { completion };
    lose_restart_reply(
        &path,
        RestartMode::Atomic,
        Some((&expected_receipt, &bundle)),
    );
    recover_restart_journey(
        &path,
        &cas,
        &expected_receipt,
        &bundle,
        &alternate,
        RestartMode::Atomic,
    );
    let mut store = SqliteTaskStore::open_sensor_fixture(&path, false).unwrap();
    let newer = store
        .accept_trigger_evaluation(&TriggerEvaluation {
            trigger: RESTART_TRIGGER.into(),
            id: "subsequent-empty-poll".into(),
            expected_revision: 1,
            next_cursor: vec![3],
            requests: vec![],
        })
        .unwrap();
    assert_eq!(newer.revision, 2);
    let requests = store.discover_trigger_requests(0, 3).unwrap();
    let outbox = store.pending_outcomes(4).unwrap();
    assert_eq!(
        store
            .replay_sensor_evaluation(&origin, &invocation, &expected_receipt.completion, &bundle)
            .unwrap(),
        expected_receipt
    );
    assert_eq!(store.trigger_cursor(RESTART_TRIGGER).unwrap(), newer);
    assert_eq!(store.discover_trigger_requests(0, 3).unwrap(), requests);
    assert_eq!(store.pending_outcomes(4).unwrap(), outbox);
}

pub(super) fn check_metadata_replay(
    store: &mut SqliteTaskStore,
    origin: &SensorEvaluationOrigin<'_>,
    invocation: &Invocation,
    receipt: &Receipt,
    bundle: &ResultBundle,
    cas: &LocalArtifacts,
    root: &Path,
) {
    let completion = &receipt.completion;
    let original = store.trigger_cursor(RESTART_TRIGGER).unwrap();
    let intents = store.discover_trigger_requests(0, 3).unwrap();
    assert!(store.acknowledge_outcome(&completion.commit).unwrap());
    let outbox = store.pending_outcomes(4).unwrap();

    let object = object_path(root, bundle);
    let mut equivalent_json = fs::read(&object).unwrap();
    equivalent_json.push(b' '); // Same decoded evaluation, different exact artifact/bundle.
    let equivalent_bundle = restart_bundle(ReturnValue::Artifact(
        cas.install(equivalent_json.as_slice(), 32 * 1024, deadline())
            .unwrap(),
    ));
    fs::remove_file(object).unwrap();
    assert!(matches!(
        store.read_sensor_evaluation(origin, invocation, receipt, cas, deadline()),
        Err(CommandError::Artifact(flow_model::Error(
            "ARTIFACT_UNAVAILABLE"
        )))
    ));
    assert_eq!(
        store
            .replay_sensor_evaluation(origin, invocation, completion, bundle)
            .unwrap(),
        *receipt
    );
    let changed = Completion {
        outcome: equivalent_bundle.outcome_digest(),
        ..completion.clone()
    };
    assert!(matches!(
        store.replay_sensor_evaluation(origin, invocation, &changed, &equivalent_bundle),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let changed_origin = SensorEvaluationOrigin {
        occurrence: "substituted-poll",
        ..*origin
    };
    let changed_invocation = evaluator_invocation(&changed_origin);
    assert!(matches!(
        store.replay_sensor_evaluation(&changed_origin, &changed_invocation, completion, bundle),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut changed_fence = completion.clone();
    changed_fence.fence.attempt = "substituted-attempt".into();
    assert!(matches!(
        store.replay_sensor_evaluation(origin, invocation, &changed_fence, bundle),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete_local_bundle(completion, bundle, cas, 32 * 1024, deadline()),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(store.trigger_cursor(RESTART_TRIGGER).unwrap(), original);
    assert_eq!(store.discover_trigger_requests(0, 3).unwrap(), intents);
    assert_eq!(store.pending_outcomes(4).unwrap(), outbox);
}

#[test]
fn atomic_sensor_cannot_adopt_identical_unbound_occurrence() {
    if NativeSchema::SensorFixture.version().is_err() {
        return;
    }
    let scratch = Scratch::new("sensor-atomic-unbound");
    let (path, mut store, cas, _) = fixture(&scratch);
    let deployment = store.deployment().clone();
    let cursor = store.trigger_cursor(RESTART_TRIGGER).unwrap();
    let source = blob_digest(b"fixed input: item-1,item-2");
    let origin = evaluator_origin(&deployment, &cursor, &source);
    let invocation = evaluator_invocation(&origin);
    let (completion, bundle) = prepare_restart_result(&mut store, &invocation, &cas);

    let unbound = expected_restart_evaluation();
    let cursor = store.accept_trigger_evaluation(&unbound).unwrap();
    let requests = store.pending_trigger_requests(3).unwrap();
    assert_eq!(requests.len(), 2);
    assert!(matches!(
        store.complete_sensor_evaluation(
            &origin,
            &invocation,
            &completion,
            &bundle,
            &cas,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_live_without_acceptance(&path, &completion);
    assert_eq!(store.trigger_cursor(RESTART_TRIGGER).unwrap(), cursor);
    assert_eq!(
        store
            .lookup_trigger_evaluation(RESTART_TRIGGER, RESTART_EVALUATION)
            .unwrap(),
        Some(unbound)
    );
    assert_eq!(store.pending_trigger_requests(3).unwrap(), requests);
}

#[test]
fn atomic_sensor_requires_full_original_cursor() {
    if NativeSchema::SensorFixture.version().is_err() {
        return;
    }
    let scratch = Scratch::new("sensor-atomic-cursor");
    let (path, mut store, cas, _) = fixture(&scratch);
    let deployment = store.deployment().clone();
    let current = store
        .accept_trigger_evaluation(&TriggerEvaluation {
            trigger: RESTART_TRIGGER.into(),
            id: "cursor-seed".into(),
            expected_revision: 0,
            next_cursor: vec![9],
            requests: vec![],
        })
        .unwrap();
    let wrong = TriggerCursor {
        value: vec![8],
        ..current.clone()
    };
    let source = blob_digest(b"fixed input: item-1,item-2");
    let origin = evaluator_origin(&deployment, &wrong, &source);
    // The pin and the caller agree on the forged cursor bytes, and the
    // revision is live. Only checking the full stored cursor rejects it.
    let invocation = evaluator_invocation(&origin);
    let (completion, bundle) = prepare_restart_result(&mut store, &invocation, &cas);
    assert!(matches!(
        store.complete_sensor_evaluation(
            &origin,
            &invocation,
            &completion,
            &bundle,
            &cas,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_live_without_acceptance(&path, &completion);
    assert_eq!(store.trigger_cursor(RESTART_TRIGGER).unwrap(), current);
    assert!(store.discover_trigger_requests(0, 3).unwrap().is_empty());
}

#[test]
fn atomic_sensor_requires_published_cuts_and_an_unregistered_trigger() {
    if NativeSchema::SensorFixture.version().is_err() {
        return;
    }
    let scratch = Scratch::new("sensor-atomic-policy");
    let path = scratch.path().join("sensor.sqlite");
    let mut store = SqliteTaskStore::initialize_sensor_fixture(&path, RESTART_WORKSPACE).unwrap();
    let cas = LocalArtifacts::initialize(scratch.path(), RESTART_WORKSPACE).unwrap();
    let deployment = store.deployment().clone();
    let cursor = store.trigger_cursor(RESTART_TRIGGER).unwrap();
    let source = blob_digest(b"fixed input: item-1,item-2");
    let origin = evaluator_origin(&deployment, &cursor, &source);
    let invocation = evaluator_invocation(&origin);
    let (completion, bundle) = prepare_restart_result(&mut store, &invocation, &cas);
    let refusal = |store: &mut SqliteTaskStore| {
        assert!(matches!(
            store.complete_sensor_evaluation(
                &origin,
                &invocation,
                &completion,
                &bundle,
                &cas,
                deadline()
            ),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert_live_without_acceptance(&path, &completion);
        assert_no_trigger_progress(&path);
    };
    store
        .publish_catalog_task_cut(&restart_cut(RESTART_ITEMS[0]))
        .unwrap();
    refusal(&mut store);
    store
        .publish_catalog_task_cut(&restart_cut(RESTART_ITEMS[1]))
        .unwrap();
    store
        .register_daily_schedule(&schedule(&utc_calendar()))
        .unwrap();
    refusal(&mut store);
}

#[test]
fn atomic_sensor_concurrent_occurrences_have_one_cursor_winner() {
    if NativeSchema::SensorFixture.version().is_err() {
        return;
    }
    let scratch = Scratch::new("sensor-atomic-race");
    let (path, mut store, cas, _) = fixture(&scratch);
    let deployment = store.deployment().clone();
    let cursor = store.trigger_cursor(RESTART_TRIGGER).unwrap();
    let source = blob_digest(b"fixed input: item-1,item-2");
    let contenders = [
        evaluator_origin(&deployment, &cursor, &source),
        SensorEvaluationOrigin {
            occurrence: "concurrent-poll",
            ..evaluator_origin(&deployment, &cursor, &source)
        },
    ];
    let offers = contenders.map(|origin| {
        let mut invocation = evaluator_invocation(&origin);
        invocation.id.run = format!("race-{}", origin.occurrence);
        invocation.inputs = origin.input_digest(&invocation.id).unwrap();
        let (mut completion, bundle) = prepare_restart_result(&mut store, &invocation, &cas);
        completion.commit = format!("evaluated-{}", origin.occurrence);
        (origin, invocation, completion, bundle)
    });
    let barrier = std::sync::Barrier::new(2);
    let race = std::thread::scope(|scope| {
        let racers = offers
            .each_ref()
            .map(|(origin, invocation, completion, bundle)| {
                let path = &path;
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    let mut writer = SqliteTaskStore::open_sensor_fixture(path, false).unwrap();
                    let cas =
                        LocalArtifacts::open(path.parent().unwrap(), RESTART_WORKSPACE).unwrap();
                    writer.complete_sensor_evaluation(
                        origin,
                        invocation,
                        completion,
                        bundle,
                        &cas,
                        deadline(),
                    )
                })
            });
        racers.map(|racers| racers.join().unwrap())
    });
    let winner = match &race {
        [Ok(winner), Err(CommandError::Rejected(Rejection::Stale))]
        | [Err(CommandError::Rejected(Rejection::Stale)), Ok(winner)] => winner,
        _ => panic!("expected one cursor winner: {race:?}"),
    };
    for (origin, _, completion, _) in &offers {
        if completion != &winner.completion {
            assert_eq!(store.lookup(&completion.commit).unwrap(), None);
            assert_eq!(
                store
                    .lookup_trigger_evaluation(RESTART_TRIGGER, origin.occurrence)
                    .unwrap(),
                None
            );
        }
    }
    assert_eq!(
        store.lookup(&winner.completion.commit).unwrap().as_ref(),
        Some(winner)
    );
    assert_eq!(
        store.pending_outcomes(3).unwrap(),
        std::slice::from_ref(&winner.completion.commit)
    );
    assert_eq!(
        store.trigger_cursor(RESTART_TRIGGER).unwrap(),
        TriggerCursor {
            revision: 1,
            value: vec![2]
        }
    );
    assert_eq!(store.pending_trigger_requests(3).unwrap().len(), 2);
}

#[test]
fn sensor_fixture_format_isolated_from_stock_and_freshness() {
    let scratch = Scratch::new("sensor-atomic-format");
    let stock = scratch.path().join("stock.sqlite");
    let sensor = scratch.path().join("sensor.sqlite");
    let configured = SqliteTaskStore::initialize(&stock, RESTART_WORKSPACE).unwrap();
    assert!(matches!(
        SqliteTaskStore::open_sensor_fixture(&stock, true),
        Err(CommandError::Format)
    ));
    if NativeSchema::SensorFixture.version().is_err() {
        assert!(matches!(
            SqliteTaskStore::initialize_sensor_fixture(&sensor, RESTART_WORKSPACE),
            Err(CommandError::Format)
        ));
        assert!(!sensor.exists());
        return;
    }
    let mut candidate =
        SqliteTaskStore::initialize_sensor_fixture(&sensor, RESTART_WORKSPACE).unwrap();
    let version: i32 = candidate
        .conn
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    assert_eq!(version, 77);
    let freshness = scratch.path().join("freshness.sqlite");
    let freshness_store =
        SqliteTaskStore::initialize_freshness_fixture(&freshness, RESTART_WORKSPACE).unwrap();
    assert!(matches!(
        SqliteTaskStore::open_freshness_fixture(&sensor, true),
        Err(CommandError::Format)
    ));
    for (other, path) in [(&configured, &stock), (&freshness_store, &freshness)] {
        other.conn.pragma_update(None, "user_version", 77).unwrap();
        assert!(matches!(
            SqliteTaskStore::open_sensor_fixture(path, true),
            Err(CommandError::Format)
        ));
    }
    for marker in (70..=76).chain([FORMAT_VERSION, 77]) {
        candidate
            .conn
            .pragma_update(None, "user_version", marker)
            .unwrap();
        assert!(matches!(
            SqliteTaskStore::open(&sensor),
            Err(CommandError::Format)
        ));
        assert!(matches!(
            SqliteTaskStore::open_read_only(&sensor),
            Err(CommandError::Format)
        ));
        assert!(matches!(
            SqliteTaskStore::open_freshness_fixture(&sensor, true),
            Err(CommandError::Format)
        ));
        if marker != 77 {
            assert!(matches!(
                SqliteTaskStore::open_sensor_fixture(&sensor, true),
                Err(CommandError::Format)
            ));
        }
    }
    let restore = scratch.path().join("restore.sqlite");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&sensor, &restore),
        Err(CommandError::Format)
    ));
    assert!(!restore.exists());
    candidate.deactivate().unwrap();
    assert!(matches!(
        candidate.activate_restored(),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
}
