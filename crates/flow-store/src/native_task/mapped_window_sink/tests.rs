use super::*;
use crate::test_scratch::Scratch;
use flow_model::{
    protected_admission::{OperationBinding, ProtectedAdmission},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use std::fmt::Write;

fn request() -> MappedWindowSink {
    let tzif =
        include_bytes!("../../../../../tests/fixtures/calendar/monthly/America_New_York.tzif");
    let mut tzif_hex = String::new();
    for byte in tzif {
        write!(tzif_hex, "{byte:02x}").unwrap();
    }
    MappedWindowSink {
        graph_revision: blob_digest(b"graph"),
        window_pin: blob_digest(b"November and both folds"),
        exact_input_pin: Some(blob_digest(b"unpartitioned side")),
        sink: "total".into(),
        inputs: BTreeMap::from([
            ("first".into(), "early_fold".into()),
            ("second".into(), "late_fold".into()),
            ("reference".into(), "side".into()),
        ]),
        asset: "daily:total".into(),
        anchor_local_seconds: 1730419200,
        day_start_local_seconds: 1730592000,
        tzif_hex,
        horizon_start_utc: 1672531200,
        horizon_end_utc: 1735689600,
    }
}

fn counts(store: &SqliteTaskStore) -> (i64, i64, bool, i64, i64) {
    store
        .conn
        .query_row(
            "SELECT (SELECT count(*) FROM invocation), (SELECT count(*) FROM declared_write),
                ordinary_inputs_sealed, (SELECT count(*) FROM attempt),
                (SELECT highwater FROM write_generation) FROM deployment",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .unwrap()
}

#[test]
fn atomic_pin_reopens_exact_day_but_cannot_grant_publication() {
    let scratch = Scratch::new("mapped-window-sink");
    let source = scratch.path().join("source.sqlite");
    let mut writer = SqliteTaskStore::initialize(&source, NAMESPACE).unwrap();
    let reader = SqliteTaskStore::open_read_only(&source).unwrap();
    let incarnation = reader.deployment().incarnation.clone();
    let request = request();
    let plan = request.prepare().unwrap();
    assert!(plan.contract.is_sliced());

    // Roll back at the last write, after all rows and the scope were inserted.
    writer
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER fail_pin BEFORE UPDATE OF ordinary_inputs_sealed ON deployment
         BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        writer.submit_mapped_window_sink(&request),
        Err(CommandError::Sqlite(_))
    ));
    assert_eq!(counts(&reader), (0, 0, false, 0, 0));
    writer.conn.execute_batch("DROP TRIGGER fail_pin").unwrap();

    let pin = writer.submit_mapped_window_sink(&request).unwrap();
    assert_eq!(counts(&reader), (4, 1, true, 0, 0));
    assert_eq!(pin.inputs, request.inputs);
    assert_eq!(
        pin.utc_intervals,
        [
            OffsetInterval {
                start_utc: 1730606400,
                end_utc: 1730613600,
                offset_seconds: -14400
            },
            OffsetInterval {
                start_utc: 1730613600,
                end_utc: 1730696400,
                offset_seconds: -18000
            },
        ]
    );
    let partition = pin.coordinate.partition.as_ref().unwrap();
    assert_eq!(
        partition.values["day_start_local"],
        json!({"tag": "int", "decimal": "1730592000"})
    );
    assert_eq!(pin.slot.coordinate, pin.coordinate.id(LIMITS).unwrap());
    assert_eq!(
        pin.slot.scope.partition.as_ref().unwrap().as_str(),
        "civil-day:1730592000"
    );
    let revision = &pin.invocation.revision;
    assert_eq!(
        reader
            .read_mapped_window_sink_pin(&incarnation, revision)
            .unwrap(),
        pin
    );
    assert!(
        reader
            .read_mapped_window_sink_pin("other", revision)
            .is_err()
    );
    assert!(
        reader
            .read_mapped_window_sink_pin(&incarnation, &blob_digest(b"other"))
            .is_err()
    );
    assert!(writer.submit_mapped_window_sink(&request).is_err());
    let mut unrelated = plan.roots[0].clone();
    unrelated.id.task = "unrelated".into();
    assert!(matches!(
        writer.submit_after(&unrelated, None, &[]),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(ordinary_inputs::read(&reader.conn).is_err());
    assert_eq!(counts(&reader), (4, 1, true, 0, 0));

    let worker = writer.register_worker("fixture").unwrap();
    let ready = || reader.ready(None, MAX_TASKS).unwrap().ready;
    assert_eq!(ready().len(), 3);
    for root in &plan.roots {
        assert!(!ready().contains(&pin.invocation));
        assert!(
            writer
                .claim(&pin.invocation, &worker, MAX_LEASE_MS)
                .unwrap()
                .is_none()
        );
        let fence = writer
            .claim(&root.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .unwrap()
            .fence;
        let bundle = ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Null),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        let completion = Completion {
            commit: format!("commit:{}", fence.attempt),
            fence,
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        };
        writer.complete_bundle(&completion, &bundle).unwrap();
    }
    assert_eq!(ready(), [pin.invocation.clone()]);
    // All DATA receipts exist, but the existing sliced-coverage gate still
    // refuses this sink. No attempt or write generation may escape.
    assert!(matches!(
        writer.claim(&pin.invocation, &worker, MAX_LEASE_MS),
        Err(CommandError::Format)
    ));
    assert_eq!(counts(&reader), (4, 1, true, 3, 0));
    assert_eq!(
        reader
            .read_mapped_window_sink_pin(&incarnation, revision)
            .unwrap(),
        pin
    );
    writer.deactivate().unwrap();
    let restored = scratch.path().join("restored.sqlite");
    assert!(SqliteTaskStore::restore_inactive(&source, &restored).is_err());
    assert!(!restored.exists());
    assert!(writer.activate_restored().is_err());
}

#[test]
fn crossed_coordinates_and_generic_sliced_admission_stay_closed() {
    let scratch = Scratch::new("mapped-window-sink-crossed");
    let mut writer =
        SqliteTaskStore::initialize(&scratch.path().join("source"), NAMESPACE).unwrap();
    let mut request = request();
    let original = request.prepare().unwrap();
    let protection = ProtectedAdmission::new(
        OperationBinding {
            namespace: StableKey::new(NAMESPACE).unwrap(),
            operation: StableKey::new("original").unwrap(),
        },
        &[],
        original.writes.clone(),
    )
    .unwrap();
    assert!(matches!(
        writer.submit_protected_materialized_outputs(
            &original.sink,
            &original.contract,
            &protection
        ),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(matches!(
        writer.submit_materialized_outputs(&original.sink, &original.contract),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    request.day_start_local_seconds += 86400;
    let next = request.prepare().unwrap();
    assert_ne!(next.pin.slot.coordinate, original.pin.slot.coordinate);
    assert_ne!(
        next.pin.slot.scope.partition,
        original.pin.slot.scope.partition
    );
    request.day_start_local_seconds -= 86400;
    request.window_pin = blob_digest(b"new window same day");
    let moved = request.prepare().unwrap();
    assert_eq!(moved.pin.slot.coordinate, original.pin.slot.coordinate);
    assert_eq!(moved.pin.slot.scope, original.pin.slot.scope);
    assert_ne!(moved.pin.slot.binding, original.pin.slot.binding);
    request.day_start_local_seconds += 1;
    assert!(writer.submit_mapped_window_sink(&request).is_err());
    request.day_start_local_seconds = 1730592000 + 40 * 86400;
    assert!(writer.submit_mapped_window_sink(&request).is_err());
    request.day_start_local_seconds = 1730592000;
    request.horizon_end_utc = 1730696399;
    assert!(writer.submit_mapped_window_sink(&request).is_err());
    assert_eq!(counts(&writer), (0, 0, false, 0, 0));
}
