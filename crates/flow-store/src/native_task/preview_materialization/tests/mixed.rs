use super::*;

fn mixed(empty: &str) -> PreviewMaterialization {
    PreviewMaterialization::new_mixed(
        "producer",
        &blob_digest(b"revision"),
        &[SIBLING.into(), ASSET.into()],
        empty,
    )
    .unwrap()
}

fn status(store: &SqliteTaskStore, expected: &str) {
    for asset in [ASSET, SIBLING] {
        let report = store.inspect_preview_materialization(asset).unwrap();
        assert_eq!(report.status, expected);
        assert!(report.mixed_outputs.is_none());
    }
}

#[test]
fn preview_mixed_publishes_one_atomic_batch_and_replays_without_cas() {
    let scratch = Scratch::new("preview-mixed-atomic");
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = mixed(SIBLING);
    assert_eq!(plan.mixed_empty_asset(), Some(SIBLING));
    assert_ne!(
        plan.invocation.output_contract,
        mixed(ASSET).invocation.output_contract
    );
    assert!(
        store
            .submit_preview_materialization_dag(&plan, &followers())
            .is_err()
    );
    assert!(
        store
            .submit_preview_gated_materialization_dag(&plan, PREREQUISITE, &[])
            .is_err()
    );
    assert!(
        store
            .submit_preview_artifact_input_materialization_dag(&plan, PREREQUISITE, &[])
            .is_err()
    );
    assert!(
        store
            .submit_preview_two_scalar_materialization_dag(&plan, &two_scalar_roots(), &[])
            .is_err()
    );
    assert!(!exists(&store.conn).unwrap());
    store.conn.execute_batch(
        "CREATE TEMP TRIGGER refuse_pin AFTER UPDATE OF preview_materialization_assets ON invocation
         BEGIN SELECT RAISE(ABORT, 'fixture'); END",
    ).unwrap();
    assert!(matches!(
        store.submit_preview_materialization(&plan),
        Err(CommandError::Sqlite(_))
    ));
    assert!(!exists(&store.conn).unwrap());
    store.conn.execute_batch("DROP TRIGGER refuse_pin").unwrap();
    store.submit_preview_materialization(&plan).unwrap();
    status(&store, "pending");
    let worker = store.register_worker("worker").unwrap();
    store
        .conn
        .execute(
            "UPDATE invocation SET preview_materialization_assets = ?1",
            [mixed(ASSET).retained_assets().unwrap().unwrap()],
        )
        .unwrap();
    assert!(matches!(
        store.claim(&plan.invocation.id, &worker, 60_000),
        Err(CommandError::Format)
    ));
    assert!(store.conn.query_row("SELECT NOT EXISTS (SELECT 1 FROM attempt) AND NOT EXISTS (SELECT 1 FROM write_reservation)", [], |r| r.get::<_, bool>(0)).unwrap());
    store
        .conn
        .execute(
            "UPDATE invocation SET preview_materialization_assets = ?1",
            [plan.retained_assets().unwrap().unwrap()],
        )
        .unwrap();
    let fence = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let cas = storage(&scratch);
    let reference = ArtifactRef::local(NAMESPACE, &blob_digest(b""), 0).unwrap();
    let bundle = plan.mixed_bundle(reference.clone()).unwrap();
    let command = |bundle: &ResultBundle| Completion {
        commit: "batch".into(),
        fence: fence.clone(),
        outcome: bundle.outcome_digest(),
        status: OutcomeStatus::Succeeded,
    };
    let request = command(&bundle);
    let swapped = mixed(ASSET).mixed_bundle(reference.clone()).unwrap();
    let all_materialized = batch_plan(&[ASSET, SIBLING])
        .bundle_batch(BTreeMap::from([
            (ASSET.into(), reference.clone()),
            (SIBLING.into(), reference.clone()),
        ]))
        .unwrap();
    let all_empty = plan
        .coverage_bundle([Coverage::CompletedEmpty, Coverage::CompletedEmpty])
        .unwrap();
    assert!(
        plan.bundle_batch(BTreeMap::from([
            (ASSET.into(), reference.clone()),
            (SIBLING.into(), reference.clone())
        ]))
        .is_err()
    );
    for wrong in [&swapped, &all_materialized, &all_empty] {
        assert!(matches!(
            store.complete_preview_mixed(
                &command(wrong),
                wrong,
                &cas,
                MAX_ARTIFACT_BYTES,
                deadline()
            ),
            Err(CommandError::Rejected(_))
        ));
    }
    assert!(matches!(
        store.complete_local_materializations(
            &command(&all_materialized),
            &all_materialized,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(
        store
            .complete_empty_outputs(&command(&all_empty), &all_empty)
            .is_err()
    );
    assert!(store.complete(&request).is_err());
    assert!(matches!(
        store.complete_preview_mixed(&request, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline()),
        Err(CommandError::Artifact(_))
    ));
    assert_eq!(
        cas.install(b"".as_slice(), MAX_ARTIFACT_BYTES, deadline())
            .unwrap(),
        reference
    );
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_accept AFTER UPDATE OF state ON invocation
         WHEN NEW.state = 'accepted' BEGIN SELECT RAISE(ABORT, 'fixture'); END",
        )
        .unwrap();
    assert!(matches!(
        store.complete_preview_mixed(&request, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline()),
        Err(CommandError::Sqlite(_))
    ));
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    status(&reader, "in_flight");
    assert!(reader.lookup(&request.commit).unwrap().is_none());
    assert!(reader.pending_outcomes(1).unwrap().is_empty());
    assert!(reader.conn.query_row(
        "SELECT released = 0 AND (SELECT count(*) FROM declared_write) = 2 FROM write_reservation",
        [], |r| r.get::<_, bool>(0),
    ).unwrap());
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_accept")
        .unwrap();
    let receipt = store
        .complete_preview_mixed(&request, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    fs::remove_file(
        scratch
            .path()
            .join("cas")
            .join(NAMESPACE)
            .join(reference.local_blob_name().unwrap()),
    )
    .unwrap();
    assert_eq!(
        store
            .complete_preview_mixed(&request, &bundle, &cas, 0, Instant::now())
            .unwrap(),
        receipt
    );
    assert_eq!(
        reader.pending_outcomes(2).unwrap(),
        [request.commit.as_str()]
    );
    assert_eq!(reader.lookup_bundle(&request.commit).unwrap(), Some(bundle));
    let records = reader.materializations(&request.commit).unwrap();
    assert_eq!(records.len(), 1);
    for key in [ASSET, SIBLING] {
        let report =
            serde_json::to_value(reader.inspect_preview_materialization(key).unwrap()).unwrap();
        assert_eq!(
            report,
            json!({"version":1,"task":"producer","asset":key,"status":"succeeded",
            "mixed_outputs": {
                "materialized": {(ASSET): {"id":records[0].id,"commit":request.commit,"artifact":reference.to_value()}},
                "completed_empty": {(SIBLING): {"commit":request.commit}}
            }})
        );
    }
    assert!(reader.inspect_preview_materialization(UNSELECTED).is_err());
    // The real zero-byte artifact remains an exact repair target; the other
    // slot has completed-empty coverage rather than a zero-byte object.
    assert_eq!(
        reader
            .preview_materialization_restore_target(ASSET)
            .unwrap(),
        ("producer".into(), request.commit.clone(), reference)
    );
    assert!(matches!(
        reader.preview_materialization_restore_target(SIBLING),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    store
        .conn
        .execute(
            "UPDATE accepted SET digest = ?1, bundle = ?2",
            params![swapped.outcome_digest(), swapped.canonical_bytes()],
        )
        .unwrap();
    assert!(matches!(
        reader.preview_materialization_restore_target(ASSET),
        Err(CommandError::Format)
    ));
}

#[test]
fn preview_mixed_wrong_route_does_not_touch_cas() {
    let scratch = Scratch::new("preview-mixed-wrong-route");
    let mut store = SqliteTaskStore::initialize(&scratch.path().join("native"), NAMESPACE).unwrap();
    let plan = batch_plan(&[ASSET, SIBLING]);
    store.submit_preview_materialization(&plan).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let fence = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let cas = storage(&scratch);
    let reference = ArtifactRef::local(NAMESPACE, &blob_digest(b"missing"), 7).unwrap();
    let bundle = mixed(SIBLING).mixed_bundle(reference).unwrap();
    let request = Completion {
        fence,
        commit: "wrong".into(),
        outcome: bundle.outcome_digest(),
        status: OutcomeStatus::Succeeded,
    };
    assert!(matches!(
        store.complete_preview_mixed(&request, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline()),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(store.hold_preview_mixed(&request.fence).is_err());
    status(&store, "in_flight");
}

#[test]
fn preview_mixed_loss_holds_both_scopes_and_remains_nonrestorable() {
    for expired in [false, true] {
        let scratch = Scratch::new("preview-mixed-loss");
        let path = scratch.path().join("native");
        let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        let plan = mixed(ASSET);
        store.submit_preview_materialization(&plan).unwrap();
        let mut generic = plan.invocation.clone();
        generic.id.run = "other".into();
        assert!(store.submit(&generic).is_err());
        assert!(store.cancel(&plan.invocation.id).is_err());
        let worker = store.register_worker("worker").unwrap();
        let fence = store
            .claim(&plan.invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence;
        if expired {
            store
                .conn
                .execute("UPDATE attempt SET deadline = 1", [])
                .unwrap();
            assert_eq!(
                store.recover_expired(&plan.invocation.id).unwrap(),
                Recovery::Held
            );
        } else {
            let mut wrong = fence.clone();
            wrong.worker_incarnation = "wrong-worker".into();
            assert!(matches!(
                store.hold_preview_mixed(&wrong),
                Err(CommandError::Rejected(Rejection::Stale))
            ));
            assert!(store.hold_preview_completed_empty(&fence).is_err());
            status(&store, "in_flight");
            store.hold_preview_mixed(&fence).unwrap();
        }
        status(&store, "held");
        assert!(matches!(
            store.preview_materialization_restore_target(SIBLING),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(matches!(
            store.hold_preview_mixed(&fence),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
        assert!(store.pending_outcomes(1).unwrap().is_empty());
        assert!(
            store
                .claim(&plan.invocation.id, &worker, 60_000)
                .unwrap()
                .is_none()
        );
        let hold = store.inspect_hold(&plan.invocation.id).unwrap().unwrap();
        assert_eq!(hold.summary.generation, 1);
        assert!(store.conn.query_row(
            "SELECT released = 0 AND (SELECT count(*) FROM declared_write) = 2 FROM write_reservation",
            [], |r| r.get::<_, bool>(0),
        ).unwrap());
        store.deactivate().unwrap();
        let target = scratch.path().join("restored");
        assert!(matches!(
            SqliteTaskStore::restore_inactive(&path, &target),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(!target.exists());
        assert!(matches!(
            store.activate_restored(),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
}
