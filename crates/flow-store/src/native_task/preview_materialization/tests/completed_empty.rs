use super::*;
use flow_model::result_bundle::ReturnValue;

fn empty_plan(asset: &str) -> PreviewMaterialization {
    PreviewMaterialization::new_completed_empty("producer", &blob_digest(b"revision"), asset)
        .unwrap()
}

fn assert_status(store: &SqliteTaskStore, status: &str) {
    assert_eq!(
        serde_json::to_value(store.inspect_preview_materialization(ASSET).unwrap()).unwrap(),
        json!({"version":1,"task":"producer","asset":ASSET,"status":status})
    );
}

#[test]
fn preview_completed_empty_acceptance_is_fenced_atomic_and_passive() {
    let scratch = Scratch::new("preview-completed-empty");
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let empty = empty_plan(ASSET);
    let bundle = empty.completed_empty_bundle().unwrap();
    let contract = empty.completed_empty.as_ref().unwrap();
    assert!(empty.is_completed_empty());
    assert!(!plan().is_completed_empty());
    assert!(plan().completed_empty_bundle().is_err());
    assert!(
        store
            .submit_empty_outputs(&empty.invocation, contract)
            .is_err()
    );
    store.conn.execute_batch(
        "CREATE TEMP TRIGGER refuse_pin AFTER UPDATE OF preview_materialization_assets ON invocation
         BEGIN SELECT RAISE(ABORT, 'fixture'); END",
    ).unwrap();
    assert!(matches!(
        store.submit_preview_materialization(&empty),
        Err(CommandError::Sqlite(_))
    ));
    assert!(!exists(&store.conn).unwrap());
    store.conn.execute_batch("DROP TRIGGER refuse_pin").unwrap();
    store.submit_preview_materialization(&empty).unwrap();
    assert_status(&store, "pending");
    assert!(
        write_scope::matches_declaration(
            &store.conn,
            &empty.invocation.id,
            Some(&contract.writes(NAMESPACE).unwrap())
        )
        .unwrap()
    );
    assert_eq!(
        coverage::read_contract(&store.conn, &empty.invocation.id).unwrap(),
        Some(contract.canonical_json())
    );
    let worker = store.register_worker("worker").unwrap();
    let admission = store
        .claim(&empty.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(admission.fence.epoch, 1);
    assert_status(&store, "in_flight");
    let command = |b: &ResultBundle| Completion {
        fence: admission.fence.clone(),
        commit: "completed-empty".into(),
        status: OutcomeStatus::Succeeded,
        outcome: b.outcome_digest(),
    };
    let request = command(&bundle);
    let other = empty_plan(SIBLING).completed_empty_bundle().unwrap();
    assert!(
        store
            .complete_empty_outputs(&command(&other), &other)
            .is_err()
    );
    let null = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    assert!(store.complete_bundle(&command(&null), &null).is_err());
    assert!(store.complete(&request).is_err());
    let mut stale = request.clone();
    stale.fence.worker_incarnation = "other-worker".into();
    assert!(matches!(
        store.complete_empty_outputs(&stale, &bundle),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_accept AFTER UPDATE OF state ON invocation
         WHEN NEW.state = 'accepted' BEGIN SELECT RAISE(ABORT, 'fixture'); END",
        )
        .unwrap();
    assert!(matches!(
        store.complete_empty_outputs(&request, &bundle),
        Err(CommandError::Sqlite(_))
    ));
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_status(&reader, "in_flight");
    assert!(reader.lookup(&request.commit).unwrap().is_none());
    assert!(reader.pending_outcomes(1).unwrap().is_empty());
    assert!(
        !reader
            .conn
            .query_row("SELECT released FROM write_reservation", [], |r| r
                .get::<_, bool>(0))
            .unwrap()
    );
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_accept")
        .unwrap();
    let receipt = store.complete_empty_outputs(&request, &bundle).unwrap();
    assert_eq!(
        store.complete_empty_outputs(&request, &bundle).unwrap(),
        receipt
    );
    assert_eq!(
        reader.pending_outcomes(1).unwrap(),
        [request.commit.as_str()]
    );
    assert!(store.acknowledge_outcome(&request.commit).unwrap());
    assert!(
        reader
            .conn
            .query_row("SELECT released FROM write_reservation", [], |r| r
                .get::<_, bool>(0))
            .unwrap()
    );
    drop(reader);
    assert!(!scratch.path().join("cas").exists());
    let reopened = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(
        reopened.lookup_bundle(&request.commit).unwrap(),
        Some(bundle)
    );
    assert!(
        reopened
            .materializations(&request.commit)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        serde_json::to_value(reopened.inspect_preview_materialization(ASSET).unwrap()).unwrap(),
        json!({"version":1,"task":"producer","asset":ASSET,"status":"succeeded",
            "completed_empty":{"commit":request.commit}})
    );
    assert!(reopened.inspect_preview_materialization(SIBLING).is_err());
    store
        .conn
        .execute("DELETE FROM outcome_outbox", [])
        .unwrap();
    assert!(matches!(
        reopened.inspect_preview_materialization(ASSET),
        Err(CommandError::Format)
    ));
}

#[test]
fn preview_completed_empty_excludes_other_routes_and_requires_canonical_pin() {
    let scratch = Scratch::new("preview-completed-empty-route");
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let empty = empty_plan(ASSET);
    assert!(
        store
            .submit_preview_materialization_dag(&empty, &followers())
            .is_err()
    );
    assert!(
        store
            .submit_preview_gated_materialization_dag(&empty, PREREQUISITE, &[])
            .is_err()
    );
    assert!(
        store
            .submit_preview_artifact_input_materialization_dag(&empty, PREREQUISITE, &[])
            .is_err()
    );
    assert!(
        store
            .submit_preview_two_scalar_materialization_dag(&empty, &two_scalar_roots(), &[])
            .is_err()
    );
    assert!(!exists(&store.conn).unwrap());
    store.submit_preview_materialization(&empty).unwrap();
    assert!(store.submit_preview_materialization(&plan()).is_err());
    let mut generic = empty.invocation.clone();
    generic.id.run = "generic".into();
    assert!(store.submit(&generic).is_err());
    assert!(store.cancel(&empty.invocation.id).is_err());
    let worker = store.register_worker("worker").unwrap();
    for raw in [
        None,
        Some(format!(" {}", json!(ASSET))),
        Some(json!(SIBLING).to_string()),
    ] {
        store
            .conn
            .execute(
                "UPDATE invocation SET preview_materialization_assets = ?1",
                [raw],
            )
            .unwrap();
        assert!(matches!(
            store.inspect_preview_materialization(ASSET),
            Err(CommandError::Format)
        ));
        assert!(matches!(
            store.claim(&empty.invocation.id, &worker, 60_000),
            Err(CommandError::Format)
        ));
        assert!(
            store
                .conn
                .query_row("SELECT NOT EXISTS (SELECT 1 FROM attempt)", [], |r| r
                    .get::<_, bool>(0))
                .unwrap()
        );
    }
    store
        .conn
        .execute(
            "UPDATE invocation SET preview_materialization_assets = ?1",
            [json!(ASSET).to_string()],
        )
        .unwrap();
    assert_status(&store, "pending");
    store.deactivate().unwrap();
    let target = scratch.path().join("restore");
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

#[test]
fn preview_completed_empty_failure_and_loss_hold_without_coverage() {
    for loss in [None, Some(false), Some(true)] {
        let scratch = Scratch::new("preview-completed-empty-hold");
        let path = scratch.path().join("native");
        let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        let empty = empty_plan(ASSET);
        store.submit_preview_materialization(&empty).unwrap();
        let worker = store.register_worker("worker").unwrap();
        let admission = store
            .claim(&empty.invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap();
        let bundle = empty.completed_empty_bundle().unwrap();
        let request = Completion {
            fence: admission.fence,
            commit: "completed-empty".into(),
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        };
        let reader = SqliteTaskStore::open_read_only(&path).unwrap();
        if loss == Some(true) {
            store
                .conn
                .execute("UPDATE attempt SET deadline = 1", [])
                .unwrap();
            assert_status(&reader, "held");
            let row = read_invocation(&reader.conn, &empty.invocation.id)
                .unwrap()
                .unwrap();
            assert_eq!(row.state, "claimed"); // Passive read does not recover.
            assert_eq!(
                store.recover_expired(&empty.invocation.id).unwrap(),
                Recovery::Held
            );
            assert_status(&reader, "held");
            assert!(reader.pending_outcomes(1).unwrap().is_empty());
        } else if loss == Some(false) {
            let mut wrong = request.fence.clone();
            wrong.worker_incarnation = "wrong-worker".into();
            assert!(matches!(
                store.hold_preview_completed_empty(&wrong),
                Err(CommandError::Rejected(Rejection::Stale))
            ));
            assert_status(&reader, "in_flight");
            store.hold_preview_completed_empty(&request.fence).unwrap();
            assert_status(&reader, "held");
            assert!(reader.lookup(&request.commit).unwrap().is_none());
            assert!(reader.pending_outcomes(1).unwrap().is_empty());
        } else {
            store
                .complete(&Completion {
                    commit: "failed".into(),
                    status: OutcomeStatus::Failed,
                    outcome: local_preview::failed_outcome(),
                    ..request.clone()
                })
                .unwrap();
            assert_status(&reader, "failed");
            assert!(reader.lookup_bundle("failed").unwrap().is_none());
        }
        assert!(store.complete_empty_outputs(&request, &bundle).is_err());
        assert!(
            store
                .claim(&empty.invocation.id, &worker, 60_000)
                .unwrap()
                .is_none()
        );
        let hold = reader.inspect_hold(&empty.invocation.id).unwrap().unwrap();
        assert_eq!(hold.summary.generation, 1);
    }
}

#[test]
fn preview_completed_empty_is_not_a_materialized_zero_byte_artifact() {
    for empty_mode in [false, true] {
        let scratch = Scratch::new("preview-completed-empty-vs-blob");
        let mut store =
            SqliteTaskStore::initialize(&scratch.path().join("native"), NAMESPACE).unwrap();
        let empty = empty_plan(ASSET);
        let materialized = plan();
        let plan = if empty_mode { &empty } else { &materialized };
        store.submit_preview_materialization(plan).unwrap();
        let worker = store.register_worker("worker").unwrap();
        let admission = store
            .claim(&plan.invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap();
        let command = |b: &ResultBundle| Completion {
            fence: admission.fence.clone(),
            commit: "result".into(),
            status: OutcomeStatus::Succeeded,
            outcome: b.outcome_digest(),
        };
        let cas = storage(&scratch);
        let reference = ArtifactRef::local(NAMESPACE, &blob_digest(b""), 0).unwrap();
        let blob = materialized.bundle(reference.clone()).unwrap();
        let no_blob = empty.completed_empty_bundle().unwrap();
        if empty_mode {
            assert!(empty.bundle(reference).is_err());
            // Do not install the bytes: wrong-route rejection precedes CAS access.
            assert!(matches!(
                store.complete_local_materializations(
                    &command(&blob),
                    &blob,
                    &cas,
                    MAX_ARTIFACT_BYTES,
                    deadline()
                ),
                Err(CommandError::Rejected(Rejection::Invalid))
            ));
            assert_status(&store, "in_flight");
        } else {
            assert!(
                store
                    .complete_empty_outputs(&command(&no_blob), &no_blob)
                    .is_err()
            );
            assert_eq!(
                cas.install(b"".as_slice(), MAX_ARTIFACT_BYTES, deadline())
                    .unwrap(),
                reference
            );
            store
                .complete_local_materializations(
                    &command(&blob),
                    &blob,
                    &cas,
                    MAX_ARTIFACT_BYTES,
                    deadline(),
                )
                .unwrap();
            let report = store.inspect_preview_materialization(ASSET).unwrap();
            assert_eq!(report.status, "succeeded");
            assert!(report.materialization.is_some());
            assert!(report.completed_empty.is_none());
        }
    }
}
