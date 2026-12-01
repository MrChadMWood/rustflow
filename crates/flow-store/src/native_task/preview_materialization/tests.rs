use super::*;
use crate::native_artifacts::LocalArtifacts;
use crate::test_scratch::Scratch;
use std::{fs, os::unix::fs::PermissionsExt, time::Instant};

const ASSET: &str = "warehouse:preview/rows";

fn plan() -> PreviewMaterialization {
    PreviewMaterialization::new("producer", &blob_digest(b"revision"), ASSET).unwrap()
}

fn storage(scratch: &Scratch) -> LocalArtifacts {
    let root = scratch.path().join("cas");
    fs::create_dir(&root).unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    LocalArtifacts::initialize(&root, NAMESPACE).unwrap()
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

#[test]
fn rejects_nonfresh_or_invalid_and_rolls_back_the_entire_plan() {
    let scratch = Scratch::new("preview-materialize-submit");
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let mut invalid = plan();
    for key in [
        "rows",
        "warehouse:rows/",
        "warehouse:rows[part]",
        "warehouse:../rows",
    ] {
        assert!(
            PreviewMaterialization::new("producer", &invalid.invocation.id.revision, key).is_err()
        );
    }
    assert!(store.submit(&invalid.invocation).is_err());
    assert!(
        store
            .submit_materialized_outputs(&invalid.invocation, &invalid.contract)
            .is_err()
    );
    invalid.invocation.inputs = blob_digest(b"wrong input");
    assert!(store.submit_preview_materialization(&invalid).is_err());
    let plan = plan();
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_scope AFTER INSERT ON declared_write
        BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.submit_preview_materialization(&plan),
        Err(CommandError::Sqlite(_))
    ));
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    assert!(!exists(&peer.conn).unwrap());
    assert!(peer.inspect_preview_materialization(ASSET).is_err());
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_scope")
        .unwrap();
    store.submit_preview_materialization(&plan).unwrap();
    assert!(matches!(
        store.submit_preview_materialization(&plan),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        serde_json::to_value(peer.inspect_preview_materialization(ASSET).unwrap()).unwrap(),
        json!({"version":1,"task":"producer","asset":ASSET,"status":"pending"})
    );
    assert!(
        peer.inspect_preview_materialization("other:preview/rows")
            .is_err()
    );

    let mut occupied =
        SqliteTaskStore::initialize(&scratch.path().join("occupied"), NAMESPACE).unwrap();
    occupied.register_worker("worker").unwrap();
    assert!(matches!(
        occupied.submit_preview_materialization(&plan),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(!exists(&occupied.conn).unwrap());
}

#[test]
fn acceptance_is_atomic_and_read_only_after_reopen_without_cas() {
    let scratch = Scratch::new("preview-materialize-accept");
    let cas = storage(&scratch);
    let path = scratch.path().join("native");
    let plan = plan();
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    store.submit_preview_materialization(&plan).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let admission = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let reference = cas
        .install(b"preview bytes".as_slice(), MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let bundle = plan.bundle(reference.clone()).unwrap();
    let completion = Completion {
        fence: admission.fence,
        commit: "preview-accepted".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    assert!(store.complete(&completion).is_err());
    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_accept AFTER UPDATE OF state ON invocation
        WHEN NEW.state = 'accepted' BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
        )
        .unwrap();
    assert!(matches!(
        store.complete_local_materializations(
            &completion,
            &bundle,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(CommandError::Sqlite(_))
    ));
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(
        peer.inspect_preview_materialization(ASSET).unwrap().status,
        "in_flight"
    );
    assert!(peer.lookup(&completion.commit).unwrap().is_none());
    assert!(peer.pending_outcomes(1).unwrap().is_empty());
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_accept")
        .unwrap();
    store
        .complete_local_materializations(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let published = store
        .materializations(&completion.commit)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        store.pending_outcomes(1).unwrap(),
        [completion.commit.as_str()]
    );
    assert!(store.acknowledge_outcome(&completion.commit).unwrap());
    drop(peer);
    drop(cas);
    fs::rename(
        scratch.path().join("cas"),
        scratch.path().join("offline-cas"),
    )
    .unwrap();
    let reopened = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(
        serde_json::to_value(reopened.inspect_preview_materialization(ASSET).unwrap()).unwrap(),
        json!({"version":1,"task":"producer","asset":ASSET,"status":"succeeded",
            "materialization":{"id":published.id,"commit":completion.commit,"artifact":reference.to_value()}})
    );
    store
        .conn
        .execute("DELETE FROM outcome_outbox", [])
        .unwrap();
    assert!(reopened.inspect_preview_materialization(ASSET).is_err());
}

#[test]
fn expired_claim_cannot_publish_and_restore_refuses_before_copy_or_activation() {
    let scratch = Scratch::new("preview-materialize-fence");
    let cas = storage(&scratch);
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = plan();
    store.submit_preview_materialization(&plan).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let admission = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let reference = cas
        .install(b"preview bytes".as_slice(), MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let bundle = plan.bundle(reference).unwrap();
    let completion = Completion {
        fence: admission.fence,
        commit: "too-late".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    store
        .conn
        .execute("UPDATE attempt SET deadline = 1", [])
        .unwrap();
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(
        peer.inspect_preview_materialization(ASSET).unwrap().status,
        "held"
    );
    assert_eq!(
        peer.conn
            .query_row("SELECT state FROM attempt", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "dispatch"
    );
    assert!(matches!(
        store.complete_local_materializations(
            &completion,
            &bundle,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(store.pending_outcomes(1).unwrap().is_empty());
    assert_eq!(
        store.recover_expired(&plan.invocation.id).unwrap(),
        Recovery::Held
    );
    store.deactivate().unwrap();
    let target = scratch.path().join("forbidden-copy");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &target),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(!target.exists());
    let original = store.deployment().clone();
    assert!(matches!(
        store.activate_restored(),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        SqliteTaskStore::open_read_only(&path).unwrap().deployment(),
        &original
    );
    assert_eq!(
        peer.inspect_preview_materialization(ASSET).unwrap().status,
        "held"
    );
}

#[test]
fn known_failure_is_terminal_but_does_not_release_the_reservation() {
    let scratch = Scratch::new("preview-materialize-failure");
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = plan();
    store.submit_preview_materialization(&plan).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let admission = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let completion = Completion {
        fence: admission.fence,
        commit: "failed".into(),
        status: OutcomeStatus::Failed,
        outcome: local_preview::failed_outcome(),
    };
    store.complete(&completion).unwrap();
    assert!(
        store
            .materializations(&completion.commit)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        serde_json::to_value(store.inspect_preview_materialization(ASSET).unwrap()).unwrap(),
        json!({"version":1,"task":"producer","asset":ASSET,"status":"failed"})
    );
    assert!(
        !store
            .conn
            .query_row("SELECT released FROM write_reservation", [], |r| r
                .get::<_, bool>(0))
            .unwrap()
    );
    assert!(
        store
            .claim(&plan.invocation.id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
}
