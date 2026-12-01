use super::*;
use crate::native_artifacts::LocalArtifacts;
use crate::test_scratch::Scratch;
use std::{fs, os::unix::fs::PermissionsExt, time::Instant};

const ASSET: &str = "warehouse:preview/rows";
const SIBLING: &str = "warehouse:preview/summary";

fn plan() -> PreviewMaterialization {
    PreviewMaterialization::new("producer", &blob_digest(b"revision"), ASSET).unwrap()
}

fn batch_plan(assets: &[&str]) -> PreviewMaterialization {
    PreviewMaterialization::new_batch(
        "producer",
        &blob_digest(b"revision"),
        &assets
            .iter()
            .map(|key| (*key).to_owned())
            .collect::<Vec<_>>(),
    )
    .unwrap()
}

fn batch_refs(cas: &LocalArtifacts) -> BTreeMap<String, ArtifactRef> {
    [SIBLING, ASSET]
        .into_iter()
        .map(|key| {
            (
                key.into(),
                cas.install(key.as_bytes(), MAX_ARTIFACT_BYTES, deadline())
                    .unwrap(),
            )
        })
        .collect()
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
fn batch_contract_is_exact_canonical_and_bounded() {
    for assets in [
        vec![],
        vec![ASSET, ASSET],
        vec![ASSET, "malformed"],
        vec![ASSET, SIBLING, "a:b", "a:c", "a:d"],
    ] {
        let assets = assets.into_iter().map(str::to_owned).collect::<Vec<_>>();
        assert!(
            PreviewMaterialization::new_batch("producer", &blob_digest(b"revision"), &assets)
                .is_err()
        );
    }
    let plan = batch_plan(&[SIBLING, ASSET]);
    assert_eq!(plan.assets(), [ASSET, SIBLING]);
    assert_eq!(plan.asset(), ASSET);
    assert_eq!(plan.invocation, batch_plan(&[ASSET, SIBLING]).invocation);
    let scratch = Scratch::new("preview-batch-shape");
    let cas = storage(&scratch);
    let mut refs = batch_refs(&cas);
    let good = plan.bundle_batch(refs.clone()).unwrap();
    let partial = refs.remove(ASSET).unwrap();
    assert!(plan.bundle_batch(refs.clone()).is_err());
    assert!(plan.bundle(partial.clone()).is_err());
    refs.insert("other:rows".into(), partial.clone());
    assert!(plan.bundle_batch(refs.clone()).is_err());
    refs.insert(ASSET.into(), partial);
    assert!(plan.bundle_batch(refs).is_err());
    assert!(preview_output(&good).is_none());
    assert!(plan.evidence("commit", &good).is_ok());
    assert!(
        batch_plan(&[ASSET, "other:rows"])
            .evidence("commit", &good)
            .is_err()
    );

    let ref_1k = cas
        .install([1; 1024].as_slice(), MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let exact = BTreeMap::from([(ASSET.into(), ref_1k.clone()), (SIBLING.into(), ref_1k)]);
    assert!(preview_outputs(&plan.bundle_batch(exact.clone()).unwrap()).is_some());
    let large = cas
        .install([2; 1025].as_slice(), MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let mut over = exact;
    over.insert(SIBLING.into(), large);
    assert!(plan.bundle_batch(over.clone()).is_err());
    let mut outputs = preview_outputs(&good).unwrap().to_vec();
    outputs[0].coverage = Coverage::Materialized(over.remove(SIBLING).unwrap());
    outputs[1].coverage = Coverage::Materialized(over.remove(ASSET).unwrap());
    let oversize = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs,
            checks: vec![],
        },
    )
    .unwrap();
    assert!(plan.contract.matches(&oversize));
    assert!(preview_outputs(&oversize).is_none());
    assert!(plan.evidence("commit", &oversize).is_err());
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
fn batch_graph_and_acceptance_roll_back_and_either_key_reads_the_full_batch() {
    let scratch = Scratch::new("preview-batch-accept");
    let cas = storage(&scratch);
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    let plan = batch_plan(&[SIBLING, ASSET]);
    store.conn.execute_batch(
        "CREATE TEMP TRIGGER refuse_keys AFTER UPDATE OF preview_materialization_assets ON invocation
         BEGIN SELECT RAISE(ABORT, 'fixture'); END;",
    ).unwrap();
    assert!(matches!(
        store.submit_preview_materialization(&plan),
        Err(CommandError::Sqlite(_))
    ));
    assert!(!exists(&peer.conn).unwrap());
    assert_eq!(
        peer.conn
            .query_row("SELECT count(*) FROM declared_write", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_keys")
        .unwrap();
    store.submit_preview_materialization(&plan).unwrap();
    for asset in plan.assets() {
        let report = peer.inspect_preview_materialization(asset).unwrap();
        assert_eq!(report.status, "pending");
        assert!(report.materializations.is_none());
    }
    assert!(peer.inspect_preview_materialization("other:rows").is_err());
    let worker = store.register_worker("worker").unwrap();
    let admission = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let refs = batch_refs(&cas);
    let bundle = plan.bundle_batch(refs.clone()).unwrap();
    let completion = Completion {
        fence: admission.fence,
        commit: "batch-accepted".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let partial = batch_plan(&[ASSET]).bundle(refs[ASSET].clone()).unwrap();
    assert!(matches!(
        store.complete_local_materializations(
            &Completion {
                outcome: partial.outcome_digest(),
                ..completion.clone()
            },
            &partial,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut missing_refs = refs.clone();
    missing_refs.insert(
        SIBLING.into(),
        ArtifactRef::local(NAMESPACE, &blob_digest(b"missing"), 7).unwrap(),
    );
    let unverified = plan.bundle_batch(missing_refs).unwrap();
    assert!(matches!(
        store.complete_local_materializations(
            &Completion {
                outcome: unverified.outcome_digest(),
                ..completion.clone()
            },
            &unverified,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(CommandError::Artifact(_))
    ));
    assert!(
        peer.materializations(&completion.commit)
            .unwrap()
            .is_empty()
    );
    assert!(peer.pending_outcomes(8).unwrap().is_empty());

    store
        .conn
        .execute_batch(
            "CREATE TEMP TRIGGER refuse_batch AFTER UPDATE OF state ON invocation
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
    assert!(peer.lookup(&completion.commit).unwrap().is_none());
    assert!(
        peer.materializations(&completion.commit)
            .unwrap()
            .is_empty()
    );
    assert!(peer.pending_outcomes(8).unwrap().is_empty());
    for asset in plan.assets() {
        let report = peer.inspect_preview_materialization(asset).unwrap();
        assert_eq!(report.status, "in_flight");
        assert!(report.materializations.is_none());
    }
    store
        .conn
        .execute_batch("DROP TRIGGER refuse_batch")
        .unwrap();
    store
        .complete_local_materializations(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    store
        .complete_local_materializations(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    assert_eq!(
        store.pending_outcomes(8).unwrap(),
        [completion.commit.as_str()]
    );
    assert_eq!(store.materializations(&completion.commit).unwrap().len(), 2);
    assert!(
        store
            .conn
            .query_row("SELECT released FROM write_reservation", [], |row| row
                .get::<_, bool>(0))
            .unwrap()
    );
    drop(peer);
    drop(cas);
    fs::rename(
        scratch.path().join("cas"),
        scratch.path().join("offline-cas"),
    )
    .unwrap();
    let reopened = SqliteTaskStore::open_read_only(&path).unwrap();
    let evidence = plan.evidence(&completion.commit, &bundle).unwrap();
    assert_ne!(evidence[ASSET].id, evidence[SIBLING].id);
    for asset in plan.assets() {
        let report = reopened.inspect_preview_materialization(asset).unwrap();
        let actual = serde_json::to_value(report).unwrap();
        assert_eq!(
            actual,
            json!({"version":1,"task":"producer","asset":asset,"status":"succeeded","materializations":evidence})
        );
        assert_eq!(
            actual["materializations"][asset]["artifact"],
            refs[asset].to_value()
        );
    }
    for changed in [Some(json!([ASSET, "other:rows"]).to_string()), None] {
        store
            .conn
            .execute(
                "UPDATE invocation SET preview_materialization_assets = ?1",
                [changed],
            )
            .unwrap();
        assert!(matches!(
            reopened.inspect_preview_materialization(ASSET),
            Err(CommandError::Format)
        ));
    }
}

#[test]
fn expired_claim_cannot_publish_and_restore_refuses_before_copy_or_activation() {
    let scratch = Scratch::new("preview-materialize-fence");
    let cas = storage(&scratch);
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = batch_plan(&[ASSET, SIBLING]);
    store.submit_preview_materialization(&plan).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let admission = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    let bundle = plan.bundle_batch(batch_refs(&cas)).unwrap();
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
    let original = store.deployment().clone();
    assert!(store.local_preview_recovery_status().is_err());
    assert!(
        store
            .deactivate_local_preview(&original.incarnation)
            .is_err()
    );
    store.deactivate().unwrap();
    let target = scratch.path().join("forbidden-copy");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &target),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(!target.exists());
    assert!(matches!(
        store.activate_restored(),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        SqliteTaskStore::open_read_only(&path).unwrap().deployment(),
        &original
    );
    assert_eq!(
        peer.inspect_preview_materialization(SIBLING)
            .unwrap()
            .status,
        "held"
    );
    assert!(
        store
            .activate_local_preview_restore(&original.incarnation, Some(&cas))
            .is_err()
    );
    assert!(store.lookup(&completion.commit).unwrap().is_none());
}

#[test]
fn known_failure_is_terminal_but_does_not_release_the_reservation() {
    let scratch = Scratch::new("preview-materialize-failure");
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = batch_plan(&[ASSET, SIBLING]);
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
    for asset in plan.assets() {
        assert_eq!(
            serde_json::to_value(store.inspect_preview_materialization(asset).unwrap()).unwrap(),
            json!({"version":1,"task":"producer","asset":asset,"status":"failed"})
        );
    }
    assert!(
        !store
            .conn
            .query_row("SELECT released FROM write_reservation", [], |r| r
                .get::<_, bool>(0))
            .unwrap()
    );
    assert_eq!(
        store
            .conn
            .query_row("SELECT scope_count FROM invocation", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        store
            .conn
            .query_row("SELECT count(*) FROM declared_write", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert!(
        store
            .claim(&plan.invocation.id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
}
