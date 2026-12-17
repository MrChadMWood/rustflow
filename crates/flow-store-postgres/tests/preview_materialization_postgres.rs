#![cfg(target_os = "linux")]

//! Each ignored live test requires a separate precreated, empty PostgreSQL
//! 16+ fixture database. The DSN variables are named below; do not point
//! them at an existing application database.

use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{
        Cancellation, Completion, Deployment, Fence, InvocationId, OutcomeStatus, Rejection,
        TaskCommands,
    },
    protected_admission::WriteScope,
    result_bundle::{Coverage, ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        local_preview::{MAX_ARTIFACT_BYTES, NAMESPACE, failed_outcome},
        preview_materialization::{DependentScalarPlan, PreviewMaterialization},
    },
};
use flow_store_postgres::{CatalogTaskCut, Error, PostgresTasks, TriggerEvaluation};
use postgres::{Client, Config, NoTls, error::SqlState};
use std::{
    collections::BTreeMap,
    fs::{self, DirBuilder, Permissions},
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::PathBuf,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const ASSET: &str = "warehouse:daily/snapshot";
const BYTES: &[u8] = b"exact materialized bytes";
const PUBLICATION: &str = "RUSTFLOW_TEST_POSTGRES_PREVIEW_MATERIALIZATION";
const LOST: &str = "RUSTFLOW_TEST_POSTGRES_PREVIEW_MATERIALIZATION_LOST";
const BATCH: &str = "RUSTFLOW_TEST_POSTGRES_PREVIEW_MATERIALIZATION_BATCH";
const DAG: &str = "RUSTFLOW_TEST_POSTGRES_PREVIEW_MATERIALIZATION_DAG";
const GATED: &str = "RUSTFLOW_TEST_POSTGRES_PREVIEW_GATED_MATERIALIZATION";
const EMPTY: &str = "RUSTFLOW_TEST_POSTGRES_PREVIEW_COMPLETED_EMPTY";
const EMPTY_LOST: &str = "RUSTFLOW_TEST_POSTGRES_PREVIEW_COMPLETED_EMPTY_LOST";
const EMPTY_FAILED: &str = "RUSTFLOW_TEST_POSTGRES_PREVIEW_COMPLETED_EMPTY_FAILED";

#[path = "support/preview_mixed.rs"]
mod mixed;

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().canonicalize().unwrap().join(format!(
            "preview-pg-materialization-{}-{nonce}",
            std::process::id(),
        ));
        DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn connect(key: &str) -> Client {
    let mut config: Config = std::env::var(key)
        .expect("dedicated fresh fixture database")
        .parse()
        .unwrap();
    config
        .connect_timeout(Duration::from_secs(5))
        .options("-c lock_timeout=2000 -c statement_timeout=10000")
        .connect(NoTls)
        .unwrap()
}

fn plan() -> PreviewMaterialization {
    PreviewMaterialization::new("snapshot", &blob_digest(b"preview publication"), ASSET).unwrap()
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

fn proposal(
    store: &mut PostgresTasks,
    plan: &PreviewMaterialization,
) -> (Completion, ResultBundle, ArtifactRef) {
    let fence = claim(store, plan);
    let reference = ArtifactRef::local(NAMESPACE, &blob_digest(BYTES), BYTES.len() as u64).unwrap();
    let bundle = plan.bundle(reference.clone()).unwrap();
    let completion = Completion {
        fence,
        commit: "fixture-materialization".into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    (completion, bundle, reference)
}

fn claim(store: &mut PostgresTasks, plan: &PreviewMaterialization) -> Fence {
    let worker = store.register_worker("fixture-worker").unwrap();
    assert!(store.ready(None, 10).unwrap().ready.is_empty());
    assert!(
        store
            .claim(&plan.invocation.id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    let admission = store
        .claim_preview_materialization(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(admission.invocation, plan.invocation);
    admission.fence
}

fn assert_unpublished(store: &PostgresTasks, completion: &Completion) {
    assert!(store.lookup(&completion.commit).unwrap().is_none());
    assert!(
        store
            .materializations(&completion.commit)
            .unwrap()
            .is_empty()
    );
    assert!(store.pending_outcomes(10).unwrap().is_empty());
}

fn assert_no_restore_target(client: &mut Client, asset: &str) {
    assert!(matches!(
        PostgresTasks::preview_materialization_restore_target(client, asset),
        Err(Error::Rejected(Rejection::Conflict))
    ));
}

fn empty_plan() -> PreviewMaterialization {
    PreviewMaterialization::new_completed_empty("snapshot", &plan().invocation.id.revision, ASSET)
        .unwrap()
}

fn empty_proposal(
    store: &mut PostgresTasks,
    plan: &PreviewMaterialization,
) -> (Completion, ResultBundle) {
    let bundle = plan.completed_empty_bundle().unwrap();
    let completion = Completion {
        fence: claim(store, plan),
        commit: "fixture-completed-empty".into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    (completion, bundle)
}

fn assert_no_empty_coverage(client: &mut Client, status: &str) {
    let report = PostgresTasks::inspect_preview_materialization(client, ASSET).unwrap();
    assert_eq!(report.status, status);
    assert!(report.completed_empty.is_none());
    assert!(report.materialization.is_none());
    assert!(report.materializations.is_none());
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn completed_empty_uses_exact_pin_and_atomic_acceptance_without_cas() {
    let mut admin = connect(EMPTY);
    let plan = empty_plan();
    assert!(matches!(
        PostgresTasks::initialize_preview_materialization_dag(
            connect(EMPTY),
            &plan,
            &[("follow".into(), vec!["snapshot".into()])],
        ),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    let mut store =
        PostgresTasks::initialize_preview_materialization(connect(EMPTY), &plan).unwrap();
    let deployment = store.deployment().clone();
    assert!(matches!(
        PostgresTasks::attach(connect(EMPTY), deployment.clone()),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::stage_restore(&mut admin, &deployment),
        Err(Error::UnsupportedFormat)
    ));
    assert_no_empty_coverage(&mut admin, "pending");
    let worker = store.register_worker("pin-control").unwrap();
    for raw in [
        None,
        Some(" \"warehouse:daily/snapshot\""),
        Some("\"warehouse:other\""),
    ] {
        admin
            .execute(
                "UPDATE flow_native_v1.preview_materialization_v1 SET plan = $1",
                &[&raw],
            )
            .unwrap();
        assert!(matches!(
            PostgresTasks::inspect_preview_materialization(&mut admin, ASSET),
            Err(Error::Invariant)
        ));
        assert!(matches!(
            store.claim_preview_materialization(&plan.invocation.id, &worker, 60_000),
            Err(Error::Invariant)
        ));
    }
    admin
        .execute(
            "UPDATE flow_native_v1.preview_materialization_v1 SET plan = $1",
            &[&serde_json::to_string(ASSET).unwrap()],
        )
        .unwrap();
    let (completion, bundle) = empty_proposal(&mut store, &plan);
    assert_no_empty_coverage(&mut admin, "in_flight");
    let other = PreviewMaterialization::new_completed_empty(
        "snapshot",
        &plan.invocation.id.revision,
        "warehouse:other",
    )
    .unwrap()
    .completed_empty_bundle()
    .unwrap();
    assert!(matches!(
        store.complete_empty_outputs(
            &Completion {
                outcome: other.outcome_digest(),
                ..completion.clone()
            },
            &other
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete(&completion),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
    let zero = self::plan()
        .bundle(ArtifactRef::local(NAMESPACE, &blob_digest(b""), 0).unwrap())
        .unwrap();
    assert!(matches!(
        store.complete_local_materializations(
            &Completion {
                outcome: zero.outcome_digest(),
                ..completion.clone()
            },
            &zero,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline(),
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_unpublished(&store, &completion);

    arm_rollback(&mut admin);
    let rejected = store.complete_empty_outputs(&completion, &bundle);
    assert!(
        matches!(&rejected, Err(Error::Database(err)) if err.code() == Some(&SqlState::CHECK_VIOLATION)),
        "expected a deferred database rejection, got {rejected:?}"
    );
    assert_unpublished(&store, &completion);
    assert_no_empty_coverage(&mut admin, "in_flight");
    assert!(
        !admin
            .query_one("SELECT released FROM flow_native_v1.write_reservation", &[])
            .unwrap()
            .get::<_, bool>(0)
    );
    disarm_rollback(&mut admin);

    let receipt = store.complete_empty_outputs(&completion, &bundle).unwrap();
    assert_eq!(receipt.completion, completion);
    assert_eq!(
        store.complete_empty_outputs(&completion, &bundle).unwrap(),
        receipt
    );
    assert_eq!(
        store
            .lookup_bundle(&completion.commit)
            .unwrap()
            .unwrap()
            .canonical_bytes(),
        bundle.canonical_bytes()
    );
    assert!(
        store
            .materializations(&completion.commit)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        store.pending_outcomes(10).unwrap(),
        [completion.commit.as_str()]
    );
    assert!(
        admin
            .query_one("SELECT released FROM flow_native_v1.write_reservation", &[])
            .unwrap()
            .get::<_, bool>(0)
    );

    drop(store);
    let mut reader = connect(EMPTY);
    let report = PostgresTasks::inspect_preview_materialization(&mut reader, ASSET).unwrap();
    assert_eq!(report.status, "succeeded");
    assert_eq!(report.completed_empty.unwrap().commit, completion.commit);
    assert!(report.materialization.is_none());
    assert!(report.materializations.is_none());
    assert!(report.selection.is_none());
    assert_no_restore_target(&mut reader, ASSET);
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn completed_empty_loss_holds_only_the_exact_live_fence() {
    let plan = empty_plan();
    let mut store =
        PostgresTasks::initialize_preview_materialization(connect(EMPTY_LOST), &plan).unwrap();
    let mut admin = connect(EMPTY_LOST);
    let (completion, bundle) = empty_proposal(&mut store, &plan);
    let fence = &completion.fence;
    for wrong in [
        Fence {
            worker_incarnation: "wrong-worker".into(),
            ..fence.clone()
        },
        Fence {
            attempt: "wrong-attempt".into(),
            ..fence.clone()
        },
        Fence {
            epoch: fence.epoch + 1,
            ..fence.clone()
        },
        Fence {
            deployment: Deployment {
                incarnation: "wrong-incarnation".into(),
                ..fence.deployment.clone()
            },
            ..fence.clone()
        },
    ] {
        assert!(matches!(
            store.hold_preview_completed_empty(&wrong),
            Err(Error::Rejected(Rejection::Stale))
        ));
    }
    assert_no_empty_coverage(&mut admin, "in_flight");

    let deadline: i64 = admin
        .query_one("SELECT deadline_ms FROM flow_native_v1.attempt", &[])
        .unwrap()
        .get(0);
    admin
        .batch_execute("UPDATE flow_native_v1.attempt SET deadline_ms = 1")
        .unwrap();
    assert_no_empty_coverage(&mut admin, "held");
    assert!(matches!(
        store.hold_preview_completed_empty(fence),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        admin
            .query_one("SELECT state FROM flow_native_v1.attempt", &[])
            .unwrap()
            .get::<_, &str>(0),
        "active"
    );
    admin
        .execute(
            "UPDATE flow_native_v1.attempt SET deadline_ms = $1",
            &[&deadline],
        )
        .unwrap();

    store.hold_preview_completed_empty(fence).unwrap();
    assert!(matches!(
        store.hold_preview_completed_empty(fence),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        store.complete_empty_outputs(&completion, &bundle),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(
        store
            .claim_preview_materialization(&plan.invocation.id, &fence.worker_incarnation, 60_000)
            .unwrap()
            .is_none()
    );
    let scoped = store.inspect_hold(&plan.invocation.id).unwrap().unwrap();
    assert_eq!(
        scoped.writes,
        plan.completed_empty_contract()
            .unwrap()
            .writes(NAMESPACE)
            .unwrap()
    );
    assert_no_empty_coverage(&mut admin, "held");
    assert_unpublished(&store, &completion);
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn completed_empty_failure_keeps_scope_and_never_publishes_coverage() {
    let plan = empty_plan();
    let mut store =
        PostgresTasks::initialize_preview_materialization(connect(EMPTY_FAILED), &plan).unwrap();
    let (completion, bundle) = empty_proposal(&mut store, &plan);
    let failed = Completion {
        commit: "fixture-failed".into(),
        status: OutcomeStatus::Failed,
        outcome: failed_outcome(),
        ..completion.clone()
    };
    assert_eq!(store.complete(&failed).unwrap().completion, failed);
    assert!(store.lookup_bundle(&failed.commit).unwrap().is_none());
    assert!(store.lookup(&completion.commit).unwrap().is_none());
    assert!(matches!(
        store.complete_empty_outputs(&completion, &bundle),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(store.pending_outcomes(10).unwrap(), [failed.commit]);
    assert!(store.inspect_hold(&plan.invocation.id).unwrap().is_some());
    assert_no_empty_coverage(&mut connect(EMPTY_FAILED), "failed");
}

fn arm_rollback(admin: &mut Client) {
    // Fail at COMMIT only after the receipt, scope release and event exist in
    // the accepting transaction. The test distinguishes setup from the fault.
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_abort() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF NOT EXISTS (SELECT 1 FROM flow_native_v1.outcome_outbox WHERE commit_id = NEW.commit_id AND pending)
           OR NOT EXISTS (SELECT 1 FROM flow_native_v1.attempt WHERE id = NEW.attempt AND state = 'complete')
           OR NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation WHERE released)
        THEN RAISE EXCEPTION 'fixture expected acceptance writes'; END IF;
        RAISE EXCEPTION 'fixture rollback' USING ERRCODE = '23514';
      END; $$;
      CREATE CONSTRAINT TRIGGER fixture_abort AFTER INSERT ON flow_native_v1.acceptance
      DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fixture_abort();").unwrap();
}

fn disarm_rollback(admin: &mut Client) {
    admin.batch_execute("DROP TRIGGER fixture_abort ON flow_native_v1.acceptance; DROP FUNCTION flow_native_v1.fixture_abort();").unwrap();
}

fn arm_prerequisite_rollback(admin: &mut Client) {
    admin.batch_execute(
        "CREATE FUNCTION flow_native_v1.fixture_abort() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
           IF NOT EXISTS (SELECT 1 FROM flow_native_v1.outcome_outbox WHERE commit_id = NEW.commit_id)
             OR NOT EXISTS (SELECT 1 FROM flow_native_v1.attempt WHERE id = NEW.attempt AND state = 'complete')
           THEN RAISE EXCEPTION 'fixture expected acceptance writes'; END IF;
           RAISE EXCEPTION 'fixture rollback' USING ERRCODE = '23514';
         END; $$;
         CREATE CONSTRAINT TRIGGER fixture_abort AFTER INSERT ON flow_native_v1.acceptance
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fixture_abort();",
    ).unwrap();
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn verified_publication_and_outbox_roll_back_together() {
    let mut admin = connect(PUBLICATION);
    let plan = plan();
    admin
        .batch_execute("CREATE TABLE public.occupied(x integer)")
        .unwrap();
    assert!(matches!(
        PostgresTasks::initialize_preview_materialization(connect(PUBLICATION), &plan),
        Err(Error::UnsupportedFormat)
    ));
    assert!(
        admin
            .query_one("SELECT to_regnamespace('flow_native_v1') IS NULL", &[])
            .unwrap()
            .get::<_, bool>(0)
    );
    admin.batch_execute("DROP TABLE public.occupied").unwrap();

    let mut store =
        PostgresTasks::initialize_preview_materialization(connect(PUBLICATION), &plan).unwrap();
    let deployment = store.deployment().clone();
    let fresh = Deployment {
        namespace: NAMESPACE.into(),
        incarnation: "fixture-restored".into(),
    };
    assert!(matches!(
        PostgresTasks::initialize_preview_materialization(connect(PUBLICATION), &plan),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::open_local_preview(connect(PUBLICATION)),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::attach(connect(PUBLICATION), deployment.clone()),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::stage_restore(&mut admin, &deployment),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &deployment),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::activate_restore(&mut admin, &deployment, &fresh),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::local_preview_recovery_status(&mut admin),
        Err(Error::UnsupportedFormat)
    ));
    assert_eq!(
        PostgresTasks::inspect_preview_materialization(&mut admin, ASSET)
            .unwrap()
            .status,
        "pending"
    );
    assert!(PostgresTasks::inspect_preview_materialization(&mut admin, "warehouse:other").is_err());
    assert_no_restore_target(&mut admin, ASSET);

    let (completion, bundle, reference) = proposal(&mut store, &plan);
    assert_no_restore_target(&mut admin, ASSET);
    assert!(matches!(
        store.hold_preview_completed_empty(&completion.fence),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let empty = empty_plan().completed_empty_bundle().unwrap();
    assert!(matches!(
        store.complete_empty_outputs(
            &Completion {
                outcome: empty.outcome_digest(),
                ..completion.clone()
            },
            &empty,
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
    let publish = |store: &mut PostgresTasks| {
        store.complete_local_materializations(
            &completion,
            &bundle,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline(),
        )
    };
    assert!(matches!(
        publish(&mut store),
        Err(Error::Artifact(flow_model::Error("ARTIFACT_UNAVAILABLE")))
    ));
    let object = scratch
        .0
        .join(NAMESPACE)
        .join(reference.local_blob_name().unwrap());
    fs::write(&object, vec![0; BYTES.len()]).unwrap();
    fs::set_permissions(&object, Permissions::from_mode(0o400)).unwrap();
    assert!(matches!(
        publish(&mut store),
        Err(Error::Artifact(flow_model::Error(
            "ARTIFACT_DIGEST_MISMATCH"
        )))
    ));
    fs::remove_file(&object).unwrap();
    assert_eq!(
        cas.install(BYTES, MAX_ARTIFACT_BYTES, deadline()).unwrap(),
        reference
    );
    assert!(matches!(
        store.complete(&completion),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let other = PreviewMaterialization::new(
        &plan.invocation.id.task,
        &plan.invocation.id.revision,
        "warehouse:other",
    )
    .unwrap()
    .bundle(reference.clone())
    .unwrap();
    let wrong_scope = Completion {
        outcome: other.outcome_digest(),
        ..completion.clone()
    };
    assert!(matches!(
        store.complete_local_materializations(
            &wrong_scope,
            &other,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_unpublished(&store, &completion);

    arm_rollback(&mut admin);
    let Err(Error::Database(error)) = publish(&mut store) else {
        panic!("expected commit failure");
    };
    assert_eq!(error.code(), Some(&SqlState::CHECK_VIOLATION));
    assert_unpublished(&store, &completion);
    assert_eq!(
        PostgresTasks::inspect_preview_materialization(&mut admin, ASSET)
            .unwrap()
            .status,
        "in_flight"
    );

    disarm_rollback(&mut admin);
    let receipt = publish(&mut store).unwrap();
    assert_eq!(receipt.completion, completion);
    assert_eq!(
        store.pending_outcomes(10).unwrap(),
        [completion.commit.as_str()]
    );
    let [record] = &store.materializations(&completion.commit).unwrap()[..] else {
        panic!("one materialization");
    };
    fs::remove_file(&object).unwrap();
    let report = PostgresTasks::inspect_preview_materialization(&mut admin, ASSET).unwrap();
    assert_eq!(report.status, "succeeded");
    assert!(report.materializations.is_none());
    let evidence = report.materialization.unwrap();
    assert_eq!(
        (evidence.id, evidence.commit, evidence.artifact),
        (
            record.id.clone(),
            completion.commit.clone(),
            reference.to_value()
        )
    );
    assert_eq!(
        store
            .complete_local_materializations(&completion, &bundle, &cas, 0, Instant::now())
            .unwrap(),
        receipt
    );

    let mut reader = connect(PUBLICATION);
    reader
        .batch_execute("SET default_transaction_read_only = on")
        .unwrap();
    assert_eq!(
        PostgresTasks::preview_materialization_restore_target(&mut reader, ASSET).unwrap(),
        (
            plan.invocation.id.task.clone(),
            completion.commit.clone(),
            reference,
        )
    );
    assert_no_restore_target(&mut reader, "warehouse:other");
    assert!(matches!(
        PostgresTasks::preview_materialization_restore_target(&mut reader, "not an asset"),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    assert_eq!(store.lookup(&completion.commit).unwrap(), Some(receipt));
    assert_eq!(
        store.pending_outcomes(10).unwrap(),
        [completion.commit.as_str()]
    );

    assert_restore_requires_closed_ledger(&mut admin, &mut reader, &store, &plan);

    // Valid SQL rows still need the exact retained bundle and outbox proof.
    admin
        .execute(
            "UPDATE flow_native_v1.acceptance SET outcome = $1",
            &[&blob_digest(b"other accepted outcome")],
        )
        .unwrap();
    assert!(matches!(
        PostgresTasks::preview_materialization_restore_target(&mut reader, ASSET),
        Err(Error::Invariant)
    ));
    admin
        .execute(
            "UPDATE flow_native_v1.acceptance SET outcome = $1",
            &[&completion.outcome],
        )
        .unwrap();
    assert!(PostgresTasks::preview_materialization_restore_target(&mut reader, ASSET).is_ok());
    admin
        .execute("DELETE FROM flow_native_v1.outcome_outbox", &[])
        .unwrap();
    assert!(matches!(
        PostgresTasks::preview_materialization_restore_target(&mut reader, ASSET),
        Err(Error::Invariant)
    ));

    // Reuse this test's dedicated disposable database for the standalone
    // selected producer, keeping the existing all-required controls above.
    drop(store);
    admin
        .batch_execute("DROP SCHEMA flow_native_v1 CASCADE")
        .unwrap();
    standalone_subset(&mut admin);
}

fn assert_restore_requires_closed_ledger(
    admin: &mut Client,
    reader: &mut Client,
    store: &PostgresTasks,
    plan: &PreviewMaterialization,
) {
    let reject = |reader: &mut Client| {
        let report = PostgresTasks::inspect_preview_materialization(reader, ASSET).unwrap();
        assert_eq!(report.status, "succeeded");
        assert!(matches!(
            PostgresTasks::preview_materialization_restore_target(reader, ASSET),
            Err(Error::Invariant)
        ));
    };
    for (dirty, clean) in [
        (
            "UPDATE flow_native_v1.write_anchor SET kind = 'resource'",
            "UPDATE flow_native_v1.write_anchor SET kind = 'asset'",
        ),
        (
            "INSERT INTO flow_native_v1.write_anchor VALUES ('resource', 'unrelated')",
            "DELETE FROM flow_native_v1.write_anchor WHERE kind = 'resource'",
        ),
        (
            "CREATE TABLE flow_native_v1.preview_rerun_link (plan bytea)",
            "DROP TABLE flow_native_v1.preview_rerun_link",
        ),
        (
            "INSERT INTO flow_native_v1.capture_source VALUES ('unrelated')",
            "DELETE FROM flow_native_v1.capture_source",
        ),
    ] {
        admin.batch_execute(dirty).unwrap();
        reject(reader);
        admin.batch_execute(clean).unwrap();
    }
    store
        .accept_trigger_evaluation(&TriggerEvaluation {
            trigger: "unrelated-trigger".into(),
            id: "evaluation".into(),
            expected_revision: 0,
            next_cursor: b"cursor".to_vec(),
            requests: vec![],
        })
        .unwrap();
    reject(reader);
    admin
        .batch_execute(
            "DELETE FROM flow_native_v1.trigger_evaluation;
             DELETE FROM flow_native_v1.trigger_head",
        )
        .unwrap();

    store
        .publish_catalog_task_cut(&CatalogTaskCut {
            task: "unrelated-task".into(),
            definition: plan.invocation.definition.clone(),
            inputs: plan.invocation.inputs.clone(),
            output_contract: plan.invocation.output_contract.clone(),
        })
        .unwrap();
    reject(reader);
    admin
        .batch_execute("DELETE FROM flow_native_v1.catalog_task_cut")
        .unwrap();
    assert!(PostgresTasks::preview_materialization_restore_target(reader, ASSET).is_ok());
}

fn standalone_subset(admin: &mut Client) {
    const SECOND: &str = "warehouse:index";
    const UNREQUESTED: &str = "warehouse:third";
    let revision = blob_digest(b"preview subset");
    let single = PreviewMaterialization::new_subset(
        "snapshot",
        &revision,
        &[UNREQUESTED.into(), ASSET.into()],
        ASSET,
    )
    .unwrap();
    let pair = PreviewMaterialization::new_subset_batch(
        "snapshot",
        &revision,
        &[SECOND.into(), ASSET.into(), UNREQUESTED.into()],
        &[SECOND.into(), ASSET.into()],
    )
    .unwrap();
    assert_eq!(pair.assets(), [ASSET, SECOND]);
    subset_controls(admin, &single, UNREQUESTED);
    admin
        .batch_execute("DROP SCHEMA flow_native_v1 CASCADE")
        .unwrap();
    subset_controls(admin, &pair, UNREQUESTED);
}

fn subset_controls(admin: &mut Client, plan: &PreviewMaterialization, unrequested: &str) {
    let selected = plan.assets();
    let revision = &plan.invocation.id.revision;
    let selection = plan.selection().unwrap();
    let mut altered = PreviewMaterialization::new_subset_batch(
        &plan.invocation.id.task,
        revision,
        &selection.declared_assets,
        selected,
    )
    .unwrap();
    altered.invocation.inputs = blob_digest(b"not the exact selection");
    assert!(matches!(
        PostgresTasks::initialize_preview_materialization(connect(PUBLICATION), &altered),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    let followers = [("follow".into(), vec!["snapshot".into()])];
    for result in [
        PostgresTasks::initialize_preview_materialization_dag(
            connect(PUBLICATION),
            plan,
            &followers,
        ),
        PostgresTasks::initialize_preview_gated_materialization_dag(
            connect(PUBLICATION),
            plan,
            "root",
            &[],
        ),
        PostgresTasks::initialize_preview_artifact_input_materialization_dag(
            connect(PUBLICATION),
            plan,
            "root",
            &[],
        ),
        PostgresTasks::initialize_preview_two_scalar_materialization_dag(
            connect(PUBLICATION),
            plan,
            &["root1".into(), "root2".into()],
            &[],
        ),
    ] {
        assert!(matches!(result, Err(Error::Rejected(Rejection::Invalid))));
    }
    PostgresTasks::require_fresh_preview_materialization(admin).unwrap();
    let mut store =
        PostgresTasks::initialize_preview_materialization(connect(PUBLICATION), plan).unwrap();
    let deployment = store.deployment().clone();
    assert!(matches!(
        PostgresTasks::attach(connect(PUBLICATION), deployment.clone()),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::stage_restore(admin, &deployment),
        Err(Error::UnsupportedFormat)
    ));

    let expect = |admin: &mut Client, key, status| {
        let report = PostgresTasks::inspect_preview_materialization(admin, key).unwrap();
        assert_eq!(report.status, status);
        assert_eq!(report.selection.as_ref(), plan.selection());
        assert_eq!(
            report.materializations.is_some(),
            status == "succeeded" && selected.len() == 2
        );
        assert_eq!(
            report.materialization.is_some(),
            status == "succeeded" && selected.len() == 1
        );
        report
    };
    for key in selected {
        expect(admin, key, "pending");
    }
    expect(admin, unrequested, "unrequested");
    let canonical: String = admin
        .query_one(
            "SELECT plan FROM flow_native_v1.preview_materialization_v1",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(canonical, serde_json::to_string(selection).unwrap());
    let set_plan = |admin: &mut Client, raw: Option<&str>| {
        admin
            .execute(
                "UPDATE flow_native_v1.preview_materialization_v1 SET plan = $1",
                &[&raw],
            )
            .unwrap();
    };
    let worker = store.register_worker("subset-control").unwrap();
    let changed = canonical.replace(unrequested, "warehouse:changed");
    let spaced = format!(" {canonical}");
    for invalid in [Some(spaced.as_str()), Some(changed.as_str()), None] {
        set_plan(admin, invalid);
        assert!(matches!(
            PostgresTasks::inspect_preview_materialization(admin, unrequested),
            Err(Error::Invariant)
        ));
        assert!(matches!(
            store.claim_preview_materialization(&plan.invocation.id, &worker, 60_000),
            Err(Error::Invariant)
        ));
    }
    set_plan(admin, Some(&canonical));
    admin
        .batch_execute("UPDATE flow_native_v1.declared_write SET slice = 'not-whole'")
        .unwrap();
    assert!(matches!(
        store.claim_preview_materialization(&plan.invocation.id, &worker, 60_000),
        Err(Error::Invariant)
    ));
    assert!(matches!(
        PostgresTasks::inspect_preview_materialization(admin, unrequested),
        Err(Error::Invariant)
    ));
    admin
        .batch_execute("UPDATE flow_native_v1.declared_write SET slice = ''")
        .unwrap();
    assert!(admin.query_one("SELECT NOT EXISTS (SELECT 1 FROM flow_native_v1.attempt) AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_anchor)", &[]).unwrap().get::<_, bool>(0));

    let fence = claim(&mut store, plan);
    let expect_in_flight = |admin: &mut Client| {
        for key in selected {
            expect(admin, key, "in_flight");
        }
        expect(admin, unrequested, "unrequested");
    };
    expect_in_flight(admin);
    let scope = plan.contract().writes(NAMESPACE).unwrap();
    let mut asset_ids: Vec<_> = scope
        .scopes()
        .iter()
        .map(|scope| {
            let WriteScope::Asset {
                asset,
                partition: None,
            } = scope
            else {
                panic!("expected a whole-asset write scope");
            };
            asset.as_str()
        })
        .collect();
    asset_ids.sort_unstable();
    let rows = admin.query("SELECT d.kind, d.name, d.slice, r.released FROM flow_native_v1.declared_write d JOIN flow_native_v1.write_reservation r USING (run,revision,task) JOIN flow_native_v1.write_anchor k USING (kind,name) ORDER BY d.name", &[]).unwrap();
    assert_eq!(rows.len(), selected.len());
    for (row, asset) in rows.iter().zip(&asset_ids) {
        assert_eq!(
            (
                row.get::<_, &str>(0),
                row.get::<_, &str>(1),
                row.get::<_, &str>(2),
                row.get::<_, bool>(3)
            ),
            ("asset", *asset, "", false)
        );
    }

    // Same cardinality but one wrong anchor must not validate the reservation.
    let rename_anchor = |admin: &mut Client, from: &str, to: &str| {
        assert_eq!(
            admin
                .execute(
                    "UPDATE flow_native_v1.write_anchor SET name = $2 WHERE name = $1",
                    &[&from, &to]
                )
                .unwrap(),
            1
        );
    };
    rename_anchor(admin, asset_ids[0], "fixture-other-anchor");
    assert!(matches!(
        PostgresTasks::inspect_preview_materialization(admin, unrequested),
        Err(Error::Invariant)
    ));
    rename_anchor(admin, "fixture-other-anchor", asset_ids[0]);
    admin
        .batch_execute("UPDATE flow_native_v1.write_reservation SET released = true")
        .unwrap();
    assert!(matches!(
        PostgresTasks::inspect_preview_materialization(admin, selected[0].as_str()),
        Err(Error::Invariant)
    ));
    admin
        .batch_execute("UPDATE flow_native_v1.write_reservation SET released = false")
        .unwrap();

    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
    let values: Vec<_> = (0..selected.len())
        .map(|i| vec![i as u8; MAX_ARTIFACT_BYTES as usize / selected.len()])
        .collect();
    let refs: BTreeMap<_, _> = selected
        .iter()
        .cloned()
        .zip(values.iter().map(|bytes| {
            ArtifactRef::local(NAMESPACE, &blob_digest(bytes), bytes.len() as u64).unwrap()
        }))
        .collect();
    let bundle = plan.bundle_batch(refs.clone()).unwrap();
    let complete = |bundle: &ResultBundle| Completion {
        fence: fence.clone(),
        commit: "subset-materialization".into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    let completion = complete(&bundle);
    let publish = |store: &mut PostgresTasks, bundle: &ResultBundle, byte_limit| {
        store.complete_local_materializations(
            &complete(bundle),
            bundle,
            &cas,
            byte_limit,
            deadline(),
        )
    };
    let mut wrong_refs = refs.clone();
    let (first, reference) = wrong_refs.pop_first().unwrap();
    wrong_refs.insert(unrequested.into(), reference.clone());
    let wrong = PreviewMaterialization::new_batch(
        "snapshot",
        revision,
        &wrong_refs.keys().cloned().collect::<Vec<_>>(),
    )
    .unwrap()
    .bundle_batch(wrong_refs)
    .unwrap();
    // Refuse a sibling substitution or pair prefix before attempting CAS I/O.
    assert!(matches!(
        publish(&mut store, &wrong, MAX_ARTIFACT_BYTES),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    if selected.len() == 2 {
        let partial = PreviewMaterialization::new("snapshot", revision, &first)
            .unwrap()
            .bundle(reference)
            .unwrap();
        assert!(matches!(
            publish(&mut store, &partial, MAX_ARTIFACT_BYTES),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    set_plan(admin, Some(&changed));
    assert!(matches!(
        publish(&mut store, &bundle, MAX_ARTIFACT_BYTES),
        Err(Error::Invariant)
    ));
    set_plan(admin, Some(&canonical));
    let assert_no_batch = |admin: &mut Client, store: &PostgresTasks| {
        assert_unpublished(store, &completion);
        expect_in_flight(admin);
    };
    let outputs = bundle.materialized_outputs().unwrap();
    let Coverage::Materialized(last) = &outputs.last().unwrap().coverage else {
        panic!("expected materialized output");
    };
    let mut missing = None;
    for (key, bytes) in selected.iter().zip(&values) {
        if &refs[key] == last {
            missing = Some(bytes);
        } else {
            assert_eq!(
                cas.install(bytes.as_slice(), MAX_ARTIFACT_BYTES, deadline())
                    .unwrap(),
                refs[key]
            );
        }
    }
    assert!(matches!(
        publish(&mut store, &bundle, MAX_ARTIFACT_BYTES),
        Err(Error::Artifact(flow_model::Error("ARTIFACT_UNAVAILABLE")))
    ));
    assert_no_batch(admin, &store);
    assert_eq!(
        &cas.install(missing.unwrap().as_slice(), MAX_ARTIFACT_BYTES, deadline())
            .unwrap(),
        last
    );
    assert!(matches!(
        publish(&mut store, &bundle, MAX_ARTIFACT_BYTES - 1),
        Err(Error::Artifact(flow_model::Error("RESOURCE_LIMIT")))
    ));
    arm_rollback(admin);
    let Err(Error::Database(error)) = publish(&mut store, &bundle, MAX_ARTIFACT_BYTES) else {
        panic!("expected deferred commit failure");
    };
    assert_eq!(error.code(), Some(&SqlState::CHECK_VIOLATION));
    assert_no_batch(admin, &store);
    disarm_rollback(admin);

    let receipt = publish(&mut store, &bundle, MAX_ARTIFACT_BYTES).unwrap();
    assert_eq!(receipt.completion, completion);
    assert_eq!(
        store.pending_outcomes(10).unwrap(),
        [completion.commit.as_str()]
    );
    assert_eq!(
        store
            .lookup_bundle(&completion.commit)
            .unwrap()
            .unwrap()
            .canonical_bytes(),
        bundle.canonical_bytes()
    );
    let records = store.materializations(&completion.commit).unwrap();
    assert_eq!(records.len(), selected.len());
    drop(store);
    drop(cas);
    drop(scratch);

    let mut reader = connect(PUBLICATION);
    let catalog = PostgresTasks::read_accepted_catalog_run(
        &mut reader,
        &deployment,
        &plan.invocation.id.run,
        selected,
    )
    .unwrap();
    assert_eq!(catalog.tasks[0].receipt, receipt);
    assert_eq!(
        catalog.assets,
        plan.evidence(&completion.commit, &bundle)
            .unwrap()
            .into_iter()
            .map(|(key, record)| (key, record.id))
            .collect::<Vec<_>>()
    );
    for key in selected {
        let report = expect(&mut reader, key, "succeeded");
        assert_eq!(
            PostgresTasks::preview_materialization_restore_target(&mut reader, key).unwrap(),
            (
                plan.invocation.id.task.clone(),
                completion.commit.clone(),
                refs[key].clone(),
            )
        );
        let evidence = report
            .materializations
            .unwrap_or_else(|| BTreeMap::from([(key.clone(), report.materialization.unwrap())]));
        assert_eq!(evidence.len(), selected.len());
        for (key, reference) in &refs {
            let record = records
                .iter()
                .find(|record| &record.artifact == reference)
                .unwrap();
            assert_eq!(evidence[key].id, record.id);
            assert_eq!(evidence[key].commit, completion.commit);
            assert_eq!(evidence[key].artifact, reference.to_value());
        }
    }
    expect(&mut reader, unrequested, "unrequested");
    assert_no_restore_target(&mut reader, unrequested);
    assert!(matches!(
        PostgresTasks::inspect_preview_materialization(&mut reader, "warehouse:other"),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    // Even valid, canonical artifact metadata cannot replace the accepted
    // selected binding; an unrequested lookup must not hide that corruption.
    admin
        .execute(
            "UPDATE flow_native_v1.acceptance SET bundle = $1, outcome = $2",
            &[&wrong.canonical_bytes(), &wrong.outcome_digest()],
        )
        .unwrap();
    for key in selected.iter().map(String::as_str).chain([unrequested]) {
        assert!(matches!(
            PostgresTasks::inspect_preview_materialization(&mut reader, key),
            Err(Error::Invariant)
        ));
    }
    for key in selected {
        assert!(matches!(
            PostgresTasks::preview_materialization_restore_target(&mut reader, key),
            Err(Error::Invariant)
        ));
    }
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn expired_fence_is_passively_held_without_publication_or_recovery() {
    let mut admin = connect(LOST);
    let plan = plan();
    let mut store =
        PostgresTasks::initialize_preview_materialization(connect(LOST), &plan).unwrap();
    let (completion, bundle, reference) = proposal(&mut store, &plan);
    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
    assert_eq!(
        cas.install(BYTES, MAX_ARTIFACT_BYTES, deadline()).unwrap(),
        reference
    );
    admin
        .batch_execute("UPDATE flow_native_v1.attempt SET deadline_ms = 1")
        .unwrap();
    let mut lock = admin.transaction().unwrap();
    lock.query_one("SELECT 1 FROM flow_native_v1.invocation FOR UPDATE", &[])
        .unwrap();
    lock.query_one("SELECT 1 FROM flow_native_v1.attempt FOR UPDATE", &[])
        .unwrap();
    let report = PostgresTasks::inspect_preview_materialization(&mut connect(LOST), ASSET).unwrap();
    assert_eq!(report.status, "held");
    assert!(report.materialization.is_none());
    assert_no_restore_target(&mut connect(LOST), ASSET);
    lock.rollback().unwrap();
    assert!(matches!(
        store.complete_local_materializations(
            &completion,
            &bundle,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(store.expired(10).unwrap().is_empty());
    assert!(store.recover_expired(&plan.invocation.id).is_err());
    let other = store.register_worker("replacement-worker").unwrap();
    assert!(
        store
            .claim_preview_materialization(&plan.invocation.id, &other, 60_000)
            .unwrap()
            .is_none()
    );
    assert_unpublished(&store, &completion);
    let state = admin.query_one("SELECT t.state, r.released FROM flow_native_v1.attempt t JOIN flow_native_v1.write_reservation r USING (run,revision,task,epoch)", &[]).unwrap();
    assert_eq!(
        (state.get::<_, &str>(0), state.get::<_, bool>(1)),
        ("active", false)
    );
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn exact_batch_is_verified_and_published_as_one_native_outcome() {
    let mut admin = connect(BATCH);
    let keys = [
        ASSET,
        "warehouse:index",
        "warehouse:stats",
        "warehouse:schema",
    ]
    .map(str::to_owned);
    let revision = blob_digest(b"preview four outputs");
    let plan = PreviewMaterialization::new_batch("snapshot", &revision, &keys).unwrap();
    let mut store =
        PostgresTasks::initialize_preview_materialization(connect(BATCH), &plan).unwrap();
    let fence = claim(&mut store, &plan);
    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
    let values = [[1_u8; 512], [2; 512], [3; 512], [4; 512]];
    let refs: BTreeMap<_, _> = keys
        .iter()
        .cloned()
        .zip(values.iter().map(|bytes| {
            ArtifactRef::local(NAMESPACE, &blob_digest(bytes), bytes.len() as u64).unwrap()
        }))
        .collect();
    let bundle = plan.bundle_batch(refs.clone()).unwrap();
    let complete = |bundle: &ResultBundle| Completion {
        fence: fence.clone(),
        commit: "fixture-materializations".into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    let completion = complete(&bundle);
    let publish = |store: &mut PostgresTasks, proposal: &ResultBundle, limit| {
        store.complete_local_materializations(
            &complete(proposal),
            proposal,
            &cas,
            limit,
            deadline(),
        )
    };
    let assert_no_batch = |admin: &mut Client, store: &PostgresTasks| {
        assert_unpublished(store, &completion);
        for key in &keys {
            let report = PostgresTasks::inspect_preview_materialization(admin, key).unwrap();
            assert_eq!(report.status, "in_flight");
            assert!(report.materialization.is_none() && report.materializations.is_none());
            assert_no_restore_target(admin, key);
        }
        assert!(
            admin
                .query_one(
                    "SELECT (SELECT count(*) FROM flow_native_v1.declared_write) = 4
               AND (SELECT count(*) FROM flow_native_v1.write_anchor) = 4
               AND (SELECT count(*) FROM flow_native_v1.write_reservation WHERE NOT released) = 1",
                    &[],
                )
                .unwrap()
                .get::<_, bool>(0)
        );
    };

    // All earlier canonical outputs exist, so failure at the final artifact
    // rules out using just a verified prefix as native acceptance authority.
    let outputs = bundle.materialized_outputs().unwrap();
    let Coverage::Materialized(last) = &outputs.last().unwrap().coverage else {
        panic!("exact output");
    };
    let path = |reference: &ArtifactRef| {
        scratch
            .0
            .join(NAMESPACE)
            .join(reference.local_blob_name().unwrap())
    };
    for (key, bytes) in keys.iter().zip(&values) {
        if &refs[key] != last {
            assert_eq!(
                cas.install(bytes.as_slice(), MAX_ARTIFACT_BYTES, deadline())
                    .unwrap(),
                refs[key]
            );
        }
    }
    assert!(matches!(
        publish(&mut store, &bundle, MAX_ARTIFACT_BYTES),
        Err(Error::Artifact(flow_model::Error("ARTIFACT_UNAVAILABLE")))
    ));
    assert_no_batch(&mut admin, &store);
    fs::write(path(last), [0; 512]).unwrap();
    fs::set_permissions(path(last), Permissions::from_mode(0o400)).unwrap();
    assert!(matches!(
        publish(&mut store, &bundle, MAX_ARTIFACT_BYTES),
        Err(Error::Artifact(flow_model::Error(
            "ARTIFACT_DIGEST_MISMATCH"
        )))
    ));
    assert_no_batch(&mut admin, &store);
    fs::remove_file(path(last)).unwrap();
    for bytes in &values {
        cas.install(bytes.as_slice(), MAX_ARTIFACT_BYTES, deadline())
            .unwrap();
    }
    assert!(matches!(
        publish(&mut store, &bundle, MAX_ARTIFACT_BYTES - 1),
        Err(Error::Artifact(flow_model::Error("RESOURCE_LIMIT")))
    ));

    let proposal = |outputs| {
        ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: None,
                outputs,
                checks: vec![],
            },
        )
        .unwrap()
    };
    let partial = proposal(outputs[..3].to_vec());
    assert!(matches!(
        publish(&mut store, &partial, MAX_ARTIFACT_BYTES),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let wrong = PreviewMaterialization::new("snapshot", &revision, "warehouse:other")
        .unwrap()
        .bundle(last.clone())
        .unwrap();
    let mut replaced = outputs[..3].to_vec();
    replaced.extend_from_slice(wrong.materialized_outputs().unwrap());
    assert!(matches!(
        publish(&mut store, &proposal(replaced), MAX_ARTIFACT_BYTES),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let mut extra = outputs.to_vec();
    extra.extend_from_slice(wrong.materialized_outputs().unwrap());
    assert!(matches!(
        publish(&mut store, &proposal(extra), MAX_ARTIFACT_BYTES),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    let mut oversized = outputs.to_vec();
    oversized.last_mut().unwrap().coverage = Coverage::Materialized(
        ArtifactRef::local(NAMESPACE, &blob_digest(&[5; 513]), 513).unwrap(),
    );
    assert!(matches!(
        publish(&mut store, &proposal(oversized), MAX_ARTIFACT_BYTES),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    assert!(matches!(
        store.complete(&completion),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_no_batch(&mut admin, &store);

    arm_rollback(&mut admin);
    let Err(Error::Database(error)) = publish(&mut store, &bundle, MAX_ARTIFACT_BYTES) else {
        panic!("expected commit failure");
    };
    assert_eq!(error.code(), Some(&SqlState::CHECK_VIOLATION));
    assert_no_batch(&mut admin, &store);
    disarm_rollback(&mut admin);

    let receipt = publish(&mut store, &bundle, MAX_ARTIFACT_BYTES).unwrap();
    assert_eq!(receipt.completion, completion);
    assert_eq!(
        store.pending_outcomes(10).unwrap(),
        [completion.commit.as_str()]
    );
    assert_eq!(
        store
            .lookup_bundle(&completion.commit)
            .unwrap()
            .unwrap()
            .canonical_bytes(),
        bundle.canonical_bytes()
    );
    let records = store.materializations(&completion.commit).unwrap();
    assert_eq!(records.len(), 4);
    drop(cas);
    for reference in refs.values() {
        fs::remove_file(path(reference)).unwrap();
    }
    drop(store);
    drop(admin);

    let mut reader = connect(BATCH);
    for key in &keys {
        let report = PostgresTasks::inspect_preview_materialization(&mut reader, key).unwrap();
        assert_eq!((&report.asset, report.status), (key, "succeeded"));
        assert_eq!(
            PostgresTasks::preview_materialization_restore_target(&mut reader, key).unwrap(),
            (
                "snapshot".into(),
                completion.commit.clone(),
                refs[key].clone()
            )
        );
        assert!(report.materialization.is_none());
        let evidence = report.materializations.unwrap();
        assert_eq!(evidence.len(), keys.len());
        for (key, reference) in &refs {
            assert_eq!(evidence[key].commit, completion.commit);
            assert_eq!(evidence[key].artifact, reference.to_value());
            let record = records
                .iter()
                .find(|record| &record.artifact == reference)
                .unwrap();
            assert_eq!(evidence[key].id, record.id);
        }
    }
    assert!(
        PostgresTasks::inspect_preview_materialization(&mut reader, "warehouse:other").is_err()
    );
    assert_no_restore_target(&mut reader, "warehouse:other");
    reader
        .batch_execute(
            "UPDATE flow_native_v1.write_anchor SET kind = 'resource'
             WHERE name = (SELECT min(name) FROM flow_native_v1.write_anchor)",
        )
        .unwrap();
    assert!(matches!(
        PostgresTasks::preview_materialization_restore_target(&mut reader, ASSET),
        Err(Error::Invariant)
    ));
    reader
        .batch_execute(
            "UPDATE flow_native_v1.write_anchor SET kind = 'asset' WHERE kind = 'resource'",
        )
        .unwrap();
    // Matching cardinality is not sufficient: tampering with only one bound
    // key must prevent even an unchanged sibling from reporting evidence.
    reader
        .batch_execute(
            "UPDATE flow_native_v1.preview_materialization_v1 SET assets[1] = 'warehouse:other'",
        )
        .unwrap();
    assert!(matches!(
        PostgresTasks::inspect_preview_materialization(&mut reader, &keys[1]),
        Err(Error::Invariant)
    ));
    assert!(matches!(
        PostgresTasks::preview_materialization_restore_target(&mut reader, &keys[1]),
        Err(Error::Invariant)
    ));
}

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn required_materialization_dag_gates_followers_and_inspects_only_the_root() {
    let mut admin = connect(DAG);
    let plan = plan();
    let edges = [
        ("leaf".into(), vec!["sibling".into()]),
        ("sibling".into(), vec!["snapshot".into()]),
        ("failed".into(), vec!["snapshot".into()]),
    ];
    let install =
        || PostgresTasks::initialize_preview_materialization_dag(connect(DAG), &plan, &edges);
    assert!(matches!(
        PostgresTasks::initialize_preview_materialization_dag(
            connect(DAG),
            &plan,
            &[("cycle".into(), vec!["cycle".into()])],
        ),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    PostgresTasks::require_fresh_preview_materialization(&mut admin).unwrap();

    // A lost or known-failed producer cannot authorize a follower, and its
    // declared scope is never released. Recreate only the just-created test
    // schema to exercise each independent one-shot graph on the fixture DSN.
    for lost in [false, true] {
        let mut store = install().unwrap();
        let fence = claim(&mut store, &plan);
        if lost {
            admin
                .execute("UPDATE flow_native_v1.attempt SET deadline_ms = 1", &[])
                .unwrap();
        } else {
            store
                .complete(&Completion {
                    fence: fence.clone(),
                    commit: "producer-failed".into(),
                    status: OutcomeStatus::Failed,
                    outcome: failed_outcome(),
                })
                .unwrap();
        }
        for (task, _) in &edges {
            assert!(
                store
                    .claim_preview_materialization(
                        &plan.follower(task).id,
                        &fence.worker_incarnation,
                        60_000,
                    )
                    .unwrap()
                    .is_none()
            );
        }
        let report = PostgresTasks::inspect_preview_materialization(&mut admin, ASSET).unwrap();
        assert_eq!(report.status, if lost { "held" } else { "failed" });
        assert!(report.materialization.is_none() && report.materializations.is_none());
        assert!(admin.query_one(
            "SELECT (SELECT count(*) FROM flow_native_v1.attempt) = 1
                 AND (SELECT count(*) FROM flow_native_v1.write_reservation WHERE NOT released) = 1",
            &[],
        ).unwrap().get::<_, bool>(0));
        drop(store);
        admin
            .batch_execute("DROP SCHEMA flow_native_v1 CASCADE")
            .unwrap();
    }

    let mut store = install().unwrap();
    let worker = store.register_worker("graph-worker").unwrap();
    let failed = plan.follower("failed");
    let sibling = plan.follower("sibling");
    let leaf = plan.follower("leaf");
    let claim = |store: &mut PostgresTasks, id| {
        store
            .claim_preview_materialization(id, &worker, 60_000)
            .unwrap()
    };
    assert!(matches!(install(), Err(Error::UnsupportedFormat)));
    assert!(matches!(
        PostgresTasks::open_local_preview(connect(DAG)),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::attach(connect(DAG), store.deployment().clone()),
        Err(Error::UnsupportedFormat)
    ));
    assert!(matches!(
        PostgresTasks::stage_restore(&mut admin, store.deployment()),
        Err(Error::UnsupportedFormat)
    ));
    for id in [&failed.id, &sibling.id, &leaf.id] {
        assert!(claim(&mut store, id).is_none());
    }
    // Graph metadata is canonical, and an altered follower pin must block
    // even a claim that targets the unchanged producer.
    admin.execute("UPDATE flow_native_v1.invocation SET predecessors = ARRAY['failed'] WHERE task = 'leaf'", &[]).unwrap();
    assert!(matches!(
        store.claim_preview_materialization(&plan.invocation.id, &worker, 60_000),
        Err(Error::Invariant)
    ));
    admin.execute("UPDATE flow_native_v1.invocation SET predecessors = ARRAY['sibling'] WHERE task = 'leaf'", &[]).unwrap();

    let (completion, bundle, reference) = proposal(&mut store, &plan);
    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
    let scalar = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let bypass = Completion {
        outcome: scalar.outcome_digest(),
        ..completion.clone()
    };
    assert!(matches!(
        store.complete_bundle(&bypass, &scalar),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(claim(&mut store, &failed.id).is_none());
    cas.install(BYTES, MAX_ARTIFACT_BYTES, deadline()).unwrap();
    store
        .complete_local_materializations(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    assert!(claim(&mut store, &leaf.id).is_none());
    assert!(store.ready(None, 10).unwrap().ready.is_empty());
    assert!(store.claim(&failed.id, &worker, 60_000).unwrap().is_none());

    let admission = claim(&mut store, &failed.id).unwrap();
    assert_eq!(admission.invocation, failed);
    assert_eq!(admission.predecessors.len(), 1);
    assert_eq!(admission.predecessors[0].commit, completion.commit);
    let wrong_role = Completion {
        fence: admission.fence.clone(),
        commit: "follower-publication".into(),
        ..completion.clone()
    };
    assert!(matches!(
        store.complete_local_materializations(&wrong_role, &bundle, &cas, 0, Instant::now()),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    store
        .complete(&Completion {
            fence: admission.fence,
            commit: "follower-failed".into(),
            status: OutcomeStatus::Failed,
            outcome: failed_outcome(),
        })
        .unwrap();

    let admission = claim(&mut store, &sibling.id).unwrap();
    let scalar_completion = Completion {
        fence: admission.fence,
        commit: "sibling-success".into(),
        status: scalar.status(),
        outcome: scalar.outcome_digest(),
    };
    assert!(matches!(
        store.complete(&scalar_completion),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    store.complete_bundle(&scalar_completion, &scalar).unwrap();
    let admission = claim(&mut store, &leaf.id).unwrap();
    assert_eq!(admission.predecessors[0].commit, scalar_completion.commit);

    // Expiration is passive and does not alter committed root evidence or
    // permit another claim. The existing cancellation API can fence it.
    drop(cas);
    fs::remove_file(
        scratch
            .0
            .join(NAMESPACE)
            .join(reference.local_blob_name().unwrap()),
    )
    .unwrap();
    admin
        .execute(
            "UPDATE flow_native_v1.attempt SET deadline_ms = 1 WHERE task = 'leaf'",
            &[],
        )
        .unwrap();
    drop(admin);
    let mut reader = connect(DAG);
    let inspect = |reader: &mut Client| {
        let report = PostgresTasks::inspect_preview_materialization(reader, ASSET).unwrap();
        assert_eq!(report.status, "succeeded");
        let evidence = report.materialization.unwrap();
        assert_eq!(evidence.commit, completion.commit);
        assert_eq!(evidence.artifact, reference.to_value());
    };
    inspect(&mut reader);
    assert_no_restore_target(&mut reader, ASSET);
    assert_eq!(
        reader
            .query_one(
                "SELECT state FROM flow_native_v1.attempt WHERE task = 'leaf'",
                &[]
            )
            .unwrap()
            .get::<_, &str>(0),
        "active"
    );
    assert!(store.expired(10).unwrap().is_empty());
    assert!(store.recover_expired(&leaf.id).is_err());
    assert!(claim(&mut store, &leaf.id).is_none());
    assert_eq!(
        store.cancel(&leaf.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    drop(store);
    inspect(&mut reader);
}

#[test]
#[ignore = "requires RUSTFLOW_TEST_POSTGRES_PREVIEW_GATED_MATERIALIZATION, a fresh disposable PostgreSQL 16+ database"]
fn prerequisite_gates_producer_attempt_reservation_and_publication() {
    let mut admin = connect(GATED);
    dependent_scalar_claim_controls(&mut admin);
    two_scalar_input_controls(&mut admin);
    artifact_input_controls(&mut admin);
    let keys = [
        ASSET,
        "warehouse:index",
        "warehouse:stats",
        "warehouse:schema",
    ]
    .map(str::to_owned);
    let plan =
        PreviewMaterialization::new_batch("snapshot", &blob_digest(b"gated"), &keys).unwrap();
    let edges = [
        ("leaf".into(), vec!["report".into(), "validate".into()]),
        ("report".into(), vec!["snapshot".into()]),
    ];
    let install = || {
        PostgresTasks::initialize_preview_gated_materialization_dag(
            connect(GATED),
            &plan,
            "validate",
            &edges,
        )
    };
    assert!(matches!(
        PostgresTasks::initialize_preview_gated_materialization_dag(
            connect(GATED),
            &plan,
            "validate",
            &[("extra".into(), vec!["validate".into()])],
        ),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    PostgresTasks::require_fresh_preview_materialization(&mut admin).unwrap();

    let prerequisite = plan.follower("validate");
    let report = plan.follower("report");
    let leaf = plan.follower("leaf");
    let scalar = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let assert_pending = |reader: &mut Client, state: &str, acceptances: i64| {
        for key in &keys {
            let report = PostgresTasks::inspect_preview_materialization(reader, key).unwrap();
            assert_eq!(report.status, "pending");
            assert!(report.materialization.is_none() && report.materializations.is_none());
        }
        assert!(
            reader
                .query_one(
                    "SELECT (SELECT task FROM flow_native_v1.attempt) = 'validate'
                AND (SELECT state FROM flow_native_v1.attempt) = $1
                AND (SELECT count(*) FROM flow_native_v1.acceptance) = $2
                AND (SELECT count(*) FROM flow_native_v1.outcome_outbox) = $2
                AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation)
                AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_anchor)",
                    &[&state, &acceptances],
                )
                .unwrap()
                .get::<_, bool>(0)
        );
    };

    // Each case installs its own one-shot graph. Only reset the schema created
    // by this fixture, after starting with a verified fresh database.
    for case in ["failed", "lost", "succeeded"] {
        let mut store = install().unwrap();
        let worker = store.register_worker("fixture-worker").unwrap();
        let claim = |store: &mut PostgresTasks, id| {
            store
                .claim_preview_materialization(id, &worker, 60_000)
                .unwrap()
        };
        let assert_blocked = |store: &mut PostgresTasks| {
            for id in [&plan.invocation.id, &report.id, &leaf.id] {
                assert!(claim(store, id).is_none());
            }
        };
        assert_blocked(&mut store);
        assert!(store.ready(None, 10).unwrap().ready.is_empty());
        assert!(
            store
                .claim(&prerequisite.id, &worker, 60_000)
                .unwrap()
                .is_none()
        );
        let first = claim(&mut store, &prerequisite.id).unwrap();
        assert_eq!(first.invocation, prerequisite);
        assert!(first.predecessors.is_empty());
        let success = Completion {
            fence: first.fence,
            commit: "prerequisite-success".into(),
            status: scalar.status(),
            outcome: scalar.outcome_digest(),
        };
        assert_blocked(&mut store);
        assert_pending(&mut admin, "active", 0);
        let scratch = Scratch::new();
        let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
        let reference =
            ArtifactRef::local(NAMESPACE, &blob_digest(BYTES), BYTES.len() as u64).unwrap();
        let wrong_bundle = artifact_return(reference);
        assert!(matches!(
            store.complete_local_bundle(
                &Completion {
                    outcome: wrong_bundle.outcome_digest(),
                    ..success.clone()
                },
                &wrong_bundle,
                &cas,
                0,
                Instant::now(),
            ),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        if case != "succeeded" {
            let (state, acceptances) = if case == "failed" {
                let failure = Completion {
                    status: OutcomeStatus::Failed,
                    commit: "prerequisite-failed".into(),
                    outcome: failed_outcome(),
                    ..success.clone()
                };
                assert_eq!(store.complete(&failure).unwrap().completion, failure);
                ("complete", 1)
            } else {
                admin
                    .execute("UPDATE flow_native_v1.attempt SET deadline_ms = 1", &[])
                    .unwrap();
                assert!(matches!(
                    store.complete_bundle(&success, &scalar),
                    Err(Error::Rejected(Rejection::Stale))
                ));
                assert!(store.expired(10).unwrap().is_empty());
                assert!(store.recover_expired(&prerequisite.id).is_err());
                ("active", 0)
            };
            assert!(claim(&mut store, &prerequisite.id).is_none());
            assert_blocked(&mut store);
            assert_eq!(fs::read_dir(scratch.0.join(NAMESPACE)).unwrap().count(), 0);
            drop(store);
            assert_pending(&mut connect(GATED), state, acceptances);
            admin
                .batch_execute("DROP SCHEMA flow_native_v1 CASCADE")
                .unwrap();
            continue;
        }

        // Abort only at COMMIT, after the prerequisite acceptance and event
        // have been written but before they become visible to a claim.
        arm_prerequisite_rollback(&mut admin);
        let Err(Error::Database(error)) = store.complete_bundle(&success, &scalar) else {
            panic!("expected deferred prerequisite commit failure");
        };
        assert_eq!(error.code(), Some(&SqlState::CHECK_VIOLATION));
        assert_blocked(&mut store);
        assert_pending(&mut admin, "active", 0);
        disarm_rollback(&mut admin);
        store.complete_bundle(&success, &scalar).unwrap();

        let producer = claim(&mut store, &plan.invocation.id).unwrap();
        assert_eq!(producer.predecessors.len(), 1);
        assert_eq!(producer.predecessors[0].task, prerequisite.id.task);
        assert_eq!(producer.predecessors[0].commit, success.commit);
        assert_eq!(producer.predecessors[0].outcome, success.outcome);
        let selected = &producer.predecessors[0];
        assert_eq!(
            store.lookup(&selected.commit).unwrap().unwrap().completion,
            success
        );
        let retained = store.lookup_bundle(&selected.commit).unwrap().unwrap();
        assert!(retained.is_inline_ordinary());
        assert_eq!(retained.outcome_digest(), selected.outcome);
        assert_eq!(retained.canonical_bytes(), scalar.canonical_bytes());
        assert!(claim(&mut store, &report.id).is_none());
        assert!(claim(&mut store, &leaf.id).is_none());
        assert!(admin.query_one(
            "SELECT count(*) = 1 FROM flow_native_v1.write_reservation WHERE task = 'snapshot' AND NOT released", &[],
        ).unwrap().get::<_, bool>(0));
        let refs = keys
            .iter()
            .enumerate()
            .map(|(i, key)| {
                (
                    key.clone(),
                    cas.install([i as u8; 512].as_slice(), MAX_ARTIFACT_BYTES, deadline())
                        .unwrap(),
                )
            })
            .collect();
        let bundle = plan.bundle_batch(refs).unwrap();
        let completion = Completion {
            fence: producer.fence,
            commit: "producer-succeeded".into(),
            status: bundle.status(),
            outcome: bundle.outcome_digest(),
        };
        store
            .complete_local_materializations(
                &completion,
                &bundle,
                &cas,
                MAX_ARTIFACT_BYTES,
                deadline(),
            )
            .unwrap();

        // A structurally valid failed prerequisite receipt must invalidate the
        // producer attempt even before any follower exists to check the edge.
        admin.execute(
            "UPDATE flow_native_v1.acceptance SET succeeded = false, bundled = false, bundle = NULL, outcome = $1 WHERE task = 'validate'",
            &[&failed_outcome()],
        ).unwrap();
        assert!(matches!(
            PostgresTasks::inspect_preview_materialization(&mut admin, ASSET),
            Err(Error::Invariant)
        ));
        admin.execute(
            "UPDATE flow_native_v1.acceptance SET succeeded = true, bundled = true, bundle = $1, outcome = $2 WHERE task = 'validate'",
            &[&scalar.canonical_bytes(), &success.outcome],
        ).unwrap();

        assert!(claim(&mut store, &leaf.id).is_none());
        let follower = claim(&mut store, &report.id).unwrap();
        assert_eq!(follower.predecessors[0].commit, completion.commit);
        store
            .complete_bundle(
                &Completion {
                    fence: follower.fence,
                    commit: "report-succeeded".into(),
                    ..success.clone()
                },
                &scalar,
            )
            .unwrap();
        let last = claim(&mut store, &leaf.id).unwrap();
        assert_eq!(last.predecessors.len(), 2);
        assert_eq!(last.predecessors[0].commit, "report-succeeded");
        assert_eq!(last.predecessors[1].commit, success.commit);
        assert!(claim(&mut store, &plan.invocation.id).is_none());
        assert_eq!(
            store.materializations(&completion.commit).unwrap().len(),
            keys.len()
        );
        assert!(matches!(
            PostgresTasks::attach(connect(GATED), store.deployment().clone()),
            Err(Error::UnsupportedFormat)
        ));
        drop(store);
        drop(cas);
        drop(scratch);
        let mut reader = connect(GATED);
        for key in &keys {
            let inspected =
                PostgresTasks::inspect_preview_materialization(&mut reader, key).unwrap();
            assert_eq!(inspected.status, "succeeded");
            let evidence = inspected.materializations.unwrap();
            assert_eq!(evidence.len(), keys.len());
            assert_eq!(evidence[key].commit, completion.commit);
        }
        assert!(matches!(install(), Err(Error::UnsupportedFormat)));
    }
}

fn dependent_scalar_claim_controls(admin: &mut Client) {
    let plan = plan();
    let first = plan.follower("raw").id;
    let second = plan.follower("prepared").id;
    let producer = &plan.invocation.id;
    let chain = DependentScalarPlan::new(
        &plan,
        &first.task,
        &second.task,
        &BTreeMap::from([("record".into(), first.task.clone())]),
        &BTreeMap::from([("amount".into(), second.task.clone())]),
    )
    .unwrap();
    let mut store = PostgresTasks::initialize_preview_dependent_scalar_materialization_dag(
        connect(GATED),
        &plan,
        chain,
    )
    .unwrap();
    let worker = store.register_worker("dependent-fixture").unwrap();
    let claim = |store: &mut PostgresTasks, id: &InvocationId| {
        store.claim_preview_materialization(id, &worker, 60_000)
    };
    assert!(claim(&mut store, &second).unwrap().is_none());
    assert!(claim(&mut store, producer).unwrap().is_none());
    let raw = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Bool(false)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let accepted = Completion {
        fence: claim(&mut store, &first).unwrap().unwrap().fence,
        commit: "dependent-raw".into(),
        outcome: raw.outcome_digest(),
        status: raw.status(),
    };
    store.complete_bundle(&accepted, &raw).unwrap();
    admin
        .execute(
            "UPDATE flow_native_v1.acceptance SET bundled = false, bundle = NULL WHERE task = 'raw'",
            &[],
        )
        .unwrap();
    assert!(matches!(claim(&mut store, &second), Err(Error::Invariant)));
    admin
        .execute(
            "UPDATE flow_native_v1.acceptance SET bundled = true, bundle = $1 WHERE task = 'raw'",
            &[&raw.canonical_bytes()],
        )
        .unwrap();
    let middle = claim(&mut store, &second).unwrap().unwrap();
    assert_eq!(middle.predecessors[0].commit, accepted.commit);
    assert_eq!(
        store.cancel(&second).unwrap(),
        Cancellation::HeldForRecovery
    );
    assert!(claim(&mut store, producer).unwrap().is_none());
    assert!(
        admin
            .query_one(
                "SELECT NOT EXISTS (SELECT 1 FROM flow_native_v1.attempt WHERE task = 'snapshot')
                 AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation)
                 AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_anchor)
                 AND NOT (SELECT is_called FROM flow_native_v1.write_reservation_generation_seq)",
                &[],
            )
            .unwrap()
            .get::<_, bool>(0)
    );
    let report = PostgresTasks::inspect_preview_materialization(admin, ASSET).unwrap();
    assert_eq!(report.status, "pending");
    assert!(report.supplied_inputs.is_none());
    drop(store);
    admin
        .batch_execute("DROP SCHEMA flow_native_v1 CASCADE")
        .unwrap();
}

fn two_scalar_input_controls(admin: &mut Client) {
    let plan = plan();
    let roots = ["right".into(), "left".into()];
    let follower = plan.follower("report");
    let edges = [("report".into(), vec!["snapshot".into(), "right".into()])];
    let install = || {
        PostgresTasks::initialize_preview_two_scalar_materialization_dag(
            connect(GATED),
            &plan,
            &roots,
            &edges,
        )
    };
    for invalid in [&roots[..1], &["left".into(), "left".into()]] {
        assert!(matches!(
            PostgresTasks::initialize_preview_two_scalar_materialization_dag(
                connect(GATED),
                &plan,
                invalid,
                &edges,
            ),
            Err(Error::Rejected(Rejection::Invalid))
        ));
    }
    assert!(matches!(
        PostgresTasks::initialize_preview_two_scalar_materialization_dag(
            connect(GATED),
            &plan,
            &roots,
            &[("report".into(), vec!["left".into()])],
        ),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    PostgresTasks::require_fresh_preview_materialization(admin).unwrap();

    let scalar = |returned| {
        ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(returned),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap()
    };
    let scalars = [scalar(ReturnValue::Bool(false)), scalar(ReturnValue::Null)];
    for (case, first) in [("failed", 0), ("lost", 1), ("succeeded", 0)] {
        let mut store = install().unwrap();
        let worker = store.register_worker("fixture-worker").unwrap();
        let producer = &plan.invocation.id;
        let claim = |store: &mut PostgresTasks, id: &InvocationId| {
            store
                .claim_preview_materialization(id, &worker, 60_000)
                .unwrap()
        };
        let assert_no_reservation = |admin: &mut Client| {
            assert!(admin.query_one(
                "SELECT NOT EXISTS (SELECT 1 FROM flow_native_v1.attempt WHERE task = 'snapshot')
                 AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation)
                 AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_anchor)", &[],
            ).unwrap().get::<_, bool>(0));
        };
        let assert_blocked = |store: &mut PostgresTasks, admin: &mut Client| {
            assert!(claim(store, producer).is_none());
            assert!(claim(store, &follower.id).is_none());
            assert_no_reservation(admin);
            let report = PostgresTasks::inspect_preview_materialization(admin, ASSET).unwrap();
            assert_eq!(report.status, "pending");
            assert!(report.materialization.is_none());
        };
        assert_blocked(&mut store, admin);
        let retained: String = admin
            .query_one(
                "SELECT plan FROM flow_native_v1.preview_materialization_v1",
                &[],
            )
            .unwrap()
            .get(0);
        assert_eq!(
            retained,
            format!(
                r#"{{"assets":["{ASSET}"],"two_scalar_inputs":["left","right"],"followers":[["report",["right","snapshot"]]]}}"#,
            )
        );
        let scratch = Scratch::new();
        let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
        let reference = cas.install(BYTES, MAX_ARTIFACT_BYTES, deadline()).unwrap();
        let artifact = artifact_return(reference.clone());
        let completions: Vec<_> = ["left", "right"]
            .into_iter()
            .zip(&scalars)
            .map(|(task, bundle)| {
                let root = plan.follower(task);
                assert!(store.claim(&root.id, &worker, 60_000).unwrap().is_none());
                let admission = claim(&mut store, &root.id).unwrap();
                assert_eq!(admission.invocation, root);
                assert!(admission.predecessors.is_empty());
                let completion = Completion {
                    fence: admission.fence,
                    commit: format!("{task}-success"),
                    status: bundle.status(),
                    outcome: bundle.outcome_digest(),
                };
                assert!(matches!(
                    store.complete_local_bundle(
                        &Completion {
                            outcome: artifact.outcome_digest(),
                            ..completion.clone()
                        },
                        &artifact,
                        &cas,
                        MAX_ARTIFACT_BYTES,
                        deadline(),
                    ),
                    Err(Error::Rejected(Rejection::Conflict))
                ));
                completion
            })
            .collect();
        assert!(store.ready(None, 10).unwrap().ready.is_empty());
        assert_blocked(&mut store, admin);
        store
            .complete_bundle(&completions[first], &scalars[first])
            .unwrap();
        assert_blocked(&mut store, admin);
        let second = 1 - first;
        let completion = &completions[second];
        match case {
            "failed" => {
                store
                    .complete(&Completion {
                        status: OutcomeStatus::Failed,
                        outcome: failed_outcome(),
                        ..completion.clone()
                    })
                    .unwrap();
                assert_blocked(&mut store, admin);
            }
            "lost" => {
                admin
                    .execute(
                        "UPDATE flow_native_v1.attempt SET deadline_ms = 1 WHERE task = 'left'",
                        &[],
                    )
                    .unwrap();
                assert!(matches!(
                    store.complete_bundle(completion, &scalars[second]),
                    Err(Error::Rejected(Rejection::Stale))
                ));
                assert!(store.recover_expired(&completion.fence.invocation).is_err());
                assert_blocked(&mut store, admin);
            }
            _ => {
                arm_prerequisite_rollback(admin);
                let Err(Error::Database(error)) =
                    store.complete_bundle(completion, &scalars[second])
                else {
                    panic!("expected deferred second root commit failure");
                };
                assert_eq!(error.code(), Some(&SqlState::CHECK_VIOLATION));
                assert!(store.lookup(&completion.commit).unwrap().is_none());
                assert_blocked(&mut store, admin);
                disarm_rollback(admin);
                store.complete_bundle(completion, &scalars[second]).unwrap();

                // A generic success row is insufficient: each root must have
                // its exact canonical scalar bundle, even before reservation.
                for (accepted, scalar) in completions.iter().zip(&scalars) {
                    admin.execute(
                        "UPDATE flow_native_v1.acceptance SET bundled = false, bundle = NULL WHERE commit_id = $1",
                        &[&accepted.commit],
                    ).unwrap();
                    assert!(matches!(
                        store.claim_preview_materialization(producer, &worker, 60_000),
                        Err(Error::Invariant)
                    ));
                    assert_no_reservation(admin);
                    admin.execute(
                        "UPDATE flow_native_v1.acceptance SET bundled = true, bundle = $2 WHERE commit_id = $1",
                        &[&accepted.commit, &scalar.canonical_bytes()],
                    ).unwrap();
                }
                let admission = claim(&mut store, producer).unwrap();
                assert_eq!(admission.predecessors.len(), 2);
                for (evidence, accepted) in admission.predecessors.iter().zip(&completions) {
                    assert_eq!(evidence.task, accepted.fence.invocation.task);
                    assert_eq!(evidence.commit, accepted.commit);
                    assert_eq!(evidence.outcome, accepted.outcome);
                }
                assert!(claim(&mut store, &follower.id).is_none());
                let bundle = plan.bundle(reference).unwrap();
                let done = Completion {
                    fence: admission.fence,
                    commit: "two-root-producer".into(),
                    status: bundle.status(),
                    outcome: bundle.outcome_digest(),
                };
                store
                    .complete_local_materializations(
                        &done,
                        &bundle,
                        &cas,
                        MAX_ARTIFACT_BYTES,
                        deadline(),
                    )
                    .unwrap();
                let follower = claim(&mut store, &follower.id).unwrap();
                assert_eq!(follower.predecessors[0].commit, completions[1].commit);
                assert_eq!(follower.predecessors[1].commit, done.commit);
                let report = PostgresTasks::inspect_preview_materialization(admin, ASSET).unwrap();
                assert_eq!(report.status, "succeeded");
                assert_eq!(report.materialization.unwrap().commit, done.commit);
            }
        }
        let deployment = store.deployment().clone();
        assert!(matches!(
            PostgresTasks::attach(connect(GATED), deployment.clone()),
            Err(Error::UnsupportedFormat)
        ));
        assert!(matches!(
            PostgresTasks::stage_restore(admin, &deployment),
            Err(Error::UnsupportedFormat)
        ));
        assert!(matches!(install(), Err(Error::UnsupportedFormat)));
        drop(store);
        admin
            .batch_execute("DROP SCHEMA flow_native_v1 CASCADE")
            .unwrap();
    }
}

fn artifact_return(reference: ArtifactRef) -> ResultBundle {
    ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap()
}

// Run on the original gated fixture/DSN, before the scalar/batch controls.
fn artifact_input_controls(admin: &mut Client) {
    PostgresTasks::require_fresh_preview_materialization(admin).unwrap();
    let edges = [("report".into(), vec!["snapshot".into()])];
    let keys = [ASSET, "warehouse:other"];
    let plan = PreviewMaterialization::new_batch(
        "snapshot",
        &plan().invocation.id.revision,
        &keys.map(str::to_owned),
    )
    .unwrap();
    let prerequisite = plan.artifact_prerequisite("validate");
    let follower = plan.follower("report");
    let install = |plan: &PreviewMaterialization| {
        PostgresTasks::initialize_preview_artifact_input_materialization_dag(
            connect(GATED),
            plan,
            "validate",
            &edges,
        )
    };

    for case in ["failed", "lost", "scalar", "artifact"] {
        let mut store = install(&plan).unwrap();
        let worker = store.register_worker("fixture-worker").unwrap();
        let claim = |store: &mut PostgresTasks, id| {
            store
                .claim_preview_materialization(id, &worker, 60_000)
                .unwrap()
        };
        assert!(store.ready(None, 10).unwrap().ready.is_empty());
        assert!(
            store
                .claim(&prerequisite.id, &worker, 60_000)
                .unwrap()
                .is_none()
        );
        assert!(claim(&mut store, &plan.invocation.id).is_none());
        assert!(claim(&mut store, &follower.id).is_none());
        let seed = claim(&mut store, &prerequisite.id).unwrap();
        assert_eq!(seed.invocation, prerequisite);
        assert!(seed.predecessors.is_empty());
        let scratch = Scratch::new();
        let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
        let reference =
            ArtifactRef::local(NAMESPACE, &blob_digest(BYTES), BYTES.len() as u64).unwrap();
        let artifact = artifact_return(reference.clone());
        let scalar = ResultBundle::new(
            NAMESPACE,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Bool(false)),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap();
        let selected = if case == "scalar" { &scalar } else { &artifact };
        let input = Completion {
            fence: seed.fence,
            commit: "seed".into(),
            status: selected.status(),
            outcome: selected.outcome_digest(),
        };
        let accept = |store: &mut PostgresTasks| {
            store.complete_local_bundle(&input, &artifact, &cas, MAX_ARTIFACT_BYTES, deadline())
        };
        let pending = |reader: &mut Client| {
            let report = PostgresTasks::inspect_preview_materialization(reader, ASSET).unwrap();
            assert_eq!(report.status, "pending");
            assert!(report.materialization.is_none() && report.materializations.is_none());
            assert!(
                reader
                    .query_one(
                        "SELECT (SELECT count(*) FROM flow_native_v1.attempt) = 1
                 AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation)
                 AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_anchor)",
                        &[],
                    )
                    .unwrap()
                    .get::<_, bool>(0)
            );
        };

        if matches!(case, "failed" | "lost") {
            if case == "failed" {
                store
                    .complete(&Completion {
                        status: OutcomeStatus::Failed,
                        outcome: failed_outcome(),
                        ..input.clone()
                    })
                    .unwrap();
            } else {
                assert_eq!(
                    cas.install(BYTES, MAX_ARTIFACT_BYTES, deadline()).unwrap(),
                    reference
                );
                admin
                    .execute("UPDATE flow_native_v1.attempt SET deadline_ms = 1", &[])
                    .unwrap();
                assert!(matches!(
                    accept(&mut store),
                    Err(Error::Rejected(Rejection::Stale))
                ));
                assert!(store.expired(10).unwrap().is_empty());
                assert!(store.recover_expired(&prerequisite.id).is_err());
            }
            assert!(claim(&mut store, &plan.invocation.id).is_none());
            assert!(claim(&mut store, &prerequisite.id).is_none());
            drop(store);
            pending(&mut connect(GATED));
            admin
                .batch_execute("DROP SCHEMA flow_native_v1 CASCADE")
                .unwrap();
            continue;
        }

        let object = scratch
            .0
            .join(NAMESPACE)
            .join(reference.local_blob_name().unwrap());
        if case == "artifact" {
            assert!(matches!(
                store.complete(&input),
                Err(Error::Rejected(Rejection::Conflict))
            ));
            assert!(matches!(
                accept(&mut store),
                Err(Error::Artifact(flow_model::Error("ARTIFACT_UNAVAILABLE")))
            ));
            fs::write(&object, vec![0; BYTES.len()]).unwrap();
            fs::set_permissions(&object, Permissions::from_mode(0o400)).unwrap();
            assert!(matches!(
                accept(&mut store),
                Err(Error::Artifact(flow_model::Error(
                    "ARTIFACT_DIGEST_MISMATCH"
                )))
            ));
            assert_unpublished(&store, &input);
            assert!(claim(&mut store, &plan.invocation.id).is_none());
            pending(admin);
            fs::remove_file(&object).unwrap();
            assert_eq!(
                cas.install(BYTES, MAX_ARTIFACT_BYTES, deadline()).unwrap(),
                reference
            );
            assert_eq!(accept(&mut store).unwrap().completion, input);
        } else {
            assert_eq!(
                store.complete_bundle(&input, &scalar).unwrap().completion,
                input
            );
        }
        let producer = claim(&mut store, &plan.invocation.id).unwrap();
        let [evidence] = &producer.predecessors[..] else {
            panic!("one exact prerequisite")
        };
        assert_eq!(evidence.task, prerequisite.id.task);
        assert_eq!(
            store.lookup(&evidence.commit).unwrap().unwrap().completion,
            input
        );
        let retained = store.lookup_bundle(&evidence.commit).unwrap().unwrap();
        assert_eq!(retained.outcome_digest(), evidence.outcome);
        assert_eq!(retained.canonical_bytes(), selected.canonical_bytes());
        assert!(store.materializations(&input.commit).unwrap().is_empty());
        if case == "artifact" {
            assert_eq!(
                cas.read_verified(&reference, MAX_ARTIFACT_BYTES, deadline())
                    .unwrap(),
                BYTES
            );
        }

        let reject_artifact = |store: &mut PostgresTasks, fence| {
            let wrong = Completion {
                fence,
                commit: "wrong-role".into(),
                status: artifact.status(),
                outcome: artifact.outcome_digest(),
            };
            assert!(matches!(
                store.complete_local_bundle(&wrong, &artifact, &cas, 0, Instant::now()),
                Err(Error::Rejected(Rejection::Conflict))
            ));
        };
        reject_artifact(&mut store, producer.fence.clone());
        assert!(claim(&mut store, &follower.id).is_none());
        let outputs = keys
            .into_iter()
            .enumerate()
            .map(|(i, key)| {
                let bytes = vec![i as u8; (MAX_ARTIFACT_BYTES / 2) as usize];
                let reference = cas
                    .install(bytes.as_slice(), MAX_ARTIFACT_BYTES, deadline())
                    .unwrap();
                (key.to_owned(), reference)
            })
            .collect();
        let output = plan.bundle_batch(outputs).unwrap();
        let publication = Completion {
            fence: producer.fence,
            commit: "published".into(),
            status: output.status(),
            outcome: output.outcome_digest(),
        };
        store
            .complete_local_materializations(
                &publication,
                &output,
                &cas,
                MAX_ARTIFACT_BYTES,
                deadline(),
            )
            .unwrap();
        let control = claim(&mut store, &follower.id).unwrap();
        assert_eq!(control.predecessors[0].commit, publication.commit);
        reject_artifact(&mut store, control.fence.clone());
        store
            .complete_bundle(
                &Completion {
                    fence: control.fence,
                    commit: "follower".into(),
                    status: scalar.status(),
                    outcome: scalar.outcome_digest(),
                },
                &scalar,
            )
            .unwrap();
        if case == "artifact" {
            admin
                .execute(
                    "UPDATE flow_native_v1.acceptance SET bundle = $1 WHERE commit_id = $2",
                    &[&scalar.canonical_bytes(), &input.commit],
                )
                .unwrap();
            assert!(matches!(
                store.lookup_bundle(&input.commit),
                Err(Error::Invariant)
            ));
            assert!(matches!(
                PostgresTasks::inspect_preview_materialization(admin, ASSET),
                Err(Error::Invariant)
            ));
            admin
                .execute(
                    "UPDATE flow_native_v1.acceptance SET bundle = $1 WHERE commit_id = $2",
                    &[&artifact.canonical_bytes(), &input.commit],
                )
                .unwrap();
            fs::remove_file(&object).unwrap();
            assert_eq!(
                store
                    .complete_local_bundle(&input, &artifact, &cas, 0, Instant::now())
                    .unwrap()
                    .completion,
                input
            );
            assert_eq!(
                store
                    .lookup_bundle(&input.commit)
                    .unwrap()
                    .unwrap()
                    .canonical_bytes(),
                artifact.canonical_bytes()
            );
        }
        assert!(matches!(
            PostgresTasks::attach(connect(GATED), store.deployment().clone()),
            Err(Error::UnsupportedFormat)
        ));
        assert!(matches!(
            PostgresTasks::stage_restore(admin, store.deployment()),
            Err(Error::UnsupportedFormat)
        ));
        drop(store);
        drop(cas);
        drop(scratch);
        let mut reader = connect(GATED);
        for key in keys {
            let inspected =
                PostgresTasks::inspect_preview_materialization(&mut reader, key).unwrap();
            assert_eq!(inspected.status, "succeeded");
            assert_eq!(inspected.asset, key);
            assert!(inspected.materialization.is_none());
            let batch = inspected.materializations.unwrap();
            assert_eq!(batch.len(), keys.len());
            assert!(
                keys.iter()
                    .all(|key| batch[*key].commit == publication.commit)
            );
            assert_ne!(batch[keys[0]].id, batch[keys[1]].id);
        }
        admin
            .batch_execute("DROP SCHEMA flow_native_v1 CASCADE")
            .unwrap();
    }
}

const PARTIAL: &str = "RUSTFLOW_TEST_POSTGRES_PREVIEW_MATERIALIZATION_PARTIAL";

/// R32-P08: physical output writes that only partly succeed stay outside the
/// native bundle; the live original fence converges on exactly one set.
#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn partial_physical_batch_publishes_nothing_then_converges_on_one_set() {
    let mut admin = connect(PARTIAL);
    let keys = [ASSET, "warehouse:index", "warehouse:stats"].map(str::to_owned);
    let plan = PreviewMaterialization::new_batch(
        "snapshot",
        &blob_digest(b"preview partial physical writes"),
        &keys,
    )
    .unwrap();
    let mut store =
        PostgresTasks::initialize_preview_materialization(connect(PARTIAL), &plan).unwrap();
    let fence = claim(&mut store, &plan);
    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
    let payloads = |version: &str| -> BTreeMap<String, Vec<u8>> {
        keys.iter()
            .map(|key| (key.clone(), format!("{key}/{version}").into_bytes()))
            .collect()
    };
    let references = |values: &BTreeMap<String, Vec<u8>>| -> BTreeMap<String, ArtifactRef> {
        values
            .iter()
            .map(|(key, bytes)| {
                let digest = blob_digest(bytes);
                let reference = ArtifactRef::local(NAMESPACE, &digest, bytes.len() as u64);
                (key.clone(), reference.unwrap())
            })
            .collect()
    };
    let blob = |reference: &ArtifactRef| {
        scratch
            .0
            .join(NAMESPACE)
            .join(reference.local_blob_name().unwrap())
    };
    let values = payloads("v1");
    let refs = references(&values);
    let bundle = plan.bundle_batch(refs.clone()).unwrap();
    let completion = Completion {
        fence: fence.clone(),
        commit: "partial-physical".into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    let proposed = |proposal: &ResultBundle| Completion {
        outcome: proposal.outcome_digest(),
        ..completion.clone()
    };
    let publish = |store: &mut PostgresTasks, completion: &Completion, proposal: &ResultBundle| {
        store.complete_local_materializations(
            completion,
            proposal,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline(),
        )
    };
    let counts = |admin: &mut Client| -> (i64, i64, i64, bool) {
        let row = admin
            .query_one(
                "SELECT (SELECT count(*) FROM flow_native_v1.acceptance),
                        (SELECT count(*) FROM flow_native_v1.outcome_outbox),
                        (SELECT count(*) FROM flow_native_v1.attempt),
                        (SELECT bool_and(released) FROM flow_native_v1.write_reservation)",
                &[],
            )
            .unwrap();
        (row.get(0), row.get(1), row.get(2), row.get(3))
    };
    let assert_no_set = |admin: &mut Client, store: &PostgresTasks| {
        assert_unpublished(store, &completion);
        assert_eq!(counts(admin), (0, 0, 1, false));
        for key in &keys {
            let report = PostgresTasks::inspect_preview_materialization(admin, key).unwrap();
            assert_eq!(report.status, "in_flight", "{key}");
            assert!(report.materialization.is_none() && report.materializations.is_none());
            assert_no_restore_target(admin, key);
        }
    };

    // Physical writes proceed in the runner's key order. Every durable prefix,
    // including none, leaves the exact full proposal unacceptable.
    let order: Vec<&String> = values.keys().collect();
    for installed in 0..order.len() {
        if installed > 0 {
            let key = order[installed - 1];
            assert_eq!(
                cas.install(values[key].as_slice(), MAX_ARTIFACT_BYTES, deadline())
                    .unwrap(),
                refs[key]
            );
        }
        assert!(matches!(
            publish(&mut store, &completion, &bundle),
            Err(Error::Artifact(flow_model::Error("ARTIFACT_UNAVAILABLE")))
        ));
        assert_no_set(&mut admin, &store);
    }
    // The durable outputs cannot be proposed as the accepted set either.
    let last = refs[order[order.len() - 1]].clone();
    let durable = bundle
        .materialized_outputs()
        .unwrap()
        .iter()
        .filter(|output| !matches!(&output.coverage, Coverage::Materialized(r) if *r == last))
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(durable.len(), keys.len() - 1);
    let prefix = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: None,
            outputs: durable,
            checks: vec![],
        },
    )
    .unwrap();
    assert!(matches!(
        publish(&mut store, &proposed(&prefix), &prefix),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    // Damaged bytes at the last slot's path are not a completed write.
    fs::write(blob(&last), b"torn").unwrap();
    assert!(matches!(
        publish(&mut store, &completion, &bundle),
        Err(Error::Artifact(_))
    ));
    assert_no_set(&mut admin, &store);
    fs::remove_file(blob(&last)).unwrap();

    let key = order[order.len() - 1];
    cas.install(values[key].as_slice(), MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    let receipt = publish(&mut store, &completion, &bundle).unwrap();
    assert_eq!(receipt.completion, completion);
    assert_eq!(publish(&mut store, &completion, &bundle).unwrap(), receipt);

    // Alternative bytes are durable, verified and still not a second set.
    let other = payloads("v2");
    for bytes in other.values() {
        cas.install(bytes.as_slice(), MAX_ARTIFACT_BYTES, deadline())
            .unwrap();
    }
    let replacement = plan.bundle_batch(references(&other)).unwrap();
    // Same commit with other bytes conflicts; any other commit is stale.
    for (candidate, proposal, expected) in [
        (proposed(&replacement), &replacement, Rejection::Conflict),
        (
            Completion {
                commit: "second-set".into(),
                ..proposed(&replacement)
            },
            &replacement,
            Rejection::Stale,
        ),
        (
            Completion {
                commit: "second-set".into(),
                ..completion.clone()
            },
            &bundle,
            Rejection::Stale,
        ),
    ] {
        assert!(
            matches!(
                publish(&mut store, &candidate, proposal),
                Err(Error::Rejected(actual)) if actual == expected
            ),
            "{candidate:?}"
        );
    }
    assert!(matches!(
        store.complete(&Completion {
            commit: "failed-after-accept".into(),
            status: OutcomeStatus::Failed,
            outcome: failed_outcome(),
            ..completion.clone()
        }),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let worker = store.register_worker("second-worker").unwrap();
    assert!(
        store
            .claim_preview_materialization(&plan.invocation.id, &worker, 60_000)
            .unwrap()
            .is_none()
    );

    assert_eq!(counts(&mut admin), (1, 1, 1, true));
    assert_eq!(
        store.pending_outcomes(10).unwrap(),
        [completion.commit.as_str()]
    );
    assert!(store.lookup("second-set").unwrap().is_none());
    let records = store.materializations(&completion.commit).unwrap();
    assert_eq!(records.len(), keys.len());
    for key in &keys {
        let report = PostgresTasks::inspect_preview_materialization(&mut admin, key).unwrap();
        assert_eq!((&report.asset, report.status), (key, "succeeded"));
        let evidence = report.materializations.unwrap();
        assert_eq!(evidence.len(), keys.len());
        for (key, reference) in &refs {
            assert_eq!(evidence[key].commit, completion.commit);
            assert_eq!(evidence[key].artifact, reference.to_value());
        }
    }
    // Unreferenced alternative bytes remain orphans; no record points at them.
    for reference in references(&other).values() {
        assert!(blob(reference).is_file());
        assert!(records.iter().all(|record| &record.artifact != reference));
    }
}

const PLACED: &str = "RUSTFLOW_TEST_POSTGRES_PREVIEW_MATERIALIZATION_PLACED";

/// A placed standalone multi-output producer is one executable unit: native
/// claim enforces its one binding and acceptance is the ordinary batch.
#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn placed_batch_admits_one_eligible_worker_and_accepts_every_output_atomically() {
    use flow_core::worker_policy::{DefinitionRevision, Ineligible, WorkerFacts};
    use flow_store_postgres::{PlacementDenial, PolicySnapshot, TaskPlacement};
    use std::collections::BTreeSet;

    let labels = |values: &[&str]| {
        values
            .iter()
            .map(|&v| v.to_owned())
            .collect::<BTreeSet<_>>()
    };
    let keys = [ASSET, "warehouse:index"].map(str::to_owned);
    let plan = PreviewMaterialization::new_batch("snapshot", &blob_digest(b"placed batch"), &keys)
        .unwrap();
    let supported = BTreeSet::from([DefinitionRevision {
        task: "snapshot".into(),
        revision: plan.invocation.definition.clone(),
    }]);
    let facts = |slot: &str, capabilities| WorkerFacts {
        slot: slot.into(),
        supported: supported.clone(),
        capabilities,
        ..WorkerFacts::default()
    };
    let snapshot = PolicySnapshot {
        tasks: BTreeSet::from(["snapshot".to_owned()]),
        workers: BTreeMap::from([
            ("archive".into(), facts("archive", labels(&["write"]))),
            (
                "writer".into(),
                facts("writer", labels(&["write", "artifact:managed"])),
            ),
        ]),
        ..PolicySnapshot::default()
    };
    let binding = TaskPlacement {
        runtime: None,
        task: "snapshot".into(),
        capabilities: labels(&["write", "artifact:managed"]),
    };
    let selected = PreviewMaterialization::new_subset_batch(
        "snapshot",
        &blob_digest(b"placed batch"),
        &[
            ASSET.into(),
            "warehouse:index".into(),
            "warehouse:other".into(),
        ],
        &[ASSET.into()],
    )
    .unwrap();
    assert!(
        PostgresTasks::initialize_placed_preview_materialization(
            connect(PLACED),
            &selected,
            &binding,
            &snapshot
        )
        .is_err()
    );
    let (mut store, revision, incarnations) =
        PostgresTasks::initialize_placed_preview_materialization(
            connect(PLACED),
            &plan,
            &binding,
            &snapshot,
        )
        .unwrap();
    assert_eq!(revision, 1);
    let mut admin = connect(PLACED);
    let count = |admin: &mut Client, sql: &str| admin.query_one(sql, &[]).unwrap().get::<_, i64>(0);
    let id = &plan.invocation.id;
    for _ in 0..2 {
        assert!(matches!(
            store.claim_preview_materialization(id, &incarnations["archive"], 60_000),
            Err(Error::PlacementDenied(PlacementDenial::Incompatible(reasons)))
                if reasons == [Ineligible::MissingCapability("artifact:managed".into())]
        ));
    }
    assert_eq!(
        count(&mut admin, "SELECT count(*) FROM flow_native_v1.attempt"),
        0
    );
    assert_eq!(
        count(
            &mut admin,
            "SELECT count(*) FROM flow_native_v1.write_reservation"
        ),
        0
    );
    for key in &keys {
        assert_eq!(
            PostgresTasks::inspect_preview_materialization(&mut admin, key)
                .unwrap()
                .status,
            "pending"
        );
    }
    let admission = store
        .claim_preview_materialization(id, &incarnations["writer"], 60_000)
        .unwrap()
        .unwrap();
    assert!(
        store
            .claim_preview_materialization(id, &incarnations["writer"], 60_000)
            .unwrap()
            .is_none()
    );
    let row = admin
        .query_one(
            "SELECT a.placement_revision, w.logical_id FROM flow_native_v1.attempt a
             JOIN flow_native_v1.worker w ON w.incarnation = a.worker",
            &[],
        )
        .unwrap();
    assert_eq!(
        (row.get::<_, i64>(0), row.get::<_, String>(1)),
        (1, "writer".into())
    );
    assert_eq!(
        PostgresTasks::inspect_preview_materialization(&mut admin, ASSET)
            .unwrap()
            .status,
        "in_flight"
    );

    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
    let refs: BTreeMap<_, _> = keys
        .iter()
        .map(|key| {
            (
                key.clone(),
                cas.install(key.as_bytes(), MAX_ARTIFACT_BYTES, deadline())
                    .unwrap(),
            )
        })
        .collect();
    let bundle = plan.bundle_batch(refs.clone()).unwrap();
    let completion = Completion {
        fence: admission.fence,
        commit: "placed-batch".into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    let partial = PreviewMaterialization::new_batch(
        "snapshot",
        &blob_digest(b"placed batch"),
        &[ASSET.to_owned()],
    )
    .unwrap()
    .bundle(refs[ASSET].clone())
    .unwrap();
    assert!(
        store
            .complete_local_materializations(
                &Completion {
                    outcome: partial.outcome_digest(),
                    ..completion.clone()
                },
                &partial,
                &cas,
                MAX_ARTIFACT_BYTES,
                deadline(),
            )
            .is_err()
    );
    assert_unpublished(&store, &completion);
    store
        .complete_local_materializations(&completion, &bundle, &cas, MAX_ARTIFACT_BYTES, deadline())
        .unwrap();
    for key in &keys {
        let report = PostgresTasks::inspect_preview_materialization(&mut admin, key).unwrap();
        assert_eq!(report.status, "succeeded");
        assert_eq!(report.materializations.unwrap().len(), 2);
    }
    assert_eq!(
        count(&mut admin, "SELECT count(*) FROM flow_native_v1.attempt"),
        1
    );
    assert_eq!(
        count(&mut admin, "SELECT count(*) FROM flow_native_v1.acceptance"),
        1
    );
}

const STAGING_RETRY: &str = "RUSTFLOW_TEST_POSTGRES_PREVIEW_MATERIALIZATION_STAGING_RETRY";

/// A classified staging failure on the live fence of a standalone batch with
/// one pinned fixed retry ends that attempt with its audit; only a claim after
/// the delay takes a new fence under the same reservation, the old fence can
/// never publish, and the spent budget leaves a second failure in flight.
#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn staging_retry_takes_one_new_fence_after_the_delay_under_the_same_reservation() {
    use flow_model::ordinary_retry::RetryPolicy;

    const DELAY_MS: u32 = 400;
    let keys = [ASSET, "warehouse:index", "warehouse:stats"].map(str::to_owned);
    let revision = blob_digest(b"preview staging retry");
    let plan = PreviewMaterialization::new_batch("snapshot", &revision, &keys).unwrap();
    let single = PreviewMaterialization::new("snapshot", &revision, ASSET).unwrap();
    let mut wider = RetryPolicy::fixed(DELAY_MS);
    wider.max_retries = 2;
    for (plan, policy) in [(&single, RetryPolicy::fixed(DELAY_MS)), (&plan, wider)] {
        assert!(
            PostgresTasks::initialize_preview_materialization_with_retry(
                connect(STAGING_RETRY),
                plan,
                policy,
            )
            .is_err()
        );
    }
    let mut store = PostgresTasks::initialize_preview_materialization_with_retry(
        connect(STAGING_RETRY),
        &plan,
        RetryPolicy::fixed(DELAY_MS),
    )
    .unwrap();
    let mut admin = connect(STAGING_RETRY);
    let status = |admin: &mut Client| {
        let statuses: Vec<_> = keys
            .iter()
            .map(|key| {
                PostgresTasks::inspect_preview_materialization(admin, key)
                    .unwrap()
                    .status
            })
            .collect();
        assert!(statuses.windows(2).all(|pair| pair[0] == pair[1]));
        statuses[0]
    };
    let id = &plan.invocation.id;
    let first = claim(&mut store, &plan);
    assert_eq!(first.epoch, 1);
    assert_eq!(status(&mut admin), "in_flight");

    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
    let refs: BTreeMap<_, _> = keys
        .iter()
        .map(|key| {
            let bytes = format!("{key}/retry").into_bytes();
            cas.install(bytes.as_slice(), MAX_ARTIFACT_BYTES, deadline())
                .unwrap();
            (
                key.clone(),
                ArtifactRef::local(NAMESPACE, &blob_digest(&bytes), bytes.len() as u64).unwrap(),
            )
        })
        .collect();
    let bundle = plan.bundle_batch(refs).unwrap();
    let completion = |fence: &Fence| Completion {
        fence: fence.clone(),
        commit: format!("staging-retry-{}", fence.epoch),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };

    // The live first attempt spends the one retry; an exact replay is history.
    assert!(
        store
            .record_preview_materialization_staging_retry(&first)
            .unwrap()
    );
    assert!(
        store
            .record_preview_materialization_staging_retry(&first)
            .unwrap()
    );
    assert_eq!(status(&mut admin), "retry_waiting");
    let other = store.register_worker("retry-worker").unwrap();
    assert!(
        store
            .claim_preview_materialization(id, &other, 60_000)
            .unwrap()
            .is_none()
    );
    // The fenced first attempt can never publish.
    assert!(matches!(
        store.complete_local_materializations(
            &completion(&first),
            &bundle,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_unpublished(&store, &completion(&first));

    std::thread::sleep(Duration::from_millis(u64::from(DELAY_MS) + 100));
    let second = store
        .claim_preview_materialization(id, &other, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    assert_eq!(second.epoch, 2);
    assert_ne!(second.attempt, first.attempt);
    assert_eq!(status(&mut admin), "in_flight");
    let row = admin
        .query_one(
            "SELECT (SELECT count(*) FROM flow_native_v1.write_reservation),
                    (SELECT count(*) FROM flow_native_v1.write_reservation WHERE epoch = 1 AND NOT released),
                    (SELECT string_agg(state, ',' ORDER BY epoch) FROM flow_native_v1.attempt)",
            &[],
        )
        .unwrap();
    assert_eq!(
        (
            row.get::<_, i64>(0),
            row.get::<_, i64>(1),
            row.get::<_, String>(2)
        ),
        (1, 1, "retry_scheduled,active".into())
    );
    // The spent budget never schedules a second retry.
    assert!(
        !store
            .record_preview_materialization_staging_retry(&second)
            .unwrap()
    );
    assert_eq!(status(&mut admin), "in_flight");
    assert!(matches!(
        store.complete_local_materializations(
            &completion(&first),
            &bundle,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(Error::Rejected(Rejection::Stale))
    ));
    store
        .complete_local_materializations(
            &completion(&second),
            &bundle,
            &cas,
            MAX_ARTIFACT_BYTES,
            deadline(),
        )
        .unwrap();
    assert_eq!(status(&mut admin), "succeeded");
    for key in &keys {
        let report = PostgresTasks::inspect_preview_materialization(&mut admin, key).unwrap();
        let all = report.materializations.unwrap();
        assert_eq!(all.len(), keys.len());
        assert!(
            all.values()
                .all(|evidence| evidence.commit == "staging-retry-2")
        );
    }
    let row = admin
        .query_one(
            "SELECT bool_and(released), count(*) FROM flow_native_v1.write_reservation",
            &[],
        )
        .unwrap();
    assert_eq!((row.get::<_, bool>(0), row.get::<_, i64>(1)), (true, 1));
    assert!(
        store
            .claim_preview_materialization(id, &other, 60_000)
            .unwrap()
            .is_none()
    );
}
