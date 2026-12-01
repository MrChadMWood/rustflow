#![cfg(target_os = "linux")]

use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{Completion, Deployment, Rejection, TaskCommands},
    result_bundle::ResultBundle,
};
use flow_store::{
    native_artifacts::LocalArtifacts,
    native_task::{
        local_preview::{MAX_ARTIFACT_BYTES, NAMESPACE},
        preview_materialization::PreviewMaterialization,
    },
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls, error::SqlState};
use std::{
    fs::{self, DirBuilder, Permissions},
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::PathBuf,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const ASSET: &str = "warehouse:daily/snapshot";
const BYTES: &[u8] = b"exact materialized bytes";
const PUBLICATION: &str = "RUSTFLOW_TEST_POSTGRES_PREVIEW_MATERIALIZATION";
const LOST: &str = "RUSTFLOW_TEST_POSTGRES_PREVIEW_MATERIALIZATION_LOST";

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
    let reference = ArtifactRef::local(NAMESPACE, &blob_digest(BYTES), BYTES.len() as u64).unwrap();
    let bundle = plan.bundle(reference.clone()).unwrap();
    let completion = Completion {
        fence: admission.fence,
        commit: "fixture-materialization".into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    (completion, bundle, reference)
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

    let (completion, bundle, reference) = proposal(&mut store, &plan);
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

    admin.batch_execute("DROP TRIGGER fixture_abort ON flow_native_v1.acceptance; DROP FUNCTION flow_native_v1.fixture_abort();").unwrap();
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
