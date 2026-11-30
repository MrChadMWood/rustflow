#![cfg(target_os = "linux")]

use std::{
    fs::{self, DirBuilder, Permissions},
    io::Cursor,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::PathBuf,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use flow_model::{
    Error as ArtifactError,
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{
        Completion, Deployment, Invocation, InvocationId, LossPolicy, Rejection, TaskCommands,
    },
    ordinary_retry::RetryPolicy,
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::{
    artifact_verification::{S3VersionRead, S3VersionReadError, S3VersionReader},
    native_artifacts::LocalArtifacts,
    native_task::local_preview::{
        MAX_ARTIFACT_BYTES, NAMESPACE, RUN, artifact_output_contract, output_contract,
    },
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls, error::SqlState};

const BYTES: &[u8] = b"exact local preview bytes";

struct FixtureReader;

impl S3VersionReader for FixtureReader {
    type Body = Cursor<&'static [u8]>;

    fn workspace(&self) -> &str {
        NAMESPACE
    }

    fn bucket(&self) -> &str {
        "fixture-bucket"
    }

    fn get_version(
        &self,
        _: &str,
        version: &str,
        _: u64,
        _: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        Ok(S3VersionRead {
            returned_version_id: Some(version.to_owned()),
            body: Cursor::new(BYTES),
        })
    }
}

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("native-pg-cas-{}-{nonce}", std::process::id(),));
        DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn connect() -> Client {
    let mut config: Config = std::env::var("RUSTFLOW_TEST_POSTGRES_LOCAL_ARTIFACT_BUNDLE")
        .expect("dedicated fresh fixture database")
        .parse()
        .expect("local fixture config");
    config
        .connect_timeout(Duration::from_secs(5))
        .options("-c lock_timeout=3000 -c statement_timeout=10000")
        .connect(NoTls)
        .expect("local fixture connection")
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(10)
}

fn bundle(reference: ArtifactRef) -> ResultBundle {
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

#[test]
#[ignore = "requires a dedicated fresh disposable PostgreSQL 16+ database"]
fn local_artifact_completion_verifies_and_publishes_only_exact_fenced_history() {
    let mut admin = connect();
    let mut store = PostgresTasks::initialize_local_preview(connect()).unwrap();
    let deployment = store.deployment().clone();
    let reader = PostgresTasks::open_local_preview(connect()).unwrap();
    let revision = blob_digest(b"fixture preview");
    let artifact = Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: "artifact".into(),
        },
        definition: revision,
        inputs: blob_digest(b"fixture input"),
        output_contract: artifact_output_contract(),
        loss_policy: LossPolicy::Hold,
    };
    store
        .submit_preview_retry(&artifact, &[], Some(RetryPolicy { delay_ms: 1 }))
        .unwrap();
    // Refuse before there is any acceptance or even a claim, preserving authority.
    assert!(matches!(
        PostgresTasks::stage_restore(&mut admin, &deployment),
        Err(Error::UnsupportedFormat)
    ));
    let mut scalar = artifact.clone();
    scalar.id.task = "scalar".into();
    scalar.output_contract = output_contract();
    store.submit(&scalar).unwrap();
    let mut scoped = artifact.clone();
    scoped.id.task = "scoped".into();
    let writes = WriteSet::new(
        StableKey::new(NAMESPACE).unwrap(),
        &[WriteScope::Resource(
            StableKey::new("fixture-resource").unwrap(),
        )],
    )
    .unwrap();
    store.submit_scoped(&scoped, &writes).unwrap();
    let worker = store.register_worker("bundle-fixture").unwrap();
    let artifact_fence = store
        .claim(&artifact.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let scalar_fence = store
        .claim(&scalar.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let scoped_fence = store
        .claim(&scoped.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;

    let scratch = Scratch::new();
    let cas = LocalArtifacts::initialize(&scratch.0, NAMESPACE).unwrap();
    let digest = blob_digest(BYTES);
    let reference = ArtifactRef::local(NAMESPACE, &digest, BYTES.len() as u64).unwrap();
    let exact = bundle(reference.clone());
    let oversized = bundle(ArtifactRef::local(NAMESPACE, &digest, MAX_ARTIFACT_BYTES + 1).unwrap());
    let remote = bundle(
        ArtifactRef::s3(
            NAMESPACE,
            &digest,
            BYTES.len() as u64,
            "fixture-bucket",
            "v1",
        )
        .unwrap(),
    );
    let command = |bundle: &ResultBundle| Completion {
        commit: "local-artifact".into(),
        fence: artifact_fence.clone(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    let request = command(&exact);
    let publish = |store: &mut PostgresTasks, request: &Completion| {
        store.complete_local_bundle(request, &exact, &cas, MAX_ARTIFACT_BYTES, deadline())
    };
    assert!(matches!(
        publish(&mut store, &request),
        Err(Error::Artifact(ArtifactError("ARTIFACT_UNAVAILABLE")))
    ));
    let object = scratch
        .0
        .join(NAMESPACE)
        .join(reference.local_blob_name().unwrap());
    fs::write(&object, vec![0; BYTES.len()]).unwrap();
    fs::set_permissions(&object, Permissions::from_mode(0o400)).unwrap();
    assert!(matches!(
        publish(&mut store, &request),
        Err(Error::Artifact(ArtifactError("ARTIFACT_DIGEST_MISMATCH")))
    ));
    fs::remove_file(&object).unwrap();
    assert_eq!(
        cas.install(BYTES, MAX_ARTIFACT_BYTES, deadline()).unwrap(),
        reference
    );
    assert!(matches!(
        store.complete_local_bundle(&request, &exact, &cas, 0, deadline()),
        Err(Error::Artifact(ArtifactError("RESOURCE_LIMIT")))
    ));
    assert!(matches!(
        store.complete_local_bundle(&request, &exact, &cas, MAX_ARTIFACT_BYTES, Instant::now()),
        Err(Error::Artifact(_))
    ));
    for bad in [&oversized, &remote] {
        assert!(matches!(
            store.complete_local_bundle(&command(bad), bad, &cas, u64::MAX, deadline()),
            Err(Error::Rejected(Rejection::Invalid))
        ));
    }
    assert!(matches!(
        store.complete_s3_bundle(
            &command(&remote),
            &remote,
            &FixtureReader,
            MAX_ARTIFACT_BYTES,
            deadline()
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete_bundle(&request, &exact),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    assert!(matches!(
        store.complete(&request),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let wrong_pin = Completion {
        fence: scalar_fence,
        ..request.clone()
    };
    assert!(matches!(
        publish(&mut store, &wrong_pin),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let scoped_request = Completion {
        fence: scoped_fence,
        ..request.clone()
    };
    assert!(matches!(
        publish(&mut store, &scoped_request),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(
        !admin
            .query_one(
                "SELECT released FROM flow_native_v1.write_reservation WHERE task = 'scoped'",
                &[]
            )
            .unwrap()
            .get::<_, bool>(0)
    );
    let mut wrong_fence = request.clone();
    wrong_fence.fence.epoch += 1;
    assert!(matches!(
        publish(&mut store, &wrong_fence),
        Err(Error::Rejected(Rejection::Stale))
    ));

    // Defer a failure until commit, after the outcome, outbox and state writes.
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_abort_bundle() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF NOT EXISTS (SELECT 1 FROM flow_native_v1.outcome_outbox WHERE commit_id = NEW.commit_id AND pending)
           OR NOT EXISTS (SELECT 1 FROM flow_native_v1.attempt WHERE id = NEW.attempt AND state = 'complete')
        THEN RAISE EXCEPTION 'fixture expected acceptance writes'; END IF;
        RAISE EXCEPTION 'fixture rolls back acceptance' USING ERRCODE = '23514';
      END; $$;
      CREATE CONSTRAINT TRIGGER fixture_abort_bundle AFTER INSERT ON flow_native_v1.acceptance
      DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fixture_abort_bundle();").unwrap();
    let Err(Error::Database(error)) = publish(&mut store, &request) else {
        panic!("expected deferred fixture failure");
    };
    assert_eq!(error.code(), Some(&SqlState::CHECK_VIOLATION));
    assert!(reader.lookup(&request.commit).unwrap().is_none());
    assert!(reader.lookup_bundle(&request.commit).unwrap().is_none());
    assert!(reader.pending_outcomes(10).unwrap().is_empty());
    admin.batch_execute("DROP TRIGGER fixture_abort_bundle ON flow_native_v1.acceptance; DROP FUNCTION flow_native_v1.fixture_abort_bundle();").unwrap();
    let receipt = publish(&mut store, &request).unwrap();
    assert_eq!(
        reader.lookup_bundle(&request.commit).unwrap(),
        Some(exact.clone())
    );
    assert_eq!(
        reader.pending_outcomes(10).unwrap(),
        [request.commit.as_str()]
    );
    assert_eq!(
        cas.read_verified(&reference, MAX_ARTIFACT_BYTES, deadline())
            .unwrap(),
        BYTES
    );
    assert!(reader.materializations(&request.commit).unwrap().is_empty());

    fs::remove_file(&object).unwrap();
    assert_eq!(
        store
            .complete_local_bundle(&request, &exact, &cas, 0, Instant::now())
            .unwrap(),
        receipt
    );
    assert!(matches!(
        publish(&mut store, &wrong_fence),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let altered = bundle(ArtifactRef::local(NAMESPACE, &blob_digest(b"changed"), 7).unwrap());
    assert!(matches!(
        store.complete_local_bundle(&command(&altered), &altered, &cas, 0, Instant::now()),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.complete(&request),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        reader.pending_outcomes(10).unwrap(),
        [request.commit.as_str()]
    );

    // Validation and activation must refuse even if an external operator staged
    // this disposable copy without using the generic stage command.
    admin
        .execute("UPDATE flow_native_v1.deployment SET active = false", &[])
        .unwrap();
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &deployment),
        Err(Error::UnsupportedFormat)
    ));
    let fresh = Deployment {
        incarnation: "fresh-fixture".into(),
        ..deployment.clone()
    };
    assert!(matches!(
        PostgresTasks::activate_restore(&mut admin, &deployment, &fresh),
        Err(Error::UnsupportedFormat)
    ));
    assert_eq!(
        reader.lookup_bundle(&request.commit).unwrap(),
        Some(exact.clone())
    );
    assert!(matches!(
        publish(&mut store, &request),
        Err(Error::Rejected(Rejection::Inactive))
    ));
}
