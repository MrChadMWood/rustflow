#![cfg(target_os = "linux")]

use std::{
    collections::BTreeMap,
    env,
    io::Write,
    path::Path,
    process::Command,
    time::{Duration, Instant},
};

use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{
        Cancellation, Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, Rejection,
        TaskCommands,
    },
    ordinary_object::{CodecId, ObjectCodec, ObjectPlan},
    preview_submission::PreviewSubmission,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_runtime::{
    provider_read::{ProviderReadEndpoint, ProviderReadRoles},
    provider_upload::{ProviderUploadEndpoint, ProviderUploadIdentity, ProviderUploadOutcome},
};
use flow_store::native_task::local_preview::{NAMESPACE, RUN, TaskState};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};
use rustix::{
    fd::AsFd,
    fs::{self, MemfdFlags, Mode, SealFlags},
};

const BUCKET: &str = "provider-read-fixture";
const VERSION: &str = "fixture+1/=";
const COMMIT: &str = "fixture:provider-return";
const TASK: &str = "producer";

#[test]
#[ignore = "requires cached postgres:16.4, Linux user/network namespaces and provisioned Botocore"]
fn supervised_provider_fenced_postgres() {
    let status =
        Command::new(env::var_os("NATIVE_PROVIDER_FIXTURE_PYTHON").unwrap_or("python3".into()))
            .args(["-B", "-m", "tools.tests.native_provider_fenced"])
            .arg(env::current_exe().unwrap())
            .arg(NAMESPACE)
            .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
            .status()
            .unwrap();
    assert!(status.success());
}

fn connect() -> Client {
    let fd: u32 = env::var("NATIVE_PROVIDER_FIXTURE_PG_FD")
        .unwrap()
        .parse()
        .unwrap();
    let db = env::var("NATIVE_PROVIDER_FIXTURE_PG_DB").unwrap();
    assert!(
        db.strip_prefix("fenced_")
            .is_some_and(|s| s.parse::<u32>().is_ok())
    );
    Config::new()
        .host(&format!("/proc/self/fd/{fd}"))
        .user("postgres")
        .dbname(&db)
        .connect_timeout(Duration::from_secs(3))
        .options("-c lock_timeout=3000 -c statement_timeout=5000")
        .connect(NoTls)
        .expect("disposable fixture's PostgreSQL Unix socket")
}

fn assert_unaccepted(observer: &PostgresTasks) {
    assert!(observer.lookup(COMMIT).unwrap().is_none());
    assert!(observer.lookup_bundle(COMMIT).unwrap().is_none());
    assert!(observer.pending_outcomes(16).unwrap().is_empty());
}

#[test]
#[ignore = "spawned only by supervised_provider_fenced_postgres with fixture descriptors and role"]
fn fenced_native_caller() {
    let scenario = env::var("NATIVE_PROVIDER_FIXTURE_CASE").unwrap();
    let upload_path = env::var("NATIVE_PROVIDER_FIXTURE_ENDPOINT").unwrap();
    let data = b"provider fixture\0".repeat(5000);
    let digest = blob_digest(&data);
    let count = data.len() as u64;
    let roles = || ProviderReadRoles {
        provider_uid: 1,
        caller_uid: 2,
        task_uid: 3,
    };

    let mut inspection = connect();
    assert!(
        inspection
            .query_one("SELECT inet_server_addr() IS NULL", &[])
            .unwrap()
            .get::<_, bool>(0)
    );
    assert_eq!(
        inspection
            .query_one("SHOW server_version_num", &[])
            .unwrap()
            .get::<_, String>(0),
        "160004"
    );
    let mut store = PostgresTasks::initialize_local_preview(connect()).unwrap();
    let mut observer = PostgresTasks::open_local_preview(connect()).unwrap();
    let plan = ObjectPlan {
        outputs: BTreeMap::from([(
            TASK.into(),
            ObjectCodec {
                id: CodecId::Custom,
                version: 1,
                max_bytes: count,
                module: Some("fixture.codec".into()),
            },
        )]),
    };
    let revision = blob_digest(b"provider fenced ordinary object graph");
    let invocation = Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: TASK.into(),
        },
        definition: revision,
        inputs: blob_digest(b"no inputs"),
        output_contract: plan.digest(),
        loss_policy: LossPolicy::Hold,
    };
    store
        .submit_shared_object_plan(
            &[PreviewSubmission {
                invocation: &invocation,
                predecessors: &[],
                retry: None,
            }],
            &plan,
        )
        .unwrap();
    let worker = store.register_worker("fixture-worker").unwrap();
    let fence = store
        .claim(&invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;

    let stage = fs::memfd_create(
        "fenced-provider-stage",
        MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
    )
    .unwrap();
    fs::fchmod(&stage, Mode::RUSR | Mode::WUSR).unwrap();
    let mut stage = std::fs::File::from(stage);
    stage.write_all(&data).unwrap();
    fs::fcntl_add_seals(
        &stage,
        SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK,
    )
    .unwrap();
    let upload =
        ProviderUploadEndpoint::new(Path::new(&upload_path), roles(), NAMESPACE, BUCKET).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let outcome = upload.upload_once(
        stage.as_fd(),
        &ProviderUploadIdentity {
            workspace: NAMESPACE,
            bucket: BUCKET,
            blob_digest: &digest,
            byte_count: count,
        },
        deadline,
    );
    drop(stage);

    // A successful PUT (or a possibly effected PUT) grants no SQL acceptance.
    assert_unaccepted(&observer);
    let version = match outcome {
        ProviderUploadOutcome::ProvisionalVersion(version) => version,
        ProviderUploadOutcome::OutcomeUnknown => {
            assert_eq!(scenario, "supervised-blocked");
            assert!(
                Instant::now() < deadline,
                "native timed out before provider closure"
            );
            let view = PostgresTasks::inspect_local_preview(&mut inspection).unwrap();
            assert!(
                matches!(view.tasks.as_slice(), [task] if matches!(task.state, TaskState::InFlight))
            );
            assert!(observer.ready(None, 16).unwrap().ready.is_empty());
            // No completion envelope, GET, or repeat upload on uncertainty.
            return;
        }
        other => panic!("expected a provisional version or unknown PUT, got {other:?}"),
    };
    assert_eq!(version, VERSION);
    let reference = ArtifactRef::s3(NAMESPACE, &digest, count, BUCKET, &version).unwrap();
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference.clone())),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = Completion {
        fence,
        commit: COMMIT.into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    let read_path = env::var("NATIVE_PROVIDER_FIXTURE_READ_ENDPOINT").unwrap();
    let read =
        ProviderReadEndpoint::new(Path::new(&read_path), roles(), NAMESPACE, BUCKET).unwrap();
    let reader = read.bind(&reference).unwrap();
    if scenario == "supervised-stale" {
        // Invalidate the real claimed fence on a second session after the PUT.
        assert_eq!(
            observer.cancel(&invocation.id).unwrap(),
            Cancellation::HeldForRecovery
        );
    }
    let result = store.complete_s3_bundle(&completion, &bundle, &reader, count + 17, deadline);
    match scenario.as_str() {
        "supervised-verified" => {
            let receipt = result.unwrap();
            assert_eq!(receipt.completion, completion);
            assert_eq!(observer.lookup(COMMIT).unwrap().as_ref(), Some(&receipt));
            assert_eq!(
                observer.lookup_bundle(COMMIT).unwrap().as_ref(),
                Some(&bundle)
            );
            assert_eq!(observer.pending_outcomes(16).unwrap(), [COMMIT]);
            // A fresh verification with these budgets cannot succeed. The
            // provider also keeps listening to detect a second exchange.
            assert_eq!(
                observer
                    .complete_s3_bundle(&completion, &bundle, &reader, 0, Instant::now())
                    .unwrap(),
                receipt
            );
        }
        "supervised-corrupt" | "supervised-missing" => {
            let expected = if scenario == "supervised-corrupt" {
                "ARTIFACT_DIGEST_MISMATCH"
            } else {
                "ARTIFACT_UNAVAILABLE"
            };
            assert!(
                matches!(&result, Err(Error::Artifact(err)) if err.0 == expected),
                "{result:?}"
            );
            assert_unaccepted(&observer);
        }
        "supervised-stale" => {
            assert!(
                matches!(result, Err(Error::Rejected(Rejection::Stale))),
                "{result:?}"
            );
            assert_unaccepted(&observer);
        }
        _ => panic!("unexpected fixture case {scenario}"),
    }
}
