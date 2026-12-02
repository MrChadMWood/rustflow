//! Opt-in composition of the mapped ordinary task fixture and native fencing.

use super::{S3VersionRead, S3VersionReadError, S3VersionReader};
use crate::runner::{
    Entry, child, object_reference, predecessor_bundle, provider_attempt::UploadedReturn,
    verify_predecessor,
};
use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{Admission, Cancellation, Completion, OutcomeStatus, Rejection, TaskCommands},
    ordinary_object::ObjectPlan,
    preview_submission::PreviewSubmission,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::local_preview::NAMESPACE;
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};
use std::{
    env,
    path::Path,
    process::Command,
    time::{Duration, Instant},
};

const RETAINED_COMMIT: &str = "fixture:retained";
const OUTPUT_COMMIT: &str = "fixture:ordinary-return";
const RETAINED_BYTES: &[u8] = br#"{"count":41}"#;

#[test]
#[ignore = "requires cached postgres:16.4, Linux mapped roles and offline Botocore"]
fn deployment_owned_attempt_fenced_postgres() {
    let status =
        Command::new(env::var_os("NATIVE_PROVIDER_FIXTURE_PYTHON").unwrap_or("python3".into()))
            .args(["-B", "-m", "tools.tests.native_provider_fenced"])
            .arg(env::current_exe().unwrap())
            .args([NAMESPACE, "attempt-fenced"])
            .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
            .status()
            .unwrap();
    assert!(status.success());
}

fn connect() -> Client {
    let fd = env::var("NATIVE_PROVIDER_FIXTURE_PG_FD")
        .unwrap()
        .parse::<u32>()
        .unwrap();
    let db = env::var("NATIVE_PROVIDER_FIXTURE_PG_DB").unwrap();
    assert!(matches!(db.as_str(), "fenced_0" | "fenced_1"));
    Config::new()
        .host(&format!("/proc/self/fd/{fd}"))
        .user("postgres")
        .dbname(&db)
        .connect_timeout(Duration::from_secs(3))
        .options("-c lock_timeout=3000 -c statement_timeout=5000")
        .connect(NoTls)
        .expect("disposable fixture's PostgreSQL Unix socket")
}

/// Seed only the already-retained predecessor from the same preloaded offline
/// bytes. The consumer still resolves its reference from real SQL claim and
/// acceptance metadata and uses the supervised provider for its exact GET.
struct SeedReader<'a>(&'a ArtifactRef);

impl S3VersionReader for SeedReader<'_> {
    type Body = &'static [u8];

    fn workspace(&self) -> &str {
        self.0.workspace_id()
    }

    fn bucket(&self) -> &str {
        self.0.s3_object().unwrap().bucket
    }

    fn get_version(
        &self,
        key: &str,
        version: &str,
        limit: u64,
        _: Instant,
    ) -> Result<S3VersionRead<Self::Body>, S3VersionReadError> {
        let object = self.0.s3_object().unwrap();
        assert_eq!(
            (key, version, limit),
            (
                object.key.as_str(),
                "retained-v1",
                RETAINED_BYTES.len() as u64
            )
        );
        Ok(S3VersionRead {
            returned_version_id: Some("retained-v1".into()),
            body: RETAINED_BYTES,
        })
    }
}

pub(super) struct FencedAttempt {
    store: PostgresTasks,
    observer: PostgresTasks,
    pub(super) claim: Admission,
    pub(super) started: Instant,
    pub(super) input: ArtifactRef,
}

impl FencedAttempt {
    pub(super) fn claim(entry: &Entry<'_>, objects: &ObjectPlan, retained: &ArtifactRef) -> Self {
        let mut client = connect();
        let server = client
            .query_one(
                "SELECT inet_server_addr() IS NULL, current_setting('server_version_num')",
                &[],
            )
            .unwrap();
        assert!(server.get::<_, bool>(0));
        assert_eq!(server.get::<_, &str>(1), "160004");
        let mut store = PostgresTasks::initialize_local_preview(client).unwrap();
        let observer = PostgresTasks::open_local_preview(connect()).unwrap();
        let mut seed = entry.invocation.clone();
        seed.id.task = "retained".into();
        seed.inputs = blob_digest(b"no inputs");
        store
            .submit_shared_object_plan(
                &[
                    PreviewSubmission {
                        invocation: &seed,
                        predecessors: &[],
                        retry: None,
                    },
                    PreviewSubmission {
                        invocation: &entry.invocation,
                        predecessors: &entry.predecessors,
                        retry: None,
                    },
                ],
                objects,
            )
            .unwrap();
        let worker = store.register_worker("fixture-worker").unwrap();
        let seed = store
            .claim(&seed.id, &worker, child::LEASE_MS)
            .unwrap()
            .unwrap();
        let (completion, bundle) = envelope(&seed, retained, RETAINED_COMMIT);
        store
            .complete_s3_bundle(
                &completion,
                &bundle,
                &SeedReader(retained),
                retained.byte_count(),
                Instant::now() + Duration::from_secs(3),
            )
            .unwrap();
        let started = Instant::now();
        let claim = store
            .claim(&entry.invocation.id, &worker, child::LEASE_MS)
            .unwrap()
            .unwrap();
        let [evidence] = claim.predecessors.as_slice() else {
            panic!("expected exactly one native predecessor")
        };
        verify_predecessor(&observer, &claim, evidence, false).unwrap();
        let bundle = predecessor_bundle(&observer, evidence).unwrap();
        let input = object_reference(&bundle).unwrap().clone();
        assert_eq!(input, *retained);
        Self {
            store,
            observer,
            claim,
            started,
            input,
        }
    }

    fn assert_unaccepted(&self) {
        assert!(self.observer.lookup(OUTPUT_COMMIT).unwrap().is_none());
        assert!(
            self.observer
                .lookup_bundle(OUTPUT_COMMIT)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            self.observer.pending_outcomes(16).unwrap(),
            [RETAINED_COMMIT]
        );
    }

    pub(super) fn finish(&mut self, upload: &UploadedReturn<'_>, stale: bool) {
        self.assert_unaccepted();
        if stale {
            // Another real SQL session invalidates the fence after the single
            // provisional PUT but before the exact output GET and completion.
            assert_eq!(
                self.observer.cancel(&self.claim.invocation.id).unwrap(),
                Cancellation::HeldForRecovery
            );
        }
        let (completion, bundle) = envelope(&self.claim, upload.reference(), OUTPUT_COMMIT);
        let result = upload.complete(
            &mut self.store,
            &completion,
            &bundle,
            u64::MAX,
            self.started + Duration::from_millis(u64::from(child::LEASE_MS)),
        );
        if stale {
            assert!(
                matches!(result, Err(Error::Rejected(Rejection::Stale))),
                "{result:?}"
            );
            self.assert_unaccepted();
            assert!(self.observer.ready(None, 16).unwrap().ready.is_empty());
        } else {
            let receipt = result.unwrap();
            assert_eq!(receipt.completion, completion);
            assert_eq!(
                self.observer.lookup(OUTPUT_COMMIT).unwrap().as_ref(),
                Some(&receipt)
            );
            assert_eq!(
                self.observer.lookup_bundle(OUTPUT_COMMIT).unwrap().as_ref(),
                Some(&bundle)
            );
            let mut pending = self.observer.pending_outcomes(16).unwrap();
            pending.sort_unstable();
            assert_eq!(pending, [OUTPUT_COMMIT, RETAINED_COMMIT]);
            // The exact same envelope cannot possibly verify with these
            // budgets. The provider owner also observes no extra exchange.
            assert_eq!(
                upload
                    .complete(&mut self.observer, &completion, &bundle, 0, Instant::now())
                    .unwrap(),
                receipt
            );
        }
    }
}

fn envelope(
    claim: &Admission,
    reference: &ArtifactRef,
    commit: &str,
) -> (Completion, ResultBundle) {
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
        fence: claim.fence.clone(),
        commit: commit.into(),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    (completion, bundle)
}
