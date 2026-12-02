//! Opt-in composition of the mapped ordinary task fixture and native fencing.

use super::{S3VersionRead, S3VersionReadError, S3VersionReader};
use crate::runner::{
    Entry,
    admission::{Demand, LocalAdmission, Refusal},
    child,
    lease::postgres::{CONTROL_FDS, ReservedControl},
    object_reference, predecessor_bundle,
    provider_attempt::{self, ClaimFailure, ClaimedAttempt, UploadedReturn},
    verify_predecessor,
};
use flow_model::{
    artifact_ref::ArtifactRef,
    identity::blob_digest,
    native_task::{
        Admission, Cancellation, Completion, Deployment, InvocationId, OutcomeStatus, Receipt,
        Rejection, TaskCommands,
    },
    ordinary_object::ObjectPlan,
    preview_submission::PreviewSubmission,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::local_preview::NAMESPACE;
use flow_store_postgres::{
    Error, PostgresTasks,
    owned_control::{Acceptance, claim_ordinary_once},
};
use postgres::{Client, Config, NoTls};
use std::{
    env,
    fs::File,
    os::fd::AsRawFd,
    os::unix::net::UnixListener,
    path::{Path, PathBuf},
    process::Command,
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

#[path = "../../../../../../flow-store-postgres/tests/support/renewal_ack.rs"]
mod fixture;
#[path = "../../../../../../flow-store-postgres/tests/support/hold_commit.rs"]
mod relay;

const RETAINED_COMMIT: &str = "fixture:retained";
const OUTPUT_COMMIT: &str = "fixture:ordinary-return";
const RETAINED_BYTES: &[u8] = br#"{"count":41}"#;

#[test]
#[ignore = "requires cached postgres:16.4, Linux mapped roles and offline Botocore"]
fn deployment_owned_attempt_fenced_postgres() {
    run_fixture("attempt-fenced");
}

#[test]
#[ignore = "requires cached postgres:16.4 and Linux mapped roles"]
fn lost_native_claim_commit_postgres() {
    run_fixture("claim-commit-lost");
}

#[test]
#[ignore = "requires cached postgres:16.4 and Linux mapped roles"]
fn deadline_owned_native_claim_commit_postgres() {
    run_fixture("claim-commit-deadline");
}

#[test]
#[ignore = "requires cached postgres:16.4, Linux mapped roles and offline Botocore"]
fn deployment_owned_replacement_postgres() {
    run_fixture("replacement");
}

fn run_fixture(mode: &str) {
    let status =
        Command::new(env::var_os("NATIVE_PROVIDER_FIXTURE_PYTHON").unwrap_or("python3".into()))
            .args(["-B", "-m", "tools.tests.native_provider_fenced"])
            .arg(env::current_exe().unwrap())
            .args([NAMESPACE, mode])
            .current_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
            .status()
            .unwrap();
    assert!(status.success());
}

fn pg_endpoint() -> (PathBuf, tokio_postgres::Config) {
    let fd = env::var("NATIVE_PROVIDER_FIXTURE_PG_FD")
        .unwrap()
        .parse::<u32>()
        .unwrap();
    let db = env::var("NATIVE_PROVIDER_FIXTURE_PG_DB").unwrap();
    assert!(matches!(db.as_str(), "fenced_0" | "fenced_1"));
    let mut config = tokio_postgres::Config::new();
    config
        .ssl_mode(tokio_postgres::config::SslMode::Disable)
        .user("postgres")
        .dbname(&db);
    (PathBuf::from(format!("/proc/self/fd/{fd}")), config)
}

fn connect() -> Client {
    let (dir, config) = pg_endpoint();
    connect_via(&dir, config)
}

fn connect_via(dir: &Path, config: tokio_postgres::Config) -> Client {
    Config::from(config)
        .host_path(dir)
        .connect_timeout(Duration::from_secs(3))
        .options("-c lock_timeout=3000 -c statement_timeout=5000")
        .connect(NoTls)
        .expect("disposable fixture's PostgreSQL Unix socket")
}

fn attach_acceptance(
    pool: &LocalAdmission,
    path: &Path,
    config: &tokio_postgres::Config,
    deployment: &Deployment,
    cutoff: Instant,
) -> Acceptance {
    // Each test owner gets its own slot, even for metadata resolution. Socket
    // EOF, or a successful reply, is not a backend cleanup acknowledgement.
    pool.try_control(CONTROL_FDS).unwrap().retain();
    Acceptance::attach(
        path,
        config,
        deployment.clone(),
        cutoff.min(Instant::now() + Duration::from_millis(900)),
    )
    .unwrap()
}

fn accept_replacement(
    pool: &LocalAdmission,
    observer: &PostgresTasks,
    upload: &UploadedReturn<'_>,
    (completion, bundle): (&Completion, &ResultBundle),
    cutoff: Instant,
    withhold: bool,
) -> Receipt {
    let (dir, config) = pg_endpoint();
    let upstream = dir.join(".s.PGSQL.5432");
    let attach = |path| attach_acceptance(pool, path, &config, observer.deployment(), cutoff);
    let complete = |owner: &mut Acceptance| {
        let now = Instant::now();
        upload.complete_owned(
            owner,
            completion,
            bundle,
            cutoff.min(now + Duration::from_millis(900)),
            cutoff.min(now + Duration::from_secs(3)),
        )
    };
    if !withhold {
        return complete(&mut attach(&upstream)).unwrap();
    }

    let path = Path::new("private/acceptance.sock");
    let listener = UnixListener::bind(path).unwrap();
    listener.set_nonblocking(true).unwrap();
    let receipt = thread::scope(|scope| {
        let (held, wait_held) = mpsc::sync_channel(1);
        let (closed, wait_closed) = mpsc::sync_channel(1);
        let (release, wait_release) = mpsc::sync_channel(1);
        // Attach snapshot, preflight snapshot, then final acceptance.
        let relay =
            scope.spawn(|| relay::hold_commit(listener, &upstream, 3, held, closed, wait_release));
        let mut owner = attach(path);
        assert!(matches!(
            upload.complete_owned(&mut owner, completion, bundle, cutoff, Instant::now(),),
            Err(Error::ControlUnacknowledged)
        ));
        assert!(observer.lookup(&completion.commit).unwrap().is_none());
        println!("replacement-producer: expired acceptance budget refused before preflight or GET");
        let result = complete(&mut owner);
        assert!(
            matches!(result, Err(Error::ControlUnacknowledged)),
            "{result:?}"
        );
        let io_limit = Duration::from_secs(1);
        wait_held.recv_timeout(io_limit).unwrap();
        assert!(wait_closed.recv_timeout(io_limit).unwrap());
        assert!(matches!(
            owner.replay_s3_bundle(completion, bundle, cutoff),
            Err(Error::ControlUnacknowledged)
        ));
        let persisted = observer.lookup(&completion.commit).unwrap().unwrap();
        assert_eq!(persisted.completion, *completion);
        assert_eq!(
            observer.lookup_bundle(&completion.commit).unwrap().as_ref(),
            Some(bundle)
        );
        let mut resolution = attach(&upstream);
        assert_eq!(
            resolution
                .replay_s3_bundle(completion, bundle, cutoff)
                .unwrap(),
            Some(persisted.clone())
        );
        drop(resolution);
        drop(owner);
        // Renewal, acceptance and resolution were distinct, retained charges.
        assert!(pool.try_control(CONTROL_FDS).is_err());
        release.send(()).unwrap();
        relay.join().unwrap();
        println!(
            "replacement-producer: final COMMIT unacknowledged; exact metadata-only resolution"
        );
        persisted
    });
    std::fs::remove_file(path).unwrap();
    receipt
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
    pub(super) fn claim<'pool, 'plan>(
        pool: &'pool LocalAdmission,
        entry: &'plan Entry<'plan>,
        objects: &'plan ObjectPlan,
        retained: &ArtifactRef,
    ) -> (Self, ClaimedAttempt<'pool, 'plan>) {
        let (mut store, observer, worker) = seed_predecessor(pool, entry, objects, retained);
        // The previous acknowledged miss refunded this one-slot lane.
        let attempt = provider_attempt::claim_with(pool, entry, objects, |id| {
            store.claim(id, &worker, child::LEASE_MS)
        })
        .unwrap()
        .unwrap();
        let started = attempt.started();
        let claim = attempt.admission().clone();
        let [evidence] = claim.predecessors.as_slice() else {
            panic!("expected exactly one native predecessor")
        };
        verify_predecessor(&observer, &claim, evidence, false).unwrap();
        let bundle = predecessor_bundle(&observer, evidence).unwrap();
        let input = object_reference(&bundle).unwrap().clone();
        assert_eq!(input, *retained);
        (
            Self {
                store,
                observer,
                claim,
                started,
                input,
            },
            attempt,
        )
    }

    fn assert_unaccepted(&self) {
        assert_unaccepted(&self.observer);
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

fn seed_predecessor(
    pool: &LocalAdmission,
    entry: &Entry<'_>,
    objects: &ObjectPlan,
    retained: &ArtifactRef,
) -> (PostgresTasks, PostgresTasks, String) {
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
    // The consumer cannot claim before its predecessor has succeeded.
    assert!(
        provider_attempt::claim_with(pool, entry, objects, |id| {
            store.claim(id, &worker, child::LEASE_MS)
        })
        .unwrap()
        .is_none()
    );
    assert_unclaimed(&entry.invocation.id);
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
    (store, observer, worker)
}

pub(super) fn lose_claim_commit(
    pool: &LocalAdmission,
    entry: &Entry<'_>,
    objects: &ObjectPlan,
    retained: &ArtifactRef,
    private: &Path,
    deadline_owned: bool,
) {
    let (store, observer, worker) = seed_predecessor(pool, entry, objects, retained);
    let id = &entry.invocation.id;
    assert_eq!(
        observer.ready(None, 16).unwrap().ready,
        std::slice::from_ref(id)
    );
    let (dir, config) = pg_endpoint();
    let upstream = dir.join(".s.PGSQL.5432");
    // Keep the path presented to sockaddr_un short, even for a long TMPDIR.
    let private = File::open(private).unwrap();
    let dir = PathBuf::from(format!("/proc/self/fd/{}", private.as_raw_fd()));
    let socket = dir.join(".s.PGSQL.5432");
    let listener = UnixListener::bind(&socket).unwrap();
    listener.set_nonblocking(true).unwrap();
    thread::scope(|scope| {
        let (closed, wait_closed) = mpsc::sync_channel(1);
        let observed_worker = &worker;
        let relay = scope.spawn(move || {
            // The attach snapshot is first, the ordinary claim is second.
            relay::at_commit(listener, &upstream, 2, closed, |_, _| {
                // Observe the committed attempt independently while the reply
                // is still withheld and before injecting a client disconnect.
                let row = connect().query_one(
                    "SELECT i.state, i.epoch, a.state, a.epoch, a.worker
                     FROM flow_native_v1.invocation i JOIN flow_native_v1.attempt a USING (run, revision, task)
                     WHERE (i.run, i.revision, i.task) = ($1, $2, $3)",
                    &[&id.run, &id.revision, &id.task],
                ).unwrap(); // exactly one attempt
                assert_eq!(row.get::<_, &str>(0), "active");
                assert_eq!(row.get::<_, i64>(1), 1);
                assert_eq!(row.get::<_, &str>(2), "active");
                assert_eq!(row.get::<_, i64>(3), 1);
                assert_eq!(row.get::<_, &str>(4), observed_worker);
                if deadline_owned {
                    // Keep both sockets open until the deadline owner retires
                    // its end. The fault is a withheld reply, not a disconnect.
                    assert!(matches!(wait_closed.try_recv(), Err(mpsc::TryRecvError::Empty)));
                    assert!(wait_closed.recv_timeout(Duration::from_secs(4)).unwrap());
                }
            });
        });
        if deadline_owned {
            let budget = Duration::from_millis(900);
            let start = Instant::now();
            // Connect, attach, and decide only after the independent ordinary
            // attempt reservation, using one absolute cutoff across all three.
            let result = provider_attempt::claim_with(pool, entry, objects, |id| {
                claim_ordinary_once(
                    &socket,
                    &config,
                    store.deployment(),
                    id,
                    &worker,
                    child::LEASE_MS,
                    start + budget,
                )
            });
            assert!(matches!(
                result,
                Err(ClaimFailure::Unacknowledged(Error::ControlUnacknowledged))
            ));
            assert!((budget..Duration::from_secs(3)).contains(&start.elapsed()));
        } else {
            let result = provider_attempt::claim_with(pool, entry, objects, |id| {
                let mut claimant =
                    PostgresTasks::attach(connect_via(&dir, config), store.deployment().clone())?;
                claimant.claim(id, &worker, child::LEASE_MS)
            });
            assert!(
                matches!(result, Err(ClaimFailure::Unacknowledged(Error::Database(ref e))) if e.is_closed())
            );
        }
        relay.join().unwrap();
    });
    std::fs::remove_file(socket).unwrap();
    pool.assert_only_claim_debt();
    assert!(matches!(
        pool.try_attempt(&Demand::for_task(entry.task, objects).unwrap()),
        Err(Refusal::Saturated)
    ));
    assert_unaccepted(&observer);
    assert!(observer.ready(None, 16).unwrap().ready.is_empty());
    println!(
        "acknowledged miss: ready epoch 0, no attempt, reservation refunded; lost COMMIT: one independently observed active epoch 1, task/SQL debt retained, no grant or retry"
    );
}

fn assert_unaccepted(observer: &PostgresTasks) {
    assert!(observer.lookup(OUTPUT_COMMIT).unwrap().is_none());
    assert!(observer.lookup_bundle(OUTPUT_COMMIT).unwrap().is_none());
    assert_eq!(observer.pending_outcomes(16).unwrap(), [RETAINED_COMMIT]);
}

fn assert_unclaimed(id: &InvocationId) {
    let row = connect()
        .query_one(
            "SELECT state, epoch, (SELECT count(*) FROM flow_native_v1.attempt
         WHERE run = $1 AND revision = $2 AND task = $3)
         FROM flow_native_v1.invocation WHERE run = $1 AND revision = $2 AND task = $3",
            &[&id.run, &id.revision, &id.task],
        )
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "ready");
    assert_eq!(row.get::<_, i64>(1), 0);
    assert_eq!(row.get::<_, i64>(2), 0);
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

// Every caller constructs the same authored plan independently. No producer
// output identity is passed to the replacement by the fixture launcher.
pub(super) fn replacement(
    case: &str,
    provider: &super::ProviderObjects,
    handoff: crate::runner::admission::provider_handoff::ProviderHandoff,
    pool: &LocalAdmission,
) {
    use crate::runner::wire::Task;
    use flow_model::{
        native_task::{Invocation, LossPolicy},
        ordinary_object::ObjectFailure,
    };
    use flow_store::native_task::local_preview::RUN;
    use std::fs;

    const PRODUCED: &[u8] = br#"{"count":41}"#;
    const CONSUMED: &[u8] = br#"{"count":42}"#;
    const NAMES: [&str; 3] = ["produce", "consume", "missing"];
    const COMMITS: [&str; 3] = ["fixture:produced", "fixture:consumed", "fixture:missing"];
    const CAP: u64 = 96_000;
    const FIRST_PRODUCER_LEASE_MS: u32 = 12_000;
    let index = match case {
        "replacement-producer" => 0,
        "replacement-consumer" => 1,
        "replacement-missing" => 2,
        _ => panic!("unknown replacement worker"),
    };
    let root = env::current_dir().unwrap();
    assert_eq!(root.file_name().unwrap(), case);
    assert_eq!(rustix::process::geteuid().as_raw(), 2);
    assert_eq!(rustix::process::getegid().as_raw(), 2);
    assert_eq!(
        fs::read_dir("../shared-versions").unwrap_err().kind(),
        std::io::ErrorKind::PermissionDenied
    );
    if index == 0 {
        fs::write("private/producer-only", b"not an input").unwrap();
    } else {
        assert!(!Path::new("../replacement-producer").try_exists().unwrap());
        assert_eq!(fs::read_dir("private").unwrap().count(), 0);
    }
    let source = format!(
        r#"from flow_sdk.local import task

def check_role():
    import builtins, os
    assert builtins.fixture_task_startup_verified
    assert not os.access({shared:?}, os.X_OK)

@task(output_codec={{"id":"json", "version":1, "max_bytes":{CAP}}})
def produce():
    check_role()
    import time
    time.sleep(12.2)  # entire first native lease elapses before body returns
    return {{"count": 41}}

@task(inputs={{"value":"produce"}}, output_codec={{"id":"json", "version":1, "max_bytes":{CAP}}})
def consume(value):
    check_role()
    assert type(value) is dict and value == {{"count": 41}} and type(value["count"]) is int
    return {{"count": value["count"] + 1}}

@task(inputs={{"value":"produce"}}, output_codec={{"id":"json", "version":1, "max_bytes":{CAP}}})
def missing(value):
    raise AssertionError("body must not run when the exact input version is missing")
"#,
        shared = root.parent().unwrap().join("shared-versions"),
    );
    let tasks = NAMES.map(|name| {
        serde_json::from_value::<Task>(serde_json::json!({
            "name": name,
            "inputs": if name == "produce" { serde_json::json!({}) }
                      else { serde_json::json!({"value": "produce"}) },
            "output_codec": {"id": "json", "version": 1, "max_bytes": CAP},
        }))
        .unwrap()
    });
    let objects = ObjectPlan {
        outputs: tasks
            .iter()
            .map(|task| (task.name.clone(), task.output_codec.clone().unwrap()))
            .collect(),
    };
    let revision = blob_digest(source.as_bytes());
    let entries = tasks.each_ref().map(|task| Entry {
        task,
        source: &source,
        invocation: Invocation {
            id: InvocationId {
                run: RUN.into(),
                revision: revision.clone(),
                task: task.name.clone(),
            },
            definition: revision.clone(),
            inputs: blob_digest(if task.inputs.is_empty() {
                b"none"
            } else {
                b"produce"
            }),
            output_contract: objects.digest(),
            loss_policy: LossPolicy::Hold,
        },
        predecessors: task.predecessors(),
        retained: Default::default(),
        retained_objects: Default::default(),
    });
    let provider_cutoff = handoff.deadline().unwrap();
    let (mut store, native_cutoff) = if index == 0 {
        let mut admin = connect();
        let (version, now): (String, i64) = {
            let row = admin.query_one(
                "SELECT current_setting('server_version_num'), floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint", &[],
            ).unwrap();
            (row.get(0), row.get(1))
        };
        assert_eq!(version, "160004");
        let cutoff = now + 42_000;
        let mut store = PostgresTasks::initialize_local_preview(admin).unwrap();
        store
            .submit_shared_object_plan_with_deadlines(
                &entries.each_ref().map(|entry| PreviewSubmission {
                    invocation: &entry.invocation,
                    predecessors: &entry.predecessors,
                    retry: None,
                }),
                &objects,
                &[(NAMES[0].into(), cutoff)].into(),
            )
            .unwrap();
        (store, Some(cutoff))
    } else {
        (PostgresTasks::open_local_preview(connect()).unwrap(), None)
    };
    let observer = PostgresTasks::open_local_preview(connect()).unwrap();
    let entry = &entries[index];
    let commit = COMMITS[index];
    assert!(observer.lookup(commit).unwrap().is_none());
    let worker = store.register_worker(case).unwrap();
    let control = native_cutoff.map(|_| {
        let (dir, config) = pg_endpoint();
        ReservedControl::attach(
            pool,
            &dir.join(".s.PGSQL.5432"),
            &config,
            store.deployment().clone(),
            provider_cutoff,
        )
        .unwrap()
    });
    let first_lease_ms = if index == 0 {
        FIRST_PRODUCER_LEASE_MS
    } else {
        child::LEASE_MS
    };
    let mut try_claim = || {
        provider_attempt::claim_with(pool, entry, &objects, |id| {
            store.claim(id, &worker, first_lease_ms)
        })
    };
    if index == 1 {
        let demand = Demand::for_task(entry.task, &objects).unwrap();
        let occupied = pool.try_attempt(&demand).unwrap();
        assert!(matches!(
            try_claim(),
            Err(ClaimFailure::Admission(Refusal::Saturated))
        ));
        assert_unclaimed(&entry.invocation.id);
        assert!(observer.lookup(commit).unwrap().is_none());
        drop(occupied);
        println!("{case}: preclaim saturation; native invocation still ready, epoch 0, no attempt");
    }
    let attempt = try_claim().unwrap().unwrap();
    let claim = attempt.admission().clone();
    let expected = |bytes: &[u8], version: &str| {
        ArtifactRef::s3(
            NAMESPACE,
            &blob_digest(bytes),
            bytes.len() as u64,
            "provider-read-fixture",
            version,
        )
        .unwrap()
    };
    let inputs = match claim.predecessors.as_slice() {
        [] if index == 0 => Default::default(),
        [producer] if index != 0 => {
            assert_eq!(producer.commit, COMMITS[0]);
            verify_predecessor(&observer, &claim, producer, false).unwrap();
            let retained = observer.lookup(&producer.commit).unwrap().unwrap();
            assert_ne!(retained.completion.fence.worker_incarnation, worker);
            let bundle = predecessor_bundle(&observer, producer).unwrap();
            let reference = object_reference(&bundle).unwrap().clone();
            assert_eq!(reference, expected(PRODUCED, "produced+1/="));
            println!("{case}: pinned produced+1/= {}", reference.blob_digest());
            [("produce", reference)].into()
        }
        _ => panic!("wrong native predecessor evidence"),
    };
    let address = env::var("NATIVE_PROVIDER_FIXTURE_TASK_ADDRESS").unwrap();
    let exchange = child::DeploymentExchange::receive(&address);
    let authority = control.map_or(provider_attempt::Authority::Initial, |control| {
        provider_attempt::Authority::Renewable(control, first_lease_ms)
    });
    let result = provider_attempt::stage_with(
        attempt,
        (Default::default(), inputs),
        (provider, handoff),
        (child::Launch::DeploymentFixture(&exchange), authority),
    );
    assert!(observer.lookup(commit).unwrap().is_none());
    assert!(observer.lookup_bundle(commit).unwrap().is_none());
    let mut pending = observer.pending_outcomes(16).unwrap();
    pending.sort_unstable();
    assert_eq!(
        pending,
        match index {
            0 => vec![],
            1 => vec![COMMITS[0]],
            _ => vec![COMMITS[1], COMMITS[0]],
        }
    );
    if index == 2 {
        assert!(
            matches!(
                result,
                Err(provider_attempt::Failure::Stage(ObjectFailure::InputRead))
            ),
            "expected pre-body InputRead, got {:?}",
            result.err()
        );
        println!("{case}: InputRead, no acceptance");
        return;
    }
    let provider_attempt::Staged::Uploaded(upload) = result.unwrap() else {
        panic!("expected ordinary object return");
    };
    if let Some(cutoff) = native_cutoff {
        let (until_ms, stop_at) = upload.window().unwrap().acknowledged_cutoffs();
        let server_now: i64 = connect()
            .query_one(
                "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint",
                &[],
            )
            .unwrap()
            .get(0);
        assert!(claim.lease_until_ms < server_now && server_now < until_ms);
        assert_eq!(until_ms, cutoff);
        assert_eq!(stop_at, provider_cutoff);
        println!(
            "{case}: initial={} < server_after_put={server_now} < renewed={until_ms}; original task and local cutoffs unchanged",
            claim.lease_until_ms,
        );
    }
    assert_eq!(
        upload.reference(),
        &if index == 0 {
            expected(PRODUCED, "produced+1/=")
        } else {
            expected(CONSUMED, "consumed+1/=")
        }
    );
    let (completion, bundle) = envelope(&claim, upload.reference(), commit);
    let receipt = accept_replacement(
        pool,
        &observer,
        &upload,
        (&completion, &bundle),
        provider_cutoff,
        index == 0,
    );
    assert_eq!(receipt.completion, completion);
    assert_eq!(observer.lookup(commit).unwrap(), Some(receipt));
    assert_eq!(observer.lookup_bundle(commit).unwrap(), Some(bundle));
    pending.push(commit.into());
    pending.sort_unstable();
    let mut observed = observer.pending_outcomes(16).unwrap();
    observed.sort_unstable();
    assert_eq!(observed, pending);
    if let Some(cutoff) = native_cutoff {
        let id = &claim.invocation.id;
        // One dispatch, one accepted result, no native or local repeat.
        let mut sql = connect();
        let rows = sql.query(
            "SELECT a.id, a.deadline_ms, a.state, i.deadline_at_ms
             FROM flow_native_v1.attempt a JOIN flow_native_v1.invocation i USING (run, revision, task)
             WHERE a.run = $1 AND a.revision = $2 AND a.task = $3",
            &[&id.run, &id.revision, &id.task],
        ).unwrap();
        let [row] = rows.as_slice() else {
            panic!("expected exactly one producer attempt")
        };
        assert_eq!(row.get::<_, String>(0), claim.fence.attempt);
        assert_eq!(row.get::<_, i64>(1), cutoff);
        assert_eq!(row.get::<_, &str>(2), "complete");
        assert_eq!(row.get::<_, i64>(3), cutoff);
    }
    println!(
        "{case}: SQL accepted {commit}, {}",
        upload.reference().blob_digest()
    );
}
