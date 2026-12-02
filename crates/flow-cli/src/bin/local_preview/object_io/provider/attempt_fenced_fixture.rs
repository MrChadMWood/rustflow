//! Opt-in composition of the mapped ordinary task fixture and native fencing.

use super::{S3VersionRead, S3VersionReadError, S3VersionReader};
use crate::runner::{
    Entry,
    admission::{Demand, LocalAdmission, Refusal},
    child,
    lease::postgres::{CONTROL_FDS, ReservedControl},
    object_reference, predecessor_bundle,
    provider_attempt::{self, ClaimFailure, ClaimedAttempt, UploadedReturn},
    recovery::prepared_ordinary::{PreparedOrdinary, inventory},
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
#[path = "publisher_owner.rs"]
mod publisher_owner;
#[path = "../../../../../../flow-store-postgres/tests/support/hold_commit.rs"]
mod relay;

const RETAINED_COMMIT: &str = "fixture:retained";
const OUTPUT_COMMIT: &str = "fixture:ordinary-return";
const RETAINED_BYTES: &[u8] = br#"{"count":41}"#;
const PRODUCED: &[u8] = br#"{"count":41}"#;
const SQL_BUDGET: Duration = Duration::from_millis(900);

// A spend is permanent for this assigned fixture process, including failed
// starts. `take` is called before a one-start adapter; no API refunds it.
struct SqlStarts(std::cell::Cell<u8>);

#[cfg(feature = "remote-pg-inventory-test")]
struct FixtureTls {
    address: std::net::SocketAddr,
    deployment: Deployment,
    ca: Vec<u8>,
    passwords: std::collections::BTreeMap<String, String>,
}

#[cfg(feature = "remote-pg-inventory-test")]
impl FixtureTls {
    fn load() -> Option<Self> {
        let private = PathBuf::from(env::var_os("RF_M201_TLS_PRIVATE")?);
        Some(Self {
            address: (
                std::net::Ipv4Addr::LOCALHOST,
                env::var("RF_M201_TLS_PORT")
                    .unwrap()
                    .parse::<u16>()
                    .unwrap(),
            )
                .into(),
            deployment: serde_json::from_str(&env::var("RF_M201_TLS_DEPLOYMENT").unwrap()).unwrap(),
            ca: std::fs::read(private.join("ca.der")).unwrap(),
            passwords: serde_json::from_slice(
                &std::fs::read(private.join("credentials.json")).unwrap(),
            )
            .unwrap(),
        })
    }

    fn endpoint<'a>(
        &'a self,
        role: &'a str,
    ) -> flow_store_postgres::owned_control::ProvisionedTls<'a> {
        flow_store_postgres::owned_control::ProvisionedTls {
            address: self.address,
            server_name: "db.fixture.invalid",
            ca_der: &self.ca,
            database: "fenced_0",
            role,
            password: self.passwords[role].as_bytes(),
        }
    }
}

impl SqlStarts {
    #[cfg(feature = "remote-pg-inventory-test")]
    fn allowance(&self) -> flow_store_postgres::owned_control::StartupAllowance {
        self.take().expect("pre-debited TLS startup");
        flow_store_postgres::owned_control::StartupAllowance::provisioned_once()
    }
    fn new(count: u8) -> Self {
        Self(std::cell::Cell::new(count))
    }
    fn take(&self) -> Option<()> {
        self.0.set(self.0.get().checked_sub(1)?);
        Some(())
    }
}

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

#[test]
#[ignore = "requires cached postgres:16.4, Linux namespaces, stock OpenSSH and offline Botocore"]
fn deployment_owned_replacement_ssh_postgres() {
    run_fixture("replacement-ssh");
    run_fixture("replacement-ssh-lost");
}

#[test]
#[ignore = "requires a separately installed operator-only publication owner and the disposable SSH/PostgreSQL fixture"]
fn installed_publication_owner_postgres() {
    let path =
        env::var_os("RF_M201_INSTALLED_OWNER").expect("set the isolated installed binary path");
    assert!(Path::new(&path).is_absolute() && Path::new(&path).is_file());
    run_fixture("replacement-ssh");
    run_fixture("replacement-ssh-lost");
}

#[cfg(feature = "remote-pg-inventory-test")]
#[test]
#[ignore = "requires an isolated installed publication owner, TLS PostgreSQL and offline provider fixture"]
fn installed_publication_owner_tls_postgres() {
    let path = env::var_os("RF_M201_INSTALLED_OWNER").expect("set isolated installed owner");
    assert!(Path::new(&path).is_absolute() && Path::new(&path).is_file());
    run_fixture("replacement-ssh-tls");
    run_fixture("replacement-ssh-tls-lost");
}

#[cfg(feature = "remote-pg-inventory-test")]
#[test]
#[ignore = "requires cached PostgreSQL/MinIO, installed owner, OpenSSH and provisioned Botocore"]
fn installed_publication_owner_tls_https_replacement() {
    let path = env::var_os("RF_M201_INSTALLED_OWNER").expect("set isolated installed owner");
    assert!(Path::new(&path).is_absolute() && Path::new(&path).is_file());
    run_fixture("replacement-ssh-tls-https");
    run_fixture("replacement-ssh-tls-https-lost");
}

#[test]
#[ignore = "requires cached postgres:16.4, Linux mapped roles and offline Botocore"]
fn deployment_owned_replacement_publication_lost_postgres() {
    run_fixture("replacement-publication-lost");
}

#[test]
#[ignore = "requires cached postgres:16.4, Linux mapped roles and offline Botocore"]
fn deployment_owned_replacement_assignment_refusal_postgres() {
    run_fixture("replacement-assignment-mismatch");
    run_fixture("replacement-assignment-ambiguous");
}

fn publication_lost() -> bool {
    env::var_os("NATIVE_PROVIDER_FIXTURE_WITHHOLD_PUBLICATION").is_some()
}

#[test]
#[ignore = "subprocess of the role-separated replacement fixture"]
fn replacement_receipt_caller() {
    let uid = if env::var_os("RF_M201_TLS_PRIVATE").is_some() {
        32
    } else {
        2
    };
    assert_eq!(rustix::process::geteuid().as_raw(), uid);
    assert_eq!(rustix::process::getegid().as_raw(), uid);
    assert!(File::open("/run/rfpg/client").is_err());
    assert!(!Path::new("replacement-producer").try_exists().unwrap());
    assert_eq!(
        Path::new("shared-versions").read_dir().unwrap_err().kind(),
        std::io::ErrorKind::PermissionDenied
    );
    let assigned_commit = env::var("NATIVE_PROVIDER_FIXTURE_RECOVERY_COMMIT").unwrap();
    #[cfg(feature = "remote-pg-inventory-test")]
    if let Some(tls) = FixtureTls::load() {
        assert!(env::var_os("NATIVE_PROVIDER_FIXTURE_PG_FD").is_none());
        assert!(File::open("native-tls/credentials.json").is_err());
        let starts = SqlStarts::new(
            env::var("RF_M201_TLS_CALLER_STARTS")
                .unwrap()
                .parse()
                .unwrap(),
        );
        let until = Instant::now() + Duration::from_secs(3);
        let prepared = inventory::reopen(
            flow_store_postgres::owned_control::FixtureEndpoint::Tls(
                &tls.endpoint("rf_discovery"),
                &mut starts.allowance(),
            ),
            &tls.deployment,
            &assigned_commit,
            until,
        )
        .unwrap()
        .expect("committed prepared envelope");
        let mut owner = Acceptance::attach_tls(
            &tls.endpoint("rf_oracle"),
            &mut starts.allowance(),
            tls.deployment.clone(),
            until,
        )
        .unwrap();
        check_replacement_replay(&prepared, &mut owner, until);
        return;
    }
    let (dir, config) = pg_endpoint();
    let starts = SqlStarts::new(3);
    let config = publisher_owner::with_user(config, "rf_discovery");
    starts.take().unwrap();
    let mut reader = connect_via(&dir, config.clone());
    let state = reader
        .query_one(
            "SELECT NOT rolcanlogin FROM pg_catalog.pg_roles WHERE rolname = 'rf_publisher'",
            &[],
        )
        .unwrap();
    assert!(state.get::<_, bool>(0));
    assert_eq!(
        reader
            .simple_query("DELETE FROM flow_prepared_ordinary_test.pin")
            .unwrap_err()
            .code(),
        Some(&postgres::error::SqlState::INSUFFICIENT_PRIVILEGE)
    );
    assert_eq!(
        reader
            .simple_query("UPDATE flow_native_v1.deployment SET active = false")
            .unwrap_err()
            .code(),
        Some(&postgres::error::SqlState::INSUFFICIENT_PRIVILEGE)
    );
    let observer = PostgresTasks::open_local_preview(reader).unwrap();
    let deployment = observer.deployment();
    let upstream = dir.join(".s.PGSQL.5432");
    // The caller has only the fixture's DB endpoint and original scoped commit
    // identity, no transport to a provider/task and no serialized producer state.
    let until = Instant::now() + Duration::from_secs(3);
    starts.take().unwrap();
    let prepared = inventory::reopen(
        &inventory::Inventory {
            socket: &upstream,
            config: &config,
        },
        deployment,
        &assigned_commit,
        until,
    )
    .unwrap()
    .expect("committed prepared envelope");
    starts.take().unwrap();
    let mut owner = Acceptance::attach(&upstream, &config, deployment.clone(), until).unwrap();
    check_replacement_replay(&prepared, &mut owner, until);
}

fn check_replacement_replay(prepared: &PreparedOrdinary, owner: &mut Acceptance, until: Instant) {
    let (completion, bundle) = prepared.envelope();
    let task = env::var("RF_M201_EXPECT_TASK").unwrap_or_else(|_| "produce".into());
    let payload: &[u8] = match task.as_str() {
        "produce" => PRODUCED,
        "consume" => br#"{"count":42}"#,
        _ => panic!("unexpected fixture replay task"),
    };
    assert_eq!(completion.fence.invocation.task, task);
    assert_eq!(completion.fence.epoch, 1);
    let reference = object_reference(bundle).unwrap();
    assert_eq!(reference.blob_digest(), blob_digest(payload));
    assert_eq!(reference.byte_count(), payload.len() as u64);
    assert_eq!(
        reference.s3_object().unwrap().version_id,
        env::var("RF_M201_EXPECT_VERSION").unwrap_or_else(|_| "produced+1/=".into())
    );
    let receipt = prepared.replay(owner, until).unwrap();
    if publication_lost() {
        assert!(receipt.is_none());
        println!("fresh receipt caller: exact pin found, native receipt unresolved");
    } else {
        assert_eq!(
            receipt.expect("native replay must find receipt").completion,
            *completion
        );
        println!(
            "fresh receipt caller: exact pin found and native receipt replayed (metadata only)"
        );
    }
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

#[cfg(feature = "remote-pg-inventory-test")]
#[test]
#[ignore = "requires clean-installed shared worker, owner, and SDK wheel"]
fn installed_shared_worker_postgres() {
    for key in [
        "RF_M201_INSTALLED_WORKER",
        "RF_M201_INSTALLED_OWNER",
        "RF_M201_INSTALLED_SDK",
    ] {
        assert!(Path::new(&env::var_os(key).unwrap()).is_file());
    }
    run_fixture("replacement-ssh-tls-https");
}

#[test]
#[ignore = "operator bootstrap for the disposable installed shared worker fixture"]
fn provision_installed_shared_worker_plan() {
    let plan = crate::runner::wire::Plan::read(
        File::open(env::var_os("RF_OPERATOR_PLAN").unwrap()).unwrap(),
    )
    .unwrap();
    let graph = crate::runner::Graph::new(&plan).unwrap();
    let (dir, config) = pg_endpoint();
    let mut store = PostgresTasks::open_local_preview(connect_via(
        &dir,
        publisher_owner::with_user(config, "postgres"),
    ))
    .unwrap();
    store
        .submit_shared_object_plan_with_deadlines(
            &graph.submissions(),
            graph.objects.as_ref().unwrap(),
            &Default::default(),
        )
        .unwrap();
    for entry in &graph.entries {
        let worker = store.register_worker(&entry.task.name).unwrap();
        println!(
            "WORKER_ASSIGNMENT {}",
            serde_json::json!({"invocation": entry.invocation.id, "worker": worker})
        );
    }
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
        .user(
            if env::var_os("NATIVE_PROVIDER_FIXTURE_REPLACEMENT").is_some() {
                "rf_native"
            } else {
                "postgres"
            },
        )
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
        cutoff.min(Instant::now() + SQL_BUDGET),
    )
    .unwrap()
}

// Withhold a real COMMIT reply and keep the socket open until the owned
// exchange times out and closes it. No injected disconnect or late success.
fn withhold_commit<T>(
    path: &Path,
    upstream: &Path,
    commit_number: usize,
    exchange: impl FnOnce() -> T,
) -> T {
    let listener = UnixListener::bind(path).unwrap();
    listener.set_nonblocking(true).unwrap();
    let result = thread::scope(|scope| {
        let (held, wait_held) = mpsc::sync_channel(1);
        let (closed, wait_closed) = mpsc::sync_channel(1);
        let (release, wait_release) = mpsc::sync_channel(1);
        let relay = scope.spawn(|| {
            relay::hold_commit(
                listener,
                upstream,
                commit_number,
                held,
                closed,
                wait_release,
            );
        });
        let result = exchange();
        let io_limit = Duration::from_secs(1);
        wait_held.recv_timeout(io_limit).unwrap();
        assert!(wait_closed.recv_timeout(io_limit).unwrap());
        release.send(()).unwrap();
        relay.join().unwrap();
        result
    });
    std::fs::remove_file(path).unwrap();
    result
}

fn accept_replacement(
    pool: &LocalAdmission,
    observer: &PostgresTasks,
    upload: &UploadedReturn<'_>,
    (completion, bundle): (&Completion, &ResultBundle),
    cutoff: Instant,
    withhold: bool,
    starts: &SqlStarts,
) -> Result<Receipt, Error> {
    #[cfg(feature = "remote-pg-inventory-test")]
    if let Some(tls) = FixtureTls::load() {
        assert_eq!(observer.deployment(), &tls.deployment);
        pool.try_control(CONTROL_FDS).unwrap().retain();
        let mut owner = Acceptance::attach_tls(
            &tls.endpoint("rf_accept"),
            &mut starts.allowance(),
            tls.deployment.clone(),
            cutoff.min(Instant::now() + SQL_BUDGET),
        )?;
        let now = Instant::now();
        return upload.complete_owned(
            &mut owner,
            completion,
            bundle,
            cutoff.min(now + SQL_BUDGET),
            cutoff.min(now + Duration::from_secs(3)),
        );
    }
    let (dir, config) = pg_endpoint();
    let upstream = dir.join(".s.PGSQL.5432");
    starts.take().expect("assigned acceptance startup");
    let attach = |path| attach_acceptance(pool, path, &config, observer.deployment(), cutoff);
    let complete = |owner: &mut Acceptance| {
        let now = Instant::now();
        upload.complete_owned(
            owner,
            completion,
            bundle,
            cutoff.min(now + SQL_BUDGET),
            cutoff.min(now + Duration::from_secs(3)),
        )
    };
    if !withhold {
        return complete(&mut attach(&upstream));
    }

    let path = Path::new("private/acceptance.sock");
    // Attach snapshot, preflight snapshot, then final acceptance.
    withhold_commit(path, &upstream, 3, || {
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
        assert!(matches!(
            owner.replay_s3_bundle(completion, bundle, cutoff),
            Err(Error::ControlUnacknowledged)
        ));
        result
    })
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

    const CONSUMED: &[u8] = br#"{"count":42}"#;
    const NAMES: [&str; 3] = ["produce", "consume", "missing"];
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
    assert!(File::open("/run/rfpg/client").is_err());
    assert!(File::open("../live-s3/config").is_err());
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
    let publisher = (index == 0).then(publisher_owner::caller_port);
    let provider_cutoff = handoff.deadline().unwrap();
    let (own_commit, allowance) = if let Some(port) = &publisher {
        publisher_owner::assigned_commit(port, provider_cutoff)
    } else {
        (
            if index == 1 {
                "fixture:consumed"
            } else {
                "fixture:missing"
            }
            .to_owned(),
            if env::var_os("RF_M201_TLS_PRIVATE").is_some() {
                env::var("RF_M201_TLS_CALLER_STARTS")
                    .unwrap()
                    .parse()
                    .unwrap()
            } else {
                5
            },
        )
    };
    let starts = SqlStarts::new(allowance);
    let connect = || {
        starts.take().expect("assigned native/probe startup");
        self::connect()
    };
    let source = format!(
        r#"from flow_sdk.local import task

def check_role():
    import builtins, os
    assert builtins.fixture_task_startup_verified
    assert not os.access({shared:?}, os.X_OK)
    assert not os.access("/run/rfpg/client", os.R_OK)
    assert not os.access({provider_config:?}, os.R_OK)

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
        provider_config = root.parent().unwrap().join("live-s3/config"),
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
    let mut store = PostgresTasks::open_local_preview(connect()).unwrap();
    let native_cutoff = if index == 0 {
        let mut sql = connect();
        // The native caller owns its ordinary task decisions, not roles or
        // either inventory table. These are actual PostgreSQL ACL checks.
        for statement in [
            "CREATE ROLE rf_should_not_exist",
            "UPDATE flow_native_v1.deployment SET active = false",
            "INSERT INTO flow_prepared_ordinary_test.publisher DEFAULT VALUES",
        ] {
            assert_eq!(
                sql.simple_query(statement).unwrap_err().code(),
                Some(&postgres::error::SqlState::INSUFFICIENT_PRIVILEGE)
            );
        }
        assert!(
            sql.query_one(
                "SELECT NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'rf_publisher')",
                &[],
            )
            .unwrap()
            .get::<_, bool>(0)
        );
        let (dir, config) = pg_endpoint();
        for role in ["postgres", "rf_publisher"] {
            starts.take().expect("assigned denial probe startup");
            let denied = Config::from(publisher_owner::with_user(config.clone(), role))
                .host_path(&dir)
                .connect_timeout(Duration::from_secs(2))
                .connect(NoTls)
                .err()
                .expect("native caller must not authenticate as an owner or publisher");
            assert_eq!(
                denied.code(),
                Some(&postgres::error::SqlState::INVALID_AUTHORIZATION_SPECIFICATION)
            );
        }
        let (version, now): (String, i64) = {
            let row = sql.query_one(
                "SELECT current_setting('server_version_num'), floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint", &[],
            ).unwrap();
            (row.get(0), row.get(1))
        };
        assert_eq!(version, "160004");
        let cutoff = now + 42_000;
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
        Some(cutoff)
    } else {
        None
    };
    let observer = PostgresTasks::open_local_preview(connect()).unwrap();
    let entry = &entries[index];
    let commit = own_commit.as_str();
    assert!(observer.lookup(commit).unwrap().is_none());
    let worker = store.register_worker(case).unwrap();
    let (dir, config) = pg_endpoint();
    let upstream = dir.join(".s.PGSQL.5432");
    #[cfg(feature = "remote-pg-inventory-test")]
    let tls = FixtureTls::load();
    #[cfg(feature = "remote-pg-inventory-test")]
    if let Some(tls) = &tls {
        assert_eq!(store.deployment(), &tls.deployment);
    }
    let uses_tls = env::var_os("RF_M201_TLS_PRIVATE").is_some();
    assert!(!uses_tls || cfg!(feature = "remote-pg-inventory-test"));
    let control = native_cutoff.map(|_| {
        #[cfg(feature = "remote-pg-inventory-test")]
        if let Some(tls) = &tls {
            return ReservedControl::attach_tls(
                pool,
                &tls.endpoint("rf_renew"),
                &mut starts.allowance(),
                tls.deployment.clone(),
                provider_cutoff,
            )
            .unwrap();
        }
        starts.take().expect("assigned renewal owner startup");
        ReservedControl::attach(
            pool,
            &upstream,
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
    let try_claim = || {
        provider_attempt::claim_with(pool, entry, &objects, |id| {
            #[cfg(feature = "remote-pg-inventory-test")]
            if let Some(tls) = &tls {
                return flow_store_postgres::owned_control::claim_ordinary_once_tls(
                    &tls.endpoint("rf_native"),
                    &mut starts.allowance(),
                    &tls.deployment,
                    id,
                    &worker,
                    first_lease_ms,
                    provider_cutoff.min(Instant::now() + SQL_BUDGET),
                );
            }
            starts.take().ok_or(Error::ControlUnacknowledged)?;
            claim_ordinary_once(
                &upstream,
                &config,
                store.deployment(),
                id,
                &worker,
                first_lease_ms,
                provider_cutoff.min(Instant::now() + SQL_BUDGET),
            )
        })
    };
    if index == 1 {
        let demand = Demand::for_task(entry.task, &objects).unwrap();
        let occupied = pool.try_attempt(&demand).unwrap();
        assert!(matches!(
            try_claim(),
            Err(ClaimFailure::Admission(Refusal::Saturated))
        ));
        starts.take().expect("assigned saturation probe startup");
        assert_unclaimed(&entry.invocation.id);
        assert!(observer.lookup(commit).unwrap().is_none());
        drop(occupied);
        println!("{case}: preclaim saturation; native invocation still ready, epoch 0, no attempt");
    }
    let attempt = try_claim().unwrap().unwrap();
    let claim = attempt.admission().clone();
    if let Some(port) = &publisher {
        let acknowledged = publisher_owner::bind_claim(
            port,
            &claim,
            commit,
            provider_cutoff.min(Instant::now() + Duration::from_secs(3)),
        );
        if !publisher_owner::assignment_fault().is_empty() {
            assert!(!acknowledged);
            assert!(observer.lookup(commit).unwrap().is_none());
            assert!(observer.pending_outcomes(16).unwrap().is_empty());
            assert!(connect().query_one(
                "SELECT NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = 'rf_publisher') AND NOT EXISTS (SELECT 1 FROM flow_native_v1.acceptance)", &[],
            ).map(|row| row.get::<_, bool>(0)).unwrap());
            return;
        }
        assert!(
            acknowledged,
            "unacknowledged operator bind, refuse before staging"
        );
    }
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
            let local_input = || {
                verify_predecessor(&observer, &claim, producer, false).unwrap();
                let retained = observer.lookup(&producer.commit).unwrap().unwrap();
                assert_ne!(retained.completion.fence.worker_incarnation, worker);
                let bundle = predecessor_bundle(&observer, producer).unwrap();
                object_reference(&bundle).unwrap().clone()
            };
            #[cfg(feature = "remote-pg-inventory-test")]
            let reference = if let Some(tls) = &tls {
                use flow_store_postgres::owned_control::FixtureEndpoint;
                // Charge each metadata dial. Never treat a pin without a
                // native receipt as an accepted predecessor or fall back.
                let until = provider_cutoff.min(Instant::now() + SQL_BUDGET);
                let prepared = inventory::reopen(
                    FixtureEndpoint::Tls(&tls.endpoint("rf_discovery"), &mut starts.allowance()),
                    &tls.deployment,
                    &producer.commit,
                    until,
                )
                .unwrap()
                .expect("accepted predecessor pin");
                let mut replay = Acceptance::attach_tls(
                    &tls.endpoint("rf_oracle"),
                    &mut starts.allowance(),
                    tls.deployment.clone(),
                    until,
                )
                .unwrap();
                assert_ne!(prepared.envelope().0.fence.worker_incarnation, worker);
                let reference = crate::runner::recovery::prepared_ordinary::resolve_claimed_input(
                    &prepared,
                    &claim,
                    producer,
                    &mut replay,
                    until,
                )
                .unwrap()
                .clone();
                println!("{case}: claimed predecessor proved by TLS pin and native replay");
                reference
            } else {
                local_input()
            };
            #[cfg(not(feature = "remote-pg-inventory-test"))]
            let reference = local_input();
            let version = reference.s3_object().unwrap().version_id;
            if env::var_os("RF_M201_REAL_S3").is_none() {
                assert_eq!(version, "produced+1/=");
            }
            assert_eq!(reference, expected(PRODUCED, version));
            println!("{case}: pinned {version} {}", reference.blob_digest());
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
    let use_real = env::var_os("RF_M201_REAL_S3").is_some();
    assert_eq!(
        pending,
        match index {
            0 => vec![],
            1 => vec![claim.predecessors[0].commit.as_str()],
            _ => {
                let mut expected = vec!["fixture:consumed", claim.predecessors[0].commit.as_str()];
                expected.sort_unstable();
                expected
            }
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
    let real_version = upload.reference().s3_object().unwrap().version_id;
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
            expected(
                PRODUCED,
                if use_real {
                    real_version
                } else {
                    "produced+1/="
                },
            )
        } else {
            expected(
                CONSUMED,
                if use_real {
                    real_version
                } else {
                    "consumed+1/="
                },
            )
        }
    );
    let envelope = envelope(&claim, upload.reference(), commit);
    if let Some(cutoff) = native_cutoff {
        let prepared = PreparedOrdinary::new(envelope.0, envelope.1).unwrap();
        let authority = provider_cutoff.min(upload.window().unwrap().io_deadline());
        // A dedicated charged exchange with the deployment publisher, not a
        // connection as the deployment owner or the publisher login.
        pool.try_control(CONTROL_FDS).unwrap().retain();
        let publication = publisher_owner::publish(publisher.unwrap(), &upload, &prepared);
        let before_acceptance = starts.0.get();
        let result = inventory::send_after_fresh(publication, || {
            accept_replacement(
                pool,
                &observer,
                &upload,
                prepared.envelope(),
                authority,
                true,
                &starts,
            )
        });
        let accepted = !publication_lost();
        if accepted {
            if uses_tls {
                assert!(matches!(result, Ok(Some(Ok(_)))), "{result:?}");
            } else {
                assert!(
                    matches!(result, Ok(Some(Err(Error::ControlUnacknowledged)))),
                    "{result:?}"
                );
            }
            // Observation only. This caller does not replay on a new owner.
            let (completion, bundle) = prepared.envelope();
            assert_eq!(
                &observer.lookup(commit).unwrap().unwrap().completion,
                completion
            );
            assert_eq!(
                observer.lookup_bundle(commit).unwrap().as_ref(),
                Some(bundle)
            );
            assert_eq!(observer.pending_outcomes(16).unwrap(), [commit]);
            // Renewal, publication and acceptance each keep their charge.
            assert!(pool.try_control(CONTROL_FDS).is_err());
            if uses_tls {
                println!("{case}: installed publisher reply authorized bounded TLS acceptance");
            } else {
                println!("{case}: native acceptance committed without final ACK");
            }
        } else {
            assert!(matches!(
                result,
                Err(inventory::InventoryError::Unacknowledged)
            ));
            assert_eq!(
                starts.0.get(),
                before_acceptance,
                "unknown publication acquired a final SQL start"
            );
            // Acceptance owner was never acquired. This is local accounting,
            // not a refund based on the retired publication connection.
            let _unused_acceptance = pool.try_control(CONTROL_FDS).unwrap();
            assert!(pool.try_control(CONTROL_FDS).is_err());
            assert!(observer.lookup(commit).unwrap().is_none());
            assert!(observer.lookup_bundle(commit).unwrap().is_none());
            assert!(observer.pending_outcomes(16).unwrap().is_empty());
            println!("{case}: publication committed without ACK; no final acceptance sent");
        }
        let id = &claim.invocation.id;
        // One dispatch and one pin, no native or local repeat.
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
        assert_eq!(
            row.get::<_, &str>(2),
            if accepted { "complete" } else { "active" }
        );
        assert_eq!(row.get::<_, i64>(3), cutoff);
        return;
    }
    let (completion, bundle) = envelope;
    let receipt = accept_replacement(
        pool,
        &observer,
        &upload,
        (&completion, &bundle),
        provider_cutoff,
        false,
        &starts,
    )
    .unwrap();
    assert_eq!(receipt.completion, completion);
    assert_eq!(observer.lookup(commit).unwrap(), Some(receipt));
    assert_eq!(observer.lookup_bundle(commit).unwrap(), Some(bundle));
    pending.push(commit.into());
    pending.sort_unstable();
    let mut observed = observer.pending_outcomes(16).unwrap();
    observed.sort_unstable();
    assert_eq!(observed, pending);
    println!(
        "{case}: SQL accepted {commit}, {}",
        upload.reference().blob_digest()
    );
}
