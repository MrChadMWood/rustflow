use super::*;
use flow_model::{
    identity::blob_digest,
    ordinary_object::{CodecId, ObjectCodec, ObjectPlan},
    preview_submission::PreviewSubmission,
};
use flow_store::native_task::local_preview::RUN;
use std::{
    collections::BTreeMap,
    fs,
    io::{self, Read, Write},
    os::unix::{
        fs::DirBuilderExt,
        net::{UnixListener, UnixStream},
    },
    path::PathBuf,
    sync::mpsc,
    thread,
    time::Duration,
};

#[path = "../../tests/support/renewal_ack.rs"]
mod fixture;
#[path = "../../tests/support/hold_commit.rs"]
mod relay;
use relay::{hold_commit, hold_commit_ready};

const IO_LIMIT: Duration = Duration::from_secs(6);
const ACK_BUDGET: Duration = Duration::from_millis(900);

struct SocketDir(PathBuf);

impl SocketDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("rf-pg-{}-{name}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }

    fn listener(&self) -> (PathBuf, UnixListener) {
        self.named_listener("pg")
    }

    fn named_listener(&self, name: &str) -> (PathBuf, UnixListener) {
        let path = self.0.join(name);
        let listener = UnixListener::bind(&path).unwrap();
        listener.set_nonblocking(true).unwrap();
        (path, listener)
    }
}

impl Drop for SocketDir {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.0.join("pg"));
        let _ = fs::remove_file(self.0.join(".s.PGSQL.5432"));
        let _ = fs::remove_dir(&self.0);
    }
}

fn accept(listener: &UnixListener) -> UnixStream {
    let until = Instant::now() + IO_LIMIT;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                timeouts(&stream);
                return stream;
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < until => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(e) => panic!("fixture accept: {e}"),
        }
    }
}

fn timeouts(stream: &UnixStream) {
    stream.set_read_timeout(Some(IO_LIMIT)).unwrap();
    stream.set_write_timeout(Some(IO_LIMIT)).unwrap();
}

fn config() -> Config {
    let mut config = Config::new();
    config
        .user("postgres")
        .dbname("postgres")
        .ssl_mode(SslMode::Disable);
    config
}

#[test]
fn startup_without_ready_retires_socket() {
    withheld_startup("startup", |path, until| {
        Control::attach(path, &config(), deployment(), until).map(|_| ())
    });
}

#[test]
fn guarded_peer_spends_a_failed_dial_and_refuses_the_next_before_io() {
    let dir = SocketDir::new("guarded-peer");
    let config = config();
    let mut allowance = StartupAllowance::provisioned_once();
    let path = dir.0.join("pg");
    let connect = |allowance: &mut StartupAllowance, until| {
        Session::connect_peer(PeerStartup::guarded(&path, &config, allowance), until)
    };
    assert!(matches!(
        connect(&mut allowance, Instant::now()),
        Err(Error::ControlUnacknowledged)
    ));
    assert!(!allowance.is_spent());
    assert!(matches!(
        connect(&mut allowance, Instant::now() + IO_LIMIT),
        Err(Error::ControlUnacknowledged)
    ));
    assert!(allowance.is_spent());
    let (_, listener) = dir.listener();
    assert!(matches!(
        connect(&mut allowance, Instant::now() + IO_LIMIT),
        Err(Error::StartupExhausted)
    ));
    assert!(matches!(listener.accept(), Err(error) if error.kind() == io::ErrorKind::WouldBlock));
}

fn deployment() -> Deployment {
    Deployment {
        namespace: "claim-fixture".into(),
        incarnation: "first".into(),
    }
}

fn invocation(task: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "revision".into(),
            task: task.into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"output"),
        loss_policy: LossPolicy::Hold,
    }
}

#[test]
fn native_claim_startup_without_ready_retires_socket() {
    withheld_startup("claim-startup", |path, until| {
        claim_ordinary_once(
            path,
            &config(),
            &deployment(),
            &invocation("claim").id,
            "worker",
            30_000,
            until,
        )
        .map(|_| ())
    });
}

fn withheld_startup(name: &str, exchange: impl FnOnce(&Path, Instant) -> Result<(), Error>) {
    let dir = SocketDir::new(name);
    let (path, listener) = dir.listener();
    thread::scope(|scope| {
        let server = scope.spawn(|| {
            let mut socket = accept(&listener);
            let mut size = [0; 4];
            socket.read_exact(&mut size).unwrap();
            let size = u32::from_be_bytes(size);
            assert!((8..=512).contains(&size));
            socket
                .read_exact(&mut vec![0; (size - 4) as usize])
                .unwrap();
            // AuthenticationOk only; keep the socket open with ReadyForQuery withheld.
            socket.write_all(b"R\0\0\0\x08\0\0\0\0").unwrap();
            assert_eq!(socket.read(&mut [0]).unwrap(), 0);
        });
        let start = Instant::now();
        assert!(matches!(
            exchange(&path, start + ACK_BUDGET),
            Err(Error::ControlUnacknowledged)
        ));
        assert!((ACK_BUDGET..Duration::from_secs(3)).contains(&start.elapsed()));
        server.join().unwrap();
    });
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL Unix-socket fixture"]
fn native_claim_acknowledges_decisions_and_bounds_lock_wait() {
    let upstream = PathBuf::from(
        std::env::var_os("RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR").expect("disposable socket dir"),
    );
    let connect = || {
        postgres::Config::from(config())
            .host_path(&upstream)
            .options("-c statement_timeout=5000 -c lock_timeout=5000")
            .connect(NoTls)
            .unwrap()
    };
    let deployment = deployment();
    let mut admin = connect();
    PostgresTasks::initialize(&mut admin, &deployment).unwrap();
    let mut work = PostgresTasks::attach(connect(), deployment.clone()).unwrap();
    let worker = work.register_worker("native-claimer").unwrap();
    let ordinary = invocation("ordinary");
    work.submit(&ordinary).unwrap();
    let path = upstream.join(".s.PGSQL.5432");
    let claim = |id: &InvocationId, worker: &str, until| {
        claim_ordinary_once(&path, &config(), &deployment, id, worker, 30_000, until)
    };
    let until = || Instant::now() + ACK_BUDGET;
    assert!(
        claim(&invocation("absent").id, &worker, until())
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        claim(&ordinary.id, "unregistered", until()),
        Err(Error::Rejected(Rejection::Stale))
    ));

    let unknown = invocation("unknown");
    work.submit(&unknown).unwrap();
    let dir = SocketDir::new("claim-ready");
    let (relayed, listener) = dir.listener();
    thread::scope(|scope| {
        let (held, wait_held) = mpsc::sync_channel(1);
        let (closed, wait_closed) = mpsc::sync_channel(1);
        let (release, wait_release) = mpsc::sync_channel(1);
        let relay =
            scope.spawn(|| hold_commit_ready(listener, &path, 2, held, closed, wait_release));
        let mut owner = Control::attach(&relayed, &config(), deployment.clone(), until()).unwrap();
        assert!(matches!(
            owner.claim_ordinary(&unknown.id, &worker, 30_000, until()),
            Err(Error::ControlUnacknowledged)
        ));
        wait_held.recv_timeout(IO_LIMIT).unwrap();
        assert!(wait_closed.recv_timeout(IO_LIMIT).unwrap());
        // The attempt is durable but no admission escaped the call. A second
        // claim on the retired owner cannot issue SQL; a healthy caller sees a miss.
        assert!(matches!(
            owner.claim_ordinary(&unknown.id, &worker, 30_000, until()),
            Err(Error::ControlUnacknowledged)
        ));
        assert!(claim(&unknown.id, &worker, until()).unwrap().is_none());
        let row = admin
            .query_one(
                "SELECT state, epoch FROM flow_native_v1.invocation
                 WHERE (run, revision, task) = ($1, $2, $3)",
                &params(&unknown.id),
            )
            .unwrap();
        assert_eq!((row.get::<_, &str>(0), row.get::<_, i64>(1)), ("active", 1));
        release.send(()).unwrap();
        relay.join().unwrap();
    });

    let mut locker = connect();
    let mut lock = locker.transaction().unwrap();
    let blocker: i32 = lock
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0);
    lock.query_one(
        "SELECT 1 FROM flow_native_v1.invocation WHERE (run, revision, task) = ($1,$2,$3) FOR UPDATE",
        &params(&ordinary.id),
    ).unwrap();
    // Run the lock fault on a different invocation from the later ACK. An
    // unacknowledged claim is never permission to retry the same invocation.
    let positive = invocation("positive");
    work.submit(&positive).unwrap();
    thread::scope(|scope| {
        let mut observer = connect();
        let start = Instant::now();
        let (path, deployment, id, worker) = (&path, &deployment, &ordinary.id, worker.as_str());
        let caller = scope.spawn(move || {
            claim_ordinary_once(
                path,
                config().application_name("claim-lock-fault"),
                deployment,
                id,
                worker,
                30_000,
                start + ACK_BUDGET,
            )
        });
        loop {
            if observer.query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = 'claim-lock-fault' AND $1 = ANY(pg_blocking_pids(pid)))",
                &[&blocker],
            ).unwrap().get::<_, bool>(0) {
                break;
            }
            assert!(
                start.elapsed() < ACK_BUDGET,
                "claim never reached invocation lock"
            );
            thread::sleep(Duration::from_millis(2));
        }
        assert!(matches!(
            caller.join().unwrap(),
            Err(Error::ControlUnacknowledged)
        ));
        assert!((ACK_BUDGET..Duration::from_secs(3)).contains(&start.elapsed()));
        // This observation is while the blocker is still held. It does not
        // certify retirement of the timed-out backend or refund capacity.
        let row = observer
            .query_one(
                "SELECT state, epoch, (SELECT count(*) FROM flow_native_v1.attempt
                WHERE (run, revision, task) = ($1,$2,$3))
             FROM flow_native_v1.invocation WHERE (run, revision, task) = ($1,$2,$3)",
                &params(&ordinary.id),
            )
            .unwrap();
        assert_eq!(
            (
                row.get::<_, &str>(0),
                row.get::<_, i64>(1),
                row.get::<_, i64>(2)
            ),
            ("ready", 0, 0)
        );
        let admission = claim(&positive.id, worker, until()).unwrap().unwrap();
        let row = observer
            .query_one(
                "SELECT worker, epoch, deadline_ms FROM flow_native_v1.attempt WHERE id = $1",
                &[&admission.fence.attempt],
            )
            .unwrap();
        assert_eq!(admission.invocation, positive);
        assert_eq!(row.get::<_, &str>(0), worker);
        assert_eq!(row.get::<_, i64>(1), 1);
        assert_eq!(row.get::<_, i64>(2), admission.lease_until_ms);
    });
    lock.rollback().unwrap();
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL Unix-socket fixture"]
fn native_renewal_ack_then_retire_after_withheld_commit() {
    let upstream = PathBuf::from(
        std::env::var_os("RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR").expect("disposable socket dir"),
    );
    let connect = || {
        postgres::Config::new()
            .host_path(&upstream)
            .user("postgres")
            .dbname("postgres")
            .ssl_mode(SslMode::Disable)
            .options("-c statement_timeout=2000 -c lock_timeout=2000")
            .connect(NoTls)
            .unwrap()
    };
    let mut admin = connect();
    let mut work = PostgresTasks::initialize_local_preview(connect()).unwrap();
    let deployment = work.deployment().clone();
    let plan = ObjectPlan {
        outputs: BTreeMap::from([(
            "producer".into(),
            ObjectCodec {
                id: CodecId::Json,
                version: 1,
                max_bytes: 256,
                module: None,
            },
        )]),
    };
    let revision = blob_digest(b"owned renewal cutoff");
    let task = Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: "producer".into(),
        },
        definition: revision,
        inputs: blob_digest(b"exact input"),
        output_contract: plan.digest(),
        loss_policy: LossPolicy::Hold,
    };
    let now: i64 = admin
        .query_one(
            "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint",
            &[],
        )
        .unwrap()
        .get(0);
    let cutoff = now + 60_000;
    work.submit_shared_object_plan_with_deadlines(
        &[PreviewSubmission {
            invocation: &task,
            predecessors: &[],
            retry: None,
        }],
        &plan,
        &BTreeMap::from([("producer".into(), cutoff)]),
    )
    .unwrap();

    let dir = SocketDir::new("commit");
    let (path, listener) = dir.listener();
    thread::scope(|scope| {
        let (held, wait_held) = mpsc::sync_channel(1);
        let (closed, wait_closed) = mpsc::sync_channel(1);
        let (release, wait_release) = mpsc::sync_channel(1);
        let upstream = upstream.join(".s.PGSQL.5432");
        let direct = upstream.clone();
        let relay = scope.spawn(move || {
            hold_commit(listener, &upstream, 3, held, closed, wait_release);
        });
        let until = || Instant::now() + ACK_BUDGET;
        let mut control = Control::attach(&path, &config(), deployment.clone(), until()).unwrap();
        let mut rejection = Control::attach(&direct, &config(), deployment, until()).unwrap();
        let worker = work.register_worker("owned-renewer").unwrap();
        let claim = work.claim(&task.id, &worker, 30_000).unwrap().unwrap();
        let positive = control.renew(&claim.fence, 40_000, until()).unwrap();
        assert!(claim.lease_until_ms < positive && positive < cutoff);
        let start = Instant::now();
        assert!(matches!(
            control.renew(&claim.fence, 80_000, start + ACK_BUDGET),
            Err(Error::ControlUnacknowledged)
        ));
        assert!((ACK_BUDGET..Duration::from_secs(3)).contains(&start.elapsed()));
        wait_held.recv_timeout(IO_LIMIT).unwrap();
        assert!(wait_closed.recv_timeout(IO_LIMIT).unwrap());
        let row = admin
            .query_one(
                "SELECT deadline_ms, floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint
             FROM flow_native_v1.attempt WHERE id = $1",
                &[&claim.fence.attempt],
            )
            .unwrap();
        assert_eq!(row.get::<_, i64>(0), cutoff);
        assert!(row.get::<_, i64>(1) < positive);
        release.send(()).unwrap();
        relay.join().unwrap();
        assert!(matches!(
            control.renew(&claim.fence, 80_000, until()),
            Err(Error::ControlUnacknowledged)
        ));
        assert!(work.claim(&task.id, &worker, 30_000).unwrap().is_none());
        // Test-only native cancellation, after observing state independently;
        // not a response to uncertainty in the control adapter.
        assert_eq!(
            work.cancel(&task.id).unwrap(),
            Cancellation::HeldForRecovery
        );
        assert!(matches!(
            rejection.renew(&claim.fence, 40_000, until()),
            Err(Error::Rejected(Rejection::Stale))
        ));
    });
}

mod acceptance_tests;
