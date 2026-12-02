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
    net::Shutdown,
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
use fixture::{COMMIT, frame};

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
        let path = self.0.join("pg");
        let listener = UnixListener::bind(&path).unwrap();
        listener.set_nonblocking(true).unwrap();
        (path, listener)
    }
}

impl Drop for SocketDir {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.0.join("pg"));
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
    let dir = SocketDir::new("startup");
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
            Control::attach(
                &path,
                &config(),
                Deployment {
                    namespace: "startup".into(),
                    incarnation: "first".into(),
                },
                start + ACK_BUDGET
            ),
            Err(Error::ControlUnacknowledged)
        ));
        assert!((ACK_BUDGET..Duration::from_secs(3)).contains(&start.elapsed()));
        server.join().unwrap();
    });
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
            let mut caller = accept(&listener);
            let mut server = UnixStream::connect(upstream).unwrap();
            timeouts(&server);
            let mut requests = caller.try_clone().unwrap();
            let mut upstream = server.try_clone().unwrap();
            thread::scope(|scope| {
                let pump = scope.spawn(move || {
                    let result = io::copy(&mut requests, &mut upstream);
                    let eof = result.is_ok();
                    let _ = closed.send(eof);
                });
                let mut commits = 0;
                loop {
                    let (header, body) = frame(&mut server).unwrap();
                    if header[0] == b'C' && body == COMMIT {
                        commits += 1;
                        if commits == 3 {
                            let (ready_header, ready_body) = frame(&mut server).unwrap();
                            assert_eq!(ready_header[0], b'Z');
                            assert_eq!(ready_body, b"I");
                            held.send(()).unwrap();
                            wait_release.recv_timeout(IO_LIMIT).unwrap();
                            // Both replies arrive at the relay, but cannot be
                            // delivered to a retired local session.
                            assert!(
                                caller
                                    .write_all(&header)
                                    .and_then(|()| caller.write_all(&body))
                                    .is_err()
                            );
                            break;
                        }
                    }
                    caller.write_all(&header).unwrap();
                    caller.write_all(&body).unwrap();
                }
                caller.shutdown(Shutdown::Both).ok();
                server.shutdown(Shutdown::Both).ok();
                pump.join().unwrap();
            });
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
