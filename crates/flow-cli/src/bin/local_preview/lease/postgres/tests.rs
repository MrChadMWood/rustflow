use super::*;
use crate::runner::{
    AttemptResult, Entry, Graph, Preparation, admission::Limits, child, execute, wire::Plan,
};
use flow_model::{
    native_task::{Cancellation, TaskCommands},
    result_bundle::ReturnValue,
};
use flow_store_postgres::PostgresTasks;
use std::{
    collections::BTreeMap,
    fs,
    io::{self, Read, Write},
    net::Shutdown,
    os::unix::{
        fs::{DirBuilderExt, OpenOptionsExt},
        net::{UnixListener, UnixStream},
    },
    path::PathBuf,
    sync::mpsc,
    thread,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio_postgres::config::SslMode;

#[path = "../../../../../../flow-store-postgres/tests/support/renewal_ack.rs"]
mod fixture;

const TEST_LIMIT: Duration = Duration::from_secs(17);

struct FixtureDir(PathBuf);

impl FixtureDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("rf-lease-{name}-{}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        Self(dir)
    }

    fn script(&self, script: &str) -> PathBuf {
        let path = self.0.join("child");
        fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o700)
            .open(&path)
            .unwrap()
            .write_all(script.as_bytes())
            .unwrap();
        path
    }
}

impl Drop for FixtureDir {
    fn drop(&mut self) {
        for name in ["child", "ready", "pg"] {
            let _ = fs::remove_file(self.0.join(name));
        }
        let _ = fs::remove_dir(&self.0);
    }
}

fn one_slot() -> LocalAdmission {
    LocalAdmission::new(Limits {
        tasks: 1,
        stage_bytes: 0,
        fds: CONTROL_FDS + 1,
        providers: 0,
        control_slots: 1,
        control_fds: CONTROL_FDS,
        attempt_fds: 1,
        provider_fds: 0,
    })
    .unwrap()
}

fn config() -> Config {
    let mut config = Config::new();
    config
        .user("postgres")
        .dbname("postgres")
        .ssl_mode(SslMode::Disable);
    config
}

fn accept(listener: &UnixListener) -> UnixStream {
    let until = Instant::now() + TEST_LIMIT;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                timeouts(&stream);
                return stream;
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock && Instant::now() < until => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(error) => panic!("fixture accept: {error}"),
        }
    }
}

fn timeouts(stream: &UnixStream) {
    stream.set_read_timeout(Some(TEST_LIMIT)).unwrap();
    stream.set_write_timeout(Some(TEST_LIMIT)).unwrap();
}

#[test]
fn startup_cutoff_retires_control_and_keeps_capacity() {
    let dir = FixtureDir::new("start");
    let path = dir.0.join("pg");
    let listener = UnixListener::bind(&path).unwrap();
    listener.set_nonblocking(true).unwrap();
    let pool = one_slot();
    let deployment = Deployment {
        namespace: "startup".into(),
        incarnation: "first".into(),
    };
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
            socket.write_all(b"R\0\0\0\x08\0\0\0\0").unwrap();
            assert_eq!(socket.read(&mut [0]).unwrap(), 0);
        });
        let started = Instant::now();
        let budget = Duration::from_millis(250);
        assert!(matches!(
            ReservedControl::attach(&pool, &path, &config(), deployment, started + budget),
            Err(Error::LeaseLost)
        ));
        // Startup stopped at the earlier work cutoff, not at the exchange timer.
        assert!((budget..EXCHANGE_BUDGET).contains(&started.elapsed()));
        assert!(pool.try_control(CONTROL_FDS).is_err());
        server.join().unwrap();
    });
}

fn withhold_renewal(
    listener: &UnixListener,
    upstream: &Path,
    held: mpsc::SyncSender<Instant>,
    release: mpsc::Receiver<()>,
) {
    let mut caller = accept(listener);
    let mut server = UnixStream::connect(upstream).unwrap();
    timeouts(&server);
    let mut requests = caller.try_clone().unwrap();
    let mut sink = server.try_clone().unwrap();
    thread::scope(|scope| {
        let pump = scope.spawn(move || io::copy(&mut requests, &mut sink));
        let mut commits = 0;
        loop {
            let (header, body) = fixture::frame(&mut server).unwrap();
            if header[0] == b'C' && body == fixture::COMMIT {
                commits += 1;
                if commits == 2 {
                    let (ready, status) = fixture::frame(&mut server).unwrap();
                    assert_eq!((ready[0], status.as_slice()), (b'Z', b"I".as_slice()));
                    held.send(Instant::now()).unwrap();
                    // EOF from local retirement, not a server cleanup receipt.
                    pump.join().unwrap().unwrap();
                    release.recv_timeout(TEST_LIMIT).unwrap();
                    assert!(
                        caller
                            .write_all(&header)
                            .and_then(|()| caller.write_all(&body))
                            .is_err()
                    );
                    server.shutdown(Shutdown::Both).unwrap();
                    break;
                }
            }
            caller.write_all(&header).unwrap();
            caller.write_all(&body).unwrap();
        }
    });
}

fn prepare(
    work: &PostgresTasks,
    graph: &Graph<'_>,
    entry: &Entry<'_>,
    claim: &Admission,
    launch: &Path,
    watch: &Watch,
) -> Result<AttemptResult> {
    execute(
        work,
        child::Launch::Direct(launch),
        entry,
        claim,
        Preparation::Renewing(watch),
        None,
        graph.objects.as_ref(),
    )
}

#[test]
#[ignore = "requires a fresh disposable PostgreSQL Unix-socket fixture"]
fn supervises_native_ack_loss_and_stale() {
    let socket_dir = PathBuf::from(
        std::env::var_os("RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR").expect("disposable socket dir"),
    );
    let upstream = socket_dir.join(".s.PGSQL.5432");
    let connect = || {
        ::postgres::Config::from(config())
            .host_path(&socket_dir)
            .options("-c statement_timeout=2000 -c lock_timeout=2000")
            .connect(::postgres::NoTls)
            .unwrap()
    };
    let mut admin = connect();
    let mut work = PostgresTasks::initialize_local_preview(connect()).unwrap();
    let deployment = work.deployment().clone();
    let now = || {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
    };
    let cutoff = now() + 43_000;
    let plan = Plan::read(
        r#"{"version":1,"source":"...","artifacts":true,"tasks":[
        {"name":"timely","inputs":{}},
        {"name":"unknown","inputs":{}},
        {"name":"stale","inputs":{}},
        {"name":"object","inputs":{},"output_codec":{"id":"json","version":1,"max_bytes":256}}
    ]}"#
        .as_bytes(),
    )
    .unwrap();
    let graph = Graph::new(&plan).unwrap();
    // The trusted native fixture pins deadlines without changing what the
    // public wire parser allows for object plans.
    let deadlines = BTreeMap::from([("timely".into(), cutoff), ("unknown".into(), cutoff)]);
    work.submit_shared_object_plan_with_deadlines(
        &graph.submissions(),
        graph.objects.as_ref().unwrap(),
        &deadlines,
    )
    .unwrap();
    let worker = work.register_worker("fixture-worker").unwrap();
    let entry = |name| &graph.entries[graph.by_name[name]];

    let timely = FixtureDir::new("timely");
    let child = timely.script("#!/bin/sh\n/bin/cat >/dev/null\n/bin/sleep 12\nprintf '%s' '{\"version\":1,\"status\":\"succeeded\",\"value\":false}'\n");
    let local_cutoff = Instant::now() + Duration::from_secs(40);
    let pool = one_slot();
    let control = ReservedControl::attach(
        &pool,
        &upstream,
        &config(),
        deployment.clone(),
        local_cutoff,
    )
    .unwrap();
    let started = Instant::now();
    let claim = work
        .claim(&entry("timely").invocation.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    let (value, window) = control
        .supervise(&claim, started, |watch| {
            prepare(&work, &graph, entry("timely"), &claim, &child, watch)
        })
        .unwrap();
    assert!(matches!(
        value,
        AttemptResult::Finished(ReturnValue::Bool(false), None)
    ));
    assert!(claim.lease_until_ms < window.until_ms);
    assert_eq!(window.until_ms, cutoff);
    assert_eq!(window.stop_at, local_cutoff);
    assert!(window.local <= local_cutoff);

    let unknown = FixtureDir::new("unknown");
    let child = unknown.script(&format!(
        "#!/bin/sh\n/bin/cat >/dev/null\nprintf '%s' \"$$\" > '{}'\n/bin/sleep 60\n",
        unknown.0.join("ready").display()
    ));
    let path = unknown.0.join("pg");
    let listener = UnixListener::bind(&path).unwrap();
    listener.set_nonblocking(true).unwrap();
    thread::scope(|scope| {
        let (held, observe_held) = mpsc::sync_channel(1);
        let (release, wait_release) = mpsc::channel();
        let relay = scope.spawn(|| withhold_renewal(&listener, &upstream, held, wait_release));
        let pool = one_slot();
        let control =
            ReservedControl::attach(&pool, &path, &config(), deployment.clone(), local_cutoff)
                .unwrap();
        let started = Instant::now();
        // Retained deadline is less than 35 s away now. Use a shorter claim
        // so the withheld renewal advances durable authority to the cutoff.
        let claim = work
            .claim(&entry("unknown").invocation.id, &worker, 20_000)
            .unwrap()
            .unwrap();
        let result = control.supervise(&claim, started, |watch| {
            assert!(matches!(
                prepare(&work, &graph, entry("unknown"), &claim, &child, watch),
                Err(Error::Child)
            ));
            assert!(matches!(watch.check(), Err(Error::LeaseLost)));
            Ok(()) // even a successfully prepared late result cannot hand off
        });
        assert!(matches!(result, Err(Error::LeaseLost)));
        let withheld = observe_held.recv_timeout(TEST_LIMIT).unwrap();
        assert!(withheld.elapsed() < Duration::from_secs(3));
        let pid: u32 = fs::read_to_string(unknown.0.join("ready"))
            .unwrap()
            .parse()
            .unwrap();
        assert!(
            !Path::new(&format!("/proc/{pid}")).exists(),
            "fixture child did not reap"
        );
        let row = admin
            .query_one(
                "SELECT deadline_ms FROM flow_native_v1.attempt WHERE id = $1",
                &[&claim.fence.attempt],
            )
            .unwrap();
        assert!(now() < claim.lease_until_ms);
        assert_eq!(row.get::<_, i64>(0), cutoff);
        assert!(
            work.lookup(&format!("local:{}", claim.fence.attempt))
                .unwrap()
                .is_none()
        );
        assert!(
            work.claim(&claim.fence.invocation, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert!(pool.try_control(CONTROL_FDS).is_err());
        assert!(matches!(
            ReservedControl::attach(
                &pool,
                &upstream,
                &config(),
                deployment.clone(),
                local_cutoff
            ),
            Err(Error::LeaseLost)
        ));
        release.send(()).unwrap();
        relay.join().unwrap();
    });

    let pool = one_slot();
    let control =
        ReservedControl::attach(&pool, &upstream, &config(), deployment, local_cutoff).unwrap();
    let started = Instant::now();
    let id = &entry("stale").invocation.id;
    let claim = work.claim(id, &worker, LEASE_MS).unwrap().unwrap();
    assert_eq!(work.cancel(id).unwrap(), Cancellation::HeldForRecovery);
    let result = control.supervise(&claim, started, |watch| {
        let until = Instant::now() + TEST_LIMIT;
        while watch.check().is_ok() {
            assert!(Instant::now() < until);
            thread::sleep(Duration::from_millis(5));
        }
        assert!(matches!(watch.check(), Err(Error::LeaseRenewalStale)));
        Ok(())
    });
    assert!(matches!(result, Err(Error::LeaseRenewalStale)));
    assert!(
        work.lookup(&format!("local:{}", claim.fence.attempt))
            .unwrap()
            .is_none()
    );
    assert!(pool.try_control(CONTROL_FDS).is_err());
}
