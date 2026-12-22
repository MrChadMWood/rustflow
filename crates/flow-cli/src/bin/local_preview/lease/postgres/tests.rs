use super::*;
use crate::runner::{
    AttemptResult, Entry, Graph, Preparation,
    admission::Limits,
    child, execute,
    postgres_test_support::{fixture, relay::hold_commit_ready},
    store::SocketEndpoint,
    wire::Plan,
};
use flow_model::{
    native_task::{Cancellation, Completion, OutcomeStatus, TaskCommands},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store_postgres::{PostgresTasks, owned_control::Acceptance};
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
fn reuses_reserved_owners_for_scalar_attempts_and_resolves_only_exact_ack() {
    let directory = std::env::var("RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR").unwrap();
    let database = std::env::var("RUSTFLOW_TEST_POSTGRES_SCALAR_DATABASE")
        .unwrap_or_else(|_| "postgres".into());
    let endpoint = SocketEndpoint::parse(&format!(
        "host={directory} dbname={database} user=postgres sslmode=disable"
    ))
    .unwrap();
    let (socket, config) = endpoint.owned_unix().unwrap();
    let mut work = endpoint.initialize().unwrap();
    let deployment = work.deployment().clone();
    let plan = Plan::read(
        br#"{"version":1,"source":"...","tasks":[
        {"name":"root","inputs":{}},
        {"name":"dependent","inputs":{"value":"root"}},
        {"name":"retry","inputs":{},"retry":{"delay_ms":1}},
        {"name":"cancelled","inputs":{}},
        {"name":"lost","inputs":{}}
    ]}"#
        .as_slice(),
    )
    .unwrap();
    let graph = Graph::new(&plan).unwrap();
    use crate::runner::store::PreviewStore;
    PreviewStore::submit_local_preview_plan(
        &mut work,
        &graph.submissions(),
        None,
        &BTreeMap::new(),
        &BTreeMap::new(),
        None,
        None,
    )
    .unwrap();
    let worker = work.register_worker("inline-worker").unwrap();
    let entry = |name| &graph.entries[graph.by_name[name]];
    let pool = LocalAdmission::new(Limits {
        tasks: 1,
        stage_bytes: 0,
        fds: 5 * CONTROL_FDS + 1,
        providers: 0,
        control_slots: 5,
        control_fds: 5 * CONTROL_FDS,
        attempt_fds: 1,
        provider_fds: 0,
    })
    .unwrap();
    let mut claims = ReservedControl::attach_with(&pool, None, |until| {
        Control::attach(&socket, &config, deployment.clone(), until)
    })
    .unwrap();
    let mut renewal =
        ReservedControl::attach_unix(&pool, &socket, &config, deployment.clone(), None).unwrap();
    let accept = |path: &Path| {
        ReservedControl::attach_with(&pool, None, |until| {
            Acceptance::attach(path, &config, deployment.clone(), until)
        })
        .unwrap()
    };
    let mut acceptance = accept(&socket);
    let mut readback = accept(&socket);
    let until = || Instant::now() + EXCHANGE_BUDGET;
    let launch = FixtureDir::new("inline-worker");
    let child = launch.script(
        "#!/bin/sh\n/bin/cat >/dev/null\n/bin/sleep 15\nprintf '%s' '{\"version\":1,\"status\":\"succeeded\",\"value\":false}'\n",
    );
    let claim = |claims: &mut Control, name, lease_ms| {
        let start = Instant::now();
        let claim = claims
            .claim_ordinary(
                &entry(name).invocation.id,
                &worker,
                lease_ms,
                start + EXCHANGE_BUDGET,
            )
            .unwrap()
            .unwrap();
        (start, claim)
    };
    let bundle = |returned| {
        ResultBundle::new(
            &deployment.namespace,
            ProposedOutcome::Succeeded {
                returned: Some(returned),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap()
    };
    let completion = |claim: &Admission, bundle: &ResultBundle| Completion {
        commit: format!("local:{}", claim.fence.attempt),
        fence: claim.fence.clone(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };

    let first_lease = 13_000;
    let (start, root) = claim(&mut claims, "root", first_lease);
    let (returned, window) = renewal
        .supervise_attempt(&root, start, first_lease, None, |watch| {
            prepare(&work, &graph, entry("root"), &root, &child, watch)
        })
        .unwrap();
    let AttemptResult::Finished(ReturnValue::Bool(false), None) = returned else {
        panic!("expected false scalar");
    };
    assert!(window.until_ms > root.lease_until_ms);
    assert!(start.elapsed() > Duration::from_millis(u64::from(first_lease)));
    let false_bundle = bundle(ReturnValue::Bool(false));
    let root_completion = completion(&root, &false_bundle);
    let root_receipt = acceptance
        .complete_preview_inline(
            &root_completion,
            Some(&false_bundle),
            until().min(window.io_deadline()),
        )
        .unwrap();

    let (start, dependent) = claim(&mut claims, "dependent", LEASE_MS);
    assert_eq!(dependent.predecessors.len(), 1);
    let pin = &dependent.predecessors[0];
    assert_eq!(pin.commit, root_completion.commit);
    assert_eq!(pin.outcome, root_completion.outcome);
    let (receipt, result) = claims
        .lookup_preview_predecessor(&pin.commit, true, until())
        .unwrap()
        .unwrap();
    assert_eq!(receipt, root_receipt);
    assert_eq!(
        result.unwrap().canonical_bytes(),
        false_bundle.canonical_bytes()
    );
    let ((), window) = renewal
        .supervise_attempt(&dependent, start, LEASE_MS, None, |_| Ok(()))
        .unwrap();
    let null_bundle = bundle(ReturnValue::Null);
    let result = completion(&dependent, &null_bundle);
    assert_eq!(
        acceptance
            .complete_preview_inline(
                &result,
                Some(&null_bundle),
                until().min(window.io_deadline())
            )
            .unwrap()
            .completion,
        result
    );
    let (_, failed) = claim(&mut claims, "retry", LEASE_MS);
    assert!(
        acceptance
            .record_preview_retry(&failed.fence, until())
            .unwrap()
    );
    // The native database clock decides eligibility; this crosses the pinned 1 ms delay.
    thread::sleep(Duration::from_millis(5));
    let (_, retry) = claim(&mut claims, "retry", LEASE_MS);
    assert_eq!(retry.fence.epoch, failed.fence.epoch + 1);
    assert!(
        !acceptance
            .record_preview_retry(&retry.fence, until())
            .unwrap()
    );
    let failed = Completion {
        fence: retry.fence.clone(),
        status: OutcomeStatus::Failed,
        outcome: flow_store::native_task::local_preview::failed_outcome(),
        commit: format!("local:{}", retry.fence.attempt),
    };
    assert_eq!(
        acceptance
            .complete_preview_inline(&failed, None, until())
            .unwrap()
            .completion,
        failed
    );
    let (_, cancelled) = claim(&mut claims, "cancelled", LEASE_MS);

    let result = completion(&cancelled, &null_bundle);
    assert_eq!(
        work.cancel(&cancelled.invocation.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    assert!(matches!(
        acceptance.complete_preview_inline(&result, Some(&null_bundle), until()),
        Err(PgError::Rejected(Rejection::Stale))
    ));
    assert!(
        readback
            .lookup_preview_inline(&result, Some(&null_bundle), until())
            .unwrap()
            .is_none()
    );
    assert!(pool.try_control(CONTROL_FDS).is_ok());

    let relayed = FixtureDir::new("inline-acceptance");
    let path = relayed.0.join("pg");
    let listener = UnixListener::bind(&path).unwrap();
    listener.set_nonblocking(true).unwrap();
    thread::scope(|scope| {
        let (held, wait_held) = mpsc::sync_channel(1);
        let (closed, wait_closed) = mpsc::sync_channel(1);
        let (release, wait_release) = mpsc::sync_channel(1);
        let relay =
            scope.spawn(|| hold_commit_ready(listener, &socket, 2, held, closed, wait_release));
        let mut owner = accept(&path);
        assert!(pool.try_control(CONTROL_FDS).is_err());
        let (_, lost) = claim(&mut claims, "lost", LEASE_MS);
        let result = completion(&lost, &false_bundle);
        assert!(
            readback
                .lookup_preview_inline(&result, Some(&false_bundle), until())
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            owner.complete_preview_inline(&result, Some(&false_bundle), until()),
            Err(PgError::ControlUnacknowledged)
        ));
        wait_held.recv_timeout(TEST_LIMIT).unwrap();
        assert!(wait_closed.recv_timeout(TEST_LIMIT).unwrap());
        assert!(pool.try_control(CONTROL_FDS).is_err());
        assert!(matches!(
            owner.complete_preview_inline(&result, Some(&false_bundle), until()),
            Err(PgError::ControlUnacknowledged)
        ));
        assert_eq!(
            readback
                .lookup_preview_inline(&result, Some(&false_bundle), until())
                .unwrap()
                .unwrap()
                .completion,
            result
        );
        let mismatch = completion(&lost, &null_bundle);
        assert!(matches!(
            readback.lookup_preview_inline(&mismatch, Some(&null_bundle), until()),
            Err(PgError::Rejected(Rejection::Conflict))
        ));
        assert!(
            claims
                .claim_ordinary(&lost.invocation.id, &worker, LEASE_MS, until())
                .unwrap()
                .is_none()
        );
        release.send(()).unwrap();
        relay.join().unwrap();
    });
    let mut admin = endpoint.connect(true).unwrap();
    let row = admin
        .query_one(
            "SELECT (SELECT count(*) FROM flow_native_v1.attempt),
                (SELECT count(*) FROM flow_native_v1.acceptance),
                (SELECT count(*) FROM flow_native_v1.outcome_outbox)",
            &[],
        )
        .unwrap();
    assert_eq!(
        (
            row.get::<_, i64>(0),
            row.get::<_, i64>(1),
            row.get::<_, i64>(2)
        ),
        (6, 4, 4)
    );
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
        assert!(withheld.elapsed() < EXCHANGE_BUDGET + Duration::from_secs(2));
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

/// The unconfigured scalar worker keeps its owners after outcomes that leave
/// no completion unconfirmed: a definitive stale refusal (the acceptance
/// rollback is acknowledged) and a lost body (every renewal acknowledged).
/// Default owners still retire on both. The refused fence stays refused.
#[test]
#[ignore = "requires a fresh disposable PostgreSQL Unix-socket fixture"]
fn opted_in_owners_survive_stale_refusal_and_lost_body() {
    let directory = std::env::var("RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR").unwrap();
    let database = std::env::var("RUSTFLOW_TEST_POSTGRES_SCALAR_DATABASE")
        .unwrap_or_else(|_| "postgres".into());
    let endpoint = SocketEndpoint::parse(&format!(
        "host={directory} dbname={database} user=postgres sslmode=disable"
    ))
    .unwrap();
    let (socket, config) = endpoint.owned_unix().unwrap();
    let mut work = endpoint.initialize().unwrap();
    let deployment = work.deployment().clone();
    let plan = Plan::read(
        br#"{"version":1,"source":"...","tasks":[
        {"name":"cancelled","inputs":{}},
        {"name":"after","inputs":{}},
        {"name":"lost","inputs":{}},
        {"name":"next","inputs":{}},
        {"name":"plain_cancelled","inputs":{}},
        {"name":"plain_lost","inputs":{}}
    ]}"#
        .as_slice(),
    )
    .unwrap();
    let graph = Graph::new(&plan).unwrap();
    use crate::runner::store::PreviewStore;
    PreviewStore::submit_local_preview_plan(
        &mut work,
        &graph.submissions(),
        None,
        &BTreeMap::new(),
        &BTreeMap::new(),
        None,
        None,
    )
    .unwrap();
    let worker = work.register_worker("owner-worker").unwrap();
    let id = |name| graph.entries[graph.by_name[name]].invocation.id.clone();
    let pool = LocalAdmission::new(Limits {
        tasks: 1,
        stage_bytes: 0,
        fds: 5 * CONTROL_FDS + 1,
        providers: 0,
        control_slots: 5,
        control_fds: 5 * CONTROL_FDS,
        attempt_fds: 1,
        provider_fds: 0,
    })
    .unwrap();
    let mut claims = ReservedControl::attach_with(&pool, None, |until| {
        Control::attach(&socket, &config, deployment.clone(), until)
    })
    .unwrap();
    let mut renewal =
        ReservedControl::attach_unix(&pool, &socket, &config, deployment.clone(), None)
            .unwrap()
            .retain_after_body_failure();
    let mut plain_renewal =
        ReservedControl::attach_unix(&pool, &socket, &config, deployment.clone(), None).unwrap();
    let accept = |opted: bool| {
        ReservedControl::attach_with(&pool, None, |until| {
            Acceptance::attach(&socket, &config, deployment.clone(), until).map(|owner| {
                if opted {
                    owner.retain_after_stale_refusal()
                } else {
                    owner
                }
            })
        })
        .unwrap()
    };
    let mut acceptance = accept(true);
    let mut plain = accept(false);
    let until = || Instant::now() + EXCHANGE_BUDGET;
    let mut claim = |name| {
        let start = Instant::now();
        let admitted = claims
            .claim_ordinary(&id(name), &worker, LEASE_MS, start + EXCHANGE_BUDGET)
            .unwrap()
            .unwrap();
        (start, admitted)
    };
    let null = ResultBundle::new(
        &deployment.namespace,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = |claim: &Admission| Completion {
        commit: format!("local:{}", claim.fence.attempt),
        fence: claim.fence.clone(),
        status: null.status(),
        outcome: null.outcome_digest(),
    };

    // A late completion of a cancelled attempt is refused definitively.
    for (name, owner, opted) in [
        ("cancelled", &mut acceptance, true),
        ("plain_cancelled", &mut plain, false),
    ] {
        let (_, cancelled) = claim(name);
        assert_eq!(
            work.cancel(&cancelled.invocation.id).unwrap(),
            Cancellation::HeldForRecovery
        );
        assert!(matches!(
            owner.complete_preview_inline(&completion(&cancelled), Some(&null), until()),
            Err(PgError::Rejected(Rejection::Stale))
        ));
        assert_eq!(owner.round_trips().is_some(), opted, "{name}");
        // The refused fence stays refused on the surviving owner.
        if opted {
            assert!(matches!(
                owner.complete_preview_inline(&completion(&cancelled), Some(&null), until()),
                Err(PgError::Rejected(Rejection::Stale))
            ));
        }
    }
    // The surviving owner accepts this worker's next, separately fenced task.
    let (start, after) = claim("after");
    let ((), window) = renewal
        .supervise_attempt(&after, start, LEASE_MS, None, |_| Ok(()))
        .unwrap();
    assert_eq!(
        acceptance
            .complete_preview_inline(
                &completion(&after),
                Some(&null),
                until().min(window.io_deadline())
            )
            .unwrap()
            .completion,
        completion(&after)
    );

    // A lost body issues no completion; only the opted-in renewal survives.
    for (name, owner, opted) in [
        ("lost", &mut renewal, true),
        ("plain_lost", &mut plain_renewal, false),
    ] {
        let (start, lost) = claim(name);
        assert!(matches!(
            owner.supervise_attempt(&lost, start, LEASE_MS, None, |_| Err::<(), _>(Error::Child)),
            Err(Error::Child)
        ));
        assert_eq!(owner.is_live(), opted, "{name}");
    }
    let (start, next) = claim("next");
    let ((), window) = renewal
        .supervise_attempt(&next, start, LEASE_MS, None, |_| Ok(()))
        .unwrap();
    acceptance
        .complete_preview_inline(
            &completion(&next),
            Some(&null),
            until().min(window.io_deadline()),
        )
        .unwrap();
    let mut admin = endpoint.connect(true).unwrap();
    let states: Vec<(String, String)> = admin
        .query(
            "SELECT task, state FROM flow_native_v1.invocation ORDER BY task",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    let expected = [
        ("after", "complete"),
        ("cancelled", "cancel_held"),
        ("lost", "active"),
        ("next", "complete"),
        ("plain_cancelled", "cancel_held"),
        ("plain_lost", "active"),
    ];
    assert_eq!(
        states,
        expected.map(|(task, state)| (task.to_owned(), state.to_owned()))
    );
}
