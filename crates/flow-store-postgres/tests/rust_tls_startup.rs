#![cfg(all(unix, feature = "remote-pg-startup"))]

use flow_model::{
    identity::blob_digest,
    native_task::{Deployment, Invocation, InvocationId, LossPolicy, Rejection, TaskCommands},
};
use flow_store_postgres::{
    Error, PostgresTasks,
    owned_control::{
        Acceptance, Control, ProvisionedTls, StartupAllowance, claim_ordinary_once_tls,
    },
};
use postgres::{Client, Config, NoTls};
use std::{
    env, fs,
    io::{self, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};

const SSL_REQUEST: [u8; 8] = [0, 0, 0, 8, 4, 210, 22, 47];
const STALL: Duration = Duration::from_millis(900);
const IO_LIMIT: Duration = Duration::from_secs(5);

struct Fixture {
    address: SocketAddr,
    path: PathBuf,
    root: Vec<u8>,
    worker: Vec<u8>,
    deployment: Deployment,
}

impl Fixture {
    fn new() -> Self {
        let path = PathBuf::from(env::var_os("RF_M201_FIXTURE").expect("disposable fixture path"));
        Self {
            address: env::var("RF_M201_ADDRESS").unwrap().parse().unwrap(),
            root: fs::read(path.join("root.der")).unwrap(),
            worker: fs::read(path.join("worker.secret")).unwrap(),
            path,
            deployment: Deployment {
                namespace: "tls-fixture".into(),
                incarnation: "first".into(),
            },
        }
    }

    fn admin(&self) -> Client {
        let mut allowance = StartupAllowance::provisioned_once();
        allowance.begin(until()).unwrap();
        Config::new()
            .user("postgres")
            .dbname("postgres")
            .host_path(self.path.join("socket"))
            .port(5543)
            .connect_timeout(IO_LIMIT)
            .options("-c lock_timeout=5000 -c statement_timeout=5000")
            .connect(NoTls)
            .unwrap()
    }

    fn endpoint(&self) -> ProvisionedTls<'_> {
        ProvisionedTls {
            address: self.address,
            server_name: "db.fixture.invalid",
            ca_der: &self.root,
            database: "postgres",
            role: "fixture_worker",
            password: &self.worker,
        }
    }

    fn attach(&self, endpoint: &ProvisionedTls<'_>, until: Instant) -> Result<Control, Error> {
        let mut allowance = StartupAllowance::provisioned_once();
        Control::attach_tls(endpoint, &mut allowance, self.deployment.clone(), until)
    }
}

fn until() -> Instant {
    Instant::now() + IO_LIMIT
}

fn refused(result: Result<Control, Error>) {
    let Err(error) = result else {
        panic!("unexpected startup success")
    };
    assert!(matches!(error, Error::ControlUnacknowledged));
    assert_eq!(format!("{error:?}"), error.to_string());
    assert_eq!(
        error.to_string(),
        "PostgreSQL control exchange unacknowledged"
    );
}

fn assert_stall(start: Instant) {
    assert!((STALL..Duration::from_secs(3)).contains(&start.elapsed()));
}

#[test]
#[ignore = "requires tests/postgres_rust_transport_fixture.sh"]
fn authenticated_native_startup() {
    let fixture = Fixture::new();
    negotiation_faults(&fixture);
    println!(
        "PASS: validation before dial, SSLRequest-only refusal, negotiation/handshake stalls and local EOF"
    );
    let mut admin = fixture.admin();
    PostgresTasks::initialize(&mut admin, &fixture.deployment).unwrap();
    admin.batch_execute(
        "GRANT USAGE ON SCHEMA flow_native_v1 TO fixture_worker, fixture_acceptance, fixture_control;
        GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA flow_native_v1 TO fixture_worker, fixture_acceptance, fixture_control;
        GRANT USAGE ON ALL SEQUENCES IN SCHEMA flow_native_v1 TO fixture_worker, fixture_acceptance, fixture_control;",
    ).unwrap();
    let mut work = PostgresTasks::attach(admin, fixture.deployment.clone()).unwrap();
    let worker = work.register_worker("worker").unwrap();
    let invocation = Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "revision".into(),
            task: "task".into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"output"),
        loss_policy: LossPolicy::Hold,
    };
    work.submit(&invocation).unwrap();
    drop(work);
    let mut claim_start = StartupAllowance::provisioned_once();
    let claim = claim_ordinary_once_tls(
        &fixture.endpoint(),
        &mut claim_start,
        &fixture.deployment,
        &invocation.id,
        &worker,
        90_000,
        until(),
    )
    .unwrap()
    .unwrap();
    assert!(claim_start.is_spent());
    wait_until_fixture_idle(&fixture);
    let first = fixture.attach(&fixture.endpoint(), until()).unwrap();
    let acceptance_password = fs::read(fixture.path.join("acceptance.secret")).unwrap();
    let acceptance = Acceptance::attach_tls(
        &ProvisionedTls {
            role: "fixture_acceptance",
            password: &acceptance_password,
            ..fixture.endpoint()
        },
        &mut StartupAllowance::provisioned_once(),
        fixture.deployment.clone(),
        until(),
    )
    .unwrap();
    // Both ordinary slots are occupied. Neither the next ordinary dial nor
    // its failure can take the reserved control slot.
    refused(fixture.attach(&fixture.endpoint(), until()));
    let control_password = fs::read(fixture.path.join("control.secret")).unwrap();
    let mut control = fixture
        .attach(
            &ProvisionedTls {
                role: "fixture_control",
                password: &control_password,
                ..fixture.endpoint()
            },
            until(),
        )
        .unwrap();
    assert!(control.renew(&claim.fence, 120_000, until()).unwrap() > claim.lease_until_ms);
    assert_eq!(fixture.admin().query_one(
        "SELECT count(*) FROM pg_stat_activity a JOIN pg_stat_ssl s USING(pid)
         WHERE a.usename IN ('fixture_worker', 'fixture_control', 'fixture_acceptance') AND s.ssl AND s.version = 'TLSv1.2'", &[],
    ).unwrap().get::<_, i64>(0), 3);
    drop((control, acceptance, first));
    wait_until_fixture_idle(&fixture);
    println!(
        "PASS: native claim and reserved-role renewal, distinct ordinary/control/acceptance TLS owners"
    );

    let other_root = fs::read(fixture.path.join("other.der")).unwrap();
    for endpoint in [
        ProvisionedTls {
            server_name: "other.fixture.invalid",
            ..fixture.endpoint()
        },
        ProvisionedTls {
            ca_der: &other_root,
            ..fixture.endpoint()
        },
        ProvisionedTls {
            password: b"not-the-password",
            ..fixture.endpoint()
        },
        ProvisionedTls {
            role: "fixture_unbound",
            ..fixture.endpoint()
        },
    ] {
        refused(fixture.attach(&endpoint, until()));
        wait_until_fixture_idle(&fixture);
    }
    assert!(matches!(
        Control::attach_tls(
            &fixture.endpoint(),
            &mut StartupAllowance::provisioned_once(),
            Deployment {
                incarnation: "not-current".into(),
                ..fixture.deployment.clone()
            },
            until(),
        ),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    wait_until_fixture_idle(&fixture);
    println!(
        "PASS: fixed diagnostics for wrong name, root, password, non-SCRAM server and wrong native incarnation"
    );

    for record in [1, 3] {
        withhold_tls_application_record(&fixture, record);
        wait_until_fixture_idle(&fixture);
    }
    println!(
        "PASS: real PostgreSQL authentication and final auth/ReadyForQuery stalls retire local sockets"
    );

    let mut locker = fixture.admin();
    let mut lock = locker.transaction().unwrap();
    lock.batch_execute("LOCK TABLE flow_native_v1.deployment IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let start = Instant::now();
    refused(fixture.attach(&fixture.endpoint(), start + STALL));
    assert_stall(start);
    lock.rollback().unwrap();
    drop(locker);
    wait_until_fixture_idle(&fixture);
    drop(fixture.attach(&fixture.endpoint(), until()).unwrap());
    println!(
        "PASS: startup deadline includes native attach; fresh startup works after observed backend departure"
    );
}

fn wait_until_fixture_idle(fixture: &Fixture) {
    let until = until();
    let mut observer = fixture.admin();
    loop {
        if observer
            .query_one(
                "SELECT count(*) FROM pg_stat_activity WHERE usename LIKE 'fixture_%'",
                &[],
            )
            .unwrap()
            .get::<_, i64>(0)
            == 0
        {
            return;
        }
        assert!(Instant::now() < until, "fixture backend still present");
        thread::sleep(Duration::from_millis(10));
    }
}

fn withhold_tls_application_record(fixture: &Fixture, record: usize) {
    let listener = listener();
    let address = listener.local_addr().unwrap();
    thread::scope(|scope| {
        let relay = scope.spawn(|| {
            let mut front = accept(&listener);
            StartupAllowance::provisioned_once().begin(until()).unwrap();
            let mut back = TcpStream::connect_timeout(&fixture.address, IO_LIMIT).unwrap();
            back.set_read_timeout(Some(IO_LIMIT)).unwrap();
            back.set_write_timeout(Some(IO_LIMIT)).unwrap();
            let mut request = [0; 8];
            front.read_exact(&mut request).unwrap();
            assert_eq!(request, SSL_REQUEST);
            back.write_all(&request).unwrap();
            let mut reply = [0];
            back.read_exact(&mut reply).unwrap();
            assert_eq!(reply, *b"S");
            front.write_all(&reply).unwrap();
            thread::scope(|scope| {
                let mut reader = front.try_clone().unwrap();
                let mut writer = back.try_clone().unwrap();
                let upstream = scope.spawn(move || {
                    // Returns only after client EOF; the downstream thread
                    // keeps both sides open without sending the selected record.
                    io::copy(&mut reader, &mut writer).unwrap();
                });
                let mut seen = 0;
                loop {
                    let (header, body) = read_tls_record(&mut back);
                    if header[0] == 23 {
                        seen += 1;
                    }
                    if seen == record {
                        break;
                    }
                    front.write_all(&header).unwrap();
                    front.write_all(&body).unwrap();
                }
                upstream.join().unwrap();
            });
        });
        let start = Instant::now();
        refused(fixture.attach(
            &ProvisionedTls {
                address,
                ..fixture.endpoint()
            },
            start + STALL,
        ));
        assert_stall(start);
        relay.join().unwrap();
    });
}

fn read_tls_record(socket: &mut TcpStream) -> ([u8; 5], Vec<u8>) {
    let mut header = [0; 5];
    socket.read_exact(&mut header).unwrap();
    let mut body = vec![0; usize::from(u16::from_be_bytes([header[3], header[4]]))];
    socket.read_exact(&mut body).unwrap();
    (header, body)
}

fn listener() -> TcpListener {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    listener
}

fn accept(listener: &TcpListener) -> TcpStream {
    let until = until();
    loop {
        match listener.accept() {
            Ok((socket, _)) => {
                socket.set_read_timeout(Some(IO_LIMIT)).unwrap();
                socket.set_write_timeout(Some(IO_LIMIT)).unwrap();
                return socket;
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock && Instant::now() < until => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(error) => panic!("fixture accept: {error}"),
        }
    }
}

#[test]
#[ignore = "requires tests/postgres_rust_transport_fixture.sh after restarting with ssl=off"]
fn refuses_real_tls_disabled_listener() {
    let fixture = Fixture::new();
    assert_eq!(
        fixture
            .admin()
            .query_one("SHOW ssl", &[])
            .unwrap()
            .get::<_, &str>(0),
        "off"
    );
    refused(fixture.attach(&fixture.endpoint(), until()));
}

fn negotiation_faults(fixture: &Fixture) {
    let unopened = listener();
    let address = unopened.local_addr().unwrap();
    for endpoint in [
        ProvisionedTls {
            address,
            ca_der: b"invalid DER",
            ..fixture.endpoint()
        },
        ProvisionedTls {
            address,
            role: "too\0short",
            ..fixture.endpoint()
        },
        ProvisionedTls {
            address,
            server_name: "127.0.0.1",
            ..fixture.endpoint()
        },
    ] {
        assert!(matches!(
            fixture.attach(&endpoint, until()),
            Err(Error::Rejected(Rejection::Invalid))
        ));
    }
    refused(fixture.attach(
        &ProvisionedTls {
            address,
            ..fixture.endpoint()
        },
        Instant::now(),
    ));
    assert!(matches!(unopened.accept(), Err(error) if error.kind() == io::ErrorKind::WouldBlock));

    for ssl_reply in [Some(b'N'), None, Some(b'S')] {
        let listener = listener();
        let address = listener.local_addr().unwrap();
        thread::scope(|scope| {
            let peer = scope.spawn(|| {
                let mut peer = accept(&listener);
                let mut request = [0; 8];
                peer.read_exact(&mut request).unwrap();
                assert_eq!(request, SSL_REQUEST);
                if let Some(reply) = ssl_reply {
                    peer.write_all(&[reply]).unwrap();
                }
                if ssl_reply == Some(b'S') {
                    let (header, body) = read_tls_record(&mut peer);
                    assert_eq!(header[0], 22, "TLS handshake record");
                    assert_eq!(body[0], 1, "ClientHello");
                }
                assert_eq!(
                    peer.read(&mut [0]).unwrap(),
                    0,
                    "plaintext startup bytes after SSLRequest"
                );
            });
            let start = Instant::now();
            let endpoint = ProvisionedTls {
                address,
                ..fixture.endpoint()
            };
            let mut allowance = StartupAllowance::provisioned_once();
            refused(Control::attach_tls(
                &endpoint,
                &mut allowance,
                fixture.deployment.clone(),
                start + STALL,
            ));
            assert!(allowance.is_spent());
            if ssl_reply != Some(b'N') {
                assert_stall(start);
            }
            peer.join().unwrap();
            assert!(matches!(
                Control::attach_tls(
                    &endpoint,
                    &mut allowance,
                    fixture.deployment.clone(),
                    until()
                ),
                Err(Error::StartupExhausted)
            ));
            assert!(
                matches!(listener.accept(), Err(error) if error.kind() == io::ErrorKind::WouldBlock)
            );
        });
    }
    println!(
        "PASS: refused and stalled pre-auth starts spent their allowance; exhausted starts did not dial"
    );
}
