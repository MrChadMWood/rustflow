//! Negative control for bounded ordinary renewal. This relay is fixture-only.

use std::{
    io::{self, Read, Write},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use flow_model::{
    identity::blob_digest,
    native_task::{
        Cancellation, Deployment, Invocation, InvocationId, LossPolicy, Rejection, TaskCommands,
    },
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Config, NoTls};

const FIXTURE_LIMIT: Duration = Duration::from_secs(10);
const COMMIT: &[u8] = b"COMMIT\0";

// The cleartext startup/auth replies also use this backend message framing.
// Leave all replies alone through attach and the native renewal's SQL. Only
// the selected COMMIT reply is withheld, including the following ReadyForQuery.
fn relay_replies(
    server: &mut TcpStream,
    caller: &mut TcpStream,
    armed: &AtomicBool,
    withheld: mpsc::SyncSender<()>,
    disconnect: mpsc::Receiver<()>,
) -> io::Result<()> {
    loop {
        let mut header = [0; 5];
        server.read_exact(&mut header)?;
        let size = u32::from_be_bytes(header[1..].try_into().unwrap());
        if !(4..=65_536).contains(&size) {
            return Err(io::Error::other("unexpected fixture message size"));
        }
        let mut body = vec![0; (size - 4) as usize];
        server.read_exact(&mut body)?;
        if header[0] == b'C' && body == COMMIT && armed.load(Ordering::Acquire) {
            withheld.send(()).map_err(io::Error::other)?;
            return disconnect
                .recv_timeout(FIXTURE_LIMIT)
                .map_err(io::Error::other);
        }
        caller.write_all(&header)?;
        caller.write_all(&body)?;
    }
}

#[test]
#[ignore = "requires a fresh disposable loopback PostgreSQL database"]
fn committed_renewal_can_outlive_client_ack_budget() {
    // Use numeric loopback only; no DNS, TLS, or external service. The direct
    // observer and relayed control connection authenticate to the same DB.
    let address: SocketAddr = std::env::var("RUSTFLOW_TEST_POSTGRES_RENEWAL_ADDR")
        .expect("fixture loopback address")
        .parse()
        .unwrap();
    assert!(address.ip().is_loopback());
    let connect = |addr: SocketAddr| {
        let mut config = Config::new();
        config
            .host(&addr.ip().to_string())
            .port(addr.port())
            .user("postgres")
            .password("fixture-only")
            .dbname("postgres")
            .ssl_mode(postgres::config::SslMode::Disable)
            .connect_timeout(Duration::from_millis(200))
            .options("-c statement_timeout=200 -c lock_timeout=200");
        config.connect(NoTls).unwrap()
    };
    let deployment = Deployment {
        namespace: "renewal-ack".into(),
        incarnation: "first".into(),
    };
    let mut admin = connect(address);
    PostgresTasks::initialize(&mut admin, &deployment).unwrap();
    let mut work = PostgresTasks::attach(connect(address), deployment.clone()).unwrap();
    let task = Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "revision".into(),
            task: "ordinary".into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"pinned input"),
        output_contract: blob_digest(b"ordinary"),
        loss_policy: LossPolicy::Hold,
    };
    work.submit(&task).unwrap();
    let worker = work.register_worker("worker").unwrap();
    let claim = work.claim(&task.id, &worker, 35_000).unwrap().unwrap();

    let listener = TcpListener::bind((address.ip(), 0)).unwrap();
    let proxy = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let (held, wait_held) = mpsc::sync_channel(1);
    let (disconnect, wait_disconnect) = mpsc::sync_channel(1);
    let (returned, wait_returned) = mpsc::sync_channel(1);
    let armed = &AtomicBool::new(false);
    thread::scope(|scope| {
        let relayer = scope.spawn(move || {
            let until = Instant::now() + FIXTURE_LIMIT;
            let mut caller = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < until => {
                        thread::sleep(Duration::from_millis(2));
                    }
                    Err(e) => panic!("fixture accept: {e}"),
                }
            };
            let mut server = TcpStream::connect_timeout(&address, FIXTURE_LIMIT).unwrap();
            for socket in [&caller, &server] {
                socket.set_nodelay(true).unwrap();
                socket.set_read_timeout(Some(FIXTURE_LIMIT)).unwrap();
                socket.set_write_timeout(Some(FIXTURE_LIMIT)).unwrap();
            }
            let mut requests = caller.try_clone().unwrap();
            let mut upstream = server.try_clone().unwrap();
            thread::scope(|relay| {
                relay.spawn(move || {
                    let _ = io::copy(&mut requests, &mut upstream);
                    let _ = upstream.shutdown(Shutdown::Both);
                });
                let result = relay_replies(&mut server, &mut caller, armed, held, wait_disconnect);
                let _ = caller.shutdown(Shutdown::Both);
                let _ = server.shutdown(Shutdown::Both);
                result.unwrap();
            });
        });
        let fence = &claim.fence;
        let expected = &deployment;
        scope.spawn(move || {
            let mut control = PostgresTasks::attach(connect(proxy), expected.clone()).unwrap();
            let ack = control.renew(fence, 40_000).unwrap();
            returned.send(Ok(ack)).unwrap();
            armed.store(true, Ordering::Release);
            returned.send(control.renew(fence, 55_000)).unwrap();
        });
        let positive_ack = wait_returned.recv_timeout(FIXTURE_LIMIT).unwrap().unwrap();
        assert!(positive_ack > claim.lease_until_ms);
        wait_held.recv_timeout(FIXTURE_LIMIT).unwrap();
        let (deadline, now): (i64, i64) = {
            let row = admin.query_one(
                "SELECT deadline_ms, floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint
                 FROM flow_native_v1.attempt WHERE id = $1",
                &[&claim.fence.attempt],
            ).unwrap();
            (row.get(0), row.get(1))
        };
        assert!(deadline > positive_ack && positive_ack > now);
        // Both the observed commit and the preceding live window coexist with
        // a caller stuck beyond both SQL timeouts. Disconnect, never deliver a
        // late success, and only then join the test's owned relay/renew threads.
        assert!(matches!(
            wait_returned.recv_timeout(Duration::from_millis(650)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ));
        disconnect.send(()).unwrap();
        assert!(matches!(
            wait_returned.recv_timeout(FIXTURE_LIMIT).unwrap(),
            Err(Error::Database(_))
        ));
        relayer.join().unwrap();
    });

    // An ambiguous result did not release the attempt or permit another body.
    assert!(work.claim(&task.id, &worker, 35_000).unwrap().is_none());
    assert_eq!(
        work.cancel(&task.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    // Contrast an acknowledged native rejection on a healthy session.
    assert!(matches!(
        work.renew(&claim.fence, 35_000),
        Err(Error::Rejected(Rejection::Stale))
    ));
}
