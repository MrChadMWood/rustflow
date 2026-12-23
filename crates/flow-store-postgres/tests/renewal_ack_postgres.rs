//! Lost reply controls for ordinary renewal and acceptance. Relay is fixture-only.

use std::{
    io::{self, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use flow_model::{
    identity::blob_digest,
    native_task::{
        Cancellation, Completion, Deployment, Invocation, InvocationId, LossPolicy, Rejection,
        TaskCommands,
    },
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};

#[path = "support/ack_relay.rs"]
mod ack_relay;
#[path = "support/renewal_ack.rs"]
mod fixture;
use ack_relay::{FIXTURE_LIMIT, relay};
use fixture::{COMMIT, frame};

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
        let (header, body) = frame(server)?;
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

/// Unwrap a store result, naming the server's reason (the error's source).
trait Cause<T> {
    fn cause(self) -> T;
}

impl<T> Cause<T> for Result<T, Error> {
    #[track_caller]
    fn cause(self) -> T {
        let error = match self {
            Ok(value) => return value,
            Err(error) => error,
        };
        let mut message = error.to_string();
        let mut source = std::error::Error::source(&error);
        while let Some(cause) = source {
            message = format!("{message}: {cause}");
            source = cause.source();
        }
        panic!("{message}")
    }
}

fn address() -> SocketAddr {
    // Use numeric loopback only; no DNS, TLS, or external service. The direct
    // observer and relayed control connection authenticate to the same DB.
    let address: SocketAddr = std::env::var("RUSTFLOW_TEST_POSTGRES_RENEWAL_ADDR")
        .expect("fixture loopback address")
        .parse()
        .unwrap();
    assert!(address.ip().is_loopback());
    address
}

fn config(addr: SocketAddr, db: &str) -> Config {
    let mut config = Config::new();
    config
        .host(&addr.ip().to_string())
        .port(addr.port())
        .user("postgres")
        .password("fixture-only")
        .dbname(db)
        .ssl_mode(postgres::config::SslMode::Disable);
    config
}

/// Setup, observer and replacement sessions. They carry no SQL timeouts: a
/// loaded host can stretch schema creation past any short statement budget.
fn connect(addr: SocketAddr, db: &str) -> Client {
    config(addr, db).connect(NoTls).unwrap()
}

/// Only the relayed caller, whose stuck reply is the subject, runs with the
/// short connect, statement and lock timeouts it must outlive.
fn caller(addr: SocketAddr, db: &str) -> Client {
    config(addr, db)
        .connect_timeout(Duration::from_millis(200))
        .options("-c statement_timeout=200 -c lock_timeout=200")
        .connect(NoTls)
        .unwrap()
}

fn task() -> Invocation {
    Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "revision".into(),
            task: "ordinary".into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"pinned input"),
        output_contract: blob_digest(b"ordinary"),
        loss_policy: LossPolicy::Hold,
    }
}

#[test]
#[ignore = "requires a fresh disposable loopback PostgreSQL database"]
fn committed_renewal_can_outlive_client_ack_budget() {
    let address = address();
    let (connect, caller) = (
        |addr| connect(addr, "postgres"),
        |addr| caller(addr, "postgres"),
    );
    let deployment = Deployment {
        namespace: "renewal-ack".into(),
        incarnation: "first".into(),
    };
    let mut admin = connect(address);
    PostgresTasks::initialize(&mut admin, &deployment).cause();
    let mut work = PostgresTasks::attach(connect(address), deployment.clone()).cause();
    let task = task();
    work.submit(&task).cause();
    let worker = work.register_worker("worker").cause();
    let claim = work.claim(&task.id, &worker, 35_000).cause().unwrap();

    let listener = TcpListener::bind((address.ip(), 0)).unwrap();
    let proxy = listener.local_addr().unwrap();
    let (held, wait_held) = mpsc::sync_channel(1);
    let (disconnect, wait_disconnect) = mpsc::sync_channel(1);
    let (returned, wait_returned) = mpsc::sync_channel(1);
    let armed = &AtomicBool::new(false);
    thread::scope(|scope| {
        let relayer = scope.spawn(move || {
            relay(listener, address, |server, caller| {
                relay_replies(server, caller, armed, held, wait_disconnect)
            });
        });
        let fence = &claim.fence;
        let expected = &deployment;
        scope.spawn(move || {
            let mut control = PostgresTasks::attach(caller(proxy), expected.clone()).cause();
            let ack = control.renew(fence, 40_000).cause();
            returned.send(Ok(ack)).unwrap();
            armed.store(true, Ordering::Release);
            returned.send(control.renew(fence, 55_000)).unwrap();
        });
        let positive_ack = wait_returned.recv_timeout(FIXTURE_LIMIT).unwrap().cause();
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
    assert!(work.claim(&task.id, &worker, 35_000).cause().is_none());
    assert_eq!(work.cancel(&task.id).cause(), Cancellation::HeldForRecovery);
    // Contrast an acknowledged native rejection on a healthy session.
    assert!(matches!(
        work.renew(&claim.fence, 35_000),
        Err(Error::Rejected(Rejection::Stale))
    ));
}

#[test]
#[ignore = "requires a fresh disposable loopback PostgreSQL database named acceptance_ack"]
fn committed_acceptance_recovers_exact_original_after_reply_loss() {
    let address = address();
    let (connect, caller) = (
        |addr| connect(addr, "acceptance_ack"),
        |addr| caller(addr, "acceptance_ack"),
    );
    let deployment = Deployment {
        namespace: "workspace:r128:f0123456789abcdef0123456789abcde".into(),
        incarnation: "first".into(),
    };
    PostgresTasks::initialize(&mut connect(address), &deployment).cause();
    let mut work = PostgresTasks::attach(connect(address), deployment.clone()).cause();
    let task = task();
    work.submit(&task).cause();
    let worker = work.register_worker("worker").cause();
    let claim = work.claim(&task.id, &worker, 35_000).cause().unwrap();
    let result = |value| {
        ResultBundle::new(
            &deployment.namespace,
            ProposedOutcome::Succeeded {
                returned: Some(ReturnValue::Bool(value)),
                outputs: vec![],
                checks: vec![],
            },
        )
        .unwrap()
    };
    let bundle = result(false);
    let request = Completion {
        fence: claim.fence,
        commit: "lost-acceptance-reply".into(),
        status: bundle.status(),
        outcome: bundle.outcome_digest(),
    };
    assert_eq!(work.lookup(&request.commit).cause(), None);
    assert!(work.pending_outcomes(8).cause().is_empty());

    let listener = TcpListener::bind((address.ip(), 0)).unwrap();
    let proxy = listener.local_addr().unwrap();
    let (held, wait_held) = mpsc::sync_channel(1);
    let (disconnect, wait_disconnect) = mpsc::sync_channel(1);
    let (returned, wait_returned) = mpsc::sync_channel(1);
    let armed = &AtomicBool::new(false);
    let original = thread::scope(|scope| {
        let relayer = scope.spawn(move || {
            relay(listener, address, |server, caller| {
                relay_replies(server, caller, armed, held, wait_disconnect)
            });
        });
        let (deployment, request, bundle) = (&deployment, &request, &bundle);
        scope.spawn(move || {
            let mut control = PostgresTasks::attach(caller(proxy), deployment.clone()).cause();
            armed.store(true, Ordering::Release);
            returned
                .send(control.complete_bundle(request, bundle))
                .unwrap();
        });
        // The selected backend sent CommandComplete(COMMIT), but neither it
        // nor ReadyForQuery reaches the caller. Read through a separate session
        // before disconnecting the original, not by replaying the mutation.
        wait_held.recv_timeout(FIXTURE_LIMIT).unwrap();
        let original = work.lookup(&request.commit).cause().unwrap();
        assert_eq!(&original.completion, request);
        assert_eq!(
            work.lookup_bundle(&request.commit).cause().as_ref(),
            Some(bundle)
        );
        assert_eq!(work.pending_outcomes(8).cause(), [request.commit.as_str()]);
        assert!(matches!(
            wait_returned.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        disconnect.send(()).unwrap();
        assert!(matches!(
            wait_returned.recv_timeout(FIXTURE_LIMIT).unwrap(),
            Err(Error::Database(_))
        ));
        relayer.join().unwrap();
        original
    });

    let mut replacement = PostgresTasks::attach(connect(address), deployment.clone()).cause();
    let other = replacement.register_worker("replacement").cause();
    assert!(
        replacement
            .claim(&task.id, &other, 60_000)
            .cause()
            .is_none()
    );
    assert_eq!(
        replacement.lookup(&request.commit).cause(),
        Some(original.clone())
    );
    assert_eq!(
        replacement.complete_bundle(&request, &bundle).cause(),
        original
    );
    let changed = result(true);
    assert!(matches!(
        replacement.complete_bundle(
            &Completion {
                outcome: changed.outcome_digest(),
                ..request.clone()
            },
            &changed
        ),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        replacement.complete_bundle(
            &Completion {
                commit: "different-acceptance".into(),
                ..request.clone()
            },
            &bundle
        ),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert_eq!(
        replacement.lookup_bundle(&request.commit).cause(),
        Some(bundle)
    );
    assert_eq!(replacement.pending_outcomes(8).cause(), [request.commit]);
}
