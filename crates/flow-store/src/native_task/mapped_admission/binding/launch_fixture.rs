//! Test-only consumer of the single live mapped claim. The spawned image
//! contains only fixed code on this entry, not a mapped body dispatcher.
use super::*;
use std::{
    io::{self, Read, Write},
    net::Shutdown,
    os::{fd::OwnedFd, unix::net::UnixStream},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

const CHILD: &str = concat!(
    "native_task::mapped_admission::binding::claim_fixture::persistent_fixture::",
    "launch_fixture::mapped_launch_observer_child"
);
const CHILD_MODE: &str = "RF_MAPPED_LAUNCH_OBSERVER";
const CHILD_LOADER_PIN: &str = "RF_MAPPED_LAUNCH_LOADER_PIN";
const READY: &[u8] = b"mapped-observer/v1\n";
const TIMEOUT: Duration = Duration::from_secs(5);
const OBSERVATION_CAP: u64 = 96;
const LEASE_MS: u32 = 3_000;

#[derive(Clone, Copy)]
enum Reply {
    Observe,
    Lose,
    #[cfg(feature = "sqlite-mapped-result-candidate")]
    Value,
    #[cfg(feature = "sqlite-mapped-result-candidate")]
    LoseValue,
}

struct Endpoint {
    socket: UnixStream,
    child: Child,
    reaped: bool,
}

impl Endpoint {
    fn spawn(loader_pin: &str, reply: Reply) -> io::Result<Self> {
        // Like the native frontend helper: directly exec a pinned image with
        // an inherited socket pair, no socket name, discovery or peer claim.
        // The opposite end goes only to the fixed child, via stdin/stderr.
        let (socket, peer) = UnixStream::pair()?;
        socket.set_read_timeout(Some(TIMEOUT))?;
        let child = Command::new("/proc/self/exe")
            .args(["--exact", CHILD, "--ignored", "--nocapture"])
            .env_clear()
            .env(CHILD_LOADER_PIN, loader_pin)
            .env(
                CHILD_MODE,
                match reply {
                    Reply::Observe => "observe",
                    Reply::Lose => "lose",
                    #[cfg(feature = "sqlite-mapped-result-candidate")]
                    Reply::Value => "value",
                    #[cfg(feature = "sqlite-mapped-result-candidate")]
                    Reply::LoseValue => "lose-value",
                },
            )
            .current_dir("/")
            .stdin(Stdio::from(OwnedFd::from(peer.try_clone()?)))
            .stderr(Stdio::from(OwnedFd::from(peer)))
            .stdout(Stdio::null())
            .spawn()?;
        let mut endpoint = Self {
            socket,
            child,
            reaped: false,
        };
        let mut ready = [0; READY.len()];
        endpoint.socket.read_exact(&mut ready)?;
        if ready != READY {
            return Err(io::Error::other("wrong mapped observer greeting"));
        }
        endpoint.socket.set_nonblocking(true)?;
        Ok(endpoint)
    }

    fn running(&mut self) -> io::Result<()> {
        if self.child.try_wait()?.is_none() {
            return Ok(());
        }
        self.reaped = true;
        Err(io::Error::other("mapped observer exited before release"))
    }

    fn release(&mut self, exact: &[u8]) -> io::Result<()> {
        // No wait, retry or second frame under the writer lock. Even an
        // interrupted or partial write consumes this endpoint and claim.
        if self.socket.write(exact)? != exact.len() {
            return Err(io::Error::other("partial mapped observation input"));
        }
        self.socket.shutdown(Shutdown::Write)
    }

    fn observe(mut self, expected: &str) -> std::result::Result<Observation, DeliveryLoss> {
        let until = Instant::now() + TIMEOUT;
        let status = loop {
            if let Some(status) = self.child.try_wait().map_err(|_| DeliveryLoss::Reply)? {
                self.reaped = true;
                break status;
            }
            if Instant::now() >= until {
                return Err(DeliveryLoss::Reply);
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        // The fixed, non-forking child has exited and the reply fits in the
        // socket buffer. Require clean exit, exact bounded reply and EOF.
        let mut bytes = Vec::new();
        (&mut self.socket)
            .take(OBSERVATION_CAP + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| DeliveryLoss::Reply)?;
        if !status.success() {
            return Err(DeliveryLoss::Reply);
        }
        if bytes != expected.as_bytes() {
            return Err(
                if !bytes.is_empty() && expected.as_bytes().starts_with(&bytes) {
                    DeliveryLoss::TruncatedReply
                } else {
                    DeliveryLoss::Reply
                },
            );
        }
        Ok(Observation(bytes))
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        if !self.reaped {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn observation(exact: &[u8]) -> String {
    format!("{}:{}\n", exact.len(), blob_digest(exact))
}

// The loader sealed the canonical selected value's digest, not the value
// bytes. Never substitute a sibling port, a self-described value, or the
// digest of the entire loader envelope for those selected bytes.
#[cfg(feature = "sqlite-mapped-result-candidate")]
fn selected_value(exact: &[u8], value: &[u8]) -> Result<i64> {
    flow_model::json::validate_canonical(value, LIMITS).map_err(|_| Rejection::Invalid)?;
    let decoded: Value = serde_json::from_slice(value).map_err(|_| Rejection::Invalid)?;
    require(decoded["tag"] == "text" && decoded["value"].is_string())?;
    let digest = blob_digest(value);
    let origin: Value = serde_json::from_slice(exact).map_err(|_| Rejection::Invalid)?;
    require(origin["binding"]["accepted_input"]["value_digest"] == digest)?;
    // A small, fixed scalar projection of the authenticated selected bytes.
    // No authored task, CAS, checkpoint or destination I/O takes place.
    result::projected_value(&digest).ok_or_else(|| Rejection::Invalid.into())
}

#[cfg(feature = "sqlite-mapped-result-candidate")]
fn value_reply(value: i64) -> String {
    format!("mapped-value/v1:{value}\n")
}

#[test]
#[ignore = "fixed subprocess entry; inert unless privately selected"]
fn mapped_launch_observer_child() {
    let mode = match std::env::var(CHILD_MODE).as_deref() {
        Ok("observe") => Reply::Observe,
        Ok("lose") => Reply::Lose,
        #[cfg(feature = "sqlite-mapped-result-candidate")]
        Ok("value") => Reply::Value,
        #[cfg(feature = "sqlite-mapped-result-candidate")]
        Ok("lose-value") => Reply::LoseValue,
        _ => return,
    };
    let mut reply = io::stderr().lock();
    reply.write_all(READY).unwrap();
    let mut input = Vec::new();
    let cap = if cfg!(feature = "sqlite-mapped-result-candidate") {
        2 * LIMITS.bytes + 1
    } else {
        LIMITS.bytes
    };
    io::stdin()
        .lock()
        .take((cap + 1) as u64)
        .read_to_end(&mut input)
        .unwrap();
    // Structure only. The child never loads/reconstructs a task or accepts
    // anything. The checked authority stayed in the parent.
    assert!(input.len() <= cap);
    #[cfg(feature = "sqlite-mapped-result-candidate")]
    let (exact, selected) = match mode {
        Reply::Value | Reply::LoseValue => {
            let separator = input.iter().position(|b| *b == b'\n').unwrap();
            let (exact, rest) = input.split_at(separator);
            (exact, Some(&rest[1..]))
        }
        _ => (input.as_slice(), None),
    };
    #[cfg(not(feature = "sqlite-mapped-result-candidate"))]
    let exact = input.as_slice();
    assert!(exact.len() <= LIMITS.bytes);
    assert_eq!(blob_digest(exact), std::env::var(CHILD_LOADER_PIN).unwrap());
    CheckedMappedInput::from_authenticated(exact).unwrap();
    let report = observation(exact);
    #[cfg(feature = "sqlite-mapped-result-candidate")]
    let report = selected
        .map(|value| value_reply(selected_value(exact, value).unwrap()))
        .unwrap_or(report);
    reply
        .write_all(match mode {
            Reply::Observe => report.as_bytes(),
            #[cfg(feature = "sqlite-mapped-result-candidate")]
            Reply::Value => report.as_bytes(),
            // Fault after receiving the whole valid frame, not a refusal to
            // launch. A clean exit cannot make a truncated reply exact.
            Reply::Lose => &report.as_bytes()[..1],
            #[cfg(feature = "sqlite-mapped-result-candidate")]
            Reply::LoseValue => &report.as_bytes()[..1],
        })
        .unwrap();
    // Do not emit test harness output onto the private endpoint.
    std::process::exit(0);
}

struct SelectedWorker<'a> {
    deployment: Deployment,
    incarnation: String,
    loader: &'a FixtureVerifier<'a>,
    endpoint: Option<Endpoint>,
}

impl<'a> SelectedWorker<'a> {
    fn provision(
        store: &mut SqliteTaskStore,
        loader: &'a FixtureVerifier<'a>,
        reply: Reply,
    ) -> Result<Self> {
        let endpoint =
            Endpoint::spawn(&blob_digest(loader.fresh.exact), reply).map_err(CommandError::Io)?;
        Ok(Self {
            deployment: store.deployment().clone(),
            incarnation: store.register_worker("mapped-observer")?,
            loader,
            endpoint: Some(endpoint),
        })
    }

    fn claim<'launch, 'store>(
        &'launch mut self,
        store: &'store mut SqliteTaskStore,
        operation: &'launch StableKey,
    ) -> Result<Option<Launch<'launch, 'store>>> {
        // Claim and delivery cannot take an endpoint or worker identifier from
        // a request. There is no second endpoint for this incarnation.
        let mut endpoint = self.endpoint.take().ok_or(Rejection::Conflict)?;
        let binding = self
            .loader
            .verify(store, &self.deployment, operation, &self.incarnation)?;
        endpoint.running().map_err(CommandError::Io)?;
        Ok(binding.claim_for(store, LEASE_MS)?.map(|claim| Launch {
            store,
            binding,
            claim,
            endpoint,
        }))
    }
}

struct Launch<'a, 'store> {
    store: &'store mut SqliteTaskStore,
    binding: VerifiedMappedBinding<'a>,
    claim: LiveMappedClaim,
    endpoint: Endpoint,
}

#[derive(Debug, Eq, PartialEq)]
struct Observation(Vec<u8>);

#[derive(Debug)]
enum LaunchError {
    Refused(CommandError),
    Unconfirmed(DeliveryLoss),
}

#[derive(Debug)]
enum DeliveryLoss {
    Release,
    Reply,
    TruncatedReply,
}

impl<'a> Launch<'a, '_> {
    fn deliver(self) -> std::result::Result<Observation, LaunchError> {
        let exact = self.binding.verifier.fresh.exact;
        let (_, _, _, endpoint) = self.release(exact)?;
        endpoint
            .observe(&observation(exact))
            .map_err(LaunchError::Unconfirmed)
    }

    fn release(
        self,
        frame: &[u8],
    ) -> std::result::Result<(VerifiedMappedBinding<'a>, Admission, i64, Endpoint), LaunchError>
    {
        let Self {
            store,
            binding,
            claim: LiveMappedClaim(admission),
            mut endpoint,
        } = self;
        let fence = &admission.fence;
        let mut attempted = false;
        // Recheck under the existing immediate-transaction seam so a peer
        // cannot deactivate or hold between the DB checks and the single
        // nonblocking send. No process startup or reply wait under the lock.
        let sent = store.write(|tx, deployment| {
            binding.check_exact_binding(
                tx,
                deployment,
                &fence.invocation,
                &fence.worker_incarnation,
            )?;
            let history = persistent::validate_join(
                tx,
                deployment,
                &binding.invocation,
                &binding.verifier.configured_writes,
            )?
            .ok_or(Rejection::Stale)?;
            if history.held
                || history.accepted
                || history.attempt != fence.attempt
                || history.worker != binding.worker
            {
                return Err(Rejection::Stale.into());
            }
            let slot = placement::registered_slot(tx, deployment, binding.worker)?;
            placement::check_claim(tx, &binding.invocation, None, binding.worker, &slot)?;
            endpoint.running().map_err(CommandError::Io)?;
            active_deadline(tx, deployment, fence, now(tx)?)?;
            attempted = true;
            endpoint.release(frame).map_err(CommandError::Io)?;
            Ok(history.generation)
        });
        match sent {
            Err(_) if attempted => Err(LaunchError::Unconfirmed(DeliveryLoss::Release)),
            Err(e) => Err(LaunchError::Refused(e)),
            Ok(generation) => Ok((binding, admission, generation, endpoint)),
        }
    }
}

#[cfg(feature = "sqlite-mapped-result-candidate")]
#[path = "result_fixture.rs"]
mod result_fixture;
#[cfg(feature = "sqlite-mapped-result-candidate")]
pub(in crate::native_task) use result_fixture::PreparedMappedResult;

#[test]
#[ignore = "requires checked producer and independent loader handoff"]
fn mapped_launch_delivers_exact_blob_once_without_acceptance() {
    let (_scratch, path, mut initial) = tests::fixture("mapped-launch");
    let exact = origin();
    let id = admit(&mut initial, &exact);
    drop(initial);
    let mut store = SqliteTaskStore::open(&path).unwrap();
    let fresh = revalidated();
    assert_eq!(fresh, exact);
    let loader = verifier(&fresh, SINK);
    let operation = key(OPERATION);
    let mut peer = SqliteTaskStore::open(&path).unwrap();
    let writer = scoped_writer(&mut peer, SINK);
    let mut competing = SelectedWorker::provision(&mut peer, &loader, Reply::Observe).unwrap();
    let mut selected = SelectedWorker::provision(&mut store, &loader, Reply::Observe).unwrap();
    assert_ne!(competing.incarnation, selected.incarnation);
    let incarnation = selected.incarnation.clone();
    let launch = selected.claim(&mut store, &operation).unwrap().unwrap();
    let fence = launch.claim.0.fence.clone();
    assert_eq!(fence.worker_incarnation, incarnation);
    assert_eq!(fence.invocation, id);
    assert_eq!(fence.epoch, 1);
    assert!(matches!(
        competing.claim(&mut peer, &operation),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let observed = launch.deliver().unwrap();
    assert_eq!(observed.0, observation(&exact).as_bytes());
    assert!(matches!(
        selected.claim(&mut store, &operation),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let ordinary_worker = peer.register_worker("ordinary-writer").unwrap();
    assert!(
        peer.claim(&writer.id, &ordinary_worker, 5_000)
            .unwrap()
            .is_none()
    );
    assert_eq!(peer.recover_expired(&id).unwrap(), Recovery::NotExpired);
    assert_eq!(retained_state(&peer, &id), ("claimed".into(), 1, false, 0));

    // No renewal, synthetic deadline mutation or explicit release. Let the
    // original native lease expire, then use its ordinary recovery path.
    let until = Instant::now() + TIMEOUT;
    loop {
        match peer.recover_expired(&id).unwrap() {
            Recovery::Held => break,
            Recovery::NotExpired => {
                assert!(Instant::now() < until, "mapped lease did not expire");
                std::thread::sleep(Duration::from_millis(20));
            }
            other => panic!("unexpected mapped recovery: {other:?}"),
        }
    }
    assert_eq!(retained_state(&peer, &id), ("held".into(), 1, false, 0));
    let hold = peer.inspect_hold(&id).unwrap().unwrap();
    assert_eq!(hold.summary.attempt, fence.attempt);
    assert!(
        peer.claim(&writer.id, &ordinary_worker, 5_000)
            .unwrap()
            .is_none()
    );
}

fn retained_state(store: &SqliteTaskStore, id: &InvocationId) -> (String, i64, bool, i64) {
    store
        .conn
        .query_row(
            "SELECT i.state,(SELECT count(*) FROM attempt a WHERE a.run=i.run),r.released,
         (SELECT count(*) FROM accepted a WHERE a.run=i.run)
         FROM invocation i JOIN write_reservation r USING (run,revision,task,epoch)
         WHERE (i.run,i.revision,i.task)=(?1,?2,?3)",
            params![id.run, id.revision, id.task],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap()
}

#[test]
#[ignore = "requires checked producer and independent loader handoff"]
fn mapped_launch_refuses_substitute_loader_worker_and_expired_fence() {
    let exact = origin();
    let fresh = revalidated();
    let loader = verifier(&fresh, SINK);
    let operation = key(OPERATION);
    let mut altered: Value = serde_json::from_slice(&fresh).unwrap();
    altered["loader"]["probe"] = blob_digest(b"substitute loader").into();
    let revision = domain_digest("rustflow/private-mapped-loader/v1", &altered["loader"]).unwrap();
    altered["invocation"]["id"]["revision"] = revision.clone().into();
    altered["invocation"]["definition"] = revision.into();
    let altered = canonical(&altered, LIMITS).unwrap();
    let substitute_loader = verifier(&altered, SINK);
    for substitute_worker in [true, false] {
        let (_scratch, path, mut store) = tests::fixture("mapped-launch-refuse");
        let id = admit(&mut store, &exact);
        let mut peer = SqliteTaskStore::open(&path).unwrap();
        let mut wrong =
            SelectedWorker::provision(&mut peer, &substitute_loader, Reply::Observe).unwrap();
        assert!(matches!(
            wrong.claim(&mut peer, &operation),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        empty_attempt(&store, &id);

        let substitute = peer.register_worker("mapped-observer").unwrap();
        let mut selected = SelectedWorker::provision(&mut store, &loader, Reply::Observe).unwrap();
        let mut launch = selected.claim(&mut store, &operation).unwrap().unwrap();
        if substitute_worker {
            // A real registration for the same logical slot, not the owned
            // endpoint's incarnation. Force a mismatched fence at delivery.
            launch.claim.0.fence.worker_incarnation = substitute;
        } else {
            // Simulate elapsed native time before release, before recovery
            // has even changed the structural claim state.
            peer.conn
                .execute(
                    "UPDATE attempt SET deadline = 0 WHERE id = ?1",
                    [&launch.claim.0.fence.attempt],
                )
                .unwrap();
        }
        let expected = if substitute_worker {
            Rejection::Conflict
        } else {
            Rejection::Stale
        };
        assert!(matches!(
            launch.deliver(),
            Err(LaunchError::Refused(CommandError::Rejected(reason))) if reason == expected
        ));
        assert!(selected.claim(&mut store, &operation).is_err());
        assert_eq!(retained_state(&peer, &id), ("claimed".into(), 1, false, 0));
    }
}

#[test]
#[ignore = "requires checked producer and independent loader handoff"]
fn mapped_launch_truncated_reply_and_reopen_do_not_restore_authority() {
    let (_scratch, path, mut store) = tests::fixture("mapped-launch-uncertain");
    let exact = origin();
    let id = admit(&mut store, &exact);
    let fresh = revalidated();
    let loader = verifier(&fresh, SINK);
    let operation = key(OPERATION);
    let mut selected = SelectedWorker::provision(&mut store, &loader, Reply::Lose).unwrap();
    let launch = selected.claim(&mut store, &operation).unwrap().unwrap();
    let attempt = launch.claim.0.fence.attempt.clone();
    assert!(matches!(
        launch.deliver(),
        Err(LaunchError::Unconfirmed(DeliveryLoss::TruncatedReply))
    ));
    assert!(selected.claim(&mut store, &operation).is_err());
    drop(store);
    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(
        retained_state(&reader, &id),
        ("claimed".into(), 1, false, 0)
    );
    let history = persistent::validate_join(
        &reader.conn,
        reader.deployment(),
        &loader.fresh.invocation(reader.deployment(), &operation),
        &loader.configured_writes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(history.attempt, attempt);
    assert_eq!(history.worker, selected.incarnation);
    assert!(!history.held);
    let mut reopened = SqliteTaskStore::open(&path).unwrap();
    assert_eq!(admit(&mut reopened, &exact), id); // replay gets only an ID
    let mut replacement =
        SelectedWorker::provision(&mut reopened, &loader, Reply::Observe).unwrap();
    assert!(matches!(
        replacement.claim(&mut reopened, &operation),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        retained_state(&reopened, &id),
        ("claimed".into(), 1, false, 0)
    );
}
