//! Worker subprocesses share only a PostgreSQL connection profile. Parent pipes
//! control test timing and report observations; workers do not connect to one another.

use flow_model::identity::blob_digest;
use flow_model::native_task::{
    Completion, Deployment, Fence, Invocation, InvocationId, LossPolicy, OutcomeStatus, Recovery,
    Rejection, TaskCommands,
};
use flow_runtime::native_worker::{RunError, run_ordinary};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};
use std::{
    io::{BufRead, BufReader, Write},
    process::{Child, Command, Stdio},
    sync::mpsc::{self, Receiver},
    thread,
    time::{Duration, Instant},
};

const TIMEOUT: Duration = Duration::from_secs(20);
const LONG_LEASE: u32 = 60_000;
const EXPIRING_LEASE: u32 = 1_000;
const WORKER_LEASE: &str = "RUSTFLOW_TEST_POSTGRES_WORKER_LEASE";
const EVENT_PREFIX: &str = "rustflow-pg-worker:";

fn deployment() -> Deployment {
    Deployment {
        namespace: "native-workers".into(),
        incarnation: "worker-fixture-v1".into(),
    }
}

fn client() -> Client {
    let mut config: Config = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("disposable PostgreSQL fixture URL required")
        .parse()
        .expect("valid PostgreSQL fixture profile required");
    config.connect_timeout(Duration::from_secs(5));
    config.options("-c statement_timeout=10000 -c idle_in_transaction_session_timeout=15000");
    config
        .connect(NoTls)
        .expect("connect to PostgreSQL fixture")
}

fn attach() -> PostgresTasks {
    PostgresTasks::attach(client(), deployment()).unwrap()
}

fn submit(store: &mut PostgresTasks, task: &str, loss_policy: LossPolicy) -> InvocationId {
    let id = InvocationId {
        run: "shared-run".into(),
        revision: "prebound-revision".into(),
        task: task.into(),
    };
    store
        .submit(&Invocation {
            id: id.clone(),
            definition: blob_digest(b"fixture definition"),
            inputs: blob_digest(b"fixture inputs"),
            output_contract: blob_digest(b"ordinary JSON return"),
            loss_policy,
        })
        .unwrap();
    id
}

fn event(tag: &str, json: &str) {
    println!("{EVENT_PREFIX}{tag} {json}");
    std::io::stdout().flush().unwrap();
}

#[test]
#[ignore = "subprocess entry used by join_running_workers"]
fn postgres_worker_process() {
    let Ok(lease) = std::env::var(WORKER_LEASE) else {
        return;
    };
    let mut session = client();
    let session_pid: i32 = session
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0);
    let mut store = PostgresTasks::attach(session, deployment()).unwrap();
    // Equal logical names still get independently registered process identities.
    let worker = store.register_worker("fixture-worker").unwrap();
    let invocation = store
        .ready(None, 1)
        .unwrap()
        .ready
        .pop()
        .expect("prebound READY task");
    let result = run_ordinary(
        &mut store,
        &invocation,
        &worker,
        lease.parse().unwrap(),
        |admission| {
            event(
                "body",
                &serde_json::to_string(&(session_pid, &admission.fence)).unwrap(),
            );
            let mut gate = String::new();
            std::io::stdin().read_line(&mut gate).unwrap();
            assert_eq!(gate, "return\n");
            // Real typed ordinary values: None and Some(false) encode as null and false.
            (invocation.task != "b-independent").then_some(false)
        },
        serde_json::to_vec,
    );
    let (tag, completion) = match result {
        Ok(Some(accepted)) => ("complete", accepted.receipt.completion),
        Err(RunError::Complete {
            request,
            source: Error::Rejected(Rejection::Stale),
        }) => ("stale", *request),
        unexpected => panic!("unexpected worker outcome: {unexpected:?}"),
    };
    // Only the completion envelope leaves the child, not a proof of acceptance.
    event(tag, &serde_json::to_string(&completion).unwrap());
}

struct Worker {
    child: Child,
    events: Receiver<String>,
}

impl Worker {
    fn start(lease: u32) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "postgres_worker_process",
                "--nocapture",
                "--format",
                "terse",
            ])
            .env(WORKER_LEASE, lease.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let line = line.unwrap();
                if let Some(event) = line.strip_prefix(EVENT_PREFIX)
                    && tx.send(event.to_owned()).is_err()
                {
                    break;
                }
            }
        });
        Self { child, events: rx }
    }

    fn read<T: serde::de::DeserializeOwned>(&self, expected: &str) -> T {
        let event = self
            .events
            .recv_timeout(TIMEOUT)
            .unwrap_or_else(|error| panic!("did not receive worker event {expected}: {error}"));
        let (tag, json) = event.split_once(' ').unwrap();
        assert_eq!(tag, expected);
        serde_json::from_str(json).unwrap()
    }

    fn return_body(&mut self, expected: &str) -> Completion {
        self.child
            .stdin
            .take()
            .unwrap()
            .write_all(b"return\n")
            .unwrap();
        let request = self.read(expected);
        wait_for("worker exit", || {
            self.child
                .try_wait()
                .unwrap()
                .map(|status| assert!(status.success()))
        });
        request
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn wait_for<T>(label: &str, mut poll: impl FnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(value) = poll() {
            return value;
        }
        assert!(start.elapsed() < TIMEOUT, "timed out waiting for {label}");
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
#[ignore = "requires a dedicated empty PostgreSQL database; see native-task-postgres.md"]
fn join_running_workers() {
    PostgresTasks::initialize(&mut client(), &deployment()).unwrap();
    let mut seed = attach();
    let a = submit(&mut seed, "a-independent", LossPolicy::Hold);
    let b = submit(&mut seed, "b-independent", LossPolicy::Hold);
    drop(seed);

    let mut first = Worker::start(LONG_LEASE);
    let (first_pid, first_fence): (i32, Fence) = first.read("body");
    assert_eq!(first_fence.invocation, a);
    // Start a newly registered process *after* the first body entered.
    let mut joining = Worker::start(LONG_LEASE);
    let (joining_pid, joining_fence): (i32, Fence) = joining.read("body");
    assert_eq!(joining_fence.invocation, b);
    assert_ne!(first_pid, joining_pid);
    assert_ne!(
        first_fence.worker_incarnation,
        joining_fence.worker_incarnation
    );
    assert_eq!(first_fence.invocation.run, joining_fence.invocation.run);
    let mut inspect = client();
    let idle: i64 = inspect.query_one(
        "SELECT count(*) FROM pg_stat_activity WHERE pid IN ($1, $2) AND state = 'idle' AND xact_start IS NULL",
        &[&first_pid, &joining_pid],
    ).unwrap().get(0);
    assert_eq!(idle, 2, "neither body should hold a PostgreSQL transaction");

    let joined = joining.return_body("complete");
    assert!(first.child.try_wait().unwrap().is_none());
    assert_eq!(joined.fence, joining_fence);
    assert_eq!(joined.status, OutcomeStatus::Succeeded);
    assert_eq!(joined.outcome, blob_digest(b"null"));
    let mut witness = attach();
    let receipt = witness.lookup(&joined.commit).unwrap().unwrap();
    assert_eq!(receipt.completion, joined);
    assert_eq!(witness.complete(&joined).unwrap(), receipt);
    let finished = first.return_body("complete");
    assert_eq!(finished.fence, first_fence);
    assert_eq!(finished.status, OutcomeStatus::Succeeded);
    assert_eq!(finished.outcome, blob_digest(b"false"));
    assert_eq!(
        witness
            .lookup(&finished.commit)
            .unwrap()
            .unwrap()
            .completion,
        finished
    );

    let retry = submit(&mut witness, "c-retry", LossPolicy::RetrySafe);
    let mut paused = Worker::start(EXPIRING_LEASE);
    let (_, old): (i32, Fence) = paused.read("body");
    assert_eq!(old.invocation, retry);
    wait_for("expired dispatch newly discoverable", || {
        let candidate = witness.expired(1).unwrap().into_iter().next()?;
        assert_eq!(candidate, retry);
        assert_eq!(
            witness.recover_expired(&candidate).unwrap(),
            Recovery::Ready
        );
        Some(())
    });

    let mut replacement = Worker::start(LONG_LEASE);
    let (_, new): (i32, Fence) = replacement.read("body");
    assert_eq!(new.invocation, retry);
    assert_eq!(new.epoch, old.epoch + 1);
    assert_ne!(new.attempt, old.attempt);
    let accepted = replacement.return_body("complete");
    let stale = paused.return_body("stale");
    assert_eq!(stale.fence, old);
    assert_ne!(stale.commit, accepted.commit);
    assert_eq!(witness.lookup(&stale.commit).unwrap(), None);
    assert_eq!(
        witness
            .lookup(&accepted.commit)
            .unwrap()
            .unwrap()
            .completion,
        accepted
    );
    assert!(witness.ready(None, 1).unwrap().ready.is_empty());
}
