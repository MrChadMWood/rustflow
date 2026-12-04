use std::{
    io::{BufRead, BufReader, Write},
    num::NonZeroU64,
    process::{Child, Command, Stdio},
    sync::mpsc::{self, Receiver},
    thread,
    time::{Duration, Instant},
};

use flow_model::{
    identity::blob_digest,
    native_hold::{
        HoldPage, HoldReason, HoldReleaseReceipt, HoldReleaseRecord, StoppedAndAssessed,
    },
    native_task::{
        Admission, Cancellation, Completion, Deployment, Fence, Invocation, InvocationId,
        LossPolicy, MAX_DISCOVERY_PAGE, OutcomeStatus, Recovery, Rejection, TaskCommands,
    },
    protected_admission::{
        ApplicationBinding, ExactInputVersion, InputVersionKind, OperationBinding,
        ProtectedAdmission, StableKey, WriteScope, WriteSet,
    },
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls, error::SqlState};

fn client() -> Client {
    std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("disposable fixture only; use tools/test-native-postgres.sh")
        .parse::<Config>()
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .options("-c statement_timeout=12000")
        .connect(NoTls)
        .unwrap()
}

fn pid(client: &mut Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0)
}

fn wait_for_lock(observer: &mut Client, blocked: i32, blocker: i32) {
    let deadline = Instant::now() + Duration::from_secs(4);
    while !observer
        .query_one(
            "SELECT $1 = ANY(pg_blocking_pids($2))",
            &[&blocker, &blocked],
        )
        .unwrap()
        .get::<_, bool>(0)
    {
        assert!(
            Instant::now() < deadline,
            "expected {blocked} to wait for {blocker}"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn deployment() -> Deployment {
    Deployment {
        namespace: "n".repeat(128),
        incarnation: "original".into(),
    }
}

fn key(s: &str) -> StableKey {
    StableKey::new(s).unwrap()
}

fn invocation(run: &str, task: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"trusted input pin"),
        output_contract: blob_digest(b"output"),
        loss_policy: LossPolicy::Hold,
    }
}

fn binding(operation: &str, batches: &[&str], scopes: &[&str]) -> ProtectedAdmission {
    let namespace = key(&deployment().namespace);
    let apps: Vec<_> = batches
        .iter()
        .map(|id| ApplicationBinding {
            namespace: namespace.clone(),
            consumer: key("loader"),
            processing_generation: NonZeroU64::MIN,
            input: ExactInputVersion::new(InputVersionKind::AcceptedBatch, id).unwrap(),
        })
        .collect();
    let writes: Vec<_> = scopes
        .iter()
        .map(|scope| WriteScope::Resource(key(scope)))
        .collect();
    ProtectedAdmission::new(
        OperationBinding {
            namespace: namespace.clone(),
            operation: key(operation),
        },
        &apps,
        WriteSet::new(namespace, &writes).unwrap(),
    )
    .unwrap()
}

fn complete(store: &mut PostgresTasks, admission: Admission) {
    store
        .complete(&Completion {
            commit: admission.invocation.id.task,
            fence: admission.fence,
            status: OutcomeStatus::Succeeded,
            outcome: blob_digest(b"result"),
        })
        .unwrap();
}

const RESOURCE_WORKER: &str = "RUSTFLOW_TEST_POSTGRES_RESOURCE_WORKER";
const RESOURCE_EVENT: &str = "rustflow-resource-worker:";
const WORKER_TIMEOUT: Duration = Duration::from_secs(20);

fn original_resource_work() -> (Invocation, ProtectedAdmission) {
    (
        invocation("original-run", "publish"),
        binding("publish-orders", &["B1"], &["warehouse"]),
    )
}

fn resource_worker_event(value: &impl serde::Serialize) {
    println!("{RESOURCE_EVENT}{}", serde_json::to_string(value).unwrap());
    std::io::stdout().flush().unwrap();
}

#[test]
#[ignore = "subprocess entry used by resource_hold_survives_live_worker_lease_loss"]
fn old_resource_worker_process() {
    if std::env::var_os(RESOURCE_WORKER).is_none() {
        return;
    }
    let mut session = client();
    let backend = pid(&mut session);
    let mut store = PostgresTasks::attach(session, deployment()).unwrap();
    let worker = store.register_worker("old-worker").unwrap();
    let (original, pin) = original_resource_work();
    let admitted = store
        .claim_protected(&original.id, &worker, 60_000, &pin)
        .unwrap()
        .unwrap();
    resource_worker_event(&(backend, &admitted.fence));

    // Stand in for unresolved task execution without keeping a transaction
    // open. Only this client submits the late completion.
    let mut gate = String::new();
    std::io::stdin().read_line(&mut gate).unwrap();
    assert_eq!(gate, "finish\n");
    let completion = Completion {
        fence: admitted.fence,
        commit: "late-success".into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"late result"),
    };
    assert!(matches!(
        store.complete(&completion),
        Err(Error::Rejected(Rejection::Stale))
    ));
    resource_worker_event(&completion);
}

struct ResourceWorker {
    child: Child,
    events: Receiver<String>,
}

impl ResourceWorker {
    fn start() -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "old_resource_worker_process",
                "--nocapture",
            ])
            .env(RESOURCE_WORKER, "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, events) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let line = line.unwrap();
                if let Some(event) = line.strip_prefix(RESOURCE_EVENT)
                    && tx.send(event.to_owned()).is_err()
                {
                    break;
                }
            }
        });
        Self { child, events }
    }

    fn receive<T: serde::de::DeserializeOwned>(&self) -> T {
        serde_json::from_str(
            &self
                .events
                .recv_timeout(WORKER_TIMEOUT)
                .expect("old worker did not report its native command result"),
        )
        .unwrap()
    }

    fn finish(mut self) -> Completion {
        self.child
            .stdin
            .take()
            .unwrap()
            .write_all(b"finish\n")
            .unwrap();
        let late = self.receive();
        let deadline = Instant::now() + WORKER_TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success(), "{status}");
                return late;
            }
            assert!(Instant::now() < deadline, "old worker did not exit");
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for ResourceWorker {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

#[test]
#[ignore = "requires a dedicated empty PostgreSQL database; see native-task-postgres.md"]
fn resource_hold_survives_live_worker_lease_loss() {
    let dep = deployment();
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &dep).unwrap();
    let mut coordinator = PostgresTasks::attach(client(), dep.clone()).unwrap();
    let (original, pin) = original_resource_work();
    coordinator.submit_protected(&original, &pin).unwrap();
    let mut old = ResourceWorker::start();
    let (backend, fence): (i32, Fence) = old.receive();
    assert_eq!(fence.invocation, original.id);
    assert_eq!(fence.deployment, dep);
    assert_ne!(backend, pid(&mut admin));
    assert!(
        admin
            .query_one(
                "SELECT state = 'idle' AND xact_start IS NULL FROM pg_stat_activity WHERE pid = $1",
                &[&backend],
            )
            .unwrap()
            .get::<_, bool>(0)
    );

    let overlap = invocation("new-run", "same-resource");
    let unrelated = invocation("new-run", "other-resource");
    coordinator.submit_scoped(&overlap, pin.writes()).unwrap();
    coordinator
        .submit_scoped(
            &unrelated,
            binding("independent-op", &[], &["other-warehouse"]).writes(),
        )
        .unwrap();
    let replacement = coordinator.register_worker("replacement").unwrap();
    assert_ne!(replacement, fence.worker_incarnation);
    let assert_blocked = |store: &mut PostgresTasks| {
        assert!(
            store
                .claim(&overlap.id, &replacement, 60_000)
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .claim_protected(&original.id, &replacement, 60_000, &pin)
                .unwrap()
                .is_none()
        );
    };
    assert_blocked(&mut coordinator);

    // Force only the exact attempt's lease deadline; native recovery must
    // retain the reservation. Do not kill or disconnect the original client.
    assert_eq!(
        admin
            .execute(
                "UPDATE flow_native_v1.attempt SET deadline_ms = 0 WHERE id = $1",
                &[&fence.attempt],
            )
            .unwrap(),
        1
    );
    assert_eq!(
        coordinator.expired(1).unwrap().as_slice(),
        std::slice::from_ref(&original.id)
    );
    assert_eq!(
        coordinator.recover_expired(&original.id).unwrap(),
        Recovery::Held
    );
    let hold = coordinator.inspect_hold(&original.id).unwrap().unwrap();
    assert_eq!(hold.summary.invocation, original.id);
    assert_eq!(hold.summary.attempt, fence.attempt);
    assert_eq!(hold.summary.epoch, fence.epoch);
    assert!(hold.summary.generation > 0);
    assert_eq!(hold.summary.reason, HoldReason::PriorDispatchUnresolved);
    assert_eq!(&hold.writes, pin.writes());
    assert_blocked(&mut coordinator);
    let permit = coordinator
        .claim(&unrelated.id, &replacement, 60_000)
        .unwrap()
        .unwrap();
    complete(&mut coordinator, permit);
    assert!(old.child.try_wait().unwrap().is_none());

    // The original process can still return from its body and report. Its
    // own native command was stale; exit is not a resolution of the hold.
    let late = old.finish();
    assert_eq!(late.fence, fence);
    drop(coordinator);
    let mut reopened = PostgresTasks::attach(client(), dep).unwrap();
    assert_eq!(reopened.lookup(&late.commit).unwrap(), None);
    assert_eq!(
        reopened.pending_outcomes(10).unwrap().as_slice(),
        std::slice::from_ref(&unrelated.id.task)
    );
    assert_eq!(
        reopened
            .lookup(&unrelated.id.task)
            .unwrap()
            .unwrap()
            .completion
            .status,
        OutcomeStatus::Succeeded
    );
    assert_eq!(reopened.inspect_hold(&original.id).unwrap(), Some(hold));
    assert_blocked(&mut reopened);
}

#[test]
#[ignore = "run through tools/test-native-postgres.sh"]
fn admission_race_regrouping_loss_and_rollback() {
    let dep = deployment();
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &dep).unwrap();
    let admin_pid = pid(&mut admin);
    let mut observer = client();
    let mut store = PostgresTasks::attach(client(), dep.clone()).unwrap();
    let worker = store.register_worker("first-worker").unwrap();
    let other_worker = store.register_worker("other-worker").unwrap();
    let first = invocation("original-run", "first");
    let regroup = invocation("regrouped-run", "regroup");
    let ordinary = invocation("original-run", "ordinary");
    let initial = binding("operation-1", &["B1"], &["orders", "auxiliary"]);
    let group = binding("operation-2", &["B2", "B1"], &["spread"]);
    store.submit_protected(&first, &initial).unwrap();
    store.submit_protected(&regroup, &group).unwrap();
    store
        .submit_protected(
            &regroup,
            &binding("operation-2", &["B1", "B2"], &["spread"]),
        )
        .unwrap();
    store.submit(&ordinary).unwrap();
    assert_eq!(
        store.ready(None, 1).unwrap().ready.as_slice(),
        std::slice::from_ref(&ordinary.id)
    );
    assert!(store.claim(&first.id, &worker, 60_000).unwrap().is_none());
    assert!(
        store
            .claim_protected(&ordinary.id, &worker, 60_000, &initial)
            .unwrap()
            .is_none()
    );
    let mut retry_safe = invocation("original-run", "invalid-retry");
    retry_safe.loss_policy = LossPolicy::RetrySafe;
    assert!(matches!(
        store.submit_protected(&retry_safe, &initial),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    assert!(matches!(
        store.submit_scoped(&first, initial.writes()),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    for changed in [
        binding("operation-3", &["B1"], &["orders", "auxiliary"]),
        binding("operation-1", &["B2"], &["orders", "auxiliary"]),
        binding("operation-1", &["B1"], &["orders"]),
    ] {
        assert!(matches!(
            store.submit_protected(&first, &changed),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        assert!(matches!(
            store.claim_protected(&first.id, &worker, 60_000, &changed),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }

    // Wait after key insertion; the regroup's disjoint scope means it must
    // contend on the uncommitted application key, not on a scope anchor.
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_hold_claim() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        PERFORM pg_advisory_xact_lock(324401); RETURN NEW; END $$;
        CREATE TRIGGER fixture_hold_claim BEFORE INSERT ON flow_native_v1.write_reservation
        FOR EACH ROW WHEN (NEW.task = 'first') EXECUTE FUNCTION flow_native_v1.fixture_hold_claim();
        SELECT pg_advisory_lock(324401)").unwrap();
    let mut c1 = client();
    let mut c2 = client();
    let first_pid = pid(&mut c1);
    let second_pid = pid(&mut c2);
    let mut a = PostgresTasks::attach(c1, dep.clone()).unwrap();
    let mut b = PostgresTasks::attach(c2, dep).unwrap();
    let winner = thread::scope(|scope| {
        let left = scope.spawn(|| {
            a.claim_protected(&first.id, &worker, 60_000, &initial)
                .unwrap()
                .unwrap()
        });
        wait_for_lock(&mut observer, first_pid, admin_pid);
        let right = scope.spawn(|| {
            b.claim_protected(&regroup.id, &other_worker, 60_000, &group)
                .unwrap()
        });
        wait_for_lock(&mut observer, second_pid, first_pid);
        assert!(
            store
                .claim(&ordinary.id, &worker, 60_000)
                .unwrap()
                .is_some()
        );
        admin
            .batch_execute("SELECT pg_advisory_unlock(324401)")
            .unwrap();
        assert!(right.join().unwrap().is_none());
        left.join().unwrap()
    });
    admin
        .batch_execute(
            "DROP TRIGGER fixture_hold_claim ON flow_native_v1.write_reservation;
        DROP FUNCTION flow_native_v1.fixture_hold_claim()",
        )
        .unwrap();

    // Both declared scopes were reserved. Success releases them without
    // releasing the operation key or the independent B1 application key.
    let next = invocation("next-run", "next");
    let b2 = binding("operation-2", &["B2"], &["auxiliary"]);
    store.submit_protected(&next, &b2).unwrap();
    assert!(
        store
            .claim_protected(&next.id, &other_worker, 60_000, &b2)
            .unwrap()
            .is_none()
    );
    complete(&mut store, winner);
    assert!(
        store
            .claim_protected(&regroup.id, &other_worker, 60_000, &group)
            .unwrap()
            .is_none()
    );
    let repeat = invocation("backfill", "repeat-op");
    let same_operation = binding("operation-1", &[], &["orders"]);
    store.submit_protected(&repeat, &same_operation).unwrap();
    assert!(
        store
            .claim_protected(&repeat.id, &other_worker, 60_000, &same_operation)
            .unwrap()
            .is_none()
    );
    // The rejected group did not burn its operation key or B2. Test commit
    // failure before exercising the successful independent claim.
    assert_rollback_then_hold(&mut admin, &mut store, &next, &b2, &other_worker);
    let inputs: Vec<_> = (0..flow_model::protected_admission::MAX_APPLICATIONS)
        .map(|i| i.to_string())
        .collect();
    let inputs: Vec<_> = inputs.iter().map(String::as_str).collect();
    let max = binding(&"o".repeat(128), &inputs, &["max-size"]);
    let task = invocation("max-run", "max-keys");
    store.submit_protected(&task, &max).unwrap();
    let admitted = store
        .claim_protected(&task.id, &worker, 60_000, &max)
        .unwrap()
        .unwrap();
    complete(&mut store, admitted);
    let cutover = invocation("original-run", "active-at-cut");
    let cutover_pin = binding("operation-at-cut", &[], &["cutover"]);
    store.submit_protected(&cutover, &cutover_pin).unwrap();
    assert!(
        store
            .claim_protected(&cutover.id, &worker, 60_000, &cutover_pin)
            .unwrap()
            .is_some()
    );
}

fn assert_rollback_then_hold(
    admin: &mut Client,
    store: &mut PostgresTasks,
    next: &Invocation,
    b2: &ProtectedAdmission,
    worker: &str,
) {
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_protected_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF (SELECT count(*) FROM flow_native_v1.protected_key WHERE task = NEW.task) <> 2
           OR NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation WHERE task = NEW.task AND NOT released)
           OR NOT EXISTS (SELECT 1 FROM flow_native_v1.invocation WHERE task = NEW.task AND state = 'active')
        THEN RAISE EXCEPTION 'missing staged protected writes'; END IF;
        RAISE EXCEPTION 'fixture rollback after admission' USING ERRCODE = '23514'; END $$;
        CREATE CONSTRAINT TRIGGER fixture_protected_fault AFTER INSERT ON flow_native_v1.attempt
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.task = 'next')
        EXECUTE FUNCTION flow_native_v1.fixture_protected_fault()").unwrap();
    let Err(Error::Database(error)) = store.claim_protected(&next.id, worker, 60_000, b2) else {
        panic!("expected deferred failure");
    };
    assert_eq!(error.code(), Some(&SqlState::CHECK_VIOLATION));
    assert!(
        admin
            .query_one(
                "SELECT state = 'ready' AND epoch = 0
        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.attempt WHERE task = 'next')
        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation WHERE task = 'next')
        AND NOT EXISTS (SELECT 1 FROM flow_native_v1.protected_key WHERE task IN ('next','regroup'))
        FROM flow_native_v1.invocation WHERE task = 'next'",
                &[]
            )
            .unwrap()
            .get::<_, bool>(0)
    );
    admin
        .batch_execute(
            "DROP TRIGGER fixture_protected_fault ON flow_native_v1.attempt;
        DROP FUNCTION flow_native_v1.fixture_protected_fault()",
        )
        .unwrap();
    let admitted = store
        .claim_protected(&next.id, worker, 60_000, b2)
        .unwrap()
        .unwrap();
    admin
        .execute(
            "UPDATE flow_native_v1.attempt SET deadline_ms = 0 WHERE id = $1",
            &[&admitted.fence.attempt],
        )
        .unwrap();
    assert_eq!(store.recover_expired(&next.id).unwrap(), Recovery::Held);
    assert!(
        store
            .claim_protected(&next.id, worker, 60_000, b2)
            .unwrap()
            .is_none()
    );

    let held_scope = invocation("backfill", "held-scope");
    let only_scope = binding("fresh-operation", &[], &["auxiliary"]);
    store
        .submit_scoped(&held_scope, only_scope.writes())
        .unwrap();
    assert!(
        store
            .claim(&held_scope.id, worker, 60_000)
            .unwrap()
            .is_none()
    );
    let repeat_b2 = invocation("new-batch", "repeat-b2");
    let disjoint = binding("fresh-operation", &["B2"], &["disjoint"]);
    store.submit_protected(&repeat_b2, &disjoint).unwrap();
    assert!(
        store
            .claim_protected(&repeat_b2.id, worker, 60_000, &disjoint)
            .unwrap()
            .is_none()
    );
}

#[test]
#[ignore = "run through tools/test-native-postgres.sh"]
fn hold_inspection_pages_reservations_without_resolving() {
    let dep = deployment();
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &dep).unwrap();
    let mut store = PostgresTasks::attach(client(), dep.clone()).unwrap();
    let mut read_only = client();
    read_only
        .batch_execute("SET default_transaction_read_only = on")
        .unwrap();
    let reader = PostgresTasks::attach(read_only, dep.clone()).unwrap();
    let worker = store.register_worker("worker").unwrap();
    for (after, limit) in [
        (None, 0),
        (None, MAX_DISCOVERY_PAGE + 1),
        (Some(0), 1),
        (Some(-1), 1),
    ] {
        assert!(matches!(
            reader.list_holds(after, limit),
            Err(Error::Rejected(Rejection::Invalid))
        ));
    }
    assert!(matches!(
        reader.inspect_hold(&invocation("", "invalid").id),
        Err(Error::Rejected(Rejection::Invalid))
    ));
    assert_eq!(reader.list_holds(None, 1).unwrap(), HoldPage::default());

    let active = invocation("run", "z-active");
    let failure = invocation("run", "failure");
    let cancelled = invocation("run", "cancelled");
    let lost = invocation("run", "lost");
    let success = invocation("run", "a-success");
    let writes = WriteSet::new(
        key(&dep.namespace),
        &[
            WriteScope::Resource(key("warehouse")),
            WriteScope::Asset {
                asset: key("orders"),
                partition: Some(key("daily")),
            },
            WriteScope::Asset {
                asset: key("audit"),
                partition: None,
            },
        ],
    )
    .unwrap();
    let protected = ProtectedAdmission::new(
        OperationBinding {
            namespace: key(&dep.namespace),
            operation: key("publish-orders"),
        },
        &[],
        writes.clone(),
    )
    .unwrap();
    let claim = |store: &mut PostgresTasks, inv: &Invocation| {
        let scopes = [WriteScope::Resource(key(&inv.id.task))];
        store
            .submit_scoped(inv, &WriteSet::new(key(&dep.namespace), &scopes).unwrap())
            .unwrap();
        store.claim(&inv.id, &worker, 60_000).unwrap().unwrap()
    };
    let active_claim = claim(&mut store, &active);
    let success_claim = claim(&mut store, &success);
    complete(&mut store, success_claim);
    store.submit_protected(&failure, &protected).unwrap();
    let failed_claim = store
        .claim_protected(&failure.id, &worker, 60_000, &protected)
        .unwrap()
        .unwrap();
    store
        .complete(&Completion {
            commit: "failed-commit".into(),
            fence: failed_claim.fence.clone(),
            status: OutcomeStatus::Failed,
            outcome: blob_digest(b"failure"),
        })
        .unwrap();

    let first = reader.list_holds(None, 1).unwrap();
    assert_eq!(first.scanned, 1);
    assert!(first.holds.is_empty());
    let active_generation = first.next.unwrap();
    let expire = |admin: &mut Client, admission: &Admission| {
        admin
            .execute(
                "UPDATE flow_native_v1.attempt SET deadline_ms = 0 WHERE id = $1",
                &[&admission.fence.attempt],
            )
            .unwrap();
    };
    expire(&mut admin, &active_claim);
    assert_eq!(reader.list_holds(None, 1).unwrap(), first);
    assert!(reader.inspect_hold(&active.id).unwrap().is_none());
    assert!(reader.inspect_hold(&success.id).unwrap().is_none());
    assert!(
        reader
            .inspect_hold(&invocation("other-run", "failure").id)
            .unwrap()
            .is_none()
    );

    let cancelled_claim = claim(&mut store, &cancelled);
    let lost_claim = claim(&mut store, &lost);
    assert_eq!(
        store.cancel(&cancelled.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    expire(&mut admin, &lost_claim);
    assert_eq!(store.recover_expired(&lost.id).unwrap(), Recovery::Held);

    let page = reader.list_holds(Some(active_generation), 2).unwrap();
    assert_eq!(page.scanned, 2);
    let [failed, cancelled] = page.holds.as_slice() else {
        panic!("expected failure then cancellation");
    };
    assert_eq!(page.next, Some(cancelled.generation));
    assert!(active_generation < failed.generation && failed.generation < cancelled.generation);
    assert_eq!(
        failed.reason,
        HoldReason::AcceptedFailure {
            commit: "failed-commit".into()
        }
    );
    assert_eq!(cancelled.reason, HoldReason::CancelledAfterAdmission);
    let last = reader.list_holds(page.next, 2).unwrap();
    assert_eq!(last.scanned, 1);
    assert_eq!(last.next, None);
    let [lost] = last.holds.as_slice() else {
        panic!("expected loss hold");
    };
    assert_eq!(lost.reason, HoldReason::PriorDispatchUnresolved);
    assert!(cancelled.generation < lost.generation);
    for (hold, claim) in [
        (failed, failed_claim),
        (cancelled, cancelled_claim),
        (lost, lost_claim),
    ] {
        assert_eq!(hold.invocation, claim.fence.invocation);
        assert_eq!(hold.attempt, claim.fence.attempt);
        assert_eq!(hold.epoch, claim.fence.epoch);
        assert_eq!(
            reader
                .inspect_hold(&hold.invocation)
                .unwrap()
                .unwrap()
                .summary,
            *hold
        );
    }
    let details = reader.inspect_hold(&failure.id).unwrap().unwrap();
    assert_eq!(details.writes, writes);

    // Partial declarations must not be presented as the entire hold.
    admin
        .execute(
            "UPDATE flow_native_v1.invocation SET scope_count = 4 WHERE task = 'failure'",
            &[],
        )
        .unwrap();
    assert!(matches!(
        reader.inspect_hold(&failure.id),
        Err(Error::Invariant)
    ));
    admin
        .execute(
            "UPDATE flow_native_v1.invocation SET scope_count = 3 WHERE task = 'failure'",
            &[],
        )
        .unwrap();

    let contender = invocation("other-run", "overlap");
    store.submit_scoped(&contender, &writes).unwrap();
    assert!(
        store
            .claim(&contender.id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    assert_eq!(store.recover_expired(&active.id).unwrap(), Recovery::Held);
    let fresh = reader.list_holds(None, MAX_DISCOVERY_PAGE).unwrap();
    assert_eq!((fresh.scanned, fresh.next), (4, None));
    assert_eq!(fresh.holds.len(), 4);
    assert_eq!(fresh.holds[0].invocation, active.id);
    assert_eq!(fresh.holds[0].generation, active_generation);
    assert_eq!(fresh.holds[0].reason, HoldReason::PriorDispatchUnresolved);

    // Verify that a bounded continuation can use the unreleased-only index.
    admin.batch_execute("SET enable_seqscan = off").unwrap();
    let explain = format!("EXPLAIN {}", include_str!("../src/list_holds.sql"));
    let plan: Vec<String> = admin
        .query(&explain, &[&active_generation, &2_i64])
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert!(
        plan.iter()
            .any(|line| line.contains("Index Scan using write_reservation_unreleased")),
        "{plan:?}"
    );
}

#[test]
#[ignore = "run only via the disposable pg_dump/pg_restore fixture"]
fn restore_retains_admission_and_hold() {
    let copied = deployment();
    let mut admin = client();
    PostgresTasks::stage_restore(&mut admin, &copied).unwrap();
    PostgresTasks::validate_restore(&mut admin, &copied).unwrap();
    let inactive = PostgresTasks::attach(client(), copied.clone()).unwrap();
    let retained = inactive
        .inspect_hold(&invocation("next-run", "next").id)
        .unwrap()
        .unwrap();
    assert_eq!(retained.summary.reason, HoldReason::PriorDispatchUnresolved);
    assert_eq!(
        retained.writes,
        *binding("operation-2", &["B2"], &["auxiliary"]).writes()
    );
    assert_eq!(
        inactive.list_holds(None, 10).unwrap().holds.as_slice(),
        std::slice::from_ref(&retained.summary)
    );
    let cutover = invocation("original-run", "active-at-cut");
    assert!(inactive.inspect_hold(&cutover.id).unwrap().is_none());
    assert!(
        inactive
            .inspect_hold(&invocation("original-run", "first").id)
            .unwrap()
            .is_none()
    );
    // Even invocations that have not acquired keys must restore with a
    // canonical binding for this namespace.
    let raw: String = admin
        .query_one(
            "SELECT protected_binding FROM flow_native_v1.invocation WHERE task = 'regroup'",
            &[],
        )
        .unwrap()
        .get(0);
    for invalid in [
        raw.replacen(&copied.namespace, "other", 1),
        format!(" {raw}"),
    ] {
        assert_ne!(invalid, raw);
        admin.execute("UPDATE flow_native_v1.invocation SET protected_binding = $1 WHERE task = 'regroup'", &[&invalid]).unwrap();
        assert!(matches!(
            PostgresTasks::validate_restore(&mut admin, &copied),
            Err(Error::Invariant)
        ));
    }
    admin
        .execute(
            "UPDATE flow_native_v1.invocation SET protected_binding = $1 WHERE task = 'regroup'",
            &[&raw],
        )
        .unwrap();
    // A valid key type and owner aren't enough: the exact retained set must
    // match the pinned applications of each admitted invocation.
    let deleted = admin.query_one("DELETE FROM flow_native_v1.protected_key WHERE task = 'first' AND kind = 'application' RETURNING key", &[]).unwrap().get::<_, String>(0);
    let fresh = Deployment {
        incarnation: "restored".into(),
        ..copied.clone()
    };
    assert!(matches!(
        PostgresTasks::activate_restore(&mut admin, &copied, &fresh),
        Err(Error::Invariant)
    ));
    admin.execute("INSERT INTO flow_native_v1.protected_key VALUES ('application',$1,'original-run','rev','first',1)", &[&deleted]).unwrap();
    PostgresTasks::activate_restore(&mut admin, &copied, &fresh).unwrap();
    let mut store = PostgresTasks::attach(client(), fresh).unwrap();
    let cutover_hold = store.inspect_hold(&cutover.id).unwrap().unwrap();
    assert_eq!(
        cutover_hold.summary.reason,
        HoldReason::PriorDispatchUnresolved
    );
    assert_eq!(
        cutover_hold.writes,
        *binding("operation-at-cut", &[], &["cutover"]).writes()
    );
    assert!(matches!(
        inactive.list_holds(None, 10),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    assert!(matches!(
        inactive.inspect_hold(&retained.summary.invocation),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    assert_eq!(
        store.inspect_hold(&retained.summary.invocation).unwrap(),
        Some(retained)
    );
    let worker = store.register_worker("restored-worker").unwrap();

    let group = binding("operation-2", &["B1", "B2"], &["spread"]);
    assert!(
        store
            .claim_protected(
                &invocation("regrouped-run", "regroup").id,
                &worker,
                60_000,
                &group
            )
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .claim(&invocation("backfill", "held-scope").id, &worker, 60_000)
            .unwrap()
            .is_none()
    );
    let b1 = invocation("restored-run", "repeat-b1");
    let only_b1 = binding("restored-operation", &["B1"], &["new-scope"]);
    store.submit_protected(&b1, &only_b1).unwrap();
    assert!(
        store
            .claim_protected(&b1.id, &worker, 60_000, &only_b1)
            .unwrap()
            .is_none()
    );
    let repeat = invocation("restored-run", "repeat-operation");
    let retained_operation = binding("operation-1", &[], &["new-scope"]);
    store
        .submit_protected(&repeat, &retained_operation)
        .unwrap();
    assert!(
        store
            .claim_protected(&repeat.id, &worker, 60_000, &retained_operation)
            .unwrap()
            .is_none()
    );
    let fresh_work = invocation("restored-run", "fresh-task");
    let only_fresh = binding("restored-operation", &["B3"], &["orders"]);
    store.submit_protected(&fresh_work, &only_fresh).unwrap();
    assert!(
        store
            .claim_protected(&fresh_work.id, &worker, 60_000, &only_fresh)
            .unwrap()
            .is_some()
    );
}

fn assessment(store: &PostgresTasks, id: &InvocationId) -> StoppedAndAssessed {
    StoppedAndAssessed {
        deployment: store.deployment().clone(),
        hold: store.inspect_hold(id).unwrap().unwrap(),
        actor: key("operator"),
        reason: key("inspected"),
        evidence: blob_digest(b"fixture assessment"),
    }
}

fn retained(request: &StoppedAndAssessed, receipt: HoldReleaseReceipt) -> HoldReleaseRecord {
    HoldReleaseRecord {
        authority: request.deployment.clone(),
        hold: request.hold.clone(),
        receipt,
        actor: request.actor.clone(),
        reason: request.reason.clone(),
        evidence: request.evidence.clone(),
    }
}

#[test]
#[ignore = "run through tools/test-native-postgres.sh"]
fn assessed_release_races_and_rolls_back_without_enabling_repeat() {
    let dep = deployment();
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &dep).unwrap();
    let mut connection = client();
    let release_pid = pid(&mut connection);
    let mut store = PostgresTasks::attach(connection, dep.clone()).unwrap();
    let mut rival = PostgresTasks::attach(client(), dep.clone()).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let old = invocation("run", "old");
    assert_eq!(store.lookup_hold_release(&old.id).unwrap(), None);
    let pinned = binding("operation", &["B1"], &["orders", "auxiliary"]);
    store.submit_protected(&old, &pinned).unwrap();
    let admitted = store
        .claim_protected(&old.id, &worker, 60_000, &pinned)
        .unwrap()
        .unwrap();
    admin
        .execute(
            "UPDATE flow_native_v1.attempt SET deadline_ms = 0 WHERE id = $1",
            &[&admitted.fence.attempt],
        )
        .unwrap();
    assert_eq!(store.recover_expired(&old.id).unwrap(), Recovery::Held);
    assert_eq!(store.lookup_hold_release(&old.id).unwrap(), None);
    let before_cancel = assessment(&store, &old.id);
    let result = store.release_stopped_and_assessed(&before_cancel, |_| {
        // This would block if the authorizer ran while the invocation lock was held.
        assert_eq!(
            rival.cancel(&old.id).unwrap(),
            Cancellation::HeldForRecovery
        );
        true
    });
    assert!(matches!(result, Err(Error::Rejected(Rejection::Stale))));
    let request = assessment(&store, &old.id);
    assert_eq!(
        request.hold.summary.reason,
        HoldReason::CancelledAfterAdmission
    );
    for changed in [
        StoppedAndAssessed {
            hold: flow_model::native_hold::HoldDetails {
                writes: binding("operation", &[], &["orders"]).writes().clone(),
                ..request.hold.clone()
            },
            ..request.clone()
        },
        before_cancel,
    ] {
        assert!(matches!(
            store.release_stopped_and_assessed(&changed, |_| true),
            Err(Error::Rejected(Rejection::Stale))
        ));
    }
    assert!(matches!(
        store.release_stopped_and_assessed(&request, |_| false),
        Err(Error::Rejected(Rejection::Invalid))
    ));

    let distinct = invocation("other-run", "distinct");
    let distinct_pin = binding("distinct", &["B2"], &["orders", "auxiliary"]);
    rival.submit_protected(&distinct, &distinct_pin).unwrap();
    assert!(
        rival
            .claim_protected(&distinct.id, &worker, 60_000, &distinct_pin)
            .unwrap()
            .is_none()
    );
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_release_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation WHERE generation = NEW.hold_generation AND released)
        THEN RAISE EXCEPTION 'missing planned release'; END IF;
        RAISE EXCEPTION 'fixture rollback at commit' USING ERRCODE = '23514'; END $$;
        CREATE CONSTRAINT TRIGGER fixture_release_fault AFTER INSERT ON flow_native_v1.write_exclusion_release
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fixture_release_fault()").unwrap();
    let Err(Error::Database(error)) = store.release_stopped_and_assessed(&request, |_| true) else {
        panic!("expected deferred release fault");
    };
    assert_eq!(error.code(), Some(&SqlState::CHECK_VIOLATION));
    assert_eq!(rival.lookup_hold_release(&old.id).unwrap(), None);
    assert_eq!(
        rival.inspect_hold(&old.id).unwrap(),
        Some(request.hold.clone())
    );
    assert_eq!(
        admin
            .query_one(
                "SELECT count(*) FROM flow_native_v1.write_exclusion_release",
                &[]
            )
            .unwrap()
            .get::<_, i64>(0),
        0
    );
    admin
        .batch_execute(
            "DROP TRIGGER fixture_release_fault ON flow_native_v1.write_exclusion_release;
        DROP FUNCTION flow_native_v1.fixture_release_fault();",
        )
        .unwrap();

    // Stall between append and commit. An exact replay waits on the invocation;
    // a distinct writer sees the still-committed exclusion and proceeds only on retry.
    let admin_pid = pid(&mut admin);
    let mut replay_connection = client();
    let replay_pid = pid(&mut replay_connection);
    let mut replay = PostgresTasks::attach(replay_connection, dep.clone()).unwrap();
    let mut observer = client();
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_release_wait() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        PERFORM pg_advisory_xact_lock(324402); RETURN NEW; END $$;
        CREATE TRIGGER fixture_release_wait AFTER INSERT ON flow_native_v1.write_exclusion_release
        FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fixture_release_wait(); SELECT pg_advisory_lock(324402)").unwrap();
    let receipt = thread::scope(|scope| {
        let left = scope.spawn(|| {
            store
                .release_stopped_and_assessed(&request, |_| true)
                .unwrap()
        });
        wait_for_lock(&mut observer, release_pid, admin_pid);
        let right = scope.spawn(|| {
            replay
                .release_stopped_and_assessed(&request, |_| {
                    panic!("committed replay needs no verifier")
                })
                .unwrap()
        });
        wait_for_lock(&mut observer, replay_pid, release_pid);
        assert_eq!(rival.lookup_hold_release(&old.id).unwrap(), None);
        assert!(
            rival
                .claim_protected(&distinct.id, &worker, 60_000, &distinct_pin)
                .unwrap()
                .is_none()
        );
        admin
            .batch_execute("SELECT pg_advisory_unlock(324402)")
            .unwrap();
        let receipt = left.join().unwrap();
        assert_eq!(right.join().unwrap(), receipt);
        receipt
    });
    admin
        .batch_execute(
            "DROP TRIGGER fixture_release_wait ON flow_native_v1.write_exclusion_release;
        DROP FUNCTION flow_native_v1.fixture_release_wait()",
        )
        .unwrap();
    assert_eq!(receipt.hold_generation, request.hold.summary.generation);
    assert!(receipt.release_generation > receipt.hold_generation);
    assert_eq!(
        rival.lookup_hold_release(&old.id).unwrap(),
        Some(retained(&request, receipt))
    );
    let another_revision = InvocationId {
        revision: "other".into(),
        ..old.id.clone()
    };
    assert_eq!(rival.lookup_hold_release(&another_revision).unwrap(), None);
    assert!(rival.inspect_hold(&old.id).unwrap().is_none());
    assert!(rival.list_holds(None, 10).unwrap().holds.is_empty());
    assert_eq!(
        store.cancel(&old.id).unwrap(),
        Cancellation::ExclusionReleased
    );
    assert_eq!(
        store.recover_expired(&old.id).unwrap(),
        Recovery::ExclusionReleased
    );
    assert!(
        store
            .claim_protected(&old.id, &worker, 60_000, &pinned)
            .unwrap()
            .is_none()
    );
    let changed = StoppedAndAssessed {
        evidence: blob_digest(b"other assessment"),
        ..request.clone()
    };
    assert!(matches!(
        store.release_stopped_and_assessed(&changed, |_| true),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    for (task, pin) in [
        ("repeated", binding("operation", &[], &["orders"])),
        (
            "regrouped",
            binding("regroup", &["B1", "B3"], &["auxiliary"]),
        ),
    ] {
        let other = invocation("other-run", task);
        store.submit_protected(&other, &pin).unwrap();
        assert!(
            store
                .claim_protected(&other.id, &worker, 60_000, &pin)
                .unwrap()
                .is_none()
        );
    }

    let distinct_claim = store
        .claim_protected(&distinct.id, &worker, 60_000, &distinct_pin)
        .unwrap()
        .unwrap();
    let failed = Completion {
        commit: "failure".into(),
        fence: distinct_claim.fence,
        status: OutcomeStatus::Failed,
        outcome: blob_digest(b"failure"),
    };
    let accepted = store.complete(&failed).unwrap();
    let failed_request = assessment(&store, &distinct.id);
    assert!(failed_request.hold.summary.generation > receipt.release_generation);
    let mut concurrently_released = None;
    let replayed = store
        .release_stopped_and_assessed(&failed_request, |exact| {
            concurrently_released =
                Some(rival.release_stopped_and_assessed(exact, |_| true).unwrap());
            false
        })
        .unwrap();
    assert_eq!(Some(replayed), concurrently_released);
    assert_eq!(
        store.lookup_hold_release(&distinct.id).unwrap(),
        Some(retained(&failed_request, replayed))
    );
    assert_eq!(store.complete(&failed).unwrap(), accepted);
    assert_eq!(store.lookup("failure").unwrap(), Some(accepted));
    assert_eq!(
        store.cancel(&distinct.id).unwrap(),
        Cancellation::AlreadyAccepted
    );
    assert_eq!(
        store.recover_expired(&distinct.id).unwrap(),
        Recovery::NotExpired
    );

    // A normal successful scoped reservation has no assessed release audit.
    let success = invocation("run", "success");
    store.submit_scoped(&success, pinned.writes()).unwrap();
    let admission = store.claim(&success.id, &worker, 60_000).unwrap().unwrap();
    complete(&mut store, admission);
    assert_eq!(store.lookup_hold_release(&success.id).unwrap(), None);

    // Leave a live attempt for restore to hold and resolve under new authority.
    let cut = invocation("run", "cutover");
    store.submit_scoped(&cut, pinned.writes()).unwrap();
    store.claim(&cut.id, &worker, 60_000).unwrap().unwrap();
}

#[test]
#[ignore = "run only via the disposable pg_dump/pg_restore fixture"]
fn restore_validates_assessed_release_history() {
    let mut admin = client();
    let copied = deployment();
    let mut old = PostgresTasks::attach(client(), copied.clone()).unwrap();
    let original = invocation("run", "old");
    let row = admin
        .query_one(
            "SELECT x.hold_generation, x.release_generation, x.attempt, r.epoch
        FROM flow_native_v1.write_exclusion_release x JOIN flow_native_v1.write_reservation r
        ON x.hold_generation = r.generation WHERE r.task = 'old'",
            &[],
        )
        .unwrap();
    let generation: i64 = row.get(0);
    let release_generation: i64 = row.get(1);
    let request = StoppedAndAssessed {
        deployment: copied.clone(),
        hold: flow_model::native_hold::HoldDetails {
            summary: flow_model::native_hold::HoldSummary {
                invocation: original.id.clone(),
                attempt: row.get(2),
                epoch: row.get(3),
                generation,
                reason: HoldReason::CancelledAfterAdmission,
            },
            writes: binding("operation", &["B1"], &["orders", "auxiliary"])
                .writes()
                .clone(),
        },
        actor: key("operator"),
        reason: key("inspected"),
        evidence: blob_digest(b"fixture assessment"),
    };
    PostgresTasks::stage_restore(&mut admin, &copied).unwrap();
    let staged = PostgresTasks::attach(client(), copied.clone()).unwrap();
    let expected = Some(retained(
        &request,
        HoldReleaseReceipt {
            hold_generation: generation,
            release_generation,
        },
    ));
    assert_eq!(staged.lookup_hold_release(&original.id).unwrap(), expected);
    let success = invocation("run", "success");
    assert_eq!(staged.lookup_hold_release(&success.id).unwrap(), None);
    assert!(matches!(
        old.release_stopped_and_assessed(&request, |_| panic!("inactive")),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    PostgresTasks::validate_restore(&mut admin, &copied).unwrap();
    for (corrupt, undo) in [
        (
            "UPDATE flow_native_v1.write_reservation SET released = false WHERE task = 'old'",
            "UPDATE flow_native_v1.write_reservation SET released = true WHERE task = 'old'",
        ),
        (
            "UPDATE flow_native_v1.invocation SET state = 'held' WHERE task = 'old'",
            "UPDATE flow_native_v1.invocation SET state = 'cancel_held' WHERE task = 'old'",
        ),
        (
            "UPDATE flow_native_v1.write_exclusion_release SET attempt = (SELECT id FROM flow_native_v1.attempt WHERE task = 'cutover') WHERE hold_generation = (SELECT generation FROM flow_native_v1.write_reservation WHERE task = 'old')",
            "UPDATE flow_native_v1.write_exclusion_release SET attempt = (SELECT id FROM flow_native_v1.attempt WHERE task = 'old') WHERE hold_generation = (SELECT generation FROM flow_native_v1.write_reservation WHERE task = 'old')",
        ),
        (
            "INSERT INTO flow_native_v1.deployment_incarnation VALUES ('other-authority'); UPDATE flow_native_v1.write_exclusion_release SET authority = 'other-authority' WHERE hold_generation = (SELECT generation FROM flow_native_v1.write_reservation WHERE task = 'old')",
            "UPDATE flow_native_v1.write_exclusion_release SET authority = (SELECT incarnation FROM flow_native_v1.deployment) WHERE authority = 'other-authority'; DELETE FROM flow_native_v1.deployment_incarnation WHERE id = 'other-authority'",
        ),
        (
            "INSERT INTO flow_native_v1.write_anchor VALUES ('resource','changed'); UPDATE flow_native_v1.declared_write SET name = 'changed' WHERE task = 'old' AND name = 'auxiliary'",
            "UPDATE flow_native_v1.declared_write SET name = 'auxiliary' WHERE task = 'old' AND name = 'changed'; DELETE FROM flow_native_v1.write_anchor WHERE name = 'changed'",
        ),
    ] {
        admin.batch_execute(corrupt).unwrap();
        assert!(matches!(
            staged.lookup_hold_release(&original.id),
            Err(Error::Invariant)
        ));
        assert!(
            matches!(
                PostgresTasks::validate_restore(&mut admin, &copied),
                Err(Error::Invariant)
            ),
            "corruption accepted: {corrupt}"
        );
        admin.batch_execute(undo).unwrap();
    }

    let highwater: i64 = admin
        .query_one(
            "SELECT last_value FROM flow_native_v1.write_reservation_generation_seq",
            &[],
        )
        .unwrap()
        .get(0);
    // Simulate a release above the highwater while keeping every reservation valid.
    assert!(highwater > release_generation);
    admin.execute("UPDATE flow_native_v1.write_exclusion_release SET release_generation = $1 WHERE hold_generation = $2", &[&(highwater + 1), &generation]).unwrap();
    assert!(matches!(
        staged.lookup_hold_release(&original.id),
        Err(Error::Invariant)
    ));
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    // PostgreSQL sequences can have gaps. A different unused generation
    // within the allocator's range is not the original audited decision.
    let unused: i64 = admin
        .query_one(
            "SELECT nextval('flow_native_v1.write_reservation_generation_seq'::regclass)",
            &[],
        )
        .unwrap()
        .get(0);
    admin.execute("UPDATE flow_native_v1.write_exclusion_release SET release_generation = $1 WHERE hold_generation = $2", &[&unused, &generation]).unwrap();
    assert!(matches!(
        staged.lookup_hold_release(&original.id),
        Err(Error::Invariant)
    ));
    assert!(matches!(
        PostgresTasks::validate_restore(&mut admin, &copied),
        Err(Error::Invariant)
    ));
    admin.execute("UPDATE flow_native_v1.write_exclusion_release SET release_generation = $1 WHERE hold_generation = $2", &[&release_generation, &generation]).unwrap();

    let fresh = Deployment {
        incarnation: "restored".into(),
        ..copied.clone()
    };
    PostgresTasks::activate_restore(&mut admin, &copied, &fresh).unwrap();
    let mut store = PostgresTasks::attach(client(), fresh.clone()).unwrap();
    for stale in [&old, &staged] {
        assert!(matches!(
            stale.lookup_hold_release(&original.id),
            Err(Error::Rejected(Rejection::Inactive))
        ));
    }
    assert_eq!(store.lookup_hold_release(&original.id).unwrap(), expected);
    assert_eq!(store.lookup_hold_release(&success.id).unwrap(), None);
    assert!(matches!(
        old.release_stopped_and_assessed(&request, |_| panic!("old authority")),
        Err(Error::Rejected(Rejection::Inactive))
    ));
    let rebound = StoppedAndAssessed {
        deployment: fresh,
        ..request
    };
    assert!(matches!(
        store.release_stopped_and_assessed(&rebound, |_| panic!("existing different audit")),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert_eq!(
        store.cancel(&original.id).unwrap(),
        Cancellation::ExclusionReleased
    );
    let cutover = invocation("run", "cutover");
    assert_eq!(store.lookup_hold_release(&cutover.id).unwrap(), None);
    let after_cutover = assessment(&store, &cutover.id);
    assert_eq!(
        after_cutover.hold.summary.reason,
        HoldReason::PriorDispatchUnresolved
    );
    let receipt = store
        .release_stopped_and_assessed(&after_cutover, |_| true)
        .unwrap();
    assert!(receipt.release_generation > highwater);
    assert_eq!(
        store.lookup_hold_release(&cutover.id).unwrap(),
        Some(retained(&after_cutover, receipt))
    );
    assert_eq!(
        store.cancel(&cutover.id).unwrap(),
        Cancellation::ExclusionReleased
    );
    assert_eq!(
        store
            .release_stopped_and_assessed(&after_cutover, |_| false)
            .unwrap()
            .hold_generation,
        after_cutover.hold.summary.generation
    );
}
