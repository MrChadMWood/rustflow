//! Run the seed on a disposable database, then pg_dump and disable source
//! connections before loading an isolated target and running the restore case.
use std::{
    thread,
    time::{Duration, Instant},
};

use flow_model::{
    identity::blob_digest,
    native_task::{
        Admission, Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        Receipt, Rejection, TaskCommands,
    },
    protected_admission::{OperationBinding, ProtectedAdmission, StableKey, WriteScope, WriteSet},
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls, error::SqlState};

const NAMESPACE: &str = "once-fixture";
const LEASE_MS: u32 = 60_000;
const COMPLETED: &str = "completed-before-restore";
const OVERLAP: &str = "queued-whole";
const SIBLING: &str = "queued-sibling";
const ORDERS: &str = "orders";

fn client() -> Client {
    std::env::var("RUSTFLOW_TEST_POSTGRES")
        .expect("disposable PostgreSQL fixture only")
        .parse::<Config>()
        .unwrap()
        .connect_timeout(Duration::from_secs(5))
        .options("-c statement_timeout=12000")
        .connect(NoTls)
        .unwrap()
}

fn copied() -> Deployment {
    Deployment {
        namespace: NAMESPACE.into(),
        incarnation: "once-original".into(),
    }
}

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

fn asset(name: &str, partition: Option<&str>) -> WriteScope {
    WriteScope::Asset {
        asset: key(name),
        partition: partition.map(key),
    }
}

fn writes(scopes: &[WriteScope]) -> WriteSet {
    WriteSet::new(key(NAMESPACE), scopes).unwrap()
}

fn operation(name: &str, writes: WriteSet) -> ProtectedAdmission {
    ProtectedAdmission::new(
        OperationBinding {
            namespace: key(NAMESPACE),
            operation: key(name),
        },
        &[],
        writes,
    )
    .unwrap()
}

fn invocation(run: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: "writer".into(),
        },
        definition: blob_digest(run.as_bytes()),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"outcome"),
        loss_policy: LossPolicy::Hold,
    }
}

fn succeed(store: &mut PostgresTasks, admission: Admission) -> Receipt {
    let result = Completion {
        fence: admission.fence,
        commit: admission.invocation.id.run,
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"accepted-success"),
    };
    let receipt = store.complete(&result).unwrap();
    assert_eq!(receipt.completion, result);
    receipt
}

fn pid(client: &mut Client) -> i32 {
    client
        .query_one("SELECT pg_backend_pid()", &[])
        .unwrap()
        .get(0)
}

fn wait_for_blocker(observer: &mut Client, waiter: i32, blockers: &[i32]) {
    let deadline = Instant::now() + Duration::from_secs(4);
    loop {
        if observer
            .query_one(
                "SELECT pg_blocking_pids($1) && $2::int[]",
                &[&waiter, &blockers],
            )
            .unwrap()
            .get::<_, bool>(0)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "claim never reached the anchor lock"
        );
        thread::sleep(Duration::from_millis(10));
    }
}

fn contend(
    admin: &mut Client,
    store: &mut PostgresTasks,
    name: &str,
    first_partition: Option<&str>,
    second_partition: Option<&str>,
) {
    let first = invocation(&format!("{name}-first"));
    let second = invocation(&format!("{name}-second"));
    let unrelated = invocation(&format!("{name}-unrelated"));
    let resource = WriteScope::Resource(key(name));
    let first_writes = writes(&[asset(name, first_partition), resource.clone()]);
    let overlap = writes(&[asset(name, second_partition)]);
    let disjoint = writes(&[asset(&format!("{name}-other-asset"), None)]);
    store.submit_once(&first, &first_writes).unwrap();
    store.submit_once(&first, &first_writes).unwrap();
    store.submit_once(&second, &overlap).unwrap();
    store.submit_once(&unrelated, &disjoint).unwrap();

    assert!(matches!(
        store.submit_scoped(&first, &first_writes),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let worker = store.register_worker(&format!("{name}-worker")).unwrap();
    let rival = store.register_worker(&format!("{name}-rival")).unwrap();
    assert!(store.claim(&first.id, &worker, LEASE_MS).unwrap().is_none());

    admin
        .execute(
            "INSERT INTO flow_native_v1.write_anchor VALUES ('asset',$1) ON CONFLICT DO NOTHING",
            &[&name],
        )
        .unwrap();
    let blocker = pid(admin);
    let mut observer = client();
    let mut a = client();
    let mut b = client();
    let first_pid = pid(&mut a);
    let second_pid = pid(&mut b);
    let mut a = PostgresTasks::attach(a, copied()).unwrap();
    let mut b = PostgresTasks::attach(b, copied()).unwrap();

    let winner = thread::scope(|scope| {
        // Keep the locking transaction inside this closure so a failed
        // assertion releases it before the scope joins the blocked threads.
        let mut lock = admin.transaction().unwrap();
        lock.query_one("SELECT 1 FROM flow_native_v1.write_anchor WHERE kind = 'asset' AND name = $1 FOR UPDATE", &[&name]).unwrap();
        let left = scope.spawn(|| a.claim_once(&first.id, &worker, LEASE_MS).unwrap().unwrap());
        wait_for_blocker(&mut observer, first_pid, &[blocker]);
        let right = scope.spawn(|| b.claim_once(&second.id, &rival, LEASE_MS).unwrap());
        wait_for_blocker(&mut observer, second_pid, &[blocker, first_pid]);

        let independent = store
            .claim_once(&unrelated.id, &worker, LEASE_MS)
            .unwrap()
            .unwrap();
        succeed(store, independent);
        lock.commit().unwrap();
        let winner = left.join().unwrap();
        assert!(right.join().unwrap().is_none());
        winner
    });
    assert_eq!(winner.invocation, first);
    assert_eq!(winner.fence.epoch, 1);
    let receipt = succeed(store, winner);
    assert!(
        store
            .claim_once(&second.id, &rival, LEASE_MS)
            .unwrap()
            .is_none()
    );

    // A new run, definition, and worker on ordinary and protected routes
    // still declare the actual overlapping writes; neither can bypass history.
    let ordinary = invocation(&format!("{name}-ordinary"));
    store.submit_scoped(&ordinary, &overlap).unwrap();
    assert!(
        store
            .claim(&ordinary.id, &rival, LEASE_MS)
            .unwrap()
            .is_none()
    );
    let protected = invocation(&format!("{name}-protected"));
    let pin = operation(name, overlap);
    store.submit_protected(&protected, &pin).unwrap();
    assert!(
        store
            .claim_protected(&protected.id, &rival, LEASE_MS, &pin)
            .unwrap()
            .is_none()
    );

    // The failed protected claim did not consume its operation key; the
    // original successful completion released exclusion on its resource.
    let resource_only = invocation(&format!("{name}-resource-only"));
    let same_key = operation(name, writes(&[resource]));
    store.submit_protected(&resource_only, &same_key).unwrap();
    let admitted = store
        .claim_protected(&resource_only.id, &rival, LEASE_MS, &same_key)
        .unwrap()
        .unwrap();
    succeed(store, admitted);
    assert_eq!(store.lookup(&first.id.run).unwrap(), Some(receipt));
}

fn rollback_and_seed_restore(admin: &mut Client, store: &mut PostgresTasks, worker: &str) {
    let original = invocation(COMPLETED);
    let original_writes = writes(&[asset(ORDERS, Some("today")), asset("customers", None)]);
    store.submit_once(&original, &original_writes).unwrap();
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_once_fault() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation
                           WHERE (run, revision, task, epoch) = (NEW.run, NEW.revision, NEW.task, NEW.epoch)) THEN
                RAISE EXCEPTION 'reservation not staged';
            END IF;
            RAISE EXCEPTION 'fixture rollback at commit' USING ERRCODE = '23514';
        END $$;
        CREATE CONSTRAINT TRIGGER fixture_once_fault AFTER INSERT ON flow_native_v1.attempt
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fixture_once_fault();").unwrap();
    let Err(Error::Database(error)) = store.claim_once(&original.id, worker, LEASE_MS) else {
        panic!("expected deferred commit failure");
    };
    assert_eq!(error.code(), Some(&SqlState::CHECK_VIOLATION));
    let staged: i64 = admin
        .query_one(
            "SELECT (SELECT count(*) FROM flow_native_v1.attempt WHERE run = $1) +
                (SELECT count(*) FROM flow_native_v1.write_reservation WHERE run = $1)",
            &[&COMPLETED],
        )
        .unwrap()
        .get(0);
    assert_eq!(staged, 0);
    admin
        .batch_execute(
            "DROP TRIGGER fixture_once_fault ON flow_native_v1.attempt;
                         DROP FUNCTION flow_native_v1.fixture_once_fault();",
        )
        .unwrap();

    // Even a first guard left behind by the abort would block this exact
    // retry. A new connection must be able to claim both targets at epoch 1.
    let mut peer = PostgresTasks::attach(client(), copied()).unwrap();
    let admitted = peer
        .claim_once(&original.id, worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(admitted.fence.epoch, 1);
    succeed(&mut peer, admitted);
    store
        .submit_once(&invocation(OVERLAP), &writes(&[asset(ORDERS, None)]))
        .unwrap();
    let sibling = invocation(SIBLING);
    store
        .submit_once(&sibling, &writes(&[asset(ORDERS, Some("tomorrow"))]))
        .unwrap();
    assert!(
        store
            .claim(&sibling.id, worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
}

#[test]
#[ignore = "run only on a disposable PostgreSQL fixture"]
fn seed_once_restore_source() {
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &copied()).unwrap();
    let mut store = PostgresTasks::attach(client(), copied()).unwrap();
    contend(&mut admin, &mut store, "whole-first", None, Some("today"));
    contend(&mut admin, &mut store, "slice-first", Some("today"), None);
    let worker = store.register_worker("original-worker").unwrap();
    rollback_and_seed_restore(&mut admin, &mut store, &worker);
}

#[test]
#[ignore = "run only via the disposable pg_dump/pg_restore fixture"]
fn restore_retains_once_admission() {
    let mut admin = client();
    let previous = copied();
    PostgresTasks::stage_restore(&mut admin, &previous).unwrap();
    PostgresTasks::validate_restore(&mut admin, &previous).unwrap();
    let mut inactive = PostgresTasks::attach(client(), previous.clone()).unwrap();
    let receipt = inactive.lookup(COMPLETED).unwrap().unwrap();
    assert_eq!(receipt.completion.fence.deployment, previous);
    assert!(matches!(
        inactive.claim_once(
            &invocation(SIBLING).id,
            &receipt.completion.fence.worker_incarnation,
            LEASE_MS
        ),
        Err(Error::Rejected(Rejection::Inactive))
    ));

    let fresh = Deployment {
        incarnation: "once-restored".into(),
        ..previous.clone()
    };
    // A valid coordinate, the same declaration count, and the same owner
    // attempt are not enough: the retained guard must match the exact slice.
    let replace_slice = "UPDATE flow_native_v1.declared_write SET slice = $1
                         WHERE run = $2 AND kind = 'asset' AND name = $3 AND slice = $4";
    assert_eq!(
        admin
            .execute(
                replace_slice,
                &[&"different", &COMPLETED, &ORDERS, &"today"]
            )
            .unwrap(),
        1
    );
    assert!(matches!(
        PostgresTasks::activate_restore(&mut admin, &previous, &fresh),
        Err(Error::Invariant)
    ));
    assert_eq!(
        admin
            .execute(
                replace_slice,
                &[&"today", &COMPLETED, &ORDERS, &"different"]
            )
            .unwrap(),
        1
    );
    PostgresTasks::activate_restore(&mut admin, &previous, &fresh).unwrap();
    let mut store = PostgresTasks::attach(client(), fresh.clone()).unwrap();
    let worker = store.register_worker("restored-worker").unwrap();
    assert!(
        store
            .claim_once(&invocation(OVERLAP).id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    let ordinary = invocation("fresh-ordinary-whole");
    store
        .submit_scoped(&ordinary, &writes(&[asset(ORDERS, None)]))
        .unwrap();
    assert!(
        store
            .claim(&ordinary.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );

    // A sibling remains claimable under the new incarnation, and an ordinary
    // scoped task cannot claim through the once route even if it is disjoint.
    let ordinary_sibling = invocation("fresh-ordinary-sibling");
    store
        .submit_scoped(
            &ordinary_sibling,
            &writes(&[asset(ORDERS, Some("yesterday"))]),
        )
        .unwrap();
    assert!(
        store
            .claim_once(&ordinary_sibling.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    let admitted = store
        .claim(&ordinary_sibling.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    succeed(&mut store, admitted);
    let sibling = store
        .claim_once(&invocation(SIBLING).id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(sibling.fence.deployment, fresh);
    assert_eq!(store.lookup(COMPLETED).unwrap(), Some(receipt));
}
