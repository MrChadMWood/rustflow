use std::{
    sync::Barrier,
    thread,
    time::{Duration, Instant},
};

use flow_model::{
    identity::blob_digest,
    native_task::{
        Admission, Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        Recovery, Rejection, TaskCommands,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};

fn client() -> Client {
    std::env::var("RUSTFLOW_TEST_POSTGRES")
        .unwrap()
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

fn key(s: &str) -> StableKey {
    StableKey::new(s).unwrap()
}

fn submit(store: &mut PostgresTasks, task: &str, asset: &str, slice: Option<&str>) -> InvocationId {
    let id = InvocationId {
        run: "run".into(),
        revision: "rev".into(),
        task: task.into(),
    };
    let inv = Invocation {
        id: id.clone(),
        definition: blob_digest(b"def"),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"output"),
        loss_policy: LossPolicy::Hold,
    };
    let writes = WriteSet::new(
        key("fixture"),
        &[WriteScope::Asset {
            asset: key(asset),
            partition: slice.map(key),
        }],
    )
    .unwrap();
    store.submit_scoped(&inv, &writes).unwrap();
    store.submit_scoped(&inv, &writes).unwrap();
    assert!(matches!(
        store.submit(&inv),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    id
}

fn completion(permit: &Admission, status: OutcomeStatus) -> Completion {
    Completion {
        fence: permit.fence.clone(),
        commit: permit.invocation.id.task.clone(),
        status,
        outcome: blob_digest(b"result"),
    }
}

#[test]
#[ignore = "run through tools/test-native-postgres.sh"]
fn declared_overlap_arbitrates_without_blocking_other_assets() {
    let dep = Deployment {
        namespace: "fixture".into(),
        incarnation: "inc".into(),
    };
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &dep).unwrap();
    let blocker = pid(&mut admin);
    let mut observer = client();
    let mut store = PostgresTasks::attach(client(), dep.clone()).unwrap();
    let whole = submit(&mut store, "whole", "orders", None);
    let slice = submit(&mut store, "slice", "orders", Some("today"));
    let other = submit(&mut store, "other", "customers", None);
    let successor = submit(&mut store, "successor", "orders", None);
    let worker = store.register_worker("worker").unwrap();
    let mut c1 = client();
    let mut c2 = client();
    let pids = [pid(&mut c1), pid(&mut c2)];
    let mut a = PostgresTasks::attach(c1, dep.clone()).unwrap();
    let mut b = PostgresTasks::attach(c2, dep).unwrap();
    admin
        .execute(
            "INSERT INTO flow_native_v1.write_anchor VALUES ('asset','orders')",
            &[],
        )
        .unwrap();
    let mut lock = admin.transaction().unwrap();
    lock.query_one(
        "SELECT 1 FROM flow_native_v1.write_anchor WHERE name = 'orders' FOR UPDATE",
        &[],
    )
    .unwrap();
    let gate = Barrier::new(2);
    let (left, right) = thread::scope(|scope| {
        let l = scope.spawn(|| {
            gate.wait();
            a.claim(&whole, &worker, 60_000).unwrap()
        });
        let r = scope.spawn(|| {
            gate.wait();
            b.claim(&slice, &worker, 60_000).unwrap()
        });
        let deadline = Instant::now() + Duration::from_secs(4);
        loop {
            let waiting: i64 = observer.query_one("SELECT count(*) FROM unnest($1::int[]) p(pid)
                WHERE cardinality(pg_blocking_pids(p.pid)) > 0 AND ($2 = ANY(pg_blocking_pids(p.pid)) OR pg_blocking_pids(p.pid) && $1)", &[&pids.as_slice(), &blocker]).unwrap().get(0);
            if waiting == 2 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "both claims must contend on the anchor"
            );
            thread::sleep(Duration::from_millis(10));
        }
        assert!(store.claim(&other, &worker, 60_000).unwrap().is_some());
        lock.commit().unwrap();
        (l.join().unwrap(), r.join().unwrap())
    });
    let winner = match (left, right) {
        (Some(w), None) | (None, Some(w)) => w,
        _ => panic!("expected one winner"),
    };
    assert!(store.claim(&successor, &worker, 60_000).unwrap().is_none());
    let result = completion(&winner, OutcomeStatus::Succeeded);
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_scope_fault() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
        IF NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation WHERE task = NEW.task AND released) THEN RAISE EXCEPTION 'release not staged'; END IF;
        RAISE EXCEPTION 'fixture rollback after release' USING ERRCODE = '23514'; END $$;
        CREATE CONSTRAINT TRIGGER fixture_scope_fault AFTER INSERT ON flow_native_v1.acceptance
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION flow_native_v1.fixture_scope_fault();").unwrap();
    let Err(Error::Database(error)) = store.complete(&result) else {
        panic!("expected deferred failure");
    };
    assert_eq!(
        error.code(),
        Some(&postgres::error::SqlState::CHECK_VIOLATION)
    );
    assert!(store.lookup(&result.commit).unwrap().is_none());
    assert!(store.pending_outcomes(10).unwrap().is_empty());
    assert!(store.claim(&successor, &worker, 60_000).unwrap().is_none());
    admin
        .batch_execute("DROP TRIGGER fixture_scope_fault ON flow_native_v1.acceptance")
        .unwrap();
    let receipt = store.complete(&result).unwrap();
    let next = store.claim(&successor, &worker, 60_000).unwrap().unwrap();
    assert_eq!(store.complete(&result).unwrap(), receipt);
    admin
        .execute(
            "UPDATE flow_native_v1.attempt SET deadline_ms = 0 WHERE id = $1",
            &[&next.fence.attempt],
        )
        .unwrap();
    assert_eq!(store.recover_expired(&successor).unwrap(), Recovery::Held);
    assert!(matches!(
        store.complete(&completion(&next, OutcomeStatus::Succeeded)),
        Err(Error::Rejected(Rejection::Stale))
    ));
    let loser = if winner.invocation.id == whole {
        slice
    } else {
        whole
    };
    assert!(store.claim(&loser, &worker, 60_000).unwrap().is_none());
}
