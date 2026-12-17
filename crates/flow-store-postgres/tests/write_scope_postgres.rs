use std::{
    sync::Barrier,
    thread,
    time::{Duration, Instant},
};

use flow_core::worker_policy::{DefinitionRevision, Ineligible, WorkerFacts};
use flow_model::{
    identity::blob_digest,
    native_task::{
        Admission, Completion, Deployment, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        Recovery, Rejection, TaskCommands,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store_postgres::{Error, PlacementDenial, PolicySnapshot, PostgresTasks, TaskPlacement};
use postgres::{Client, Config, NoTls};

fn client() -> Client {
    client_for(None)
}

fn client_for(database: Option<&str>) -> Client {
    let mut config = std::env::var("RUSTFLOW_TEST_POSTGRES")
        .unwrap()
        .parse::<Config>()
        .unwrap();
    if let Some(database) = database {
        config.dbname(database);
    }
    config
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

const S24_NAMESPACE: &str = "workspace:r128:00000000000000000000000000000024";
const WAREHOUSE: &str = "s24_warehouse";
const CAPABILITY: &str = "postgres:write";

fn ordinary_invocation(task: &str, run: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "v1".into(),
            task: task.into(),
        },
        definition: blob_digest(task.as_bytes()),
        inputs: blob_digest(b"fixture inputs"),
        output_contract: blob_digest(b"inline return; no assets"),
        loss_policy: LossPolicy::Hold,
    }
}

fn resource(name: &str) -> WriteSet {
    WriteSet::new(key(S24_NAMESPACE), &[WriteScope::Resource(key(name))]).unwrap()
}

fn placement(inv: &Invocation) -> TaskPlacement {
    TaskPlacement {
        runtime: None,
        task: inv.id.task.clone(),
        capabilities: [CAPABILITY.into()].into(),
    }
}

fn inline(value: ReturnValue) -> ResultBundle {
    ResultBundle::new(
        S24_NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(value),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap()
}

fn inline_completion(permit: &Admission, bundle: &ResultBundle) -> Completion {
    Completion {
        outcome: bundle.outcome_digest(),
        ..completion(permit, OutcomeStatus::Succeeded)
    }
}

#[test]
#[ignore = "fresh disposable PostgreSQL server and database required; see docs/development/scopes/store.md"]
fn ordinary_compaction_and_ingestion_share_resource_admission() {
    let deployment = Deployment {
        namespace: S24_NAMESPACE.into(),
        incarnation: "ordinary-s24-test".into(),
    };
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &deployment).unwrap();
    admin
        .batch_execute("CREATE DATABASE s24_warehouse")
        .unwrap();
    let mut compact_db = client_for(Some(WAREHOUSE));
    let mut ingest_db = client_for(Some(WAREHOUSE));
    compact_db
        .batch_execute(
            "CREATE TABLE events (id bigint PRIMARY KEY);
             INSERT INTO events VALUES (1), (99);
             DELETE FROM events WHERE id = 99",
        )
        .unwrap();

    let mut a = client();
    let mut b = client();
    let maintainer_pid = pid(&mut a);
    assert_ne!(maintainer_pid, pid(&mut b));
    let mut maintainer = PostgresTasks::attach(a, deployment.clone()).unwrap();
    let mut loader = PostgresTasks::attach(b, deployment.clone()).unwrap();
    let maintenance_worker = maintainer.register_worker("maintainer").unwrap();
    let ingestion_worker = loader.register_worker("loader").unwrap();
    let denied_worker = loader.register_worker("no-capability").unwrap();
    let compact = ordinary_invocation("compact", "maintenance");
    let ingest = ordinary_invocation("ingest", "ingestion");
    let unrelated = ordinary_invocation("unrelated", "other");
    let tasks = [&compact, &ingest, &unrelated];
    let mut policy = PolicySnapshot {
        tasks: tasks.map(|inv| inv.id.task.clone()).into(),
        ..PolicySnapshot::default()
    };
    for (incarnation, slot, qualified) in [
        (&maintenance_worker, "maintainer", true),
        (&ingestion_worker, "loader", true),
        (&denied_worker, "no-capability", false),
    ] {
        policy.workers.insert(
            incarnation.clone(),
            WorkerFacts {
                slot: slot.into(),
                supported: tasks
                    .map(|inv| DefinitionRevision {
                        task: inv.id.task.clone(),
                        revision: inv.definition.clone(),
                    })
                    .into(),
                capabilities: if qualified {
                    [CAPABILITY.into()].into()
                } else {
                    Default::default()
                },
                ..WorkerFacts::default()
            },
        );
    }
    maintainer.activate_placement(None, &policy).unwrap();

    let writes = resource("warehouse");
    let other = resource("other");
    maintainer
        .submit_scoped_placed(&compact, &writes, &placement(&compact))
        .unwrap();
    loader
        .submit_scoped_placed(&ingest, &writes, &placement(&ingest))
        .unwrap();
    loader
        .submit_scoped_placed(&unrelated, &other, &placement(&unrelated))
        .unwrap();
    assert!(matches!(
        loader.claim(&ingest.id, &denied_worker, 60_000),
        Err(Error::PlacementDenied(PlacementDenial::Incompatible(reasons)))
        if reasons == [Ineligible::MissingCapability(CAPABILITY.into())]
    ));
    let (epoch, attempts, reservations): (i64, i64, i64) = {
        let row = admin
            .query_one(
                "SELECT epoch,
                    (SELECT count(*) FROM flow_native_v1.attempt a
                     WHERE (a.run, a.revision, a.task) = (i.run, i.revision, i.task)),
                    (SELECT count(*) FROM flow_native_v1.write_reservation r
                     WHERE (r.run, r.revision, r.task) = (i.run, i.revision, i.task))
                 FROM flow_native_v1.invocation i WHERE (run, revision, task) = ($1, $2, $3)",
                &[&ingest.id.run, &ingest.id.revision, &ingest.id.task],
            )
            .unwrap();
        (row.get(0), row.get(1), row.get(2))
    };
    assert_eq!((epoch, attempts, reservations), (0, 0, 0));

    let maintenance = maintainer
        .claim(&compact.id, &maintenance_worker, 60_000)
        .unwrap()
        .unwrap();
    assert!(matches!(
        loader.submit_scoped_placed(&ingest, &other, &placement(&ingest)),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let mut changed_placement = placement(&ingest);
    changed_placement.capabilities.clear();
    assert!(matches!(
        loader.submit_scoped_placed(&ingest, &writes, &changed_placement),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    loader
        .submit_scoped_placed(&ingest, &writes, &placement(&ingest))
        .unwrap();
    assert!(
        loader
            .claim(&ingest.id, &ingestion_worker, 60_000)
            .unwrap()
            .is_none()
    );

    // An unrelated scoped task can claim and accept while the warehouse is reserved.
    let other_claim = loader
        .claim(&unrelated.id, &ingestion_worker, 60_000)
        .unwrap()
        .unwrap();
    let other_bundle = inline(ReturnValue::Bool(false));
    loader
        .complete_bundle(
            &inline_completion(&other_claim, &other_bundle),
            &other_bundle,
        )
        .unwrap();

    // Ordinary task body on a separate warehouse session, outside native control.
    assert!(
        admin
            .query_one(
                "SELECT xact_start IS NULL FROM pg_stat_activity WHERE pid = $1",
                &[&maintainer_pid],
            )
            .unwrap()
            .get::<_, bool>(0)
    );
    compact_db.batch_execute("VACUUM (FULL) events").unwrap();
    assert!(
        loader
            .claim(&ingest.id, &ingestion_worker, 60_000)
            .unwrap()
            .is_none()
    );

    let compact_bundle = inline(ReturnValue::Null);
    let compact_request = inline_completion(&maintenance, &compact_bundle);
    let compact_receipt = maintainer
        .complete_bundle(&compact_request, &compact_bundle)
        .unwrap();
    assert_eq!(compact_receipt.completion, compact_request);
    let ingestion = loader
        .claim(&ingest.id, &ingestion_worker, 60_000)
        .unwrap()
        .unwrap();
    assert_eq!(ingestion.fence.epoch, 1);
    assert_ne!(
        maintenance.fence.worker_incarnation,
        ingestion.fence.worker_incarnation
    );

    // Reattach through a fresh control session while ingestion owns the resource.
    drop(maintainer);
    let mut reopened = PostgresTasks::attach(client(), deployment).unwrap();
    assert_eq!(
        reopened
            .complete_bundle(&compact_request, &compact_bundle)
            .unwrap(),
        compact_receipt
    );
    let changed = inline(ReturnValue::Bool(false));
    assert!(matches!(
        reopened.complete_bundle(&inline_completion(&maintenance, &changed), &changed),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    let mut new_commit = compact_request.clone();
    new_commit.commit = "compact-again".into();
    assert!(matches!(
        reopened.complete_bundle(&new_commit, &compact_bundle),
        Err(Error::Rejected(Rejection::Stale))
    ));
    assert!(
        reopened
            .claim(&compact.id, &maintenance_worker, 60_000)
            .unwrap()
            .is_none()
    );
    assert!(reopened.lookup(&new_commit.commit).unwrap().is_none());
    assert_eq!(
        reopened.lookup(&compact_request.commit).unwrap(),
        Some(compact_receipt)
    );
    assert_eq!(
        reopened.lookup_bundle(&compact_request.commit).unwrap(),
        Some(compact_bundle)
    );
    assert!(
        reopened
            .materializations(&compact_request.commit)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        reopened.pending_outcomes(10).unwrap(),
        ["compact", "unrelated"]
    );

    let inserted = ingest_db
        .execute("INSERT INTO events VALUES (2)", &[])
        .unwrap();
    assert_eq!(inserted, 1);
    let ingest_bundle = inline(ReturnValue::Integer(i64::try_from(inserted).unwrap()));
    let ingest_request = inline_completion(&ingestion, &ingest_bundle);
    let ingest_receipt = loader
        .complete_bundle(&ingest_request, &ingest_bundle)
        .unwrap();
    assert_eq!(
        reopened.lookup(&ingest_request.commit).unwrap(),
        Some(ingest_receipt)
    );
    assert_eq!(
        reopened.pending_outcomes(10).unwrap(),
        ["compact", "ingest", "unrelated"]
    );
    let events: Vec<i64> = ingest_db
        .query("SELECT id FROM events ORDER BY id", &[])
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(events, [1, 2]);
}
