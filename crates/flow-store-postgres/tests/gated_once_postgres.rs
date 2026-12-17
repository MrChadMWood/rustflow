//! Run the seed on a fresh disposable database. Quiesce and isolate the
//! source, pg_dump it, and pg_restore into an empty quarantined database.
//! Point RUSTFLOW_TEST_POSTGRES at that target for the restore test.

use std::{sync::Barrier, thread, time::Duration};

use flow_model::{
    identity::blob_digest,
    native_dispatch_gate::{DispatchGateSealRecord, SealDispatchGate},
    native_hold::HoldReason,
    native_task::{
        Cancellation, Completion, Deployment, Fence, Invocation, InvocationId, LossPolicy,
        OutcomeStatus, Rejection, TaskCommands,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls, error::SqlState};

const NAMESPACE: &str = "gated-once-fixture";
const LEASE_MS: u32 = 60_000;
const COMPLETED: &str = "completed-gated-once";
const SEALED: &str = "sealed-gated-once";
const OVERLAP: &str = "queued-overlap";
const SIBLING: &str = "queued-sibling";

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
        incarnation: "gated-once-source".into(),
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

fn sealed_writes() -> WriteSet {
    writes(&[
        asset("invoices", Some("today")),
        WriteScope::Resource(key("export")),
    ])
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

fn completion(fence: &Fence, status: OutcomeStatus) -> Completion {
    Completion {
        fence: fence.clone(),
        commit: fence.invocation.run.clone(),
        status,
        outcome: blob_digest(b"outcome"),
    }
}

fn seal_request(store: &PostgresTasks, id: &InvocationId) -> SealDispatchGate {
    SealDispatchGate {
        authority: store.deployment().clone(),
        hold: store.inspect_hold(id).unwrap().unwrap(),
        actor: key("operator"),
        reason: key("never-authorized"),
    }
}

fn assert_resource_held(store: &mut PostgresTasks, worker: &str, run: &str) {
    // A resource-only contender cannot be blocked by an asset once guard.
    let contender = invocation(run);
    store
        .submit_scoped(&contender, &writes(&[WriteScope::Resource(key("export"))]))
        .unwrap();
    assert!(
        store
            .claim(&contender.id, worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
}

fn reserve_after_deferred_rollback(
    admin: &mut Client,
    store: &mut PostgresTasks,
    original: &Invocation,
    worker: &str,
) -> Fence {
    // Fail at COMMIT only if the gate, scope reservation, and both once
    // guards have actually been staged together. A prior error cannot pass.
    admin.batch_execute("CREATE FUNCTION flow_native_v1.fixture_gated_once_fault() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF (SELECT dispatch_gate FROM flow_native_v1.attempt WHERE id = NEW.id) IS DISTINCT FROM 'reserved'
                OR NOT EXISTS (SELECT 1 FROM flow_native_v1.write_reservation
                    WHERE (run, revision, task, epoch) = (NEW.run, NEW.revision, NEW.task, NEW.epoch) AND NOT released)
                OR (SELECT count(*) FROM flow_native_v1.once_guard WHERE attempt = NEW.id) <> 2 THEN
                RAISE EXCEPTION 'gate, reservation and guards were not all staged';
            END IF;
            RAISE EXCEPTION 'fixture rollback at commit' USING ERRCODE = '23514';
        END $$;
        CREATE CONSTRAINT TRIGGER fixture_gated_once_fault AFTER INSERT ON flow_native_v1.attempt
        DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
        EXECUTE FUNCTION flow_native_v1.fixture_gated_once_fault();").unwrap();
    let Err(Error::Database(error)) = store.reserve_gated_once(&original.id, worker, LEASE_MS)
    else {
        panic!("expected deferred commit failure");
    };
    assert_eq!(error.code(), Some(&SqlState::CHECK_VIOLATION));
    assert_eq!(
        error.as_db_error().unwrap().message(),
        "fixture rollback at commit"
    );

    let row = admin
        .query_one(
            "SELECT state, epoch,
            (SELECT count(*) FROM flow_native_v1.attempt WHERE run = $1),
            (SELECT count(*) FROM flow_native_v1.write_reservation WHERE run = $1),
            (SELECT count(*) FROM flow_native_v1.once_guard WHERE asset IN ('orders', 'customers'))
         FROM flow_native_v1.invocation WHERE run = $1",
            &[&original.id.run],
        )
        .unwrap();
    assert_eq!(row.get::<_, &str>(0), "ready");
    for column in 1..5 {
        assert_eq!(row.get::<_, i64>(column), 0);
    }
    admin
        .batch_execute(
            "DROP TRIGGER fixture_gated_once_fault ON flow_native_v1.attempt;
         DROP FUNCTION flow_native_v1.fixture_gated_once_fault();",
        )
        .unwrap();

    let mut peer = PostgresTasks::attach(client(), copied()).unwrap();
    let fence = peer
        .reserve_gated_once(&original.id, worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(fence.invocation, original.id);
    assert_eq!(fence.epoch, 1);
    fence
}

#[test]
#[ignore = "run only on a disposable PostgreSQL fixture"]
fn seed_gated_once_restore_source() {
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &copied()).unwrap();
    let mut store = PostgresTasks::attach(client(), copied()).unwrap();
    let worker = store.register_worker("writer").unwrap();
    let other = store.register_worker("other").unwrap();
    let original = invocation(COMPLETED);
    let declaration = writes(&[asset("orders", Some("today")), asset("customers", None)]);
    store.submit_gated_once(&original, &declaration).unwrap();
    store.submit_gated_once(&original, &declaration).unwrap();
    assert!(matches!(
        store.submit_once(&original, &declaration),
        Err(Error::Rejected(Rejection::Conflict))
    ));
    assert!(
        store
            .claim(&original.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .claim_once(&original.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );

    let fence = reserve_after_deferred_rollback(&mut admin, &mut store, &original, &worker);
    for status in [OutcomeStatus::Succeeded, OutcomeStatus::Failed] {
        assert!(matches!(
            store.complete(&completion(&fence, status)),
            Err(Error::Rejected(Rejection::Conflict))
        ));
        assert_eq!(store.lookup(COMPLETED).unwrap(), None);
    }
    let wrong = Fence {
        worker_incarnation: other,
        ..fence.clone()
    };
    assert!(matches!(
        store.authorize_gated_dispatch(&wrong),
        Err(Error::Rejected(Rejection::Stale))
    ));

    let mut peer = PostgresTasks::attach(client(), copied()).unwrap();
    let start = Barrier::new(2);
    thread::scope(|scope| {
        let rival = scope.spawn(|| {
            start.wait();
            peer.authorize_gated_dispatch(&fence).unwrap()
        });
        start.wait();
        assert_ne!(
            store.authorize_gated_dispatch(&fence).unwrap(),
            rival.join().unwrap()
        );
    });
    assert!(!peer.authorize_gated_dispatch(&fence).unwrap());
    let outcome = completion(&fence, OutcomeStatus::Succeeded);
    assert_eq!(peer.complete(&outcome).unwrap().completion, outcome);
    assert_eq!(store.inspect_hold(&original.id).unwrap(), None);

    // Authorization winning before cancellation rules out non-start evidence.
    // The otherwise identical cancellation on a reserved attempt can be sealed.
    for (run, authorized) in [("authorized-before-cancel", true), (SEALED, false)] {
        let task = invocation(run);
        let scopes = if authorized {
            writes(&[asset("payments", None)])
        } else {
            sealed_writes()
        };
        store.submit_gated_once(&task, &scopes).unwrap();
        let fence = store
            .reserve_gated_once(&task.id, &worker, LEASE_MS)
            .unwrap()
            .unwrap();
        if authorized {
            assert!(store.authorize_gated_dispatch(&fence).unwrap());
        }
        assert_eq!(
            store.cancel(&task.id).unwrap(),
            Cancellation::HeldForRecovery
        );
        let request = seal_request(&store, &task.id);
        use flow_model::native_dispatch_gate::DispatchGateSealing;
        assert!(
            DispatchGateSealing::inspect_hold_for_seal(&store, &task.id)
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            DispatchGateSealing::seal_dispatch_without_authorization(&mut store, &request),
            Ok(flow_model::native_dispatch_gate::SealDecision::Refused(
                flow_model::native_dispatch_gate::SealRefusal::NotSealable
            ))
        ));
        assert_eq!(request.hold.summary.attempt, fence.attempt);
        assert_eq!(request.hold.summary.epoch, fence.epoch);
        assert_eq!(
            request.hold.summary.reason,
            HoldReason::CancelledAfterAdmission
        );
        assert_eq!(request.hold.writes, scopes);
        if authorized {
            assert!(matches!(
                store.seal_dispatch_without_authorization(&request),
                Err(Error::Rejected(Rejection::Conflict))
            ));
            assert_eq!(store.lookup_dispatch_gate_seal(&task.id).unwrap(), None);
        } else {
            let mut wrong = seal_request(&store, &task.id);
            wrong.hold.summary.generation += 1;
            assert!(matches!(
                store.seal_dispatch_without_authorization(&wrong),
                Err(Error::Rejected(Rejection::Stale))
            ));
            assert_eq!(store.lookup_dispatch_gate_seal(&task.id).unwrap(), None);
            assert!(store.seal_dispatch_without_authorization(&request).unwrap());
            assert!(!peer.seal_dispatch_without_authorization(&request).unwrap());
            assert_eq!(
                peer.lookup_dispatch_gate_seal(&task.id).unwrap(),
                Some(DispatchGateSealRecord {
                    authority: request.authority,
                    original: request.hold.clone(),
                    actor: request.actor,
                    reason: request.reason,
                })
            );
        }
        assert!(matches!(
            peer.authorize_gated_dispatch(&fence),
            Err(Error::Rejected(Rejection::Stale))
        ));
        assert!(
            store
                .reserve_gated_once(&task.id, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert_eq!(store.inspect_hold(&task.id).unwrap(), Some(request.hold));
    }
    assert_resource_held(&mut store, &worker, "resource-probe-before-restore");

    store
        .submit_gated_once(&invocation(OVERLAP), &writes(&[asset("orders", None)]))
        .unwrap();
    store
        .submit_gated_once(
            &invocation(SIBLING),
            &writes(&[asset("orders", Some("tomorrow"))]),
        )
        .unwrap();
}

#[test]
#[ignore = "run only via the disposable pg_dump/pg_restore fixture"]
fn restore_retains_gated_once_admission_and_seal() {
    let mut admin = client();
    let previous = copied();
    PostgresTasks::stage_restore(&mut admin, &previous).unwrap();
    PostgresTasks::validate_restore(&mut admin, &previous).unwrap();
    let mut inactive = PostgresTasks::attach(client(), previous.clone()).unwrap();
    let receipt = inactive.lookup(COMPLETED).unwrap().unwrap();
    let old_fence = &receipt.completion.fence;
    assert_eq!(old_fence.deployment, previous);
    assert_eq!(receipt.completion.status, OutcomeStatus::Succeeded);
    assert_eq!(inactive.inspect_hold(&old_fence.invocation).unwrap(), None);
    let sealed = invocation(SEALED);
    let seal = inactive
        .lookup_dispatch_gate_seal(&sealed.id)
        .unwrap()
        .unwrap();
    assert_eq!(seal.authority, previous);
    assert_eq!(seal.actor, key("operator"));
    assert_eq!(seal.reason, key("never-authorized"));
    assert_eq!(seal.original.writes, sealed_writes());
    assert_eq!(
        seal.original.summary.reason,
        HoldReason::CancelledAfterAdmission
    );
    assert_eq!(
        inactive.inspect_hold(&sealed.id).unwrap(),
        Some(seal.original.clone())
    );
    let sibling = invocation(SIBLING);
    assert!(matches!(
        inactive.reserve_gated_once(&sibling.id, &old_fence.worker_incarnation, LEASE_MS),
        Err(Error::Rejected(Rejection::Inactive))
    ));

    let fresh = Deployment {
        incarnation: admin
            .query_one("SELECT pg_catalog.gen_random_uuid()::text", &[])
            .unwrap()
            .get(0),
        ..previous.clone()
    };
    PostgresTasks::activate_restore(&mut admin, &previous, &fresh).unwrap();
    let mut store = PostgresTasks::attach(client(), fresh.clone()).unwrap();
    let worker = store.register_worker("restored-writer").unwrap();
    assert!(matches!(
        store.authorize_gated_dispatch(old_fence),
        Err(Error::Rejected(Rejection::Stale))
    ));
    // The completed task has no hold, so these refusals must come from the
    // retained slice guard, not live exclusion or the old worker identity.
    assert!(
        store
            .reserve_gated_once(&invocation(OVERLAP).id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    let ordinary = invocation("ordinary-whole-after-restore");
    store
        .submit_scoped(&ordinary, &writes(&[asset("orders", None)]))
        .unwrap();
    assert!(
        store
            .claim(&ordinary.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert_resource_held(&mut store, &worker, "resource-probe-after-restore");
    assert_eq!(
        store.inspect_hold(&sealed.id).unwrap(),
        Some(seal.original.clone())
    );
    assert_eq!(
        store.lookup_dispatch_gate_seal(&sealed.id).unwrap(),
        Some(seal)
    );

    let fence = store
        .reserve_gated_once(&sibling.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(fence.deployment, fresh);
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
    store
        .complete(&completion(&fence, OutcomeStatus::Succeeded))
        .unwrap();
    assert_eq!(store.lookup(COMPLETED).unwrap(), Some(receipt));
}
