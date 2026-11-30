//! Run the seed on a fresh disposable database, then quiesce and isolate it.
//! Dump and restore into a separate quarantined database, and run the restore
//! test with RUSTFLOW_TEST_POSTGRES pointing at that copy.

use std::{sync::Barrier, thread, time::Duration};

use flow_model::{
    identity::blob_digest,
    native_dispatch_gate::SealDispatchGate,
    native_hold::{HeldResolutionAction, HeldResolutionRequest, HoldReason, StoppedAndAssessed},
    native_repeat::RepeatRisk,
    native_task::{
        Cancellation, Deployment, Invocation, InvocationId, LossPolicy, Rejection, TaskCommands,
    },
    once_recovery::{OnceRecoveryAction, OnceRecoveryRequest},
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls, error::SqlState};

const NAMESPACE: &str = "once-recovery-fixture";
const LEASE_MS: u32 = 60_000;
const SEALED: &str = "sealed";
const AUTHORIZED: &str = "authorized";
const RELEASED: &str = "released-after-audit";
const RELEASED_WITHOUT_AUDIT: &str = "released-without-audit";
const ABANDONED: &str = "abandoned-without-audit";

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

fn source() -> Deployment {
    Deployment {
        namespace: NAMESPACE.into(),
        incarnation: "once-recovery-source".into(),
    }
}

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

fn asset(name: &str, partition: &str) -> WriteScope {
    WriteScope::Asset {
        asset: key(name),
        partition: Some(key(partition)),
    }
}

fn resource(name: &str) -> WriteScope {
    WriteScope::Resource(key(name))
}

fn writes(scopes: &[WriteScope]) -> WriteSet {
    WriteSet::new(key(NAMESPACE), scopes).unwrap()
}

fn declaration(name: &str) -> WriteSet {
    writes(&[
        asset(name, "today"),
        asset(name, "tomorrow"),
        resource(name),
    ])
}

fn invocation(run: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: "writer".into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"ordinary-outcome"),
        loss_policy: LossPolicy::Hold,
    }
}

fn replacement(run: &str) -> Invocation {
    invocation(&format!("{run}-replacement"))
}

fn repeat() -> OnceRecoveryAction {
    OnceRecoveryAction::DeliberateRepeat {
        risk: RepeatRisk::AcceptPossibleOverlapAndDuplicateEffects,
    }
}

#[derive(Clone, Copy)]
enum Route {
    Sealed,
    Authorized,
    Ungated,
}

fn assert_rejected_without_audit(store: &mut PostgresTasks, request: &OnceRecoveryRequest) {
    let result = store.record_once_recovery(request);
    assert!(matches!(result, Err(Error::Rejected(_))), "{result:?}");
    assert_eq!(
        store
            .lookup_once_recovery(&request.original.summary.invocation)
            .unwrap(),
        None
    );
}

fn prepare(
    store: &mut PostgresTasks,
    worker: &str,
    name: &str,
    route: Route,
) -> OnceRecoveryRequest {
    let original = invocation(name);
    let scopes = declaration(name);
    let fence = match route {
        Route::Ungated => {
            store.submit_once(&original, &scopes).unwrap();
            store
                .claim_once(&original.id, worker, LEASE_MS)
                .unwrap()
                .unwrap()
                .fence
        }
        Route::Sealed | Route::Authorized => {
            store.submit_gated_once(&original, &scopes).unwrap();
            let fence = store
                .reserve_gated_once(&original.id, worker, LEASE_MS)
                .unwrap()
                .unwrap();
            if matches!(route, Route::Authorized) {
                assert!(store.authorize_gated_dispatch(&fence).unwrap());
            }
            fence
        }
    };
    assert_eq!(
        store.cancel(&original.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let hold = store.inspect_hold(&original.id).unwrap().unwrap();
    assert_eq!(hold.summary.attempt, fence.attempt);
    assert_eq!(hold.summary.epoch, fence.epoch);
    assert_eq!(hold.summary.reason, HoldReason::CancelledAfterAdmission);
    assert_eq!(hold.writes, scopes);
    let replacement = replacement(name);
    store.submit_gated_once(&replacement, &scopes).unwrap();

    let mut request = OnceRecoveryRequest {
        authority: source(),
        original: hold,
        replacement: replacement.id,
        actor: key("recovery-operator"),
        reason: key("fixture-recovery"),
        action: repeat(),
    };
    if matches!(route, Route::Sealed) {
        // A reserved but unauthorized attempt is not evidence of dispatch.
        assert_rejected_without_audit(store, &request);
        assert!(
            store
                .seal_dispatch_without_authorization(&SealDispatchGate {
                    authority: request.authority.clone(),
                    hold: request.original.clone(),
                    actor: key("seal-operator"),
                    reason: key("never-authorized"),
                })
                .unwrap()
        );
        let seal = store
            .lookup_dispatch_gate_seal(&original.id)
            .unwrap()
            .unwrap();
        let mut forged = seal.clone();
        forged.actor = key("different-seal-operator");
        request.action = OnceRecoveryAction::NonStart {
            seal: Box::new(forged),
        };
        assert_rejected_without_audit(store, &request);
        request.action = OnceRecoveryAction::NonStart {
            seal: Box::new(seal),
        };
    }
    request
}

fn assert_bad_replacements(store: &mut PostgresTasks, request: &OnceRecoveryRequest) {
    let name = &request.original.summary.invocation.run;
    let mut changed = invocation(&format!("{name}-changed-pins"));
    changed.inputs = blob_digest(b"different-inputs");
    store
        .submit_gated_once(&changed, &request.original.writes)
        .unwrap();
    let partial = invocation(&format!("{name}-partial-writes"));
    store
        .submit_gated_once(
            &partial,
            &writes(&[asset(name, "today"), asset(name, "tomorrow")]),
        )
        .unwrap();
    let ungated = invocation(&format!("{name}-ungated"));
    store
        .submit_once(&ungated, &request.original.writes)
        .unwrap();
    let cancelled = invocation(&format!("{name}-cancelled"));
    store
        .submit_gated_once(&cancelled, &request.original.writes)
        .unwrap();
    assert_eq!(
        store.cancel(&cancelled.id).unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    for replacement in [changed.id, partial.id, ungated.id, cancelled.id] {
        assert_rejected_without_audit(
            store,
            &OnceRecoveryRequest {
                replacement,
                ..request.clone()
            },
        );
    }
}

fn assert_unchanged_guards(admin: &mut Client, request: &OnceRecoveryRequest) {
    let rows = admin
        .query(
            "SELECT slice, attempt FROM flow_native_v1.once_guard WHERE asset = $1 ORDER BY slice",
            &[&request.original.summary.invocation.run],
        )
        .unwrap();
    let guards: Vec<(&str, &str)> = rows.iter().map(|row| (row.get(0), row.get(1))).collect();
    let attempt = request.original.summary.attempt.as_str();
    assert_eq!(guards, [("today", attempt), ("tomorrow", attempt)]);
}

fn assert_deferred_rollback(
    admin: &mut Client,
    store: &mut PostgresTasks,
    request: &OnceRecoveryRequest,
) {
    // A constraint trigger cannot fire until the audit insert reaches COMMIT.
    admin.batch_execute(
        "CREATE FUNCTION flow_native_v1.fixture_once_recovery_fault() RETURNS trigger
         LANGUAGE plpgsql AS $$ BEGIN
             RAISE EXCEPTION 'fixture once recovery commit failure' USING ERRCODE = '23514';
         END $$;
         CREATE CONSTRAINT TRIGGER fixture_once_recovery_fault AFTER INSERT ON flow_native_v1.once_recovery
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
         EXECUTE FUNCTION flow_native_v1.fixture_once_recovery_fault();",
    ).unwrap();
    let Err(Error::Database(error)) = store.record_once_recovery(request) else {
        panic!("expected deferred audit failure");
    };
    assert_eq!(error.code(), Some(&SqlState::CHECK_VIOLATION));
    assert_eq!(
        error.as_db_error().unwrap().message(),
        "fixture once recovery commit failure"
    );
    let peer = PostgresTasks::attach(client(), source()).unwrap();
    let original = &request.original.summary.invocation;
    assert_eq!(peer.lookup_once_recovery(original).unwrap(), None);
    assert_eq!(
        peer.inspect_hold(original).unwrap(),
        Some(request.original.clone())
    );
    assert_unchanged_guards(admin, request);
    admin
        .batch_execute(
            "DROP TRIGGER fixture_once_recovery_fault ON flow_native_v1.once_recovery;
         DROP FUNCTION flow_native_v1.fixture_once_recovery_fault();",
        )
        .unwrap();
}

fn race_exact_recording(store: &mut PostgresTasks, request: &OnceRecoveryRequest) {
    let original = &request.original.summary.invocation;
    let alternate = invocation(&format!("{}-other-exact", original.run));
    store
        .submit_gated_once(&alternate, &request.original.writes)
        .unwrap();

    let mut peer = PostgresTasks::attach(client(), source()).unwrap();
    let start = Barrier::new(2);
    thread::scope(|scope| {
        let rival = scope.spawn(|| {
            start.wait();
            peer.record_once_recovery(request).unwrap()
        });
        start.wait();
        assert_ne!(
            store.record_once_recovery(request).unwrap(),
            rival.join().unwrap(),
            "{original:?}"
        );
    });
    assert_eq!(
        peer.lookup_once_recovery(original).unwrap().as_ref(),
        Some(request)
    );
    assert_eq!(
        peer.lookup_once_recovery(&request.replacement).unwrap(),
        None
    );
    for conflict in [
        OnceRecoveryRequest {
            actor: key("other-operator"),
            ..request.clone()
        },
        OnceRecoveryRequest {
            reason: key("other-reason"),
            ..request.clone()
        },
        OnceRecoveryRequest {
            replacement: alternate.id,
            ..request.clone()
        },
    ] {
        assert!(matches!(
            peer.record_once_recovery(&conflict),
            Err(Error::Rejected(Rejection::Conflict))
        ));
    }
    assert!(!peer.record_once_recovery(request).unwrap());
    assert_eq!(
        peer.lookup_once_recovery(original).unwrap().as_ref(),
        Some(request)
    );
}

fn release(store: &mut PostgresTasks, request: &OnceRecoveryRequest) {
    // Nothing in the fixture runs user work. Stand in for the trusted adapter.
    let assessment = StoppedAndAssessed {
        deployment: request.authority.clone(),
        hold: request.original.clone(),
        actor: key("release-operator"),
        reason: key("fixture-assessed"),
        evidence: blob_digest(b"fixture assessment"),
    };
    store
        .release_stopped_and_assessed(&assessment, |given| given == &assessment)
        .unwrap();
    assert_eq!(
        store
            .inspect_hold(&assessment.hold.summary.invocation)
            .unwrap(),
        None
    );
}

#[test]
#[ignore = "run only on a disposable PostgreSQL fixture"]
fn seed_once_recovery_restore_source() {
    let mut admin = client();
    PostgresTasks::initialize(&mut admin, &source()).unwrap();
    let mut store = PostgresTasks::attach(client(), source()).unwrap();
    let worker = store.register_worker("writer").unwrap();

    for (name, route) in [
        (SEALED, Route::Sealed),
        (AUTHORIZED, Route::Authorized),
        (RELEASED, Route::Ungated),
    ] {
        let request = prepare(&mut store, &worker, name, route);
        let original = &request.original.summary.invocation;
        let mut stale = request.clone();
        stale.original.summary.generation += 1;
        assert_rejected_without_audit(&mut store, &stale);
        assert_bad_replacements(&mut store, &request);
        if name == SEALED {
            assert_deferred_rollback(&mut admin, &mut store, &request);
        }
        race_exact_recording(&mut store, &request);
        assert_eq!(
            store.inspect_hold(original).unwrap(),
            Some(request.original.clone())
        );
        assert_unchanged_guards(&mut admin, &request);
        assert!(
            store
                .claim(&request.replacement, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .claim_once(&request.replacement, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert!(
            store
                .reserve_gated_once(&request.replacement, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );

        // This probe is independent of asset guards; it detects live exclusion.
        let probe = invocation(&format!("{name}-resource-probe"));
        store
            .submit_scoped(&probe, &writes(&[resource(name)]))
            .unwrap();
        assert!(store.claim(&probe.id, &worker, LEASE_MS).unwrap().is_none());
        if name == RELEASED {
            release(&mut store, &request);
            assert_eq!(
                store.lookup_once_recovery(original).unwrap(),
                Some(request.clone())
            );
            assert!(!store.record_once_recovery(&request).unwrap());
            // Check the asset guards after release, before reserving the resource again.
            for slice in ["today", "tomorrow"] {
                let probe = invocation(&format!("{name}-{slice}-asset-probe"));
                store
                    .submit_scoped(&probe, &writes(&[asset(name, slice)]))
                    .unwrap();
                assert!(store.claim(&probe.id, &worker, LEASE_MS).unwrap().is_none());
            }
            assert!(
                store
                    .reserve_gated_once(&request.replacement, &worker, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            assert!(store.claim(&probe.id, &worker, LEASE_MS).unwrap().is_some());
        }
        if name != AUTHORIZED {
            assert_eq!(
                store.cancel(&request.replacement).unwrap(),
                Cancellation::CancelledBeforeDispatch
            );
            assert!(!store.record_once_recovery(&request).unwrap());
        }
    }

    let request = prepare(&mut store, &worker, RELEASED_WITHOUT_AUDIT, Route::Ungated);
    release(&mut store, &request);
    assert_rejected_without_audit(&mut store, &request);

    let request = prepare(&mut store, &worker, ABANDONED, Route::Sealed);
    store
        .record_held_resolution(&HeldResolutionRequest {
            authority: request.authority.clone(),
            hold: request.original.clone(),
            action: HeldResolutionAction::Abandon,
            actor: key("abandon-operator"),
            reason: key("do-not-replace"),
        })
        .unwrap();
    assert_rejected_without_audit(&mut store, &request);
    assert_eq!(
        store
            .inspect_hold(&request.original.summary.invocation)
            .unwrap(),
        Some(request.original)
    );
}

#[test]
#[ignore = "run only via the disposable pg_dump/pg_restore fixture"]
fn restore_retains_once_recovery_audits() {
    let mut admin = client();
    let copied = source();
    PostgresTasks::stage_restore(&mut admin, &copied).unwrap();
    PostgresTasks::validate_restore(&mut admin, &copied).unwrap();
    let mut inactive = PostgresTasks::attach(client(), copied.clone()).unwrap();
    let mut retained = Vec::new();
    for name in [SEALED, AUTHORIZED, RELEASED] {
        let original = invocation(name).id;
        let live = inactive.inspect_hold(&original).unwrap();
        let hold = if name == RELEASED {
            assert_eq!(live, None);
            inactive
                .lookup_hold_release(&original)
                .unwrap()
                .unwrap()
                .hold
        } else {
            live.unwrap()
        };
        assert_eq!(hold.summary.invocation, original);
        assert_eq!(hold.summary.reason, HoldReason::CancelledAfterAdmission);
        assert_eq!(hold.writes, declaration(name));
        let action = if name == SEALED {
            let seal = inactive
                .lookup_dispatch_gate_seal(&original)
                .unwrap()
                .unwrap();
            assert_eq!(seal.authority, copied);
            assert_eq!(seal.original, hold);
            assert_eq!(seal.actor, key("seal-operator"));
            assert_eq!(seal.reason, key("never-authorized"));
            OnceRecoveryAction::NonStart {
                seal: Box::new(seal),
            }
        } else {
            repeat()
        };
        let expected = OnceRecoveryRequest {
            authority: copied.clone(),
            original: hold,
            replacement: replacement(name).id,
            actor: key("recovery-operator"),
            reason: key("fixture-recovery"),
            action,
        };
        assert_eq!(
            inactive.lookup_once_recovery(&original).unwrap(),
            Some(expected.clone())
        );
        assert!(matches!(
            inactive.record_once_recovery(&expected),
            Err(Error::Rejected(Rejection::Inactive))
        ));
        retained.push(expected);
    }
    for name in [RELEASED_WITHOUT_AUDIT, ABANDONED] {
        assert_eq!(
            inactive.lookup_once_recovery(&invocation(name).id).unwrap(),
            None
        );
    }

    let fresh = Deployment {
        incarnation: admin
            .query_one("SELECT pg_catalog.gen_random_uuid()::text", &[])
            .unwrap()
            .get(0),
        ..copied.clone()
    };
    PostgresTasks::activate_restore(&mut admin, &copied, &fresh).unwrap();
    let mut store = PostgresTasks::attach(client(), fresh).unwrap();
    for expected in retained {
        assert_eq!(
            store
                .lookup_once_recovery(&expected.original.summary.invocation)
                .unwrap(),
            Some(expected.clone())
        );
        assert!(matches!(
            store.record_once_recovery(&expected),
            Err(Error::Rejected(Rejection::Stale))
        ));
        assert_unchanged_guards(&mut admin, &expected);
    }
    let worker = store.register_worker("restored-writer").unwrap();
    assert!(
        store
            .reserve_gated_once(&replacement(AUTHORIZED).id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
}
