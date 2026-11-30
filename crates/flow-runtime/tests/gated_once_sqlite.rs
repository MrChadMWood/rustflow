//! Gated write-once reservation and recovery on the native SQLite store.
#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_dispatch_gate::{DispatchGateSealRecord, SealDispatchGate},
    native_hold::HoldReason,
    native_task::{
        Cancellation, Completion, Fence, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        Rejection, TaskCommands,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store::native_task::{CommandError, SqliteTaskStore};
use std::{fs, os::unix::fs::DirBuilderExt, path::PathBuf, sync::Barrier};

const SPACE: &str = "gated-once-fixture";
const LEASE_MS: u32 = 60_000;

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let preferred = PathBuf::from("/tmp/opencode");
        let parent = if preferred.is_dir() {
            preferred
        } else {
            std::env::temp_dir()
        };
        for nonce in 0.. {
            let dir = parent.join(format!(
                "rustflow-gated-once-{}-{nonce}",
                std::process::id()
            ));
            match fs::DirBuilder::new().mode(0o700).create(&dir) {
                Ok(()) => return Self(dir),
                Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => (),
                Err(err) => panic!("create gated-once fixture: {err}"),
            }
        }
        unreachable!()
    }

    fn store(&self) -> SqliteTaskStore {
        SqliteTaskStore::initialize(&self.0.join("source.sqlite"), SPACE).unwrap()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

fn orders(partition: Option<&str>) -> WriteScope {
    WriteScope::Asset {
        asset: key("orders"),
        partition: partition.map(key),
    }
}

fn writes(scopes: &[WriteScope]) -> WriteSet {
    WriteSet::new(key(SPACE), scopes).unwrap()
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
        output_contract: blob_digest(b"ordinary-outcome"),
        loss_policy: LossPolicy::Hold,
    }
}

fn completion(fence: &Fence, status: OutcomeStatus) -> Completion {
    Completion {
        fence: fence.clone(),
        commit: fence.invocation.run.clone(),
        status,
        outcome: blob_digest(b"fixture-outcome"),
    }
}

fn seal_request(store: &SqliteTaskStore, id: &InvocationId) -> SealDispatchGate {
    SealDispatchGate {
        authority: store.deployment().clone(),
        hold: store.inspect_hold(id).unwrap().unwrap(),
        actor: key("operator"),
        reason: key("never-authorized"),
    }
}

#[test]
fn gated_once_route_refuses_completion_until_one_exact_grant() {
    for status in [OutcomeStatus::Succeeded, OutcomeStatus::Failed] {
        let scratch = Scratch::new();
        let mut store = scratch.store();
        let worker = store.register_worker("writer").unwrap();
        let other_worker = store.register_worker("other").unwrap();
        let task = invocation("gated");
        let scopes = writes(&[orders(Some("today"))]);
        store.submit_gated_once(&task, &scopes).unwrap();
        store.submit_gated_once(&task, &scopes).unwrap();
        assert!(matches!(
            store.submit_once(&task, &scopes),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(store.claim(&task.id, &worker, LEASE_MS).unwrap().is_none());
        assert!(
            store
                .claim_once(&task.id, &worker, LEASE_MS)
                .unwrap()
                .is_none()
        );

        let fence = store
            .reserve_gated_once(&task.id, &worker, LEASE_MS)
            .unwrap()
            .unwrap();
        assert_eq!(fence.invocation, task.id);
        assert_eq!(fence.epoch, 1);
        let result = completion(&fence, status);
        assert!(matches!(
            store.complete(&result),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert_eq!(store.lookup(&result.commit).unwrap(), None);
        let mut wrong_worker = fence.clone();
        wrong_worker.worker_incarnation = other_worker;
        assert!(matches!(
            store.authorize_gated_dispatch(&wrong_worker),
            Err(CommandError::Rejected(Rejection::Stale))
        ));

        // Both connections see the same live attempt. At most one response can
        // be a fresh grant, including across connection reopen.
        let mut peer = SqliteTaskStore::open(&scratch.0.join("source.sqlite")).unwrap();
        let start = Barrier::new(2);
        let (first, second) = std::thread::scope(|scope| {
            let rival = scope.spawn(|| {
                start.wait();
                peer.authorize_gated_dispatch(&fence).unwrap()
            });
            start.wait();
            let first = store.authorize_gated_dispatch(&fence).unwrap();
            (first, rival.join().unwrap())
        });
        assert_ne!(first, second);
        assert!(!peer.authorize_gated_dispatch(&fence).unwrap());

        let receipt = peer.complete(&result).unwrap();
        assert_eq!(receipt.completion, result);
        assert_eq!(store.lookup(&result.commit).unwrap(), Some(receipt));
        if status == OutcomeStatus::Failed {
            let request = seal_request(&store, &task.id);
            assert_eq!(
                request.hold.summary.reason,
                HoldReason::AcceptedFailure {
                    commit: result.commit
                }
            );
            assert!(matches!(
                store.seal_dispatch_without_authorization(&request),
                Err(CommandError::Rejected(Rejection::Invalid))
            ));
            assert_eq!(store.lookup_dispatch_gate_seal(&task.id).unwrap(), None);
        }
    }
}

#[test]
fn exact_seal_retains_the_original_hold_and_cannot_grant_dispatch() {
    let scratch = Scratch::new();
    let mut store = scratch.store();
    let worker = store.register_worker("writer").unwrap();
    let task = invocation("sealed");
    let scopes = writes(&[orders(Some("today")), WriteScope::Resource(key("export"))]);
    store.submit_gated_once(&task, &scopes).unwrap();
    let fence = store
        .reserve_gated_once(&task.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(
        store.cancel(&task.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let request = seal_request(&store, &task.id);
    assert_eq!(request.hold.summary.attempt, fence.attempt);
    assert_eq!(request.hold.summary.epoch, fence.epoch);
    assert_eq!(
        request.hold.summary.reason,
        HoldReason::CancelledAfterAdmission
    );
    assert_eq!(request.hold.writes, scopes);
    let mut wrong = seal_request(&store, &task.id);
    wrong.hold.summary.generation += 1;
    assert!(matches!(
        store.seal_dispatch_without_authorization(&wrong),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(store.lookup_dispatch_gate_seal(&task.id).unwrap(), None);
    assert!(store.seal_dispatch_without_authorization(&request).unwrap());
    assert!(!store.seal_dispatch_without_authorization(&request).unwrap());
    wrong = seal_request(&store, &task.id);
    wrong.actor = key("different-operator");
    assert!(matches!(
        store.seal_dispatch_without_authorization(&wrong),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        store.authorize_gated_dispatch(&fence),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(
        store
            .reserve_gated_once(&task.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store.inspect_hold(&task.id).unwrap(),
        Some(request.hold.clone())
    );
    let seal = DispatchGateSealRecord {
        authority: request.authority,
        original: request.hold,
        actor: request.actor,
        reason: request.reason,
    };
    assert_eq!(
        store.lookup_dispatch_gate_seal(&task.id).unwrap(),
        Some(seal.clone())
    );

    let resource_only = invocation("same-resource");
    store
        .submit_scoped(
            &resource_only,
            &writes(&[WriteScope::Resource(key("export"))]),
        )
        .unwrap();
    assert!(
        store
            .claim(&resource_only.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );

    store.deactivate().unwrap();
    let copy = scratch.0.join("restored.sqlite");
    let restored =
        SqliteTaskStore::restore_inactive(&scratch.0.join("source.sqlite"), &copy).unwrap();
    assert_eq!(
        restored.lookup_dispatch_gate_seal(&task.id).unwrap(),
        Some(seal)
    );
}

#[test]
fn ungated_once_attempt_cannot_be_sealed() {
    let scratch = Scratch::new();
    let mut store = scratch.store();
    let worker = store.register_worker("writer").unwrap();
    let task = invocation("ungated");
    let scopes = writes(&[orders(Some("today"))]);
    store.submit_once(&task, &scopes).unwrap();
    assert!(matches!(
        store.submit_gated_once(&task, &scopes),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(
        store
            .reserve_gated_once(&task.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    let admitted = store
        .claim_once(&task.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert!(!store.authorize_gated_dispatch(&admitted.fence).unwrap());
    assert_eq!(
        store.cancel(&task.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let request = seal_request(&store, &task.id);
    assert_eq!(request.hold.summary.attempt, admitted.fence.attempt);
    assert!(matches!(
        store.seal_dispatch_without_authorization(&request),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert_eq!(store.lookup_dispatch_gate_seal(&task.id).unwrap(), None);
}

#[test]
fn reservation_conflict_leaves_no_partial_guard_or_attempt() {
    let scratch = Scratch::new();
    let mut store = scratch.store();
    let worker = store.register_worker("writer").unwrap();
    let resource = WriteScope::Resource(key("export"));
    let asset = orders(Some("today"));
    let blocker = invocation("resource-holder");
    store
        .submit_scoped(&blocker, &writes(std::slice::from_ref(&resource)))
        .unwrap();
    let live = store
        .claim(&blocker.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();

    let gated = invocation("gated");
    store
        .submit_gated_once(&gated, &writes(&[asset.clone(), resource]))
        .unwrap();
    assert!(
        store
            .reserve_gated_once(&gated.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );

    // This writer needs only the asset. If the failed reservation left a guard
    // or exclusion for that asset, even this ordinary writer could not claim it.
    let probe = invocation("asset-probe");
    store.submit_scoped(&probe, &writes(&[asset])).unwrap();
    let admitted = store.claim(&probe.id, &worker, LEASE_MS).unwrap().unwrap();
    store
        .complete(&completion(&admitted.fence, OutcomeStatus::Succeeded))
        .unwrap();
    store
        .complete(&completion(&live.fence, OutcomeStatus::Succeeded))
        .unwrap();
    let fence = store
        .reserve_gated_once(&gated.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(fence.epoch, 1);
    assert!(store.authorize_gated_dispatch(&fence).unwrap());
}

#[test]
fn completed_gated_once_guard_survives_restore_without_live_exclusion() {
    let scratch = Scratch::new();
    let mut source = scratch.store();
    let worker = source.register_worker("writer").unwrap();
    let original = invocation("completed");
    source
        .submit_gated_once(&original, &writes(&[orders(Some("today"))]))
        .unwrap();
    let fence = source
        .reserve_gated_once(&original.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert!(source.authorize_gated_dispatch(&fence).unwrap());
    let receipt = source
        .complete(&completion(&fence, OutcomeStatus::Succeeded))
        .unwrap();
    assert_eq!(source.inspect_hold(&original.id).unwrap(), None);

    let whole = writes(&[orders(None)]);
    let repeat = invocation("queued-whole-asset");
    source.submit_gated_once(&repeat, &whole).unwrap();
    let sibling = invocation("queued-sibling");
    source
        .submit_gated_once(&sibling, &writes(&[orders(Some("tomorrow"))]))
        .unwrap();
    let previous = source.deployment().clone();
    source.deactivate().unwrap();
    let copy = scratch.0.join("restored.sqlite");
    let mut staged =
        SqliteTaskStore::restore_inactive(&scratch.0.join("source.sqlite"), &copy).unwrap();
    assert_eq!(staged.deployment(), &previous);
    assert_eq!(
        staged.lookup(&receipt.completion.commit).unwrap(),
        Some(receipt.clone())
    );
    assert!(matches!(
        staged.reserve_gated_once(&sibling.id, &worker, LEASE_MS),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let activated = staged.activate_restored().unwrap();
    assert_eq!(activated.namespace, previous.namespace);
    assert_ne!(activated.incarnation, previous.incarnation);

    let mut restored = SqliteTaskStore::open(&copy).unwrap();
    let fresh = restored.register_worker("fresh-writer").unwrap();
    assert!(
        restored
            .reserve_gated_once(&repeat.id, &fresh, LEASE_MS)
            .unwrap()
            .is_none()
    );
    let ordinary = invocation("ordinary-policy");
    restored.submit_scoped(&ordinary, &whole).unwrap();
    assert!(
        restored
            .claim(&ordinary.id, &fresh, LEASE_MS)
            .unwrap()
            .is_none()
    );
    let disjoint = restored
        .reserve_gated_once(&sibling.id, &fresh, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(disjoint.deployment, activated);
    assert!(restored.authorize_gated_dispatch(&disjoint).unwrap());
    assert_eq!(
        restored.lookup(&receipt.completion.commit).unwrap(),
        Some(receipt)
    );
}
