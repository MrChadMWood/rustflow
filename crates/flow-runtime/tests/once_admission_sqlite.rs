//! The native SQLite once route retains asset guards independently of exclusion.
#![cfg(target_os = "linux")]

use flow_model::{
    identity::blob_digest,
    native_hold::{HoldReason, StoppedAndAssessed},
    native_task::{
        Admission, Cancellation, Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus,
        Receipt, Rejection, TaskCommands,
    },
    protected_admission::{OperationBinding, ProtectedAdmission, StableKey, WriteScope, WriteSet},
};
use flow_store::native_task::{CommandError, SqliteTaskStore};
use std::{fs, os::unix::fs::DirBuilderExt, path::PathBuf, sync::Barrier};

const SPACE: &str = "once-fixture";
const LEASE_MS: u32 = 60_000;

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let parent = PathBuf::from("/tmp/opencode");
        let parent = if parent.is_dir() {
            parent
        } else {
            std::env::temp_dir()
        };
        for nonce in 0.. {
            let path = parent.join(format!("rustflow-once-{}-{nonce}", std::process::id()));
            match fs::DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => return Self(path),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => (),
                Err(e) => panic!("create once admission fixture: {e}"),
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

#[test]
fn revised_membership_keeps_the_retained_partition_guard() {
    use flow_core::partition::stable_write::bind_partition_write;
    use flow_model::{
        Limits,
        asset::AssetPayload,
        partition::{
            PartitionSelection, PinnedSpace,
            membership::{AxisValueType, MembershipRevision, PinnedMembership},
        },
    };
    use serde_json::json;

    const LIMITS: Limits = Limits {
        bytes: 65_536,
        nodes: 4096,
        depth: 32,
        integer_digits: 64,
    };
    let revision = |active: &[&str], previous_revision_id: Option<String>| {
        let record = AssetPayload::Membership(MembershipRevision {
            axis: "tenant".into(),
            value_type: AxisValueType::Text,
            previous_revision_id,
            active_values: active
                .iter()
                .map(|tenant| json!({"tag":"text","value":tenant}))
                .collect(),
            retired_values: vec![],
        })
        .record(LIMITS)
        .unwrap();
        PinnedMembership::from_record(&record, LIMITS).unwrap()
    };
    let old = revision(&["bravo"], None);
    let new = revision(&["alpha", "bravo"], Some(old.id().into()));
    let space = |membership: &PinnedMembership| {
        let record = AssetPayload::parse("partition_space", &json!({
            "axes":["tenant"],
            "axis_definitions":{"tenant":{"kind":"DYNAMIC","membership_revision_id":membership.id()}},
            "members":membership.revision().active_values.iter().map(|v| json!({"tenant":v})).collect::<Vec<_>>(),
        }), LIMITS).unwrap().record(LIMITS).unwrap();
        PinnedSpace::from_record(&record, LIMITS).unwrap()
    };
    let plan = |run, current: &PinnedMembership, space: &PinnedSpace, member_index| {
        let selection = PartitionSelection::parse(
            &json!({
                "space_revision_id":space.id(), "member_index":member_index,
            }),
            LIMITS,
        )
        .unwrap();
        let mut budget = 100_000;
        let scope = bind_partition_write(
            &key("orders"),
            &old,
            current,
            space,
            &selection,
            LIMITS,
            &mut budget,
        )
        .unwrap();
        let mut task = invocation(run);
        // Fixture pins exact versioned selection separately from stable claim scope.
        task.inputs = blob_digest(&serde_json::to_vec(&selection).unwrap());
        (task, writes(&[scope]))
    };
    let old_space = space(&old);
    let new_space = space(&new);
    let (original, original_writes) = plan("original-bravo", &old, &old_space, 0);
    let (replanned, replanned_writes) = plan("replanned-bravo", &new, &new_space, 1);
    let (ordinary, ordinary_writes) = plan("ordinary-bravo", &new, &new_space, 1);
    let (sibling, sibling_writes) = plan("new-alpha", &new, &new_space, 0);
    assert_ne!(original.inputs, replanned.inputs);
    assert_eq!(original_writes, replanned_writes);
    assert_eq!(replanned_writes, ordinary_writes);
    assert!(!replanned_writes.overlaps(&sibling_writes));

    let scratch = Scratch::new();
    let mut store = scratch.store();
    let worker = store.register_worker("initial-worker").unwrap();
    store.submit_once(&original, &original_writes).unwrap();
    let admitted = store
        .claim_once(&original.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    let receipt = succeed(&mut store, admitted);
    assert!(store.inspect_hold(&original.id).unwrap().is_none());
    drop(store);

    let mut store = SqliteTaskStore::open(&scratch.0.join("source.sqlite")).unwrap();
    let worker = store.register_worker("reopened-worker").unwrap();
    store.submit_once(&replanned, &replanned_writes).unwrap();
    store.submit_scoped(&ordinary, &ordinary_writes).unwrap();
    store.submit_once(&sibling, &sibling_writes).unwrap();
    assert!(
        store
            .claim_once(&replanned.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .claim(&ordinary.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    let admitted = store
        .claim_once(&sibling.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(admitted.invocation.inputs, sibling.inputs);
    succeed(&mut store, admitted);
    assert_eq!(store.lookup("original-bravo").unwrap(), Some(receipt));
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

fn operation(writes: WriteSet) -> ProtectedAdmission {
    ProtectedAdmission::new(
        OperationBinding {
            namespace: key(SPACE),
            operation: key("new-business-operation"),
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

fn succeed(store: &mut SqliteTaskStore, admission: Admission) -> Receipt {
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

#[test]
fn once_route_and_retained_overlap_apply_across_policy_changes_in_both_orders() {
    for (first, overlapping) in [(None, Some("today")), (Some("today"), None)] {
        let scratch = Scratch::new();
        let mut store = scratch.store();
        let publisher = store.register_worker("publisher").unwrap();
        let contender = store.register_worker("contender").unwrap();
        let original = invocation("original");
        let resource = WriteScope::Resource(key("shared-export"));
        let first_writes = writes(&[orders(first), resource.clone()]);
        store.submit_once(&original, &first_writes).unwrap();
        assert!(matches!(
            store.submit_scoped(&original, &first_writes),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(
            store
                .claim(&original.id, &publisher, LEASE_MS)
                .unwrap()
                .is_none()
        );
        let admitted = store
            .claim_once(&original.id, &publisher, LEASE_MS)
            .unwrap()
            .unwrap();
        assert_eq!(admitted.invocation, original);
        assert_eq!(admitted.fence.epoch, 1);
        let receipt = succeed(&mut store, admitted);

        // Use fresh invocations, definitions and worker authority. The ordinary
        // route still declares the same actual write scope as the protected routes.
        let overlap = writes(&[orders(overlapping)]);
        let repeat = invocation("once-repeat");
        store.submit_once(&repeat, &overlap).unwrap();
        assert!(
            store
                .claim_once(&repeat.id, &contender, LEASE_MS)
                .unwrap()
                .is_none()
        );

        let ordinary = invocation("ordinary-policy");
        store.submit_scoped(&ordinary, &overlap).unwrap();
        assert!(
            store
                .claim(&ordinary.id, &contender, LEASE_MS)
                .unwrap()
                .is_none()
        );

        let protected = invocation("operation-policy");
        let admission = operation(overlap);
        store.submit_protected(&protected, &admission).unwrap();
        assert!(
            store
                .claim_protected(&protected.id, &contender, LEASE_MS, &admission)
                .unwrap()
                .is_none()
        );

        // The refused claim did not spend the fresh operation key, and success
        // released the original reservation on the shared resource.
        let unrelated = invocation("unrelated-operation");
        let independent = operation(writes(&[resource]));
        store.submit_protected(&unrelated, &independent).unwrap();
        assert!(
            store
                .claim_protected(&unrelated.id, &contender, LEASE_MS, &independent)
                .unwrap()
                .is_some()
        );

        if first.is_some() {
            // Sibling slices are not covered by a partition guard. Exercise the
            // opposite route mismatch as well: a scoped task cannot claim as once.
            let sibling = invocation("ordinary-sibling");
            store
                .submit_scoped(&sibling, &writes(&[orders(Some("tomorrow"))]))
                .unwrap();
            assert!(
                store
                    .claim_once(&sibling.id, &contender, LEASE_MS)
                    .unwrap()
                    .is_none()
            );
            let scoped = store
                .claim(&sibling.id, &contender, LEASE_MS)
                .unwrap()
                .unwrap();
            assert_eq!(scoped.fence.epoch, 1);
            succeed(&mut store, scoped);

            let sibling_once = invocation("once-sibling");
            store
                .submit_once(&sibling_once, &writes(&[orders(Some("tomorrow"))]))
                .unwrap();
            assert!(
                store
                    .claim_once(&sibling_once.id, &contender, LEASE_MS)
                    .unwrap()
                    .is_some()
            );
        }
        assert_eq!(store.lookup("original").unwrap(), Some(receipt));
    }
}

#[test]
fn assessed_release_unblocks_resource_but_does_not_refund_once_admission() {
    let scratch = Scratch::new();
    let mut store = scratch.store();
    let worker = store.register_worker("worker").unwrap();
    let resource = WriteScope::Resource(key("shared-export"));
    let original = invocation("cancelled-after-admission");
    let complete_writes = writes(&[orders(Some("today")), resource.clone()]);
    store.submit_once(&original, &complete_writes).unwrap();
    let admitted = store
        .claim_once(&original.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(
        store.cancel(&original.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    let hold = store.inspect_hold(&original.id).unwrap().unwrap();
    assert_eq!(hold.summary.attempt, admitted.fence.attempt);
    assert_eq!(hold.summary.reason, HoldReason::CancelledAfterAdmission);
    assert_eq!(hold.writes, complete_writes);

    let resource_only = invocation("resource-only");
    store
        .submit_scoped(&resource_only, &writes(&[resource]))
        .unwrap();
    assert!(
        store
            .claim(&resource_only.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    let repeat = invocation("same-slice");
    let slice = writes(&[orders(Some("today"))]);
    store.submit_once(&repeat, &slice).unwrap();
    assert!(
        store
            .claim_once(&repeat.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );

    // No external activity was started by the fixture. The callback stands in
    // for a trusted adapter's assessment; cancellation alone did not release.
    let assessment = StoppedAndAssessed {
        deployment: store.deployment().clone(),
        hold,
        actor: key("operator"),
        reason: key("fixture-assessed"),
        evidence: blob_digest(b"fixture assessment for exact hold"),
    };
    let released = store
        .release_stopped_and_assessed(&assessment, |request| request == &assessment)
        .unwrap();
    let audit = store.lookup_hold_release(&original.id).unwrap().unwrap();
    assert_eq!(audit.hold, assessment.hold);
    assert_eq!(audit.receipt, released);
    assert!(store.inspect_hold(&original.id).unwrap().is_none());
    assert!(
        store
            .claim(&resource_only.id, &worker, LEASE_MS)
            .unwrap()
            .is_some()
    );
    assert!(
        store
            .claim_once(&repeat.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    let ordinary = invocation("ordinary-after-release");
    store.submit_scoped(&ordinary, &slice).unwrap();
    assert!(
        store
            .claim(&ordinary.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
}

#[test]
fn inactive_restore_preserves_retained_guard_through_fresh_activation() {
    let scratch = Scratch::new();
    let mut source = scratch.store();
    let worker = source.register_worker("original-worker").unwrap();
    let original = invocation("completed-before-restore");
    let slice = writes(&[orders(Some("today"))]);
    source.submit_once(&original, &slice).unwrap();
    let admitted = source
        .claim_once(&original.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    let receipt = succeed(&mut source, admitted);
    let blocked = invocation("queued-whole-asset");
    let whole = writes(&[orders(None)]);
    source.submit_once(&blocked, &whole).unwrap();
    let sibling = invocation("queued-sibling");
    let sibling_writes = writes(&[orders(Some("tomorrow"))]);
    source.submit_once(&sibling, &sibling_writes).unwrap();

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
        staged.claim_once(&sibling.id, &worker, LEASE_MS),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let ordinary = invocation("fresh-ordinary-writer");
    assert!(matches!(
        staged.submit_once(&ordinary, &whole),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));

    let activated = staged.activate_restored().unwrap();
    assert_eq!(activated.namespace, previous.namespace);
    assert_ne!(activated.incarnation, previous.incarnation);
    assert!(matches!(
        staged.claim_once(&sibling.id, &worker, LEASE_MS),
        Err(CommandError::Rejected(Rejection::Inactive))
    ));
    let mut restored = SqliteTaskStore::open(&copy).unwrap();
    assert_eq!(restored.deployment(), &activated);
    let fresh = restored.register_worker("fresh-worker").unwrap();
    assert!(
        restored
            .claim_once(&blocked.id, &fresh, LEASE_MS)
            .unwrap()
            .is_none()
    );
    restored.submit_scoped(&ordinary, &whole).unwrap();
    assert!(
        restored
            .claim(&ordinary.id, &fresh, LEASE_MS)
            .unwrap()
            .is_none()
    );
    let admitted = restored
        .claim_once(&sibling.id, &fresh, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(admitted.fence.deployment, activated);
    assert_eq!(
        restored.lookup(&receipt.completion.commit).unwrap(),
        Some(receipt)
    );
}

#[test]
fn competing_once_claims_cannot_both_reserve_whole_and_slice() {
    let scratch = Scratch::new();
    let mut store = scratch.store();
    let whole = invocation("whole-writer");
    let slice = invocation("slice-writer");
    store.submit_once(&whole, &writes(&[orders(None)])).unwrap();
    store
        .submit_once(&slice, &writes(&[orders(Some("today"))]))
        .unwrap();
    let first = store.register_worker("whole-worker").unwrap();
    let second = store.register_worker("slice-worker").unwrap();
    let mut peer = SqliteTaskStore::open(&scratch.0.join("source.sqlite")).unwrap();
    let start = Barrier::new(2);
    let (a, b) = std::thread::scope(|scope| {
        let rival = scope.spawn(|| {
            start.wait();
            peer.claim_once(&slice.id, &second, LEASE_MS).unwrap()
        });
        start.wait();
        let a = store.claim_once(&whole.id, &first, LEASE_MS).unwrap();
        (a, rival.join().unwrap())
    });
    let (winner, loser, worker) = match (a, b) {
        (Some(winner), None) => (winner, slice, second),
        (None, Some(winner)) => (winner, whole, first),
        _ => panic!("expected exactly one whole/slice winner"),
    };
    succeed(&mut store, winner);
    assert!(
        peer.claim_once(&loser.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
}
