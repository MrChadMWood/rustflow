//! Trusted partition planning preserves versioned inputs and durable once guards.
#![cfg(target_os = "linux")]

use flow_model::{
    Limits,
    asset::AssetPayload,
    identity::blob_digest,
    native_task::{
        Invocation, InvocationId, LossPolicy, OutcomeStatus, Receipt, Rejection, TaskCommands,
    },
    partition::{
        PartitionSelection, PinnedSpace,
        membership::{AxisValueType, MembershipRevision, PinnedMembership},
    },
    protected_admission::{StableKey, WriteScope},
};
use flow_runtime::{
    native_worker::{GatedOncePlan, run_gated_once, run_ordinary},
    partitioned_once::{PartitionedOncePlan, PartitionedOnceRequest},
};
use flow_store::native_task::{CommandError, SqliteTaskStore};
use serde_json::json;
use std::{convert::Infallible, fs, io, os::unix::fs::DirBuilderExt, path::PathBuf};

const NAMESPACE: &str = "partitioned-once-fixture";
const LEASE_MS: u32 = 60_000;
const LIMITS: Limits = Limits {
    bytes: 65_536,
    nodes: 4096,
    depth: 32,
    integer_digits: 64,
};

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
            let path = parent.join(format!(
                "rustflow-partitioned-once-{}-{nonce}",
                std::process::id()
            ));
            match fs::DirBuilder::new().mode(0o700).create(&path) {
                Ok(()) => return Self(path),
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => (),
                Err(err) => panic!("create partitioned once fixture: {err}"),
            }
        }
        unreachable!()
    }

    fn db(&self) -> PathBuf {
        self.0.join("source.sqlite")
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

fn membership(active: &[&str], previous: Option<&PinnedMembership>) -> PinnedMembership {
    let record = AssetPayload::Membership(MembershipRevision {
        axis: "tenant".into(),
        value_type: AxisValueType::Text,
        previous_revision_id: previous.map(|pin| pin.id().to_owned()),
        active_values: active
            .iter()
            .map(|v| json!({"tag":"text","value":v}))
            .collect(),
        retired_values: vec![],
    })
    .record(LIMITS)
    .unwrap();
    PinnedMembership::from_record(&record, LIMITS).unwrap()
}

fn space(membership: &PinnedMembership) -> PinnedSpace {
    let record = AssetPayload::parse(
        "partition_space",
        &json!({
            "axes":["tenant"],
            "axis_definitions":{"tenant":{"kind":"DYNAMIC","membership_revision_id":membership.id()}},
            "members":membership.revision().active_values.iter().map(|v| json!({"tenant":v})).collect::<Vec<_>>(),
        }),
        LIMITS,
    )
    .unwrap()
    .record(LIMITS)
    .unwrap();
    PinnedSpace::from_record(&record, LIMITS).unwrap()
}

fn select(space: &PinnedSpace, index: usize) -> PartitionSelection {
    PartitionSelection::parse(
        &json!({"space_revision_id":space.id(), "member_index":index}),
        LIMITS,
    )
    .unwrap()
}

fn invocation(run: &str, task: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "rev".into(),
            task: task.into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"independently-pinned-inputs"),
        output_contract: blob_digest(b"ordinary-outcome"),
        loss_policy: LossPolicy::Hold,
    }
}

fn bind(request: PartitionedOnceRequest<'_>) -> PartitionedOncePlan {
    request.bind(LIMITS, &mut 100_000).unwrap()
}

fn assert_no_dispatch(store: &mut SqliteTaskStore, plan: &GatedOncePlan, worker: &str) {
    assert!(
        run_gated_once::<_, (), Infallible>(
            store,
            plan,
            worker,
            LEASE_MS,
            |_| true,
            |_| panic!("unexpected task body"),
            |_| panic!("unexpected outcome preparation"),
        )
        .unwrap()
        .is_none()
    );
}

fn accept(store: &mut SqliteTaskStore, plan: &PartitionedOncePlan, worker: &str) -> Receipt {
    let recovered = plan
        .recover(store)
        .unwrap()
        .expect("exact planner pins must recover");
    let accepted = run_gated_once(
        store,
        &recovered,
        worker,
        LEASE_MS,
        |pinned| {
            assert_eq!(pinned, plan.invocation());
            true
        },
        |fence| {
            assert_eq!(fence.invocation, plan.invocation().id);
            assert_eq!(fence.worker_incarnation, worker);
            assert_eq!(fence.epoch, 1);
            false
        },
        |value| {
            assert!(!value);
            Ok::<_, Infallible>(b"false".to_vec())
        },
    )
    .unwrap()
    .expect("the first attempt must dispatch");
    assert!(!accepted.value);
    assert_eq!(accepted.receipt.completion.status, OutcomeStatus::Succeeded);
    assert_eq!(accepted.receipt.completion.outcome, blob_digest(b"false"));
    accepted.receipt
}

#[test]
fn retained_partition_guard_survives_membership_index_movement() {
    let trusted = membership(&["bravo"], None);
    let successor = membership(&["alpha", "bravo"], Some(&trusted));
    let original_space = space(&trusted);
    let successor_space = space(&successor);
    let original_bravo = select(&original_space, 0);
    let moved_bravo = select(&successor_space, 1);
    let new_alpha = select(&successor_space, 0);
    let namespace = key(NAMESPACE);
    let asset = key("orders");
    let resources = [key("export")];
    let predecessor = invocation("initial", "extract");
    let predecessors = [predecessor.id.task.clone()];
    let original_request = || PartitionedOnceRequest {
        namespace: &namespace,
        asset: &asset,
        trusted: &trusted,
        current: &trusted,
        space: &original_space,
        selection: &original_bravo,
        invocation: invocation("initial", "writer"),
        predecessors: &predecessors,
        resources: &resources,
    };

    let scratch = Scratch::new();
    {
        let mut store = SqliteTaskStore::initialize(&scratch.db(), NAMESPACE).unwrap();
        store.submit(&predecessor).unwrap();
        bind(original_request()).submit(&mut store).unwrap();
    }
    let mut store = SqliteTaskStore::open(&scratch.db()).unwrap();
    let worker = store.register_worker("first-worker").unwrap();
    let original = bind(original_request());
    assert_ne!(
        original.invocation().inputs,
        original_request().invocation.inputs
    );
    assert_eq!(original.writes().namespace(), &namespace);
    assert_eq!(original.writes().scopes().len(), 2);
    assert!(
        original
            .writes()
            .scopes()
            .contains(&WriteScope::Resource(resources[0].clone()))
    );

    // A valid rebind of the same logical slice cannot replace the saved input
    // pin for this invocation. Nor can changing its independent input digest.
    let moved_request = || PartitionedOnceRequest {
        current: &successor,
        space: &successor_space,
        selection: &moved_bravo,
        ..original_request()
    };
    let moved = bind(moved_request());
    assert_eq!(original.writes(), moved.writes());
    assert_ne!(original.invocation().inputs, moved.invocation().inputs);
    let alpha_at_same_id = bind(PartitionedOnceRequest {
        selection: &new_alpha,
        ..moved_request()
    });
    // The pin distinguishes both revisions at index 0 and two indices of
    // the same revision, without changing any other invocation field.
    assert_ne!(
        original.invocation().inputs,
        alpha_at_same_id.invocation().inputs
    );
    assert_ne!(
        moved.invocation().inputs,
        alpha_at_same_id.invocation().inputs
    );
    let mut changed_inputs = original_request();
    changed_inputs.invocation.inputs = blob_digest(b"different independently-pinned inputs");
    let changed = bind(changed_inputs);
    assert_eq!(original.writes(), changed.writes());
    assert_ne!(original.invocation().inputs, changed.invocation().inputs);
    for mismatch in [&moved, &changed] {
        assert!(matches!(
            mismatch.recover(&store),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(matches!(
            mismatch.submit(&mut store),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
    }
    assert!(
        PartitionedOnceRequest {
            selection: &original_bravo,
            ..moved_request()
        }
        .bind(LIMITS, &mut 100_000)
        .is_err(),
        "a stale selection cannot bind to the successor space"
    );

    let recovered = original.recover(&store).unwrap().unwrap();
    assert_no_dispatch(&mut store, &recovered, &worker);
    assert!(
        run_ordinary(
            &mut store,
            &predecessor.id,
            &worker,
            LEASE_MS,
            |_| (),
            |_| Ok::<_, Infallible>(b"extracted".to_vec()),
        )
        .unwrap()
        .is_some()
    );
    let receipt = accept(&mut store, &original, &worker);
    assert!(
        store
            .inspect_hold(&original.invocation().id)
            .unwrap()
            .is_none()
    );

    let repeat = bind(PartitionedOnceRequest {
        invocation: invocation("backfill-bravo", "writer"),
        predecessors: &[],
        ..moved_request()
    });
    let sibling = bind(PartitionedOnceRequest {
        selection: &new_alpha,
        invocation: invocation("new-alpha", "writer"),
        predecessors: &[],
        resources: &[],
        ..moved_request()
    });
    assert_eq!(repeat.writes(), original.writes());
    assert!(!repeat.writes().overlaps(sibling.writes()));
    repeat.submit(&mut store).unwrap();
    sibling.submit(&mut store).unwrap();
    drop(store);

    let mut store = SqliteTaskStore::open(&scratch.db()).unwrap();
    let worker = store.register_worker("reopened-worker").unwrap();
    let recovered = repeat.recover(&store).unwrap().unwrap();
    assert_no_dispatch(&mut store, &recovered, &worker);
    let ordinary = invocation("ordinary-bravo", "writer");
    store.submit_scoped(&ordinary, repeat.writes()).unwrap();
    assert!(
        store
            .claim(&ordinary.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    accept(&mut store, &sibling, &worker);
    assert_eq!(
        store.lookup(&receipt.completion.commit).unwrap(),
        Some(receipt)
    );
}
