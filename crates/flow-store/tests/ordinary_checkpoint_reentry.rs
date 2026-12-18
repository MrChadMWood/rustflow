//! Re-entry of a placed or unplaced `RetrySafe` checkpoint root after a lost
//! continuation.
#![cfg(target_os = "linux")]

use flow_core::worker_policy::{DefinitionRevision, WorkerFacts};
use flow_model::{
    identity::blob_digest,
    native_task::{
        Cancellation, Completion, Fence, Invocation, InvocationId, LossPolicy, MAX_LEASE_MS,
        OutcomeStatus, Recovery, Rejection, TaskCommands,
    },
    preview_submission::PreviewSubmission,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::{
    CommandError, PolicySnapshot, SqliteTaskStore, TaskPlacement,
    local_preview::{NAMESPACE, RUN, TaskState, output_contract},
};
use rusqlite::Connection;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    thread,
    time::{Duration, Instant},
};

const CHECKPOINT: &[u8] = br#"{"cursor":7,"poll":"pending"}"#;

struct Scratch(PathBuf);
impl Scratch {
    fn new(label: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("flow-store-reentry-{label}-{}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
    fn db(&self) -> PathBuf {
        self.0.join("native.sqlite")
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        if !thread::panicking() {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }
}

fn task(name: &str, loss_policy: LossPolicy) -> Invocation {
    let revision = blob_digest(b"checkpoint reentry fixture");
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: name.into(),
        },
        definition: revision,
        inputs: blob_digest(name.as_bytes()),
        output_contract: output_contract(),
        loss_policy,
    }
}

fn scalar(fence: &Fence, commit: &str, value: i64) -> (Completion, ResultBundle) {
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Integer(value)),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    (
        Completion {
            fence: fence.clone(),
            commit: commit.into(),
            outcome: bundle.outcome_digest(),
            status: OutcomeStatus::Succeeded,
        },
        bundle,
    )
}

fn sql_clock(raw: &Connection) -> i64 {
    raw.query_row(
        "SELECT CAST(round(unixepoch('subsec') * 1000) AS INTEGER)",
        [],
        |r| r.get(0),
    )
    .unwrap()
}

fn wait_until(raw: &Connection, at: i64) {
    let stop = Instant::now() + Duration::from_secs(12);
    while sql_clock(raw) <= at {
        assert!(Instant::now() < stop, "SQLite clock did not reach {at}");
        thread::sleep(Duration::from_millis(2));
    }
}

fn attempts(raw: &Connection, task: &str) -> Vec<(i64, String)> {
    raw.prepare("SELECT epoch, state FROM attempt WHERE task = ?1 ORDER BY epoch")
        .unwrap()
        .query_map([task], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

fn accepted(raw: &Connection, task: &str) -> i64 {
    raw.query_row(
        "SELECT count(*) FROM accepted WHERE task = ?1",
        [task],
        |r| r.get(0),
    )
    .unwrap()
}

struct Placed {
    store: SqliteTaskStore,
    worker: String,
    root: Invocation,
    child: Invocation,
}

/// A scalar checkpoint root with a dependent child on one slot: placed, or
/// unconfigured with the root recorded durably when it declares RetrySafe.
fn setup(db: &std::path::Path, root_policy: LossPolicy, placement: bool) -> Placed {
    if placement {
        placed(db, root_policy)
    } else {
        unplaced(db, root_policy)
    }
}

fn unplaced(db: &std::path::Path, root_policy: LossPolicy) -> Placed {
    let root = task("root", root_policy);
    let child = task("child", LossPolicy::Hold);
    let parents = [root.id.task.clone()];
    let tasks = [
        PreviewSubmission {
            invocation: &root,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &child,
            predecessors: &parents,
            retry: None,
        },
    ];
    let mut store = SqliteTaskStore::initialize(db, NAMESPACE).unwrap();
    if root_policy == LossPolicy::RetrySafe {
        store
            .submit_local_preview_reentry_plan(&tasks, None, &root.id)
            .unwrap();
    } else {
        store.submit_local_preview_plan(&tasks).unwrap();
    }
    let worker = store.register_worker("slot").unwrap();
    Placed {
        store,
        worker,
        root,
        child,
    }
}

/// A placed scalar checkpoint root with a dependent child on one slot.
fn placed(db: &std::path::Path, root_policy: LossPolicy) -> Placed {
    let root = task("root", root_policy);
    let child = task("child", LossPolicy::Hold);
    let parents = [root.id.task.clone()];
    let tasks = [
        PreviewSubmission {
            invocation: &root,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &child,
            predecessors: &parents,
            retry: None,
        },
    ];
    let names = [root.id.task.clone(), child.id.task.clone()];
    let bindings = names
        .iter()
        .map(|name| {
            (
                name.clone(),
                TaskPlacement {
                    runtime: None,
                    task: name.clone(),
                    capabilities: BTreeSet::new(),
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    let policy = PolicySnapshot {
        tasks: names.iter().cloned().collect(),
        workers: BTreeMap::from([(
            "slot".to_owned(),
            WorkerFacts {
                slot: "slot".into(),
                supported: names
                    .iter()
                    .map(|name| DefinitionRevision {
                        task: name.clone(),
                        revision: root.definition.clone(),
                    })
                    .collect(),
                ..WorkerFacts::default()
            },
        )]),
        ..PolicySnapshot::default()
    };
    let mut store = SqliteTaskStore::initialize(db, NAMESPACE).unwrap();
    let (_, workers) = store
        .configure_local_preview_deferral(&tasks, &bindings, None, &policy, &root.id)
        .unwrap();
    let worker = workers["slot"].clone();
    Placed {
        store,
        worker,
        root,
        child,
    }
}

fn root_state(store: &SqliteTaskStore, root: &InvocationId) -> TaskState {
    store
        .local_preview_deferral_snapshot(root)
        .unwrap()
        .into_iter()
        .find(|row| row.name == root.task)
        .unwrap()
        .state
}

#[test]
fn lost_continuation_reenters_the_committed_checkpoint_on_a_new_fence() {
    reenters(true);
}

/// The unconfigured scalar root re-enters exactly like the placed one.
#[test]
fn unplaced_lost_continuation_reenters_the_committed_checkpoint() {
    reenters(false);
}

fn reenters(placement: bool) {
    let scratch = Scratch::new(if placement {
        "reenter"
    } else {
        "reenter-unplaced"
    });
    let db = scratch.db();
    let Placed {
        mut store,
        worker,
        root,
        child,
    } = setup(&db, LossPolicy::RetrySafe, placement);
    let raw = Connection::open(&db).unwrap();
    let first = store
        .claim(&root.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let ack = store
        .defer_ordinary_preview(&first.fence, 1, CHECKPOINT)
        .unwrap();
    wait_until(&raw, ack.eligible_at_ms);

    // The continuation is dispatched and then lost: its lease expires.
    let (lost, bytes) = store
        .claim_deferred_ordinary_preview(&root.id, &worker, 1)
        .unwrap()
        .unwrap();
    assert_eq!((lost.fence.epoch, bytes.as_slice()), (2, CHECKPOINT));
    wait_until(&raw, lost.lease_until_ms);
    // No cold start through the ordinary claim route, before or after expiry.
    assert!(
        store
            .claim(&root.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert_eq!(store.recover_expired(&root.id).unwrap(), Recovery::Ready);
    assert_eq!(
        attempts(&raw, "root"),
        [(1, "deferred".into()), (2, "expired".into())]
    );
    assert!(matches!(
        root_state(&store, &root.id),
        TaskState::Deferred { eligible_at_ms } if eligible_at_ms == lost.lease_until_ms
    ));
    assert_eq!(
        store.next_deferred_ordinary_preview_wake(&root.id).unwrap(),
        Some(lost.lease_until_ms)
    );
    assert!(
        store
            .local_preview_deferral_work(&root.id)
            .unwrap()
            .continuation_due
    );
    assert!(
        store
            .claim(&root.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );

    // The lost fence can never publish, renew or end the segment again.
    let (late, late_bundle) = scalar(&lost.fence, "late", 1);
    assert!(matches!(
        store.complete_bundle(&late, &late_bundle),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        store.renew(&lost.fence, MAX_LEASE_MS),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        store.defer_ordinary_preview(&lost.fence, 1, CHECKPOINT),
        Err(CommandError::Rejected(Rejection::Stale))
    ));

    // A second loss re-enters again from the same original checkpoint.
    let (again, bytes) = store
        .claim_deferred_ordinary_preview(&root.id, &worker, 1)
        .unwrap()
        .unwrap();
    assert_eq!((again.fence.epoch, bytes.as_slice()), (3, CHECKPOINT));
    assert_ne!(again.fence.attempt, lost.fence.attempt);
    wait_until(&raw, again.lease_until_ms);
    assert_eq!(store.recover_expired(&root.id).unwrap(), Recovery::Ready);

    let (reentered, bytes) = store
        .claim_deferred_ordinary_preview(&root.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!((reentered.fence.epoch, bytes.as_slice()), (4, CHECKPOINT));
    assert_eq!(reentered.invocation, first.invocation);
    assert!(
        store
            .claim_deferred_ordinary_preview(&root.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let (done, bundle) = scalar(&reentered.fence, "root-success", 14);
    let receipt = store.complete_bundle(&done, &bundle).unwrap();
    // Exact replay returns the receipt; a lost fence still cannot publish.
    assert_eq!(store.complete_bundle(&done, &bundle).unwrap(), receipt);
    for fence in [&lost.fence, &again.fence] {
        let (late, late_bundle) = scalar(fence, "late-after", 1);
        assert!(matches!(
            store.complete_bundle(&late, &late_bundle),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
    }
    assert_eq!(accepted(&raw, "root"), 1);
    assert_eq!(
        attempts(&raw, "root"),
        [
            (1, "deferred".into()),
            (2, "expired".into()),
            (3, "expired".into()),
            (4, "accepted".into())
        ]
    );
    assert_eq!(store.lookup_ordinary_deferral(&root.id).unwrap(), Some(ack));
    let dependent = store
        .claim(&child.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(dependent.predecessors[0].commit, done.commit);
    drop(store);
    // The retained history reopens and validates passively.
    let reopened = SqliteTaskStore::open(&db).unwrap();
    assert!(matches!(
        root_state(&reopened, &root.id),
        TaskState::Succeeded { .. }
    ));
}

#[test]
fn reentry_is_bounded_and_never_covers_an_uncheckpointed_first_segment() {
    bounded(true);
}

#[test]
fn unplaced_reentry_is_bounded_and_holds_an_uncheckpointed_first_segment() {
    bounded(false);
}

fn bounded(placement: bool) {
    let scratch = Scratch::new(if placement {
        "bounded"
    } else {
        "bounded-unplaced"
    });
    let db = scratch.db();
    let Placed {
        mut store,
        worker,
        root,
        ..
    } = setup(&db, LossPolicy::RetrySafe, placement);
    let raw = Connection::open(&db).unwrap();
    let first = store.claim(&root.id, &worker, 1).unwrap().unwrap();
    wait_until(&raw, first.lease_until_ms);
    // No committed checkpoint exists, so RetrySafe cannot authorize a restart.
    assert_eq!(store.recover_expired(&root.id).unwrap(), Recovery::Held);
    assert_eq!(attempts(&raw, "root"), [(1, "held".into())]);
    assert!(matches!(root_state(&store, &root.id), TaskState::Held));
    assert!(
        store
            .claim(&root.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .claim_deferred_ordinary_preview(&root.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    drop(store);

    let scratch = Scratch::new(if placement {
        "ceiling"
    } else {
        "ceiling-unplaced"
    });
    let db = scratch.db();
    let Placed {
        mut store,
        worker,
        root,
        ..
    } = setup(&db, LossPolicy::RetrySafe, placement);
    let raw = Connection::open(&db).unwrap();
    let first = store
        .claim(&root.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let ack = store
        .defer_ordinary_preview(&first.fence, 1, CHECKPOINT)
        .unwrap();
    wait_until(&raw, ack.eligible_at_ms);
    for epoch in 2..=4 {
        let (lost, _) = store
            .claim_deferred_ordinary_preview(&root.id, &worker, 1)
            .unwrap()
            .unwrap();
        assert_eq!(lost.fence.epoch, epoch);
        wait_until(&raw, lost.lease_until_ms);
        let expected = if epoch < 4 {
            Recovery::Ready
        } else {
            Recovery::Held
        };
        assert_eq!(store.recover_expired(&root.id).unwrap(), expected);
    }
    // The last permitted re-entry was lost: the root is held for an operator.
    assert!(matches!(root_state(&store, &root.id), TaskState::Held));
    assert!(
        store
            .claim_deferred_ordinary_preview(&root.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        attempts(&raw, "root"),
        [
            (1, "deferred".into()),
            (2, "expired".into()),
            (3, "expired".into()),
            (4, "held".into())
        ]
    );
    assert_eq!(accepted(&raw, "root"), 0);
}

#[test]
fn default_hold_and_unconfigured_roots_keep_holding_lost_continuations() {
    // Without the declaration a lost continuation stays held.
    let scratch = Scratch::new("hold");
    let db = scratch.db();
    let Placed {
        mut store,
        worker,
        root,
        ..
    } = placed(&db, LossPolicy::Hold);
    let raw = Connection::open(&db).unwrap();
    let first = store
        .claim(&root.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let ack = store
        .defer_ordinary_preview(&first.fence, 1, CHECKPOINT)
        .unwrap();
    wait_until(&raw, ack.eligible_at_ms);
    let (lost, _) = store
        .claim_deferred_ordinary_preview(&root.id, &worker, 1)
        .unwrap()
        .unwrap();
    wait_until(&raw, lost.lease_until_ms);
    assert_eq!(store.recover_expired(&root.id).unwrap(), Recovery::Held);
    assert!(
        store
            .claim_deferred_ordinary_preview(&root.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    drop(store);

    // An unconfigured RetrySafe task is an ordinary loss-recovery task and
    // cannot commit a checkpoint at all.
    let scratch = Scratch::new("unconfigured");
    let db = scratch.db();
    let root = task("root", LossPolicy::RetrySafe);
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    store
        .submit_local_preview_plan(&[PreviewSubmission {
            invocation: &root,
            predecessors: &[],
            retry: None,
        }])
        .unwrap();
    let worker = store.register_worker("slot").unwrap();
    let first = store
        .claim(&root.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert!(matches!(
        store.defer_ordinary_preview(&first.fence, 1, CHECKPOINT),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    drop(store);

    // The durable unplaced root is exactly one input-free RetrySafe root.
    let scratch = Scratch::new("unplaced-scope");
    let db = scratch.db();
    let root = task("root", LossPolicy::RetrySafe);
    let held = task("root", LossPolicy::Hold);
    let other = task("other", LossPolicy::RetrySafe);
    let child = task("child", LossPolicy::Hold);
    let parents = [root.id.task.clone()];
    let submission = |invocation, predecessors| PreviewSubmission {
        invocation,
        predecessors,
        retry: None,
    };
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    for (tasks, named) in [
        (
            vec![submission(&held, &[]), submission(&child, &parents)],
            &held.id,
        ),
        (
            vec![submission(&root, &[]), submission(&other, &[])],
            &root.id,
        ),
        (
            vec![submission(&root, &[]), submission(&child, &parents)],
            &child.id,
        ),
    ] {
        assert!(
            store
                .submit_local_preview_reentry_plan(&tasks, None, named)
                .is_err()
        );
    }
    let raw = Connection::open(&db).unwrap();
    let invocations: i64 = raw
        .query_row("SELECT count(*) FROM invocation", [], |r| r.get(0))
        .unwrap();
    assert_eq!(invocations, 0);
    drop(store);
    // A recorded unplaced root keeps its graph unconfigured and scalar.
    let scratch = Scratch::new("unplaced-recorded");
    let Placed {
        mut store,
        root,
        child,
        ..
    } = unplaced(&scratch.db(), LossPolicy::RetrySafe);
    let names = [root.id.task.clone(), child.id.task.clone()];
    let tasks = [submission(&root, &[]), submission(&child, &parents)];
    let bindings = names
        .iter()
        .map(|name| {
            (
                name.clone(),
                TaskPlacement {
                    runtime: None,
                    task: name.clone(),
                    capabilities: BTreeSet::new(),
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    assert!(
        store
            .configure_local_preview_deferral(
                &tasks,
                &bindings,
                None,
                &PolicySnapshot::default(),
                &root.id
            )
            .is_err()
    );
    // Generic routes that cannot consume deferral refuse the recorded plan.
    assert!(store.verify_local_preview_plan(&tasks).is_err());
}

#[test]
fn waiting_reentry_can_be_cancelled_before_dispatch() {
    for placement in [true, false] {
        cancelled(placement);
    }
}

fn cancelled(placement: bool) {
    let scratch = Scratch::new(if placement {
        "cancel"
    } else {
        "cancel-unplaced"
    });
    let db = scratch.db();
    let Placed {
        mut store,
        worker,
        root,
        ..
    } = setup(&db, LossPolicy::RetrySafe, placement);
    let raw = Connection::open(&db).unwrap();
    let first = store
        .claim(&root.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let ack = store
        .defer_ordinary_preview(&first.fence, 1, CHECKPOINT)
        .unwrap();
    wait_until(&raw, ack.eligible_at_ms);
    let (lost, _) = store
        .claim_deferred_ordinary_preview(&root.id, &worker, 1)
        .unwrap()
        .unwrap();
    wait_until(&raw, lost.lease_until_ms);
    assert_eq!(store.recover_expired(&root.id).unwrap(), Recovery::Ready);
    assert_eq!(
        store.cancel(&root.id).unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    assert!(matches!(root_state(&store, &root.id), TaskState::Cancelled));
    assert!(
        store
            .claim_deferred_ordinary_preview(&root.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
}

fn attempt_owners(raw: &Connection, task: &str) -> Vec<(i64, String, String)> {
    raw.prepare("SELECT epoch, state, deployment FROM attempt WHERE task = ?1 ORDER BY epoch")
        .unwrap()
        .query_map([task], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// Fence, stage, validate and activate one retained cut; returns the new
/// active identity of the copy at `target`.
fn restore(
    store: &mut SqliteTaskStore,
    source: &std::path::Path,
    target: &std::path::Path,
) -> flow_model::native_task::Deployment {
    let old = store.deployment().clone();
    store.deactivate_local_preview(&old.incarnation).unwrap();
    let staged =
        SqliteTaskStore::copy_local_preview(source, target, &old.incarnation, None).unwrap();
    assert_ne!(staged.incarnation, old.incarnation);
    let mut copy = SqliteTaskStore::open(target).unwrap();
    assert_eq!(
        copy.validate_local_preview_restore(&staged.incarnation, None)
            .unwrap(),
        staged
    );
    let active = copy
        .activate_local_preview_restore(&staged.incarnation, None)
        .unwrap();
    assert!(active != old && active != staged);
    active
}

/// Restore of re-entered checkpoint histories: a settled one whose middle
/// continuation expired, and one waiting to re-enter after a lost
/// continuation. Activation re-fences the re-entry under the new
/// incarnation; no lost or earlier fence regains authority.
#[test]
fn reentered_checkpoint_histories_restore_and_activate() {
    restores(true);
}

#[test]
fn unplaced_reentered_checkpoint_histories_restore_and_activate() {
    restores(false);
}

fn restores(placement: bool) {
    let scratch = Scratch::new(if placement {
        "restore"
    } else {
        "restore-unplaced"
    });
    // Settled after one expired continuation and an accepted re-entry.
    let source = scratch.0.join("settled.sqlite");
    let Placed {
        mut store,
        worker,
        root,
        child,
    } = setup(&source, LossPolicy::RetrySafe, placement);
    let raw = Connection::open(&source).unwrap();
    let first = store
        .claim(&root.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let ack = store
        .defer_ordinary_preview(&first.fence, 1, CHECKPOINT)
        .unwrap();
    wait_until(&raw, ack.eligible_at_ms);
    let (lost, _) = store
        .claim_deferred_ordinary_preview(&root.id, &worker, 1)
        .unwrap()
        .unwrap();
    wait_until(&raw, lost.lease_until_ms);
    assert_eq!(store.recover_expired(&root.id).unwrap(), Recovery::Ready);
    let (reentered, _) = store
        .claim_deferred_ordinary_preview(&root.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(reentered.fence.epoch, 3);
    let (done, bundle) = scalar(&reentered.fence, "local:settled", 14);
    let (done, bundle) = (
        Completion {
            commit: format!("local:{}", reentered.fence.attempt),
            ..done
        },
        bundle,
    );
    store.complete_bundle(&done, &bundle).unwrap();
    let dependent = store
        .claim(&child.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let (tail, tail_bundle) = scalar(&dependent.fence, "", 15);
    let tail = Completion {
        commit: format!("local:{}", dependent.fence.attempt),
        ..tail
    };
    store.complete_bundle(&tail, &tail_bundle).unwrap();
    let old = store.deployment().clone();
    let target = scratch.0.join("settled-copy.sqlite");
    let active = restore(&mut store, &source, &target);
    let copy_raw = Connection::open(&target).unwrap();
    assert_eq!(
        attempt_owners(&copy_raw, "root"),
        [
            (1, "deferred".into(), old.incarnation.clone()),
            (2, "expired".into(), old.incarnation.clone()),
            (3, "accepted".into(), old.incarnation.clone()),
        ]
    );
    let copy = SqliteTaskStore::open(&target).unwrap();
    assert_eq!(copy.deployment(), &active);
    assert_eq!(copy.lookup_ordinary_deferral(&root.id).unwrap(), Some(ack));
    assert!(matches!(
        root_state(&copy, &root.id),
        TaskState::Succeeded { .. }
    ));
    drop((store, copy));

    // Waiting to re-enter after its first continuation was lost.
    let source = scratch.0.join("waiting.sqlite");
    let Placed {
        mut store,
        worker,
        root,
        child,
    } = setup(&source, LossPolicy::RetrySafe, placement);
    let raw = Connection::open(&source).unwrap();
    let first = store
        .claim(&root.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let ack = store
        .defer_ordinary_preview(&first.fence, 1, CHECKPOINT)
        .unwrap();
    wait_until(&raw, ack.eligible_at_ms);
    let (lost, _) = store
        .claim_deferred_ordinary_preview(&root.id, &worker, 1)
        .unwrap()
        .unwrap();
    wait_until(&raw, lost.lease_until_ms);
    assert_eq!(store.recover_expired(&root.id).unwrap(), Recovery::Ready);
    let old = store.deployment().clone();
    let target = scratch.0.join("waiting-copy.sqlite");
    let active = restore(&mut store, &source, &target);
    let mut copy = SqliteTaskStore::open(&target).unwrap();
    // Activation did not hold the re-entry, and neither the writer nor the
    // lost continuation regains authority on the copy.
    assert!(matches!(
        root_state(&copy, &root.id),
        TaskState::Deferred { eligible_at_ms } if eligible_at_ms == lost.lease_until_ms
    ));
    let retained = copy.lookup_ordinary_deferral(&root.id).unwrap().unwrap();
    assert_eq!((&retained, &retained.writer.deployment), (&ack, &old));
    let (late, late_bundle) = scalar(&lost.fence, "late", 1);
    assert!(matches!(
        copy.complete_bundle(&late, &late_bundle),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        copy.defer_ordinary_preview(&first.fence, 1, CHECKPOINT),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        copy.claim_deferred_ordinary_preview(&root.id, &worker, MAX_LEASE_MS),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    // A replacement cohort of the new incarnation re-enters exactly once.
    let fresh = if placement {
        fresh_cohort(&mut copy, &root, &child)
    } else {
        copy.register_worker("fresh").unwrap()
    };
    let (next, bytes) = copy
        .claim_deferred_ordinary_preview(&root.id, &fresh, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!((next.fence.epoch, bytes.as_slice()), (3, CHECKPOINT));
    assert_eq!(next.fence.deployment, active);
    let (done, bundle) = scalar(&next.fence, "", 14);
    let done = Completion {
        commit: format!("local:{}", next.fence.attempt),
        ..done
    };
    copy.complete_bundle(&done, &bundle).unwrap();
    assert!(
        copy.claim_deferred_ordinary_preview(&root.id, &fresh, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let copy_raw = Connection::open(&target).unwrap();
    assert_eq!(
        attempt_owners(&copy_raw, "root"),
        [
            (1, "deferred".into(), old.incarnation.clone()),
            (2, "expired".into(), old.incarnation.clone()),
            (3, "accepted".into(), active.incarnation.clone()),
        ]
    );
    assert_eq!(accepted(&copy_raw, "root"), 1);
    // The fenced source keeps its waiting re-entry and stays inactive.
    assert_eq!(
        attempts(&raw, "root"),
        [(1, "deferred".into()), (2, "expired".into())]
    );
    assert_eq!(store.local_preview_recovery_status().unwrap(), (old, false));
}

fn fresh_cohort(copy: &mut SqliteTaskStore, root: &Invocation, child: &Invocation) -> String {
    let names = [root.id.task.clone(), child.id.task.clone()];
    let parents = [root.id.task.clone()];
    let tasks = [
        PreviewSubmission {
            invocation: root,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: child,
            predecessors: &parents,
            retry: None,
        },
    ];
    let bindings = names
        .iter()
        .map(|name| {
            (
                name.clone(),
                TaskPlacement {
                    runtime: None,
                    task: name.clone(),
                    capabilities: BTreeSet::new(),
                },
            )
        })
        .collect::<BTreeMap<_, _>>();
    let policy = PolicySnapshot {
        tasks: names.iter().cloned().collect(),
        workers: BTreeMap::from([(
            "fresh".to_owned(),
            WorkerFacts {
                slot: "fresh".into(),
                supported: names
                    .iter()
                    .map(|name| DefinitionRevision {
                        task: name.clone(),
                        revision: root.definition.clone(),
                    })
                    .collect(),
                ..WorkerFacts::default()
            },
        )]),
        ..PolicySnapshot::default()
    };
    let (_, workers) = copy
        .configure_local_preview_deferral(&tasks, &bindings, Some(1), &policy, &root.id)
        .unwrap();
    workers["fresh"].clone()
}
