//! Stock native claim, deferral and continuation on one disposable SQLite WAL.
#![cfg(target_os = "linux")]

use flow_core::worker_policy::{DefinitionRevision, WorkerFacts};
use flow_model::{
    identity::blob_digest,
    native_task::{
        Cancellation, Completion, Fence, Invocation, InvocationId, LossPolicy, MAX_LEASE_MS,
        OutcomeStatus, Recovery, Rejection, TaskCommands,
    },
    ordinary_retry::{RetryBackoff, RetryPolicy},
    preview_submission::PreviewSubmission,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::{
    CommandError, PlacementDenial, PolicySnapshot, SqliteTaskStore, TaskPlacement,
    local_preview::{NAMESPACE, RUN, output_contract},
};
use rusqlite::{Connection, params};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    os::unix::fs::DirBuilderExt,
    path::{Path, PathBuf},
    sync::Barrier,
    thread,
    time::{Duration, Instant},
};

const CHECKPOINT: &[u8] = br#"{"cursor":7,"poll":"pending"}"#;

struct Scratch(PathBuf);
impl Scratch {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "flow-store-deferral-{label}-{}",
            std::process::id()
        ));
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

fn task(name: &str) -> Invocation {
    let revision = blob_digest(b"ordinary deferral fixture");
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: name.into(),
        },
        definition: revision,
        inputs: blob_digest(name.as_bytes()),
        output_contract: output_contract(),
        loss_policy: LossPolicy::Hold,
    }
}

fn start(tasks: &[PreviewSubmission<'_>], path: &Path) -> (SqliteTaskStore, String) {
    let mut store = SqliteTaskStore::initialize(path, NAMESPACE).unwrap();
    store.submit_local_preview_plan(tasks).unwrap();
    let worker = store.register_worker("first").unwrap();
    (store, worker)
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
    while sql_clock(raw) < at {
        assert!(Instant::now() < stop, "SQLite clock did not reach wake");
        thread::sleep(Duration::from_millis(2));
    }
}

fn counts(raw: &Connection, task: &str) -> (i64, i64, i64, i64) {
    raw.query_row(
        "SELECT (SELECT count(*) FROM attempt WHERE task = ?1),
                (SELECT count(*) FROM attempt WHERE task = ?1 AND state = 'dispatch'),
                (SELECT count(*) FROM preview_retry_failure WHERE task = ?1),
                (SELECT count(*) FROM accepted WHERE task = ?1)",
        [task],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    )
    .unwrap()
}

#[test]
fn placed_deferral_keeps_the_admitted_writer_and_checks_current_continuation_authority() {
    let scratch = Scratch::new("placed");
    let db = scratch.db();
    let source = task("source");
    let tasks = [PreviewSubmission {
        invocation: &source,
        predecessors: &[],
        retry: None,
    }];
    let capabilities = BTreeSet::from(["poll".to_owned()]);
    let bindings = BTreeMap::from([(
        source.id.task.clone(),
        TaskPlacement {
            runtime: None,
            task: source.id.task.clone(),
            capabilities: capabilities.clone(),
        },
    )]);
    let policy = |slot: &str| PolicySnapshot {
        tasks: [source.id.task.clone()].into(),
        workers: BTreeMap::from([
            (
                slot.to_owned(),
                WorkerFacts {
                    slot: slot.to_owned(),
                    supported: [DefinitionRevision {
                        task: source.id.task.clone(),
                        revision: source.definition.clone(),
                    }]
                    .into(),
                    capabilities: capabilities.clone(),
                    ..WorkerFacts::default()
                },
            ),
            (
                "decoy".into(),
                WorkerFacts {
                    slot: "decoy".into(),
                    ..WorkerFacts::default()
                },
            ),
        ]),
        ..PolicySnapshot::default()
    };
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let (revision, workers) = store
        .configure_local_preview_deferral(&tasks, &bindings, None, &policy("first"), &source.id)
        .unwrap();
    let first = store
        .claim(&source.id, &workers["first"], MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let (replacement, enrolled) = store
        .configure_local_preview_deferral(
            &tasks,
            &bindings,
            Some(revision),
            &policy("replacement"),
            &source.id,
        )
        .unwrap();
    assert_eq!((revision, replacement), (1, 2));
    let ack = store
        .defer_ordinary_preview(&first.fence, 1_000, CHECKPOINT)
        .unwrap();
    assert_eq!(ack.writer, first.fence);
    assert!(matches!(
        store.configure_local_preview(&tasks, &bindings, Some(replacement), &policy("omitted")),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(
        store
            .claim_deferred_ordinary_preview(&source.id, &enrolled["replacement"], MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let raw = Connection::open(&db).unwrap();
    assert_eq!(counts(&raw, "source"), (1, 0, 0, 0));
    wait_until(&raw, ack.eligible_at_ms);
    assert!(matches!(
        store.claim_deferred_ordinary_preview(&source.id, &workers["first"], MAX_LEASE_MS),
        Err(CommandError::PlacementDenied(
            PlacementDenial::WorkerNotAccepted
        ))
    ));
    assert!(matches!(
        store.claim_deferred_ordinary_preview(&source.id, &enrolled["decoy"], MAX_LEASE_MS),
        Err(CommandError::PlacementDenied(
            PlacementDenial::Incompatible(_)
        ))
    ));
    assert!(
        store
            .claim(&source.id, &enrolled["replacement"], MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let (next, bytes) = store
        .claim_deferred_ordinary_preview(&source.id, &enrolled["replacement"], MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(next.fence.epoch, 2);
    assert_ne!(next.fence.attempt, first.fence.attempt);
    assert_eq!(bytes, CHECKPOINT);
    let pins = raw
        .prepare("SELECT placement_revision FROM attempt ORDER BY epoch")
        .unwrap()
        .query_map([], |row| row.get::<_, i64>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(pins, [1, 2]);
    assert_eq!(
        store.lookup_ordinary_deferral(&source.id).unwrap(),
        Some(ack)
    );
}

#[test]
fn cooperative_end_survives_reopen_and_exactly_one_successor_uses_checkpoint() {
    let scratch = Scratch::new("ordinary");
    let db = scratch.db();
    let (source, independent, dependent) = (task("source"), task("independent"), task("child"));
    let parents = [source.id.task.clone()];
    let (mut first_store, worker) = start(
        &[
            PreviewSubmission {
                invocation: &source,
                predecessors: &[],
                retry: None,
            },
            PreviewSubmission {
                invocation: &independent,
                predecessors: &[],
                retry: None,
            },
            PreviewSubmission {
                invocation: &dependent,
                predecessors: &parents,
                retry: None,
            },
        ],
        &db,
    );
    let raw = Connection::open(&db).unwrap();
    let version: i32 = raw
        .pragma_query_value(None, "user_version", |r| r.get(0))
        .unwrap();
    assert_eq!(version, 106);
    let first = first_store
        .claim(&source.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let mut peer = SqliteTaskStore::open(&db).unwrap();
    let second_worker = peer.register_worker("peer").unwrap();
    assert!(
        peer.claim_deferred_ordinary_preview(&source.id, &second_worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );

    // Trusted in-process body returns progress, not a scalar success. It runs
    // outside both native write transactions and does not stage any outcomes.
    let body = || {
        format!(
            r#"{{"cursor":{},"poll":"pending"}}"#,
            [2, 5].iter().sum::<i64>()
        )
    };
    let payload = body();
    assert_eq!(payload.as_bytes(), CHECKPOINT);
    let delay = 3_000;
    let ack = first_store
        .defer_ordinary_preview(&first.fence, delay, payload.as_bytes())
        .unwrap();
    assert_eq!(ack.writer, first.fence);
    assert_eq!(
        peer.lookup_ordinary_deferral(&source.id).unwrap(),
        Some(ack.clone())
    );
    assert_eq!(
        peer.next_deferred_ordinary_preview_wake(&source.id)
            .unwrap(),
        Some(ack.eligible_at_ms)
    );
    assert_eq!(counts(&raw, "source"), (1, 0, 0, 0));
    assert_eq!(counts(&raw, "child"), (0, 0, 0, 0));
    assert!(peer.pending_outcomes(16).unwrap().is_empty());
    assert_eq!(
        peer.ready(None, 16).unwrap().ready,
        std::slice::from_ref(&independent.id)
    );
    assert_eq!(
        peer.recover_expired(&source.id).unwrap(),
        Recovery::NotExpired
    );
    assert!(
        peer.claim(&dependent.id, &second_worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    // The original slot can do independent work while the original segment waits.
    let separate = first_store
        .claim(&independent.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let (done, independent_bundle) = scalar(&separate.fence, "independent", 1);
    first_store
        .complete_bundle(&done, &independent_bundle)
        .unwrap();
    assert_eq!(peer.pending_outcomes(16).unwrap(), ["independent"]);
    drop((first_store, peer, raw));

    let mut peer = SqliteTaskStore::open(&db).unwrap();
    let peer_worker = peer.register_worker("fresh-peer").unwrap();
    let raw = Connection::open(&db).unwrap();
    assert_eq!(
        peer.defer_ordinary_preview(&first.fence, delay, CHECKPOINT)
            .unwrap(),
        ack
    );
    assert!(matches!(
        peer.defer_ordinary_preview(&first.fence, delay + 1, CHECKPOINT),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(matches!(
        peer.defer_ordinary_preview(&first.fence, delay, br#"{"cursor":8}"#),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    let mut stale = first.fence.clone();
    stale.worker_incarnation = peer_worker.clone();
    assert!(matches!(
        peer.defer_ordinary_preview(&stale, delay, CHECKPOINT),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let (stale_done, bundle) = scalar(&first.fence, "old-terminal", 9);
    assert!(matches!(
        peer.complete_bundle(&stale_done, &bundle),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        peer.renew(&first.fence, MAX_LEASE_MS),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(matches!(
        peer.record_preview_retry(&first.fence),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(peer.local_preview_snapshot().unwrap().iter().any(|task| {
        task.name == source.id.task
            && matches!(task.state, flow_store::native_task::local_preview::TaskState::Deferred {
                eligible_at_ms
            } if eligible_at_ms == ack.eligible_at_ms)
    }));
    assert!(
        peer.activate_placement(None, &PolicySnapshot::default())
            .is_err()
    );
    assert!(sql_clock(&raw) < ack.eligible_at_ms);
    assert!(
        peer.claim_deferred_ordinary_preview(&source.id, &peer_worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert_eq!(counts(&raw, "source"), (1, 0, 0, 0));

    wait_until(&raw, ack.eligible_at_ms);
    assert!(!peer.ready(None, 16).unwrap().ready.contains(&source.id));
    assert!(
        peer.claim(&source.id, &peer_worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let mut competitor = SqliteTaskStore::open(&db).unwrap();
    let competitor_worker = competitor.register_worker("fresh-competitor").unwrap();
    let gate = Barrier::new(2);
    let (left, right) = thread::scope(|scope| {
        let competitor = scope.spawn(|| {
            gate.wait();
            competitor
                .claim_deferred_ordinary_preview(&source.id, &competitor_worker, MAX_LEASE_MS)
                .unwrap()
        });
        gate.wait();
        let left = peer
            .claim_deferred_ordinary_preview(&source.id, &peer_worker, MAX_LEASE_MS)
            .unwrap();
        (left, competitor.join().unwrap())
    });
    assert_ne!(left.is_some(), right.is_some());
    let (second, bytes) = left.or(right).unwrap();
    assert_eq!(second.fence.epoch, 2);
    assert_eq!(second.invocation, first.invocation);
    assert_eq!(bytes, CHECKPOINT);
    assert_eq!(counts(&raw, "source"), (2, 1, 0, 0));
    assert!(
        peer.claim(&dependent.id, &peer_worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(!peer.record_preview_retry(&second.fence).unwrap());
    assert!(matches!(
        peer.defer_ordinary_preview(&second.fence, delay, CHECKPOINT),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    let state: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(state["poll"], "pending");
    let (effect, outcome) = scalar(
        &second.fence,
        "source-success",
        state["cursor"].as_i64().unwrap() * 2,
    );
    peer.complete_bundle(&effect, &outcome).unwrap();
    let dependent = peer
        .claim(&dependent.id, &peer_worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(dependent.predecessors[0].commit, effect.commit);
    assert_eq!(dependent.predecessors[0].outcome, effect.outcome);
    assert_eq!(peer.lookup_bundle(&effect.commit).unwrap(), Some(outcome));
    assert_eq!(
        peer.defer_ordinary_preview(&first.fence, delay, CHECKPOINT)
            .unwrap(),
        ack
    );
    assert!(
        peer.claim_deferred_ordinary_preview(&source.id, &peer_worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert_eq!(counts(&raw, "source"), (2, 0, 0, 1));
    assert_eq!(
        peer.pending_outcomes(16).unwrap(),
        ["independent", "source-success"]
    );
}

#[test]
fn classified_retry_keeps_its_ordinal_delay_and_original_checkpoint() {
    let scratch = Scratch::new("retry");
    let db = scratch.db();
    let target = task("retry");
    let policy = RetryPolicy {
        delay_ms: 1_000,
        max_retries: 2,
        backoff: RetryBackoff::Exponential,
    };
    let (mut store, worker) = start(
        &[PreviewSubmission {
            invocation: &target,
            predecessors: &[],
            retry: Some(policy),
        }],
        &db,
    );
    let raw = Connection::open(&db).unwrap();
    let first = store
        .claim(&target.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let deferral = store
        .defer_ordinary_preview(&first.fence, 1, CHECKPOINT)
        .unwrap();
    wait_until(&raw, deferral.eligible_at_ms);
    let (second, bytes) = store
        .claim_deferred_ordinary_preview(&target.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(second.fence.epoch, 2);
    assert_eq!(bytes, CHECKPOINT);
    assert_eq!(counts(&raw, "retry"), (2, 1, 0, 0));
    assert!(store.record_preview_retry(&second.fence).unwrap());
    let times = |raw: &Connection, epoch: i64| -> (i64, i64) {
        raw.query_row(
            "SELECT failed_at_ms,eligible_at_ms FROM preview_retry_failure WHERE task = ?1 AND epoch = ?2",
            params!["retry",epoch], |r| Ok((r.get(0)?,r.get(1)?)),
        ).unwrap()
    };
    let (failed, eligible) = times(&raw, 2);
    assert_eq!(eligible, policy.eligible_for_retry(failed, 1).unwrap());
    assert_eq!(counts(&raw, "retry"), (2, 0, 1, 0));
    drop((store, raw));

    let mut store = SqliteTaskStore::open(&db).unwrap();
    let raw = Connection::open(&db).unwrap();
    let worker = store.register_worker("reopened").unwrap();
    assert!(store.record_preview_retry(&second.fence).unwrap());
    assert_eq!(
        store.lookup_ordinary_deferral(&target.id).unwrap(),
        Some(deferral.clone())
    );
    assert_eq!(times(&raw, 2), (failed, eligible));
    assert_eq!(
        store
            .next_deferred_ordinary_preview_wake(&target.id)
            .unwrap(),
        Some(eligible)
    );
    assert!(sql_clock(&raw) < eligible);
    assert!(
        store
            .claim_deferred_ordinary_preview(&target.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .claim(&target.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert_eq!(counts(&raw, "retry"), (2, 0, 1, 0));
    wait_until(&raw, eligible);
    assert!(
        store
            .claim(&target.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    let (third, bytes) = store
        .claim_deferred_ordinary_preview(&target.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(third.fence.epoch, 3);
    assert_eq!(bytes, CHECKPOINT);
    assert!(store.record_preview_retry(&third.fence).unwrap());
    let (failed, eligible) = times(&raw, 3);
    assert_eq!(eligible, policy.eligible_for_retry(failed, 2).unwrap());
    wait_until(&raw, eligible);
    let (fourth, bytes) = store
        .claim_deferred_ordinary_preview(&target.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(fourth.fence.epoch, 4);
    assert_eq!(bytes, CHECKPOINT);
    assert!(!store.record_preview_retry(&fourth.fence).unwrap());
    let (done, bundle) = scalar(&fourth.fence, "retried-success", 7);
    store.complete_bundle(&done, &bundle).unwrap();
    assert!(
        store
            .claim_deferred_ordinary_preview(&target.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert_eq!(counts(&raw, "retry"), (4, 0, 2, 1));
}

#[test]
fn failed_deferral_rolls_back_and_unknown_loss_cannot_arm_it() {
    let scratch = Scratch::new("rollback");
    let db = scratch.db();
    let target = task("target");
    let (mut store, worker) = start(
        &[PreviewSubmission {
            invocation: &target,
            predecessors: &[],
            retry: Some(RetryPolicy::fixed(1)),
        }],
        &db,
    );
    let raw = Connection::open(&db).unwrap();
    let first = store
        .claim(&target.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    for invalid in [
        b"null".as_slice(),
        br#"{"cursor":7,"cursor":8}"#,
        br#"{ "cursor":7}"#,
    ] {
        assert!(matches!(
            store.defer_ordinary_preview(&first.fence, 1, invalid),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
    }
    assert!(matches!(
        store.defer_ordinary_preview(&first.fence, 1, &vec![b'{'; 4097]),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    assert!(matches!(
        store.defer_ordinary_preview(&first.fence, 0, CHECKPOINT),
        Err(CommandError::Rejected(Rejection::Invalid))
    ));
    raw.execute_batch(
        "CREATE TRIGGER force_deferral_rollback BEFORE UPDATE OF state ON invocation
         WHEN OLD.state = 'claimed' AND NEW.state = 'ready'
         BEGIN SELECT RAISE(ABORT, 'ordinary deferral fixture rollback'); END;",
    )
    .unwrap();
    assert!(matches!(
        store.defer_ordinary_preview(&first.fence, 1, CHECKPOINT),
        Err(CommandError::Sqlite(_))
    ));
    raw.execute_batch("DROP TRIGGER force_deferral_rollback")
        .unwrap();
    assert_eq!(counts(&raw, "target"), (1, 1, 0, 0));
    assert!(
        store
            .lookup_ordinary_deferral(&target.id)
            .unwrap()
            .is_none()
    );
    assert!(store.renew(&first.fence, MAX_LEASE_MS).is_ok());

    // Expire only the fault-injection lease. No fixture writes are used by either
    // of the positive timing/reopen sequences.
    raw.execute(
        "UPDATE attempt SET deadline = 1 WHERE id = ?1",
        [&first.fence.attempt],
    )
    .unwrap();
    assert!(matches!(
        store.defer_ordinary_preview(&first.fence, 1, CHECKPOINT),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert_eq!(store.recover_expired(&target.id).unwrap(), Recovery::Held);
    drop(store);
    let mut store = SqliteTaskStore::open(&db).unwrap();
    assert!(matches!(
        store.defer_ordinary_preview(&first.fence, 1, CHECKPOINT),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(
        store
            .claim(&target.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .claim_deferred_ordinary_preview(&target.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert_eq!(counts(&raw, "target"), (1, 0, 0, 0));
}

#[test]
fn original_cutoff_and_waiting_cancellation_cannot_be_rearmed() {
    let scratch = Scratch::new("cutoff");
    let db = scratch.db();
    let mut store = SqliteTaskStore::initialize(&db, NAMESPACE).unwrap();
    let raw = Connection::open(&db).unwrap();
    let (wait, cancel, capped) = (task("wait"), task("cancel"), task("capped"));
    let cutoff = sql_clock(&raw) + 1_500;
    store
        .submit_local_preview_plan_with_deadlines(
            &[
                PreviewSubmission {
                    invocation: &wait,
                    predecessors: &[],
                    retry: None,
                },
                PreviewSubmission {
                    invocation: &cancel,
                    predecessors: &[],
                    retry: None,
                },
                PreviewSubmission {
                    invocation: &capped,
                    predecessors: &[],
                    retry: Some(RetryPolicy::fixed(60_000)),
                },
            ],
            None,
            &[],
            &BTreeMap::from([
                (wait.id.task.clone(), cutoff),
                (capped.id.task.clone(), cutoff),
            ]),
        )
        .unwrap();
    let worker = store.register_worker("worker").unwrap();
    let first = store
        .claim(&wait.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(first.lease_until_ms, cutoff);
    assert!(matches!(
        store.defer_ordinary_preview(&first.fence, 60_000, CHECKPOINT),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(store.lookup_ordinary_deferral(&wait.id).unwrap().is_none());
    let waiting = store
        .defer_ordinary_preview(&first.fence, 1, CHECKPOINT)
        .unwrap();

    let first_capped = store
        .claim(&capped.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let capped_wake = store
        .defer_ordinary_preview(&first_capped.fence, 1, CHECKPOINT)
        .unwrap();
    wait_until(&raw, capped_wake.eligible_at_ms);
    let (resumed, bytes) = store
        .claim_deferred_ordinary_preview(&capped.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(bytes, CHECKPOINT);
    assert_eq!(resumed.lease_until_ms, cutoff);
    assert!(store.record_preview_retry(&resumed.fence).unwrap());
    let retry_wake = store
        .next_deferred_ordinary_preview_wake(&capped.id)
        .unwrap()
        .unwrap();
    assert!(retry_wake > cutoff);

    let first = store
        .claim(&cancel.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let cancelled = store
        .defer_ordinary_preview(&first.fence, 1, CHECKPOINT)
        .unwrap();
    let mut peer = SqliteTaskStore::open(&db).unwrap();
    assert_eq!(
        peer.cancel(&cancel.id).unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    assert_eq!(
        peer.cancel(&cancel.id).unwrap(),
        Cancellation::CancelledBeforeDispatch
    );
    wait_until(&raw, cutoff);
    assert_eq!(
        peer.defer_ordinary_preview(&first.fence, 1, CHECKPOINT)
            .unwrap(),
        cancelled
    );
    assert_eq!(
        peer.lookup_ordinary_deferral(&wait.id).unwrap(),
        Some(waiting)
    );
    assert_eq!(
        peer.next_deferred_ordinary_preview_wake(&capped.id)
            .unwrap(),
        Some(retry_wake)
    );
    assert!(
        peer.claim_deferred_ordinary_preview(&capped.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert_eq!(counts(&raw, "capped"), (2, 0, 1, 0));
    for task in [wait, cancel] {
        assert!(
            peer.claim(&task.id, &worker, MAX_LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert!(
            peer.claim_deferred_ordinary_preview(&task.id, &worker, MAX_LEASE_MS)
                .unwrap()
                .is_none()
        );
        assert_eq!(counts(&raw, &task.id.task), (1, 0, 0, 0));
    }
    peer.deactivate().unwrap();
    let copy = scratch.0.join("restore.sqlite");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&db, &copy),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
    assert!(!copy.exists());
    assert!(matches!(
        peer.activate_restored(),
        Err(CommandError::Rejected(Rejection::Conflict))
    ));
}

#[test]
fn checkpoint_cannot_escape_failed_claim_commit_or_replace_a_lost_successor() {
    let scratch = Scratch::new("lost-reply");
    let db = scratch.db();
    let target = task("target");
    let (mut store, worker) = start(
        &[PreviewSubmission {
            invocation: &target,
            predecessors: &[],
            retry: Some(RetryPolicy::fixed(1)),
        }],
        &db,
    );
    let raw = Connection::open(&db).unwrap();
    let first = store
        .claim(&target.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let ack = store
        .defer_ordinary_preview(&first.fence, 1, CHECKPOINT)
        .unwrap();
    wait_until(&raw, ack.eligible_at_ms);

    // A real deferred FK error occurs at COMMIT, after attempt INSERT and
    // checkpoint selection succeeded. No fence or checkpoint escapes the error.
    raw.execute_batch(
        "CREATE TABLE fixture_parent(id INTEGER PRIMARY KEY);
         CREATE TABLE fixture_child(id INTEGER REFERENCES fixture_parent(id) DEFERRABLE INITIALLY DEFERRED);
         CREATE TRIGGER fixture_claim_commit AFTER INSERT ON attempt
         WHEN NEW.epoch = 2 BEGIN INSERT INTO fixture_child VALUES (1); END;"
    ).unwrap();
    let Err(CommandError::Sqlite(error)) =
        store.claim_deferred_ordinary_preview(&target.id, &worker, MAX_LEASE_MS)
    else {
        panic!("claim must fail at commit without returning an admission");
    };
    assert_eq!(
        error.sqlite_error().unwrap().extended_code,
        rusqlite::ffi::SQLITE_CONSTRAINT_FOREIGNKEY
    );
    assert_eq!(counts(&raw, "target"), (1, 0, 0, 0));
    raw.execute_batch(
        "DROP TRIGGER fixture_claim_commit; DROP TABLE fixture_child; DROP TABLE fixture_parent;",
    )
    .unwrap();

    let (dispatched, bytes) = store
        .claim_deferred_ordinary_preview(&target.id, &worker, 1)
        .unwrap()
        .unwrap();
    assert_eq!(dispatched.fence.epoch, 2);
    assert_eq!(bytes, CHECKPOINT);
    // Discard the admission as a simulated reply loss after a real commit.
    drop((store, bytes));
    let mut reopened = SqliteTaskStore::open(&db).unwrap();
    let fresh = reopened.register_worker("reopened").unwrap();
    wait_until(&raw, dispatched.lease_until_ms);
    assert_eq!(
        reopened.recover_expired(&target.id).unwrap(),
        Recovery::Held
    );
    assert_eq!(
        reopened
            .defer_ordinary_preview(&first.fence, 1, CHECKPOINT)
            .unwrap(),
        ack
    );
    assert!(matches!(
        reopened.record_preview_retry(&dispatched.fence),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(
        reopened
            .next_deferred_ordinary_preview_wake(&target.id)
            .unwrap()
            .is_none()
    );
    assert!(
        reopened
            .claim(&target.id, &fresh, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(
        reopened
            .claim_deferred_ordinary_preview(&target.id, &fresh, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert_eq!(counts(&raw, "target"), (2, 0, 0, 0));
}

#[test]
fn missing_or_corrupt_state_cannot_open_an_ordinary_claim() {
    let scratch = Scratch::new("missing");
    let db = scratch.db();
    let target = task("target");
    let (mut store, worker) = start(
        &[PreviewSubmission {
            invocation: &target,
            predecessors: &[],
            retry: None,
        }],
        &db,
    );
    let first = store
        .claim(&target.id, &worker, MAX_LEASE_MS)
        .unwrap()
        .unwrap();
    let wake = store
        .defer_ordinary_preview(&first.fence, 1, CHECKPOINT)
        .unwrap();
    let raw = Connection::open(&db).unwrap();
    wait_until(&raw, wake.eligible_at_ms);
    assert!(
        raw.execute("UPDATE ordinary_deferral SET checkpoint = x'7b7d'", [])
            .is_err()
    );
    raw.execute_batch("DROP TRIGGER ordinary_deferral_no_update; UPDATE ordinary_deferral SET checkpoint = x'7b7d';").unwrap();
    assert!(matches!(
        store.claim_deferred_ordinary_preview(&target.id, &worker, MAX_LEASE_MS),
        Err(CommandError::Format)
    ));
    assert!(
        store
            .claim(&target.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    raw.execute_batch("DROP TRIGGER ordinary_deferral_no_delete; DELETE FROM ordinary_deferral;")
        .unwrap();
    assert!(matches!(
        store.claim_deferred_ordinary_preview(&target.id, &worker, MAX_LEASE_MS),
        Err(CommandError::Format)
    ));
    assert!(
        store
            .claim(&target.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    raw.execute_batch("DROP TRIGGER ordinary_deferral_closed_attempt_update; UPDATE attempt SET state = 'expired';").unwrap();
    assert!(
        store
            .claim_deferred_ordinary_preview(&target.id, &worker, MAX_LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(matches!(
        store.claim(&target.id, &worker, MAX_LEASE_MS),
        Err(CommandError::Format)
    ));
    assert_eq!(counts(&raw, "target"), (1, 0, 0, 0));
    assert!(SqliteTaskStore::open(&db).is_err());
}
