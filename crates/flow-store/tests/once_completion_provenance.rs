use flow_model::{
    identity::blob_digest,
    native_hold::{HoldDetails, HoldReason},
    native_task::{
        Cancellation, Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, Rejection,
        TaskCommands,
    },
    protected_admission::{StableKey, WriteScope, WriteSet},
};
use flow_store::native_task::{CommandError, SqliteTaskStore};
use std::{
    fs,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

const SPACE: &str = "space";
const LEASE_MS: u32 = 60_000;

struct Scratch(PathBuf);

impl Scratch {
    fn new(label: &str) -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "flow-store-once-provenance-{label}-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn database(&self) -> PathBuf {
        self.0.join("native.sqlite")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }
}

fn key(value: &str) -> StableKey {
    StableKey::new(value).unwrap()
}

fn writes(scopes: &[WriteScope]) -> WriteSet {
    WriteSet::new(key(SPACE), scopes).unwrap()
}

fn scopes() -> [WriteScope; 3] {
    [
        WriteScope::Asset {
            asset: key("orders"),
            partition: Some(key("today")),
        },
        WriteScope::Asset {
            asset: key("summary"),
            partition: None,
        },
        WriteScope::Resource(key("staging")),
    ]
}

fn invocation(task: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: "run".into(),
            revision: "revision".into(),
            task: task.into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"inputs"),
        output_contract: blob_digest(b"ordinary-result"),
        loss_policy: LossPolicy::Hold,
    }
}

fn reserve(store: &mut SqliteTaskStore, worker: &str) -> Completion {
    let plan = invocation("once");
    store.submit_gated_once(&plan, &writes(&scopes())).unwrap();
    let fence = store
        .reserve_gated_once(&plan.id, worker, LEASE_MS)
        .unwrap()
        .unwrap();
    Completion {
        fence,
        commit: "original-result".into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"prepared successful result"),
    }
}

fn cancel_to_hold(store: &mut SqliteTaskStore, original: &Completion) -> HoldDetails {
    let id = &original.fence.invocation;
    assert_eq!(store.cancel(id).unwrap(), Cancellation::HeldForRecovery);
    let hold = store.inspect_hold(id).unwrap().unwrap();
    assert_eq!(hold.summary.attempt, original.fence.attempt);
    assert_eq!(hold.summary.epoch, original.fence.epoch);
    assert_eq!(hold.summary.reason, HoldReason::CancelledAfterAdmission);
    assert_eq!(hold.writes, writes(&scopes()));
    hold
}

#[track_caller]
fn assert_rejected<T: std::fmt::Debug>(result: Result<T, CommandError>, reason: Rejection) {
    assert!(
        matches!(&result, Err(CommandError::Rejected(actual)) if actual == &reason),
        "expected {reason:?}, got {result:?}"
    );
}

#[test]
fn recording_requires_authorization_and_replays_only_the_exact_live_completion() {
    let scratch = Scratch::new("record");
    let mut store = SqliteTaskStore::initialize(&scratch.database(), SPACE).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let original = reserve(&mut store, &worker);

    assert_rejected(
        store.record_once_completion_provenance(&original),
        Rejection::Conflict,
    );
    assert!(store.authorize_gated_dispatch(&original.fence).unwrap());
    assert!(store.record_once_completion_provenance(&original).unwrap());
    assert!(!store.record_once_completion_provenance(&original).unwrap());

    let changed_outcome = Completion {
        outcome: blob_digest(b"different prepared result"),
        ..original.clone()
    };
    let changed_commit = Completion {
        commit: "different-commit".into(),
        ..original.clone()
    };
    for substitute in [&changed_outcome, &changed_commit] {
        assert_rejected(
            store.record_once_completion_provenance(substitute),
            Rejection::Conflict,
        );
    }
    assert!(!store.record_once_completion_provenance(&original).unwrap());
    assert_eq!(store.lookup(&original.commit).unwrap(), None);
}

#[test]
fn an_unacknowledged_record_survives_reopen_and_is_readable_only_for_the_exact_hold() {
    let scratch = Scratch::new("ack-loss");
    let path = scratch.database();
    let mut store = SqliteTaskStore::initialize(&path, SPACE).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let original = reserve(&mut store, &worker);
    assert!(store.authorize_gated_dispatch(&original.fence).unwrap());
    // The producer never acts on the fresh/replay response or accepts a result.
    let _ = store.record_once_completion_provenance(&original).unwrap();
    drop(store);

    let mut store = SqliteTaskStore::open(&path).unwrap();
    let hold = cancel_to_hold(&mut store, &original);
    assert_rejected(
        store.record_once_completion_provenance(&original),
        Rejection::Stale,
    );

    let reader = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(
        reader.lookup_once_completion_provenance(&hold).unwrap(),
        Some(original.clone())
    );
    let mut wrong_generation = hold.clone();
    wrong_generation.summary.generation += 1;
    let mut wrong_attempt = hold.clone();
    wrong_attempt.summary.attempt = "another-attempt".into();
    let mut partial_scopes = hold.clone();
    partial_scopes.writes = writes(&scopes()[..2]);
    for different_hold in [wrong_generation, wrong_attempt, partial_scopes] {
        assert_eq!(
            reader
                .lookup_once_completion_provenance(&different_hold)
                .unwrap(),
            None
        );
    }
    assert_eq!(reader.lookup(&original.commit).unwrap(), None);
    assert_eq!(
        reader.inspect_hold(&original.fence.invocation).unwrap(),
        Some(hold)
    );

    // Passive attribution leaves every declared write scope blocked, not just
    // the asset scopes that carry once guards.
    for (task, scope) in ["overlap-orders", "overlap-summary", "overlap-staging"]
        .into_iter()
        .zip(scopes())
    {
        let other = invocation(task);
        store.submit_scoped(&other, &writes(&[scope])).unwrap();
        assert!(store.claim(&other.id, &worker, LEASE_MS).unwrap().is_none());
    }
}

#[test]
fn authorization_alone_leaves_no_evidence_and_a_hold_cannot_backfill_it() {
    let scratch = Scratch::new("absent");
    let mut store = SqliteTaskStore::initialize(&scratch.database(), SPACE).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let original = reserve(&mut store, &worker);
    assert!(store.authorize_gated_dispatch(&original.fence).unwrap());
    let hold = cancel_to_hold(&mut store, &original);
    assert_eq!(
        store.lookup_once_completion_provenance(&hold).unwrap(),
        None
    );
    assert_rejected(
        store.record_once_completion_provenance(&original),
        Rejection::Stale,
    );
    assert_eq!(
        store.lookup_once_completion_provenance(&hold).unwrap(),
        None
    );
}

#[test]
fn restore_retains_exact_provenance_and_refuses_a_changed_binding() {
    let scratch = Scratch::new("restore");
    let path = scratch.database();
    let restored_path = path.with_file_name("restored.sqlite");
    let mut store = SqliteTaskStore::initialize(&path, SPACE).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let original = reserve(&mut store, &worker);
    assert!(store.authorize_gated_dispatch(&original.fence).unwrap());
    assert!(store.record_once_completion_provenance(&original).unwrap());
    let hold = cancel_to_hold(&mut store, &original);
    store.deactivate().unwrap();

    let mut restored = SqliteTaskStore::restore_inactive(&path, &restored_path).unwrap();
    assert_ne!(
        restored.activate_restored().unwrap(),
        original.fence.deployment
    );
    let reader = SqliteTaskStore::open_read_only(&restored_path).unwrap();
    assert_eq!(
        reader.lookup_once_completion_provenance(&hold).unwrap(),
        Some(original.clone())
    );

    let db = rusqlite::Connection::open(&path).unwrap();
    assert_eq!(
        db.execute(
            "UPDATE once_completion_provenance SET outcome = ?1 WHERE attempt = ?2",
            rusqlite::params![blob_digest(b"changed"), original.fence.attempt]
        )
        .unwrap(),
        1
    );
    let invalid_path = path.with_file_name("invalid.sqlite");
    assert!(matches!(
        SqliteTaskStore::restore_inactive(&path, &invalid_path),
        Err(CommandError::Format)
    ));
    assert!(!invalid_path.exists());
}

#[test]
fn native_acceptance_conflicts_with_a_different_recorded_completion() {
    let scratch = Scratch::new("acceptance");
    let mut store = SqliteTaskStore::initialize(&scratch.database(), SPACE).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let original = reserve(&mut store, &worker);
    assert!(store.authorize_gated_dispatch(&original.fence).unwrap());
    assert!(store.record_once_completion_provenance(&original).unwrap());

    let changed_outcome = Completion {
        outcome: blob_digest(b"substituted result"),
        ..original.clone()
    };
    let changed_commit = Completion {
        commit: "substituted-result".into(),
        ..original.clone()
    };
    for substitute in [&changed_outcome, &changed_commit] {
        assert_rejected(store.complete(substitute), Rejection::Conflict);
        assert_eq!(store.lookup(&substitute.commit).unwrap(), None);
    }
    assert_eq!(store.lookup(&original.commit).unwrap(), None);

    let accepted = store.complete(&original).unwrap();
    assert_eq!(accepted.completion, original);
    assert_eq!(store.lookup(&original.commit).unwrap(), Some(accepted));
}
