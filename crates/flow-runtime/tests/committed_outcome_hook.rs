//! Private format-70 ordinary hook journey and source operator process tests.

#![cfg(target_os = "linux")]

#[path = "../examples/outcome_hook/adapter.rs"]
mod adapter;
#[path = "committed_outcome_hook/process.rs"]
mod process;

use adapter::OutcomeHook;
use flow_model::{
    identity::blob_digest,
    native_task::{
        Cancellation, Completion, Invocation, InvocationId, LossPolicy, OutcomeStatus, Rejection,
        TaskCommands,
    },
    native_trigger::{CatalogTaskCut, TriggerCursor},
};
use flow_runtime::native_worker::run_ordinary;
use flow_store::native_task::{CommandError, SqliteTaskStore};
use std::{cell::Cell, fs, os::unix::fs::DirBuilderExt, path::PathBuf};

const LEASE_MS: u32 = 60_000;

struct Fixture {
    root: PathBuf,
    producer: Invocation,
    target: CatalogTaskCut,
}

impl Fixture {
    fn new(name: &str) -> Self {
        let mut root = std::env::temp_dir();
        root.push(format!("rustflow-hook-{name}-{}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        Self {
            root,
            producer: Invocation {
                id: InvocationId {
                    run: "original-run".into(),
                    revision: "producer-v1".into(),
                    task: "producer".into(),
                },
                definition: blob_digest(b"independently configured native producer"),
                inputs: blob_digest(b"[]"),
                output_contract: blob_digest(b"native ordinary boolean"),
                loss_policy: LossPolicy::Hold,
            },
            target: CatalogTaskCut {
                task: "notification".into(),
                definition: blob_digest(b"independently configured notification"),
                inputs: blob_digest(b"[]"),
                output_contract: blob_digest(b"native notification outcome"),
            },
        }
    }

    fn db(&self) -> PathBuf {
        self.root.join("tasks.sqlite")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn assert_no_request(hook: &OutcomeHook<'_>, store: &SqliteTaskStore) {
    assert_eq!(hook.record().unwrap(), None);
    assert_eq!(hook.deliver().unwrap(), None);
    assert_eq!(
        store.trigger_cursor(hook.trigger()).unwrap(),
        TriggerCursor::default()
    );
    assert!(store.discover_trigger_requests(0, 2).unwrap().is_empty());
}

#[test]
fn committed_success_replays_one_independent_failed_notification() {
    let fixture = Fixture::new("accepted");
    let db = fixture.db();
    let mut store = SqliteTaskStore::initialize(&db, "outcome-hook").unwrap();
    let deployment = store.deployment().clone();
    let source = &fixture.producer.id;
    let hook = OutcomeHook::new(&db, &deployment, source, &fixture.target).unwrap();
    assert_no_request(&hook, &store); // exact configured producer unavailable
    store.submit(&fixture.producer).unwrap();
    let producer_worker = store.register_worker("producer-worker").unwrap();
    assert_no_request(&hook, &store); // submitted but never dispatched

    let observed_body = Cell::new(0);
    let accepted = run_ordinary(
        &mut store,
        source,
        &producer_worker,
        LEASE_MS,
        |admission| {
            assert_eq!(admission.invocation, fixture.producer);
            observed_body.set(observed_body.get() + 1);
            false
        },
        |value| {
            let bytes = serde_json::to_vec(value)?;
            // The body returned and exact result bytes exist, but there is no
            // native acceptance yet. A different connection cannot deliver.
            let peer = SqliteTaskStore::open_read_only(&db).unwrap();
            assert_no_request(&hook, &peer);
            Ok::<_, serde_json::Error>(bytes)
        },
    )
    .unwrap()
    .unwrap();
    assert_eq!(observed_body.get(), 1);
    let original = accepted.receipt.completion;
    assert_eq!(original.status, OutcomeStatus::Succeeded);
    assert_eq!(original.outcome, blob_digest(b"false"));
    drop(store);

    // No worker return, completion, commit key or wake hint is handed to
    // either adapter call. After the producer disconnects, the configured
    // point read reconstructs the exact evaluation.
    assert!(hook.observe().unwrap().is_some()); // lose the pre-record observation itself
    assert_eq!(hook.deliver().unwrap(), None); // never admits before trigger acceptance
    std::thread::scope(|scope| {
        let first = scope.spawn(|| hook.record().unwrap().unwrap());
        let second = hook.record().unwrap().unwrap();
        assert_eq!(first.join().unwrap(), second);
        assert_eq!(second.requests[0].key, original.commit);
        assert_eq!(
            serde_json::from_slice::<Completion>(&second.next_cursor).unwrap(),
            original
        );
    });
    // Lose both record responses. Re-observe after reopen; an unavailable
    // catalog cut leaves the existing request pending, even with a run ID.
    assert_eq!(hook.deliver().unwrap(), None);
    let mut reopened = SqliteTaskStore::open(&db).unwrap();
    let evaluation = hook.record().unwrap().unwrap();
    assert_eq!(reopened.trigger_cursor(hook.trigger()).unwrap().revision, 1);
    assert_eq!(reopened.pending_trigger_requests(2).unwrap().len(), 1);
    let run = reopened
        .lookup_trigger_run(hook.trigger(), &evaluation.requests[0].key)
        .unwrap()
        .unwrap();
    assert!(reopened.ready(None, 2).unwrap().ready.is_empty());

    let mut substitution = fixture.target.clone();
    substitution.definition = blob_digest(b"different notification");
    let changed = OutcomeHook::new(&db, &deployment, source, &substitution).unwrap();
    for refused in [
        changed.record().unwrap_err(),
        changed.deliver().unwrap_err(),
    ] {
        assert!(matches!(
            refused,
            CommandError::Rejected(Rejection::Conflict)
        ));
    }
    let mut wrong_incarnation = deployment.clone();
    wrong_incarnation.incarnation = "not-the-active-incarnation".into();
    let wrong = OutcomeHook::new(&db, &wrong_incarnation, source, &fixture.target).unwrap();
    assert!(matches!(
        wrong.record(),
        Err(CommandError::Rejected(Rejection::Stale))
    ));

    // Independent trusted catalog provisioning; never publish from a receipt.
    reopened.publish_catalog_task_cut(&fixture.target).unwrap();
    assert!(hook.deliver().unwrap().is_some()); // discard plan/ACK response
    drop(reopened);
    let target = hook.deliver().unwrap().unwrap();
    assert_eq!(target, fixture.target.invocation(&run.id).unwrap());
    assert_ne!(target.id.run, source.run);
    assert_ne!(target.id.task, source.task);
    assert!(OutcomeHook::new(&db, &deployment, &target.id, &fixture.target).is_err());
    let mut reopened = SqliteTaskStore::open(&db).unwrap();
    let worker = reopened.register_worker("notification-worker").unwrap();
    let admission = reopened
        .claim(&target.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(admission.invocation, target);
    assert!(admission.predecessors.is_empty());
    assert_eq!(admission.fence.epoch, 1);

    fn notification() -> Result<(), &'static str> {
        Err("local fixture notification failed")
    }
    let message = notification().unwrap_err();
    let failure = Completion {
        fence: admission.fence,
        commit: "notification-failure".into(),
        status: OutcomeStatus::Failed,
        outcome: blob_digest(message.as_bytes()),
    };
    let failed_receipt = reopened.complete(&failure).unwrap();
    let original_receipt = reopened.complete(&original).unwrap(); // exact producer acceptance replay
    assert_eq!(original_receipt.completion, original);
    assert_eq!(hook.record().unwrap(), Some(evaluation.clone()));
    assert_eq!(hook.deliver().unwrap(), Some(target.clone()));
    assert_eq!(reopened.claim(&target.id, &worker, LEASE_MS).unwrap(), None);
    assert_eq!(reopened.discover_trigger_requests(0, 2).unwrap().len(), 1);
    assert!(reopened.pending_trigger_requests(2).unwrap().is_empty());
    assert_eq!(reopened.pending_outcomes(3).unwrap().len(), 2); // hook never ACKs history
    drop(reopened);

    let history = SqliteTaskStore::open_read_only(&db).unwrap();
    for (id, receipt) in [(source, original_receipt), (&target.id, failed_receipt)] {
        let run = history.read_accepted_catalog_run(&id.run, &[]).unwrap();
        assert_eq!(run.tasks.len(), 1);
        assert_eq!(run.tasks[0].receipt, receipt);
        assert_eq!(run.tasks[0].attempts.len(), 1);
        assert_eq!(
            history
                .read_catalog_invocation(id)
                .unwrap()
                .unwrap()
                .accepted,
            Some(receipt)
        );
    }
}

#[test]
fn held_and_late_producer_cannot_record_or_deliver() {
    let fixture = Fixture::new("held");
    let db = fixture.db();
    let mut store = SqliteTaskStore::initialize(&db, "outcome-hook").unwrap();
    let deployment = store.deployment().clone();
    let source = &fixture.producer.id;
    let hook = OutcomeHook::new(&db, &deployment, source, &fixture.target).unwrap();
    store.publish_catalog_task_cut(&fixture.target).unwrap();
    store.submit(&fixture.producer).unwrap();
    let owner = store.register_worker("lost-producer").unwrap();
    let claimed = store.claim(source, &owner, LEASE_MS).unwrap().unwrap();
    assert_eq!(store.cancel(source).unwrap(), Cancellation::HeldForRecovery);
    let late = Completion {
        fence: claimed.fence,
        commit: "late".into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"false"),
    };
    assert!(matches!(
        store.complete(&late),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    drop(store);
    let reader = SqliteTaskStore::open_read_only(&db).unwrap();
    let point = reader.read_catalog_invocation(source).unwrap().unwrap();
    assert!(point.recovery_hold.is_some());
    assert_eq!(point.accepted, None);
    assert_no_request(&hook, &reader);
    assert!(reader.pending_outcomes(2).unwrap().is_empty());
}

#[test]
fn committed_failure_is_not_a_success_observation() {
    let fixture = Fixture::new("producer-failed");
    let db = fixture.db();
    let mut store = SqliteTaskStore::initialize(&db, "outcome-hook").unwrap();
    let deployment = store.deployment().clone();
    let source = &fixture.producer.id;
    let hook = OutcomeHook::new(&db, &deployment, source, &fixture.target).unwrap();
    store.publish_catalog_task_cut(&fixture.target).unwrap();
    store.submit(&fixture.producer).unwrap();
    let worker = store.register_worker("producer-worker").unwrap();
    let failure = Completion {
        fence: store
            .claim(source, &worker, LEASE_MS)
            .unwrap()
            .unwrap()
            .fence,
        commit: "producer-failed".into(),
        status: OutcomeStatus::Failed,
        outcome: blob_digest(b"local fixture failure"),
    };
    let receipt = store.complete(&failure).unwrap();
    assert_eq!(store.lookup(&failure.commit).unwrap(), Some(receipt));
    assert_no_request(&hook, &store);
    assert_eq!(store.pending_outcomes(2).unwrap(), [failure.commit]);
}
