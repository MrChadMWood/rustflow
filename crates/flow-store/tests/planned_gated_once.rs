use flow_model::{
    identity::blob_digest,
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
            "flow-store-planned-gated-once-{label}-{}-{nonce}",
            std::process::id()
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }
}

fn invocation(run: &str, task: &str) -> Invocation {
    Invocation {
        id: InvocationId {
            run: run.into(),
            revision: "revision".into(),
            task: task.into(),
        },
        definition: blob_digest(b"definition"),
        inputs: blob_digest(b"exact planner input bytes"),
        output_contract: blob_digest(b"ordinary-result"),
        loss_policy: LossPolicy::Hold,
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
    WriteSet::new(key(SPACE), scopes).unwrap()
}

#[track_caller]
fn assert_conflict<T: std::fmt::Debug>(result: Result<T, CommandError>) {
    assert!(
        matches!(result, Err(CommandError::Rejected(Rejection::Conflict))),
        "expected exact pin conflict, got {result:?}"
    );
}

#[test]
fn recovers_exact_canonical_pins_after_reopen_and_rejects_changes() {
    let scratch = Scratch::new("pins");
    let path = scratch.0.join("native.sqlite");
    let mut store = SqliteTaskStore::initialize(&path, SPACE).unwrap();
    let plan = invocation("run", "target");
    let predecessors = ["collect", "prepare"].map(str::to_owned);
    for task in &predecessors {
        store.submit(&invocation("run", task)).unwrap();
    }
    let orders = asset("orders", Some("today"));
    let staging = WriteScope::Resource(key("staging"));
    let full = writes(&[orders.clone(), staging.clone()]);
    assert!(
        !store
            .recover_planned_gated_once(&plan, &predecessors, &full)
            .unwrap()
    );

    let ordinary = invocation("run", "ordinary");
    let ungated = invocation("run", "ungated");
    store.submit_scoped(&ordinary, &full).unwrap();
    store.submit_once(&ungated, &full).unwrap();
    for other in [&ordinary, &ungated] {
        assert!(!store.recover_planned_gated_once(other, &[], &full).unwrap());
        assert_conflict(store.submit_planned_gated_once(other, &[], &full));
    }

    let reverse = [predecessors[1].clone(), predecessors[0].clone()];
    store
        .submit_planned_gated_once(&plan, &reverse, &full)
        .unwrap();
    drop(store);

    let mut store = SqliteTaskStore::open(&path).unwrap();
    let reordered_writes = writes(&[staging, orders.clone()]);
    assert!(
        store
            .recover_planned_gated_once(&plan, &predecessors, &reordered_writes)
            .unwrap()
    );
    store
        .submit_planned_gated_once(&plan, &predecessors, &reordered_writes)
        .unwrap();

    let changed_inputs = Invocation {
        inputs: blob_digest(b"different planner input bytes"),
        ..plan.clone()
    };
    // Keep the same once target while omitting ancillary exclusion: matching
    // only the guard identities must not count as matching the complete pin.
    let partial = writes(&[orders]);
    for (candidate, deps, declared) in [
        (&changed_inputs, &predecessors[..], &full),
        (&plan, &predecessors[..1], &full),
        (&plan, &predecessors[..], &partial),
    ] {
        assert_conflict(store.recover_planned_gated_once(candidate, deps, declared));
        assert_conflict(store.submit_planned_gated_once(candidate, deps, declared));
    }
    assert!(
        store
            .recover_planned_gated_once(&plan, &reverse, &full)
            .unwrap()
    );
}

fn accept(store: &mut SqliteTaskStore, id: &InvocationId, worker: &str, status: OutcomeStatus) {
    let admission = store.claim(id, worker, LEASE_MS).unwrap().unwrap();
    store
        .complete(&Completion {
            fence: admission.fence,
            commit: format!("{}-commit", id.task),
            status,
            outcome: blob_digest(id.task.as_bytes()),
        })
        .unwrap();
}

#[test]
fn requires_accepted_predecessors_and_retains_original_guards_under_hold() {
    let scratch = Scratch::new("admission");
    let path = scratch.0.join("native.sqlite");
    let mut store = SqliteTaskStore::initialize(&path, SPACE).unwrap();
    let worker = store.register_worker("worker").unwrap();
    let first = invocation("run", "collect");
    let last = invocation("run", "prepare");
    let failed = invocation("run", "failed");
    for upstream in [&first, &last, &failed] {
        store.submit(upstream).unwrap();
    }
    let plan = invocation("run", "target");
    let predecessors = [first.id.task.clone(), last.id.task.clone()];
    let full = writes(&[
        asset("orders", Some("today")),
        asset("summary", None),
        WriteScope::Resource(key("staging")),
    ]);
    store
        .submit_planned_gated_once(&plan, &predecessors, &full)
        .unwrap();
    let blocked = invocation("run", "blocked");
    store
        .submit_planned_gated_once(
            &blocked,
            std::slice::from_ref(&failed.id.task),
            &writes(&[asset("unrelated", None)]),
        )
        .unwrap();
    assert!(
        store
            .reserve_gated_once(&plan.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    accept(&mut store, &first.id, &worker, OutcomeStatus::Succeeded);
    assert!(
        store
            .reserve_gated_once(&plan.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    accept(&mut store, &failed.id, &worker, OutcomeStatus::Failed);
    assert!(
        store
            .reserve_gated_once(&blocked.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );

    // With only the last predecessor still pending, the ordinary scan must
    // neither return nor scan either planned once invocation.
    let page = store.ready(None, 16).unwrap();
    assert_eq!(page.ready, vec![last.id.clone()]);
    assert_eq!(page.scanned, 1);
    accept(&mut store, &last.id, &worker, OutcomeStatus::Succeeded);
    assert_eq!(store.ready(None, 16).unwrap().scanned, 0);
    assert!(
        store
            .ready_planned_gated(None, 16)
            .unwrap()
            .ready
            .is_empty()
    );
    assert!(store.claim(&plan.id, &worker, LEASE_MS).unwrap().is_none());
    assert!(
        store
            .claim_once(&plan.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );

    let fence = store
        .reserve_gated_once(&plan.id, &worker, LEASE_MS)
        .unwrap()
        .unwrap();
    assert_eq!(fence.epoch, 1);
    assert_conflict(store.complete(&Completion {
        fence: fence.clone(),
        commit: "ungranted".into(),
        status: OutcomeStatus::Succeeded,
        outcome: blob_digest(b"ungranted"),
    }));
    assert_eq!(
        store.cancel(&plan.id).unwrap(),
        Cancellation::HeldForRecovery
    );
    drop(store);

    let mut store = SqliteTaskStore::open(&path).unwrap();
    let hold = store.inspect_hold(&plan.id).unwrap().unwrap();
    assert_eq!(hold.summary.attempt, fence.attempt);
    assert_eq!(hold.writes, full);
    assert!(
        store
            .recover_planned_gated_once(&plan, &predecessors, &full)
            .unwrap()
    );
    store
        .submit_planned_gated_once(&plan, &predecessors, &full)
        .unwrap();
    assert!(
        store
            .reserve_gated_once(&plan.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );

    let overlap = invocation("another-run", "whole-orders");
    let disjoint = invocation("another-run", "tomorrow-orders");
    store
        .submit_scoped(&overlap, &writes(&[asset("orders", None)]))
        .unwrap();
    store
        .submit_scoped(&disjoint, &writes(&[asset("orders", Some("tomorrow"))]))
        .unwrap();
    assert!(
        store
            .claim(&overlap.id, &worker, LEASE_MS)
            .unwrap()
            .is_none()
    );
    assert!(
        store
            .claim(&disjoint.id, &worker, LEASE_MS)
            .unwrap()
            .is_some()
    );

    // The held exclusion alone could explain the blocked claim. Read the
    // separate guard rows to prove both targets still belong to the original
    // reserved attempt, with neither a resource guard nor a replacement owner.
    let reader =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let guards = reader
        .prepare("SELECT asset, slice, attempt FROM once_guard ORDER BY asset, slice")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<Vec<(String, String, String)>>>()
        .unwrap();
    assert_eq!(
        guards,
        vec![
            (
                "orders".to_owned(),
                "today".to_owned(),
                fence.attempt.clone()
            ),
            ("summary".to_owned(), String::new(), fence.attempt),
        ]
    );
}
