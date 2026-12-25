//! Conformance of the shared v2 reader (`flow_store_api::read`): the same
//! engine run, read back through each backend's [`Sessions`], must give the
//! same snapshot, and history reservations must behave identically. A
//! backend runs [`reader_cases`] beside [`super::cases`].

use super::*;
use flow_model::native_history::ObjectPin;
use flow_model::native_history::OutcomeBatch;
use flow_store_api::read::{self, Scope, Sessions, Snapshot};

pub fn reader_cases<B: Backend>() -> Vec<Case<B>>
where
    B::Store: Sessions,
{
    vec![
        (
            "snapshot_reads_every_core_row_of_an_engine_run",
            snapshot_of_a_run,
        ),
        (
            "history_reservations_are_exact_resumable_and_acknowledged_once",
            history_reservations,
        ),
        (
            "snapshot_shows_an_expiring_run_only_as_its_tombstone",
            super::retention::snapshot_of_an_expiring_run,
        ),
    ]
}

fn data(predecessor: &str, parameter: &str) -> EdgeSpec {
    EdgeSpec {
        predecessor: predecessor.into(),
        kind: EdgeKind::Data,
        slot: Some("return".into()),
        parameter: Some(parameter.into()),
        optional: false,
        binding: 0,
    }
}

/// The story both cases read: run `r-one` with a data chain, a retried
/// control predecessor, an accepted failure and an upstream failure; run
/// `r-two` with one success.
fn story<B: Backend>(h: &mut Harness<B>) {
    let mut e = h.engine();
    let mut clean = task("clean");
    clean.after = vec![data("extract", "rows")];
    let mut audit = after("audit", TriggerRule::AllSuccess, &["extract"]);
    audit.retry = Some(RetryPolicy::fixed(1, 0));
    let mut report = task("report");
    report.after = vec![EdgeSpec::control("audit"), data("clean", "rows")];
    let notify = after("notify", TriggerRule::AllSuccess, &["report"]);
    let plan = plan_of(vec![task("extract"), clean, audit, report, notify]);
    let one = e.submit(&plan, &request("r-one")).unwrap();
    let worker = e.register_worker("reader-worker", "reader-host").unwrap();
    let at = |name: &str| id(&one, name);

    let a = admit(&mut e, &worker, &at("extract"));
    e.complete(&succeed(&a, "extract-1")).unwrap();
    drain(&mut e);
    let a = admit(&mut e, &worker, &at("clean"));
    let mut tagged = succeed(&a, "clean-1");
    tagged.outputs = vec![Output::inline("return", &codec(), NPY.to_vec())];
    e.complete(&tagged).unwrap();
    let a = admit(&mut e, &worker, &at("audit"));
    e.complete(&fail(&a, "audit-1", "error")).unwrap();
    assert_eq!(state(&mut e, &at("audit")), InvocationState::RetryWait);
    let a = admit(&mut e, &worker, &at("audit"));
    e.complete(&succeed(&a, "audit-2")).unwrap();
    drain(&mut e);
    let a = admit(&mut e, &worker, &at("report"));
    e.complete(&fail(&a, "report-1", "error")).unwrap();
    drain(&mut e);
    assert_eq!(
        state(&mut e, &at("notify")),
        InvocationState::UpstreamFailed
    );

    let two = e
        .submit(&plan_of(vec![task("extract")]), &request("r-two"))
        .unwrap();
    let a = admit(&mut e, &worker, &id(&two, "extract"));
    let mut tagged = succeed(&a, "two-extract-1");
    tagged.outputs = vec![Output::inline("return", &codec(), ARROW.to_vec())];
    e.complete(&tagged).unwrap();
}

/// Values that start with the default registry's binary tags; the reader
/// names their format without returning a byte of them.
const NPY: &[u8] = b"\0rustflow:npy/1\0rows";
const ARROW: &[u8] = b"\0rustflow:arrow/1\0";

fn snapshot<S: Sessions>(store: &mut S, scope: Scope<'_>) -> Snapshot {
    read::session(store, Intent::Read, |session| {
        read::snapshot(session, scope, 1_000)
    })
    .unwrap()
    .expect("within bounds")
}

fn snapshot_of_a_run<B: Backend>(h: &mut Harness<B>)
where
    B::Store: Sessions,
{
    story(h);
    let mut store = h.connect();
    let s = snapshot(&mut store, Scope::Run("r-one"));
    assert_eq!(s.deployment.namespace, "deployment");
    assert!(s.read_at_ms > 0);
    assert_eq!(s.runs.len(), 1);
    assert_eq!(
        (s.runs[0].run.as_str(), s.runs[0].tasks, s.runs[0].sealed),
        ("r-one", 5, true)
    );
    let states: Vec<_> = s
        .invocations
        .iter()
        .map(|i| (i.id.task.as_str(), i.state, i.epoch, i.retries_used))
        .collect();
    assert_eq!(
        states,
        [
            ("audit", InvocationState::Succeeded, 2, 1),
            ("clean", InvocationState::Succeeded, 1, 0),
            ("extract", InvocationState::Succeeded, 1, 0),
            ("notify", InvocationState::UpstreamFailed, 0, 0),
            ("report", InvocationState::Failed, 1, 0),
        ]
    );
    let edges: Vec<_> = s
        .edges
        .iter()
        .map(|e| {
            (
                e.task.as_str(),
                e.predecessor.as_str(),
                e.kind,
                e.parameter.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        edges,
        [
            ("audit", "extract", EdgeKind::Control, None),
            ("clean", "extract", EdgeKind::Data, Some("rows")),
            ("notify", "report", EdgeKind::Control, None),
            ("report", "audit", EdgeKind::Control, None),
            ("report", "clean", EdgeKind::Data, Some("rows")),
        ]
    );
    let attempts: Vec<_> = s
        .attempts
        .iter()
        .map(|a| {
            (
                a.invocation.task.as_str(),
                a.epoch,
                a.state,
                a.commit.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        attempts,
        [
            ("audit", 1, AttemptState::Failed, Some("audit-1")),
            ("audit", 2, AttemptState::Succeeded, Some("audit-2")),
            ("clean", 1, AttemptState::Succeeded, Some("clean-1")),
            ("extract", 1, AttemptState::Succeeded, Some("extract-1")),
            ("report", 1, AttemptState::Failed, Some("report-1")),
        ]
    );
    assert!(
        s.attempts
            .iter()
            .all(|a| a.invocation.revision == s.runs[0].revision)
    );
    assert_eq!(s.attempts_of("r-one", "audit").len(), 2);
    let accepted: Vec<_> = s
        .acceptances
        .iter()
        .map(|a| (a.invocation.task.as_str(), a.commit.as_str(), a.status))
        .collect();
    assert_eq!(
        accepted,
        [
            ("audit", "audit-2", OutcomeStatus::Succeeded),
            ("clean", "clean-1", OutcomeStatus::Succeeded),
            ("extract", "extract-1", OutcomeStatus::Succeeded),
            ("report", "report-1", OutcomeStatus::Failed),
        ]
    );
    let outputs: Vec<_> = s
        .outputs
        .iter()
        .map(|o| {
            (
                o.commit.as_str(),
                o.slot.as_str(),
                o.size,
                o.format.as_deref(),
            )
        })
        .collect();
    assert_eq!(
        outputs,
        [
            ("audit-2", "return", 4, None),
            ("clean-1", "return", NPY.len() as i64, Some("npy/1")),
            ("extract-1", "return", 4, None),
        ]
    );
    let mut events: Vec<_> = s
        .events
        .iter()
        .map(|e| (e.event.task.as_str(), e.event.kind))
        .collect();
    assert!(s.events.windows(2).all(|w| w[0].seq < w[1].seq));
    assert!(s.events.iter().all(|e| !e.exported && e.batch.is_none()));
    events.sort();
    assert_eq!(
        events,
        [
            ("audit", EventKind::Succeeded),
            ("audit", EventKind::RetryScheduled),
            ("clean", EventKind::Succeeded),
            ("extract", EventKind::Succeeded),
            ("notify", EventKind::UpstreamFailed),
            ("report", EventKind::Failed),
        ]
    );
    assert_eq!(s.workers.len(), 1);
    assert_eq!(s.workers[0].logical_id, "reader-worker");

    let all = snapshot(&mut store, Scope::Deployment);
    assert_eq!(
        all.runs.iter().map(|r| r.run.as_str()).collect::<Vec<_>>(),
        ["r-one", "r-two"]
    );
    assert_eq!(all.invocations.len(), 6);
    assert_eq!(all.acceptances.len(), 5);
    let two = all.outputs_of("two-extract-1");
    assert_eq!(two.len(), 1);
    assert_eq!(
        (two[0].size, two[0].format.as_deref()),
        (ARROW.len() as i64, Some("arrow/1"))
    );
    // A bound below the row count refuses instead of truncating.
    let refused = read::session(&mut store, Intent::Read, |session| {
        read::snapshot(session, Scope::Deployment, 3)
    })
    .unwrap();
    assert!(refused.is_none());
    let runs = read::session(&mut store, Intent::Read, |session| {
        read::runs(session, Some("r-one"), 10)
    })
    .unwrap();
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].run, "r-two");
}

fn pin_of(batch: &OutcomeBatch, sha: char) -> ObjectPin {
    ObjectPin {
        path: OutcomeBatch::manifest_path(&batch.batch_id).unwrap(),
        sha256: format!("sha256:{}", sha.to_string().repeat(64)),
        size: 200,
    }
}

fn history_reservations<B: Backend>(h: &mut Harness<B>)
where
    B::Store: Sessions,
{
    story(h);
    let mut store = h.connect();
    let mut write =
        |body: &mut dyn FnMut(&mut dyn read::Session) -> StoreResult<Option<OutcomeBatch>>| {
            read::session(&mut store, Intent::Write, |session| body(session))
        };
    let pending =
        |store: &mut B::Store| read::session(store, Intent::Read, read::pending_history).unwrap();
    let first = write(&mut |s| read::reserve_history(s, 3))
        .unwrap()
        .unwrap();
    // Outcome events in commit-id order; a retry-scheduled failure is not one.
    assert_eq!(
        first
            .events
            .iter()
            .map(|e| (
                e.event_id.as_str(),
                e.invocation.task.as_str(),
                e.epoch,
                e.succeeded
            ))
            .collect::<Vec<_>>(),
        [
            ("audit-2", "audit", 2, true),
            ("clean-1", "clean", 1, true),
            ("extract-1", "extract", 1, true),
        ]
    );
    assert!(first.manifest.is_none() && first.is_valid());
    // Acknowledgement lost: the same logical batch is reserved again.
    let again = write(&mut |s| read::reserve_history(s, 1))
        .unwrap()
        .unwrap();
    assert_eq!(again, first);
    let mut store = h.connect();
    assert_eq!(pending(&mut store), 2);
    let mut published = first.clone();
    published.manifest = Some(pin_of(&first, 'a'));
    let ack = |store: &mut B::Store, batch: &OutcomeBatch| {
        read::session(store, Intent::Write, |s| {
            read::acknowledge_history(s, batch)
        })
    };
    ack(&mut store, &published).unwrap();
    // Idempotent; a different pin for the same batch is refused.
    ack(&mut store, &published).unwrap();
    let mut other = first.clone();
    other.manifest = Some(pin_of(&first, 'b'));
    assert!(matches!(
        ack(&mut store, &other),
        Err(StoreError::Conflict(_))
    ));
    let stored = read::session(&mut store, Intent::Read, |s| {
        read::history_batch(s, &first.batch_id)
    })
    .unwrap()
    .unwrap();
    assert_eq!(stored, published);
    let s = snapshot(&mut store, Scope::Deployment);
    let exported: Vec<_> = s
        .events
        .iter()
        .filter(|e| e.exported)
        .map(|e| e.event.commit.as_deref().unwrap())
        .collect();
    assert_eq!(exported.len(), 3);
    assert!(
        s.events
            .iter()
            .all(|e| e.exported == (e.batch.as_deref() == Some(first.batch_id.as_str())))
    );

    let second = read::session(&mut store, Intent::Write, |s| read::reserve_history(s, 10))
        .unwrap()
        .unwrap();
    assert_eq!(
        second
            .events
            .iter()
            .map(|e| (e.event_id.as_str(), e.succeeded))
            .collect::<Vec<_>>(),
        [("report-1", false), ("two-extract-1", true)]
    );
    assert_ne!(second.batch_id, first.batch_id);
    let mut published = second.clone();
    published.manifest = Some(pin_of(&second, 'c'));
    ack(&mut store, &published).unwrap();
    assert_eq!(pending(&mut store), 0);
    let none = read::session(&mut store, Intent::Write, |s| read::reserve_history(s, 10)).unwrap();
    assert!(none.is_none());
}
