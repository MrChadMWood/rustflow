use super::super::local_preview::{NAMESPACE, RUN, failed_outcome, output_contract};
use super::super::*;
use crate::test_scratch::Scratch;
use flow_model::identity::blob_digest;
use flow_model::native_lifecycle::{
    AttemptLifecycle, AttemptReport, AttemptStatus, LifecycleSnapshot, redact_failure,
};
use flow_model::result_bundle::{ProposedOutcome, ResultBundle, ReturnValue};
use std::{thread, time::Instant};

fn invocation(task: &str) -> Invocation {
    let revision = blob_digest(b"lifecycle test graph");
    Invocation {
        id: InvocationId {
            run: RUN.into(),
            revision: revision.clone(),
            task: task.into(),
        },
        definition: revision,
        inputs: blob_digest(task.as_bytes()),
        output_contract: output_contract(),
        loss_policy: LossPolicy::Hold,
    }
}

fn claim(store: &mut SqliteTaskStore, task: &Invocation, worker: &str) -> Admission {
    store.claim(&task.id, worker, 60_000).unwrap().unwrap()
}

fn succeed(store: &mut SqliteTaskStore, fence: &Fence) {
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    let completion = Completion {
        fence: fence.clone(),
        commit: format!("local:{}", fence.attempt),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    store.complete_bundle(&completion, &bundle).unwrap();
}

fn fail(store: &mut SqliteTaskStore, fence: &Fence) -> Result<Receipt> {
    store.complete(&Completion {
        fence: fence.clone(),
        commit: format!("local:{}", fence.attempt),
        status: OutcomeStatus::Failed,
        outcome: failed_outcome(),
    })
}

fn report(failure: Option<&str>) -> AttemptReport {
    AttemptReport {
        started_at_ms: Some(1_000),
        finished_at_ms: Some(1_250),
        cpu_ms: Some(17),
        peak_rss_bytes: Some(32 << 20),
        failure_message: failure.map(|text| redact_failure("ValueError", text)),
        limits: Vec::new(),
        consumption: None,
    }
}

fn wait_for(store: &SqliteTaskStore, at: i64) {
    let until = Instant::now() + Duration::from_secs(5);
    while now(&store.conn).unwrap() < at {
        assert!(Instant::now() < until);
        thread::sleep(Duration::from_millis(5));
    }
}

fn record<'a>(snapshot: &'a LifecycleSnapshot, task: &str, epoch: i64) -> &'a AttemptLifecycle {
    snapshot
        .attempts
        .iter()
        .find(|a| a.invocation.task == task && a.epoch == epoch)
        .unwrap()
}

/// A three-task DAG: `up` succeeds, `mid` fails once with a scheduled retry
/// and then fails definitively, and `down` is never claimed. Every instant
/// comes from the transition's own transaction, and the worker report is
/// applied only by the transaction that ended its attempt.
#[test]
fn transitions_record_instants_hosts_and_bounded_failures() {
    let scratch = Scratch::new("lifecycle-dag");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let up = invocation("up");
    let mid = invocation("mid");
    let down = invocation("down");
    let before = now(&store.conn).unwrap();
    store.submit_preview_retry(&up, &[], None).unwrap();
    store
        .submit_preview_retry(
            &mid,
            std::slice::from_ref(&up.id.task),
            Some(RetryPolicy::fixed(150)),
        )
        .unwrap();
    store
        .submit_preview_retry(&down, std::slice::from_ref(&mid.id.task), None)
        .unwrap();
    let worker = store.register_worker_slot("local-worker-1", 1, 2).unwrap();
    let plain = store.register_worker("plain").unwrap();
    assert!(store.register_worker_slot("bad", 2, 2).is_err());

    let up_claim = claim(&mut store, &up, &worker);
    // A renewal increments the count without losing the claim instant.
    thread::sleep(Duration::from_millis(5));
    store.renew(&up_claim.fence, 60_000).unwrap();
    // A staged report is not applied to a live attempt by an unrelated write.
    store
        .stage_attempt_report(&up_claim.fence.attempt, report(None))
        .unwrap();
    // Only a renewal that extends the deadline counts; keep them apart.
    thread::sleep(Duration::from_millis(5));
    store.renew(&up_claim.fence, 60_000).unwrap();
    let live = store
        .attempt_lifecycle(&up_claim.fence.attempt)
        .unwrap()
        .unwrap();
    assert_eq!(live.status, AttemptStatus::Running);
    assert_eq!(
        (live.renewals, live.ended_at_ms, live.report),
        (2, None, None)
    );
    succeed(&mut store, &up_claim.fence);

    let first = claim(&mut store, &mid, &worker);
    let leaked = "connect failed password=hunter2 at postgres://bob:pw1@db/x";
    store
        .stage_attempt_report(&first.fence.attempt, report(Some(leaked)))
        .unwrap();
    assert!(store.record_preview_retry(&first.fence).unwrap());
    // The report was consumed by the retry transaction.
    assert!(store.report.is_none());
    let eligible = {
        let snapshot = store.lifecycle_snapshot().unwrap();
        snapshot.attempts.len()
    };
    assert_eq!(eligible, 2);
    let eligible_at: i64 = store
        .conn
        .query_row(
            "SELECT eligible_at_ms FROM preview_retry_failure WHERE task = 'mid'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    wait_for(&store, eligible_at + 20);
    let second = claim(&mut store, &mid, &worker);
    store
        .stage_attempt_report(&second.fence.attempt, report(Some("still broken")))
        .unwrap();
    // The spent budget changes nothing, so the report stays staged.
    assert!(!store.record_preview_retry(&second.fence).unwrap());
    assert!(store.report.is_some());
    fail(&mut store, &second.fence).unwrap();
    assert!(store.report.is_none());
    drop(store);

    let store = SqliteTaskStore::open_read_only(&path).unwrap();
    let snapshot = store.lifecycle_snapshot().unwrap();
    assert!(snapshot.read_at_ms >= before);
    let up_record = record(&snapshot, "up", 1);
    assert_eq!(up_record.status, AttemptStatus::Succeeded);
    assert_eq!(up_record.ended_as, Some(AttemptStatus::Succeeded));
    assert!(up_record.ready_at_ms >= before && up_record.ready_at_ms <= up_record.claimed_at_ms);
    assert!(up_record.ended_at_ms.unwrap() >= up_record.claimed_at_ms);
    assert_eq!(up_record.renewals, 2);
    // Staged while live, recorded by the success transition, without failure text.
    assert_eq!(up_record.report, Some(report(None)));

    let retried = record(&snapshot, "mid", 1);
    assert_eq!(retried.status, AttemptStatus::RetryScheduled);
    // Ready no earlier than the predecessor's end.
    assert!(retried.ready_at_ms >= up_record.ended_at_ms.unwrap());
    let text = retried
        .report
        .as_ref()
        .unwrap()
        .failure_message
        .as_deref()
        .unwrap();
    assert!(
        text.starts_with("ValueError: connect failed password=[REDACTED]"),
        "{text}"
    );
    assert!(!text.contains("hunter2") && !text.contains("bob") && !text.contains("pw1"));

    let definitive = record(&snapshot, "mid", 2);
    assert_eq!(definitive.status, AttemptStatus::Failed);
    assert_eq!(definitive.ended_as, Some(AttemptStatus::Failed));
    // The second attempt was ready at the recorded retry eligibility.
    assert_eq!(definitive.ready_at_ms, eligible_at);
    assert!(definitive.claimed_at_ms - definitive.ready_at_ms >= 20);
    assert_eq!(
        definitive
            .report
            .as_ref()
            .unwrap()
            .failure_message
            .as_deref(),
        Some("ValueError: still broken")
    );
    assert_eq!(definitive.report.as_ref().unwrap().cpu_ms, Some(17));
    assert_eq!(definitive.worker, worker);
    assert!(
        snapshot
            .attempts
            .iter()
            .all(|a| a.invocation.task != "down")
    );

    let slotted = snapshot
        .workers
        .iter()
        .find(|w| w.incarnation == worker)
        .unwrap();
    assert_eq!(slotted.logical_id, "local-worker-1");
    assert_eq!(
        slotted.host.slot.map(|slot| (slot.index, slot.count)),
        Some((1, 2))
    );
    assert_eq!(slotted.host.node, WorkerHost::detect().node);
    assert!(slotted.registered_at_ms.unwrap() >= before);
    let unslotted = snapshot
        .workers
        .iter()
        .find(|w| w.incarnation == plain)
        .unwrap();
    assert_eq!(unslotted.host.slot, None);

    let [run] = snapshot.runs.as_slice() else {
        panic!("one run")
    };
    assert_eq!(
        (run.invocations, run.attempts, run.running_attempts),
        (3, 3, 0)
    );
    assert!(run.created_at_ms >= before && run.created_at_ms <= up_record.ready_at_ms);
    assert_eq!(run.started_at_ms, Some(up_record.claimed_at_ms));
    assert_eq!(run.last_ended_at_ms, definitive.ended_at_ms);
}

/// A success never stores failure text, and a lost (held) attempt keeps its
/// first end through restore activation, which ends live dispatch as held.
#[test]
fn success_rejects_failure_text_and_restore_validates_lifecycle_history() {
    let scratch = Scratch::new("lifecycle-restore");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let only = invocation("only");
    let live = invocation("live");
    store.submit_preview_retry(&only, &[], None).unwrap();
    store.submit_preview_retry(&live, &[], None).unwrap();
    let worker = store.register_worker("w").unwrap();
    let done = claim(&mut store, &only, &worker);
    store
        .stage_attempt_report(&done.fence.attempt, report(Some("not a failure")))
        .unwrap();
    succeed(&mut store, &done.fence);
    // Not recorded on success; the staged report stays until cleared.
    assert!(store.report.is_some());
    store.clear_attempt_report();
    let running = claim(&mut store, &live, &worker);
    store.deactivate().unwrap();
    drop(store);

    let restored = scratch.path().join("restored.db");
    let mut copy = SqliteTaskStore::restore_inactive(&path, &restored).unwrap();
    copy.activate_restored().unwrap();
    let snapshot = copy.lifecycle_snapshot().unwrap();
    let finished = record(&snapshot, "only", 1);
    assert_eq!(finished.report, None);
    let held = record(&snapshot, "live", 1);
    assert_eq!(held.attempt, running.fence.attempt);
    assert_eq!(held.status, AttemptStatus::Held);
    assert_eq!(held.ended_as, Some(AttemptStatus::Held));
    drop(copy);

    // Mutations of recorded history are refused by restore validation.
    let mutations = [
        "DELETE FROM attempt_lifecycle WHERE attempt IN (SELECT id FROM attempt WHERE task = 'only')",
        "DELETE FROM invocation_lifecycle WHERE task = 'only'",
        "UPDATE attempt_lifecycle SET ended_at_ms = NULL, ended_as = NULL
         WHERE attempt IN (SELECT id FROM attempt WHERE task = 'only')",
        "UPDATE attempt_lifecycle SET reported = 1, failure_message = 'E: x'
         WHERE attempt IN (SELECT id FROM attempt WHERE task = 'only')",
        "UPDATE attempt_lifecycle SET reported = 1, failure_message = 'E:  two  spaces'
         WHERE attempt IN (SELECT id FROM attempt WHERE task = 'live')",
        "UPDATE attempt_lifecycle SET ended_as = 'expired'
         WHERE attempt IN (SELECT id FROM attempt WHERE task = 'only')",
    ];
    // The same lost-attempt preparation without a mutation restores.
    const LOSE_LIVE: &str = "UPDATE attempt SET state = 'held' WHERE task = 'live';
        UPDATE invocation SET state = 'held' WHERE task = 'live';";
    let control = scratch.path().join("control.db");
    std::fs::copy(&path, &control).unwrap();
    let mut raw = SqliteTaskStore::open(&control).unwrap();
    raw.raw_write(|tx| tx.execute_batch(LOSE_LIVE));
    drop(raw);
    SqliteTaskStore::restore_inactive(&control, &scratch.path().join("control-restore.db"))
        .unwrap();
    for (index, mutation) in mutations.into_iter().enumerate() {
        let source = scratch.path().join(format!("mutated-{index}.db"));
        std::fs::copy(&path, &source).unwrap();
        let mut raw = SqliteTaskStore::open(&source).unwrap();
        // A live attempt cannot carry a report, so end it first.
        raw.raw_write(|tx| tx.execute_batch(LOSE_LIVE));
        raw.raw_write(|tx| tx.execute(mutation, []));
        drop(raw);
        let target = scratch.path().join(format!("mutated-{index}-restore.db"));
        assert!(
            SqliteTaskStore::restore_inactive(&source, &target).is_err(),
            "accepted mutation {index}: {mutation}"
        );
    }
}

/// Schema checks keep stored values bounded even for a direct writer.
#[test]
fn schema_bounds_hosts_slots_and_reports() {
    let scratch = Scratch::new("lifecycle-bounds");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let only = invocation("only");
    store.submit_preview_retry(&only, &[], None).unwrap();
    let worker = store.register_worker("w").unwrap();
    let live = claim(&mut store, &only, &worker);
    let conn = &store.conn;
    for bad in [
        "UPDATE worker SET host = 'a b'",
        "UPDATE worker SET slot = 2, slots = 2",
        "UPDATE worker SET slot = 0, slots = NULL",
        "UPDATE worker SET slot = 0, slots = 4097",
    ] {
        assert!(conn.execute(bad, []).is_err(), "{bad}");
    }
    let id = &live.fence.attempt;
    for bad in [
        "UPDATE attempt_lifecycle SET reported = 1 WHERE attempt = ?1",
        "UPDATE attempt_lifecycle SET failure_message = 'x' WHERE attempt = ?1",
        "UPDATE attempt_lifecycle SET renewals = 1 WHERE attempt = ?1",
        "UPDATE attempt_lifecycle SET ended_at_ms = 5 WHERE attempt = ?1",
    ] {
        assert!(conn.execute(bad, [id]).is_err(), "{bad}");
    }
    assert!(
        store
            .stage_attempt_report(
                id,
                AttemptReport {
                    failure_message: Some("x\ny".into()),
                    ..AttemptReport::default()
                },
            )
            .is_err()
    );
}
