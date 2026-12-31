//! Recorded lifecycle instants, worker host identity and bounded failure text
//! on a dedicated PostgreSQL preview database.
//!
//! Point `RUSTFLOW_TEST_POSTGRES_LIFECYCLE` at a fresh, empty database.

#![cfg(target_os = "linux")]

use std::{
    thread,
    time::{Duration, Instant},
};

use flow_model::{
    identity::blob_digest,
    native_lifecycle::{
        AttemptLifecycle, AttemptReport, AttemptStatus, LifecycleSnapshot, WorkerHost,
        redact_failure,
    },
    native_task::{
        Completion, Fence, Invocation, InvocationId, LossPolicy, OutcomeStatus, TaskCommands,
    },
    ordinary_retry::RetryPolicy,
    preview_submission::PreviewSubmission,
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
};
use flow_store::native_task::local_preview::{NAMESPACE, RUN, failed_outcome, output_contract};
use flow_store_postgres::{Error, PostgresTasks};
use postgres::{Client, Config, NoTls};

fn connect(url: &str) -> Client {
    let mut config: Config = url.parse().expect("local fixture config");
    config
        .connect_timeout(Duration::from_secs(5))
        .options("-c lock_timeout=3000 -c statement_timeout=10000");
    config.connect(NoTls).expect("local fixture connection")
}

fn call<T>(result: Result<T, Error>) -> T {
    match result {
        Err(Error::Database(err)) => panic!("fixture query failed: {:?}", err.as_db_error()),
        result => result.unwrap(),
    }
}

fn task(name: &str) -> Invocation {
    let revision = blob_digest(b"lifecycle preview definition");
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

fn succeed(store: &mut PostgresTasks, fence: &Fence) {
    let bundle = ResultBundle::new(
        NAMESPACE,
        ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Null),
            outputs: vec![],
            checks: vec![],
        },
    )
    .unwrap();
    call(store.complete_bundle(
        &Completion {
            commit: format!("local:{}", fence.attempt),
            fence: fence.clone(),
            status: OutcomeStatus::Succeeded,
            outcome: bundle.outcome_digest(),
        },
        &bundle,
    ));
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

fn clock(client: &mut Client) -> i64 {
    client
        .query_one(
            "SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint",
            &[],
        )
        .unwrap()
        .get(0)
}

fn record<'a>(snapshot: &'a LifecycleSnapshot, task: &str, epoch: i64) -> &'a AttemptLifecycle {
    snapshot
        .attempts
        .iter()
        .find(|a| a.invocation.task == task && a.epoch == epoch)
        .unwrap()
}

#[test]
#[ignore = "needs RUSTFLOW_TEST_POSTGRES_LIFECYCLE (fresh database)"]
fn transitions_record_instants_hosts_failures_and_restore_checks() {
    let url = &std::env::var("RUSTFLOW_TEST_POSTGRES_LIFECYCLE").expect("fresh fixture config");
    let mut admin = connect(url);
    let before = clock(&mut admin);
    let mut store = call(PostgresTasks::initialize_local_preview(connect(url)));
    let expected = store.deployment().incarnation.clone();
    let [up, mid, down] = ["up", "mid", "down"].map(task);
    let up_key = [up.id.task.clone()];
    let mid_key = [mid.id.task.clone()];
    call(store.submit_local_preview_plan(&[
        PreviewSubmission {
            invocation: &up,
            predecessors: &[],
            retry: None,
        },
        PreviewSubmission {
            invocation: &mid,
            predecessors: &up_key,
            retry: Some(RetryPolicy::fixed(150)),
        },
        PreviewSubmission {
            invocation: &down,
            predecessors: &mid_key,
            retry: None,
        },
    ]));
    let worker = call(store.register_worker_slot("local-worker-1", 1, 2));
    let plain = call(store.register_worker("plain"));
    assert!(store.register_worker_slot("bad", 2, 2).is_err());

    let up_claim = call(store.claim(&up.id, &worker, 60_000)).unwrap();
    thread::sleep(Duration::from_millis(5));
    call(store.renew(&up_claim.fence, 60_000));
    // Not applied to a live attempt by an unrelated command.
    call(store.stage_attempt_report(&up_claim.fence.attempt, report(None)));
    // Only a renewal that extends the deadline counts; keep them apart.
    thread::sleep(Duration::from_millis(5));
    call(store.renew(&up_claim.fence, 60_000));
    let live = call(store.attempt_lifecycle(&up_claim.fence.attempt)).unwrap();
    assert_eq!(live.status, AttemptStatus::Running);
    assert_eq!(
        (live.renewals, live.ended_at_ms, live.report),
        (2, None, None)
    );
    succeed(&mut store, &up_claim.fence);

    let first = call(store.claim(&mid.id, &worker, 60_000)).unwrap();
    let leaked = "connect failed password=hunter2 at postgres://bob:pw1@db/x";
    call(store.stage_attempt_report(&first.fence.attempt, report(Some(leaked))));
    assert!(call(store.record_preview_retry(&first.fence)));
    let eligible: i64 = admin
        .query_one(
            "SELECT retry_eligible_ms FROM flow_native_v1.attempt WHERE id = $1",
            &[&first.fence.attempt],
        )
        .unwrap()
        .get(0);
    let until = Instant::now() + Duration::from_secs(5);
    while clock(&mut admin) < eligible + 20 {
        assert!(Instant::now() < until);
        thread::sleep(Duration::from_millis(5));
    }
    let second = call(store.claim(&mid.id, &worker, 60_000)).unwrap();
    call(store.stage_attempt_report(&second.fence.attempt, report(Some("still broken"))));
    // A spent budget changes nothing, so the report stays staged.
    assert!(!call(store.record_preview_retry(&second.fence)));
    call(store.complete(&Completion {
        commit: format!("local:{}", second.fence.attempt),
        fence: second.fence.clone(),
        status: OutcomeStatus::Failed,
        outcome: failed_outcome(),
    }));

    let snapshot = call(PostgresTasks::inspect_lifecycle(&mut admin));
    let bound = call(store.lifecycle_snapshot());
    assert_eq!(
        (&snapshot.runs, &snapshot.workers, &snapshot.attempts),
        (&bound.runs, &bound.workers, &bound.attempts)
    );
    let up_record = record(&snapshot, "up", 1);
    assert_eq!(up_record.status, AttemptStatus::Succeeded);
    assert_eq!(up_record.ended_as, Some(AttemptStatus::Succeeded));
    assert!(up_record.ready_at_ms >= before && up_record.ready_at_ms <= up_record.claimed_at_ms);
    assert_eq!(up_record.renewals, 2);
    assert_eq!(up_record.report, Some(report(None)));
    let retried = record(&snapshot, "mid", 1);
    assert_eq!(retried.status, AttemptStatus::RetryScheduled);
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
    assert_eq!(definitive.ready_at_ms, eligible);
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
    assert_eq!(run.started_at_ms, Some(up_record.claimed_at_ms));
    assert_eq!(run.last_ended_at_ms, definitive.ended_at_ms);

    // Database checks bound direct writers too.
    for bad in [
        "UPDATE flow_native_v1.worker SET host = 'a b'",
        "UPDATE flow_native_v1.worker SET slot = 2, slots = 2",
        "UPDATE flow_native_v1.worker SET slot = 0, slots = 4097",
        "UPDATE flow_native_v1.attempt_lifecycle SET ended_at_ms = NULL",
        "UPDATE flow_native_v1.attempt_lifecycle SET renewals = renewals + 1, last_renewed_at_ms = NULL",
    ] {
        assert!(admin.batch_execute(bad).is_err(), "{bad}");
    }

    // Restore checks: the deactivated copy validates; each mutation is refused
    // and its repair validates again.
    drop(store);
    call(PostgresTasks::deactivate_local_preview(
        &mut admin, &expected,
    ));
    call(PostgresTasks::validate_local_preview_restore(
        &mut admin, &expected, None,
    ));
    let up_attempt = &up_claim.fence.attempt;
    let first_attempt = &first.fence.attempt;
    for (damage, repair) in [
        (
            format!("UPDATE flow_native_v1.attempt_lifecycle SET reported = true, failure_message = 'E: x' WHERE attempt = '{up_attempt}'"),
            format!("UPDATE flow_native_v1.attempt_lifecycle SET reported = true, failure_message = NULL WHERE attempt = '{up_attempt}'"),
        ),
        (
            format!("UPDATE flow_native_v1.attempt_lifecycle SET failure_message = 'E:  two' WHERE attempt = '{first_attempt}'"),
            format!("UPDATE flow_native_v1.attempt_lifecycle SET failure_message = '{text}' WHERE attempt = '{first_attempt}'"),
        ),
        (
            format!("UPDATE flow_native_v1.attempt_lifecycle SET ended_as = 'expired' WHERE attempt = '{first_attempt}'"),
            format!("UPDATE flow_native_v1.attempt_lifecycle SET ended_as = 'retry_scheduled' WHERE attempt = '{first_attempt}'"),
        ),
        (
            "CREATE TABLE saved_submission AS SELECT * FROM flow_native_v1.invocation_lifecycle WHERE task = 'down';
             DELETE FROM flow_native_v1.invocation_lifecycle WHERE task = 'down'".into(),
            "INSERT INTO flow_native_v1.invocation_lifecycle SELECT * FROM saved_submission;
             DROP TABLE saved_submission".into(),
        ),
    ] {
        admin.batch_execute(&damage).unwrap();
        assert!(
            PostgresTasks::validate_local_preview_restore(&mut admin, &expected, None).is_err(),
            "accepted {damage}"
        );
        admin.batch_execute(&repair).unwrap();
        call(PostgresTasks::validate_local_preview_restore(&mut admin, &expected, None));
    }
    // The format check refuses a disabled recording trigger.
    admin
        .batch_execute("ALTER TABLE flow_native_v1.attempt DISABLE TRIGGER record_attempt_ended")
        .unwrap();
    assert!(matches!(
        PostgresTasks::inspect_lifecycle(&mut admin),
        Err(Error::UnsupportedFormat)
    ));
    admin
        .batch_execute(
            "ALTER TABLE flow_native_v1.attempt ENABLE ALWAYS TRIGGER record_attempt_ended",
        )
        .unwrap();
    call(PostgresTasks::inspect_lifecycle(&mut admin));
}
