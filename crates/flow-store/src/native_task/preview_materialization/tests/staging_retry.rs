//! R32-M4-02 / R32-P08: a classified CAS staging error on a standalone batch
//! with a pinned one-retry policy uses the ordinary native retry lifecycle.
//! The failed attempt keeps its history, only a new claim after the delay
//! takes a new fence, an old fence never publishes, the original reservation
//! spans both attempts, definitive failures never retry and lease loss holds.

use super::*;
use std::thread::sleep;

const DELAY_MS: u32 = 250;

fn policy() -> RetryPolicy {
    RetryPolicy::fixed(DELAY_MS)
}

fn count(store: &SqliteTaskStore, sql: &str) -> i64 {
    store.conn.query_row(sql, [], |row| row.get(0)).unwrap()
}

fn status(store: &SqliteTaskStore, asset: &str) -> &'static str {
    store.inspect_preview_materialization(asset).unwrap().status
}

fn success(
    fence: &Fence,
    cas: &LocalArtifacts,
    plan: &PreviewMaterialization,
) -> (Completion, ResultBundle) {
    let bundle = plan.bundle_batch(batch_refs(cas)).unwrap();
    let completion = Completion {
        fence: fence.clone(),
        commit: format!("local:{}", fence.attempt),
        status: OutcomeStatus::Succeeded,
        outcome: bundle.outcome_digest(),
    };
    (completion, bundle)
}

fn publish(
    store: &mut SqliteTaskStore,
    cas: &LocalArtifacts,
    (completion, bundle): &(Completion, ResultBundle),
) -> Result<Receipt> {
    store.complete_local_materializations(completion, bundle, cas, MAX_ARTIFACT_BYTES, deadline())
}

fn claim_after_delay(store: &mut SqliteTaskStore, id: &InvocationId, worker: &str) -> Admission {
    let started = Instant::now();
    loop {
        if let Some(admission) = store.claim(id, worker, 60_000).unwrap() {
            return admission;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "retry never became eligible"
        );
        sleep(Duration::from_millis(20));
    }
}

#[test]
fn only_a_standalone_batch_can_pin_one_fixed_staging_retry() {
    let scratch = Scratch::new("staging-retry-pins");
    for (name, plan, retry) in [
        ("single", plan(), policy()),
        (
            "subset",
            subset_batch_plan(&[ASSET, SIBLING, UNSELECTED], &[ASSET]).unwrap(),
            policy(),
        ),
        (
            "twice",
            batch_plan(&[ASSET, SIBLING]),
            RetryPolicy {
                max_retries: 2,
                ..policy()
            },
        ),
        (
            "exponential",
            batch_plan(&[ASSET, SIBLING]),
            RetryPolicy {
                backoff: flow_model::ordinary_retry::RetryBackoff::Exponential,
                ..policy()
            },
        ),
        (
            "invalid",
            batch_plan(&[ASSET, SIBLING]),
            RetryPolicy::fixed(0),
        ),
    ] {
        let path = scratch.path().join(name);
        let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        assert!(
            store
                .submit_preview_materialization_with_retry(&plan, retry)
                .is_err(),
            "{name}"
        );
        assert_eq!(
            count(&store, "SELECT count(*) FROM invocation"),
            0,
            "{name}"
        );
    }
    let path = scratch.path().join("batch");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = batch_plan(&[ASSET, SIBLING]);
    store
        .submit_preview_materialization_with_retry(&plan, policy())
        .unwrap();
    // Create-only: neither an exact nor an unpinned resubmission is admitted.
    assert!(
        store
            .submit_preview_materialization_with_retry(&plan, policy())
            .is_err()
    );
    assert!(store.submit_preview_materialization(&plan).is_err());
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM invocation WHERE retry_delay_ms = 250 AND retry_max = 1
             AND retry_exponential = 0 AND scope_count = 2"
        ),
        1
    );
    // The scoped retry pin is limited to the standalone materialization run
    // and one fixed retry; the stored constraint refuses anything wider.
    for widen in [
        "UPDATE invocation SET retry_max = 2",
        "UPDATE invocation SET retry_exponential = 1",
        "UPDATE invocation SET predecessors = '[\"other\"]'",
    ] {
        assert!(store.conn.execute(widen, []).is_err(), "{widen}");
    }
    assert_eq!(status(&store, ASSET), "pending");
}

#[test]
fn staging_retry_takes_a_new_fence_after_the_delay_and_accepts_once() {
    let scratch = Scratch::new("staging-retry-accept");
    let cas = storage(&scratch);
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = batch_plan(&[ASSET, SIBLING]);
    store
        .submit_preview_materialization_with_retry(&plan, policy())
        .unwrap();
    let id = plan.invocation.id.clone();
    let worker = store.register_worker("local-materializer").unwrap();
    let first = store.claim(&id, &worker, 60_000).unwrap().unwrap().fence;
    assert_eq!(first.epoch, 1);
    assert_eq!(status(&store, ASSET), "in_flight");

    let before = store.conn.total_changes();
    assert!(
        store
            .record_preview_materialization_staging_retry(&first)
            .unwrap()
    );
    let recorded = store.conn.total_changes();
    assert!(recorded > before);
    // An exact replay acknowledges history and writes nothing.
    assert!(
        store
            .record_preview_materialization_staging_retry(&first)
            .unwrap()
    );
    assert_eq!(store.conn.total_changes(), recorded);
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM preview_retry_failure WHERE epoch = 1
             AND eligible_at_ms - failed_at_ms = 250"
        ),
        1
    );
    assert_eq!(
        store
            .conn
            .query_row(
                "SELECT a.state, i.state, o.kind FROM attempt a JOIN invocation i USING (run, revision, task, epoch)
                 JOIN preview_cas_staging_observation o ON o.attempt = a.id",
                [],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?))
            )
            .unwrap(),
        (
            "retry_failed".into(),
            "ready".into(),
            "cas_staging_install_error".into()
        )
    );
    let peer = SqliteTaskStore::open_read_only(&path).unwrap();
    for asset in plan.assets() {
        let report = peer.inspect_preview_materialization(asset).unwrap();
        assert_eq!(report.status, "retry_waiting");
        assert!(report.materializations.is_none());
    }
    // The original reservation still excludes the scopes during the wait.
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM write_reservation WHERE released = 0 AND epoch = 1"
        ),
        1
    );

    // The old fence can no longer renew, publish or spend another retry.
    let stale = success(&first, &cas, &plan);
    assert!(matches!(
        publish(&mut store, &cas, &stale),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(store.renew(&first, 60_000).is_err());
    // The delay is a real wall-clock bound. A refusal is required whenever the
    // store clock is still before eligibility after the claim; a stalled host
    // may reach it first, and then the admission is the legitimate retry.
    let eligible_at: i64 = count(&store, "SELECT eligible_at_ms FROM preview_retry_failure");
    let early = store.claim(&id, &worker, 60_000).unwrap();
    assert!(
        early.is_none() || now(&store.conn).unwrap() >= eligible_at,
        "the delay was not respected"
    );

    let second = early.unwrap_or_else(|| claim_after_delay(&mut store, &id, &worker));
    assert!(now(&store.conn).unwrap() >= eligible_at);
    let second = second.fence;
    assert_eq!(second.epoch, 2);
    assert_ne!(second.attempt, first.attempt);
    assert_eq!(count(&store, "SELECT count(*) FROM attempt"), 2);
    assert_eq!(count(&store, "SELECT count(*) FROM write_reservation"), 1);
    assert_eq!(count(&store, "SELECT highwater FROM write_generation"), 1);
    assert_eq!(status(&store, SIBLING), "in_flight");
    // The stopped projection ignores the earlier attempt's observation.
    assert!(
        serde_json::to_value(peer.inspect_stopped_preview_materialization(ASSET).unwrap())
            .unwrap()
            .get("staging_observation")
            .is_none()
    );
    assert!(matches!(
        publish(&mut store, &cas, &stale),
        Err(CommandError::Rejected(Rejection::Stale))
    ));

    let fresh = success(&second, &cas, &plan);
    let receipt = publish(&mut store, &cas, &fresh).unwrap();
    assert_eq!(receipt.completion.fence, second);
    assert_eq!(publish(&mut store, &cas, &fresh).unwrap(), receipt);
    assert!(matches!(
        publish(&mut store, &cas, &stale),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(
        store
            .record_preview_materialization_staging_retry(&second)
            .is_err()
    );
    assert!(store.claim(&id, &worker, 60_000).unwrap().is_none());
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM write_reservation WHERE released = 1"
        ),
        1
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM accepted WHERE epoch = 2 AND succeeded = 1"
        ),
        1
    );
    for asset in plan.assets() {
        let report = peer.inspect_preview_materialization(asset).unwrap();
        assert_eq!(report.status, "succeeded");
        let batch = report.materializations.unwrap();
        assert!(batch.values().all(|row| row.commit == fresh.0.commit));
    }
    // The retained failure, observation and both attempts stay as history.
    assert_eq!(
        count(&store, "SELECT count(*) FROM preview_retry_failure"),
        1
    );
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM preview_cas_staging_observation"
        ),
        1
    );
    write_scope::validate_history(&store.conn).unwrap();
    drop(peer);
    let reopened = SqliteTaskStore::open_read_only(&path).unwrap();
    assert_eq!(status(&reopened, ASSET), "succeeded");
}

#[test]
fn exhausted_retry_leaves_the_attempt_in_flight_until_hold() {
    let scratch = Scratch::new("staging-retry-exhausted");
    let cas = storage(&scratch);
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = batch_plan(&[ASSET, SIBLING]);
    store
        .submit_preview_materialization_with_retry(&plan, policy())
        .unwrap();
    let id = plan.invocation.id.clone();
    let worker = store.register_worker("local-materializer").unwrap();
    let first = store.claim(&id, &worker, 60_000).unwrap().unwrap().fence;
    assert!(
        store
            .record_preview_materialization_staging_retry(&first)
            .unwrap()
    );
    let second = claim_after_delay(&mut store, &id, &worker).fence;
    let before = store.conn.total_changes();
    assert!(
        !store
            .record_preview_materialization_staging_retry(&second)
            .unwrap()
    );
    assert_eq!(store.conn.total_changes(), before);
    // Passive evidence of the second error can still be retained.
    store.record_preview_cas_staging_error(&second).unwrap();
    assert_eq!(status(&store, ASSET), "in_flight");
    let stopped = store
        .inspect_stopped_preview_materialization(ASSET)
        .unwrap();
    assert_eq!(
        serde_json::to_value(stopped).unwrap()["staging_observation"]["fence"]["epoch"],
        json!(2)
    );
    // Lease loss under Hold never admits another attempt or publication.
    store
        .conn
        .execute("UPDATE attempt SET deadline = 1 WHERE epoch = 2", [])
        .unwrap();
    assert_eq!(status(&store, ASSET), "held");
    assert!(matches!(
        publish(&mut store, &cas, &success(&second, &cas, &plan)),
        Err(CommandError::Rejected(Rejection::Stale))
    ));
    assert!(
        store
            .record_preview_materialization_staging_retry(&second)
            .is_err()
    );
    assert_eq!(store.recover_expired(&id).unwrap(), Recovery::Held);
    assert!(store.claim(&id, &worker, 60_000).unwrap().is_none());
    assert_eq!(status(&store, SIBLING), "held");
    assert_eq!(count(&store, "SELECT count(*) FROM accepted"), 0);
    assert_eq!(count(&store, "SELECT count(*) FROM attempt"), 2);
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM write_reservation WHERE released = 0"
        ),
        1
    );
    write_scope::validate_history(&store.conn).unwrap();
}

#[test]
fn lost_or_unpinned_attempts_cannot_spend_a_retry() {
    let scratch = Scratch::new("staging-retry-refusals");
    let cas = storage(&scratch);
    // No policy: nothing is recorded and the attempt stays in flight.
    let path = scratch.path().join("unpinned");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = batch_plan(&[ASSET, SIBLING]);
    store.submit_preview_materialization(&plan).unwrap();
    let worker = store.register_worker("local-materializer").unwrap();
    let fence = store
        .claim(&plan.invocation.id, &worker, 60_000)
        .unwrap()
        .unwrap()
        .fence;
    let before = store.conn.total_changes();
    assert!(
        !store
            .record_preview_materialization_staging_retry(&fence)
            .unwrap()
    );
    assert_eq!(store.conn.total_changes(), before);
    assert_eq!(status(&store, ASSET), "in_flight");

    for mode in ["expired", "cancelled", "failed", "foreign", "inactive"] {
        let path = scratch.path().join(mode);
        let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
        store
            .submit_preview_materialization_with_retry(&plan, policy())
            .unwrap();
        let worker = store.register_worker("local-materializer").unwrap();
        let mut fence = store
            .claim(&plan.invocation.id, &worker, 60_000)
            .unwrap()
            .unwrap()
            .fence;
        match mode {
            "expired" => {
                store
                    .conn
                    .execute("UPDATE attempt SET deadline = 1", [])
                    .unwrap();
            }
            "cancelled" => {
                store.cancel(&plan.invocation.id).unwrap();
            }
            "failed" => {
                // A definitive output error is an accepted failure.
                store
                    .complete(&Completion {
                        fence: fence.clone(),
                        commit: "invalid-output".into(),
                        status: OutcomeStatus::Failed,
                        outcome: local_preview::failed_outcome(),
                    })
                    .unwrap();
            }
            "foreign" => fence.attempt = "0".repeat(32),
            _ => store.deactivate().unwrap(),
        }
        assert!(
            store
                .record_preview_materialization_staging_retry(&fence)
                .is_err(),
            "{mode}"
        );
        assert_eq!(
            count(&store, "SELECT count(*) FROM preview_retry_failure"),
            0,
            "{mode}"
        );
        assert_eq!(count(&store, "SELECT count(*) FROM attempt"), 1, "{mode}");
        if mode != "inactive" {
            assert!(
                store
                    .claim(&plan.invocation.id, &worker, 60_000)
                    .unwrap()
                    .is_none(),
                "{mode}"
            );
        }
        let expected = match mode {
            "failed" => "failed",
            "foreign" => "in_flight",
            _ => "held",
        };
        assert_eq!(status(&store, ASSET), expected, "{mode}");
        if mode == "failed" {
            assert!(matches!(
                publish(&mut store, &cas, &success(&fence, &cas, &plan)),
                Err(CommandError::Rejected(
                    Rejection::Conflict | Rejection::Stale
                ))
            ));
        }
    }
}

#[test]
fn placed_retry_admits_every_attempt_under_the_sole_revision() {
    let scratch = Scratch::new("staging-retry-placed");
    let cas = storage(&scratch);
    let path = scratch.path().join("native");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = batch_plan(&[SIBLING, ASSET]);
    let (binding, snapshot) = placed::placed_policy(&plan);
    let (revision, incarnations) = store
        .submit_placed_preview_materialization_with_retry(&plan, &binding, &snapshot, policy())
        .unwrap();
    assert_eq!(revision, 1);
    let id = plan.invocation.id.clone();
    let writer = &incarnations["writer"];
    let first = store.claim(&id, writer, 60_000).unwrap().unwrap().fence;
    assert!(
        store
            .record_preview_materialization_staging_retry(&first)
            .unwrap()
    );
    assert_eq!(status(&store, ASSET), "retry_waiting");
    sleep(Duration::from_millis(u64::from(DELAY_MS) + 50));
    // The ineligible slot is still refused with no attempt.
    assert!(matches!(
        store.claim(&id, &incarnations["archive"], 60_000),
        Err(CommandError::PlacementDenied(_))
    ));
    let second = claim_after_delay(&mut store, &id, writer).fence;
    assert_eq!(second.epoch, 2);
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM attempt WHERE placement_revision = 1"
        ),
        2
    );
    let receipt = publish(&mut store, &cas, &success(&second, &cas, &plan)).unwrap();
    assert_eq!(receipt.completion.fence.epoch, 2);
    assert_eq!(status(&store, SIBLING), "succeeded");
    write_scope::validate_history(&store.conn).unwrap();
}
