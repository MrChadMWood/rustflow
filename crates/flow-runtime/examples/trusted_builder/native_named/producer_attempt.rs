//! Exercise the first SDK producer claim against a retained pair, without a worker exchange.

use super::*;
use flow_model::native_task::{Completion, Deployment, OutcomeStatus, Recovery};
use flow_store::native_task::SdkNamedProducerAttempt;
use rusqlite::params;
use std::{sync::Barrier, thread};

const CLAIM: Error = Error("NAMED_SDK_PRODUCER_CLAIM");

pub(crate) fn probe(origin: &SdkNamedOrigin, database: &Path) -> Result<Value, Error> {
    let mut store = SqliteTaskStore::open(database).map_err(|_| DATABASE)?;
    let deployment = store.deployment().clone();
    let (producer, _) = origin.producer();
    let (consumer, input) = origin.consumer();
    if !store
        .verify_sdk_named_origin(&deployment, origin)
        .map_err(|_| CLAIM)?
    {
        return Err(CLAIM);
    }
    let worker = store.register_worker("sdk-first-a").map_err(|_| DATABASE)?;
    let second = store.register_worker("sdk-first-b").map_err(|_| DATABASE)?;
    let sql = Connection::open(database).map_err(|_| DATABASE)?;
    check_refusals(&mut store, &sql, &deployment, origin, &worker)?;
    check_rollback(&mut store, &sql, &deployment, origin, &worker)?;
    let attempt = contend(database, &deployment, origin, [&worker, &second])?;
    let reader = SqliteTaskStore::open_read_only(database).map_err(|_| DATABASE)?;
    let evidence = reader
        .verify_sdk_named_producer(&attempt)
        .map_err(|_| CLAIM)?;
    let fence = evidence.fence();
    if fence.epoch != 1
        || fence.invocation != producer.id
        || fence.deployment != deployment
        || ![&worker, &second].contains(&&fence.worker_incarnation)
        || !matches!(
            store.claim_sdk_named_producer(&deployment, origin, &worker, 5_000),
            Ok(None)
        )
        || !matches!(store.claim(&consumer.id, &worker, 5_000), Ok(None))
        || !matches!(
            store.claim_local_named_consumer(consumer, input, &worker, 5_000),
            Ok(None)
        )
        || !matches!(
            store.complete(&Completion {
                commit: format!("local:{}", fence.attempt),
                fence: fence.clone(),
                status: OutcomeStatus::Failed,
                outcome: local_preview::failed_outcome(),
            }),
            Err(CommandError::Rejected(Rejection::Conflict))
        )
    {
        return Err(CLAIM);
    }
    let retained: Value = serde_json::from_slice(evidence.origin_pin()).map_err(|_| CLAIM)?;
    let result = json!({
        "fence": fence,
        "lease_until_ms": evidence.lease_until_ms(),
        "origin_pin": retained,
        "execution_authorized": false,
    });
    let renewed = store.renew(fence, 15_000).map_err(|_| CLAIM)?;
    if renewed <= evidence.lease_until_ms()
        || reader
            .verify_sdk_named_producer(&attempt)
            .map_err(|_| CLAIM)?
            .lease_until_ms()
            != renewed
    {
        return Err(CLAIM);
    }
    check_stale(&mut store, &reader, &sql, &attempt, &deployment, origin)?;
    Ok(result)
}

fn check_refusals(
    store: &mut SqliteTaskStore,
    sql: &Connection,
    deployment: &Deployment,
    origin: &SdkNamedOrigin,
    worker: &str,
) -> Result<(), Error> {
    let (producer, contract) = origin.producer();
    let (consumer, input) = origin.consumer();
    if !matches!(
        store.claim_sdk_named_producer(&other_deployment(deployment), origin, worker, 1_000),
        Err(CommandError::Rejected(Rejection::Conflict))
    ) || !matches!(
        store.claim_sdk_named_producer(deployment, origin, "unregistered", 1_000),
        Err(CommandError::Rejected(Rejection::Stale))
    ) || !matches!(
        store.claim_sdk_named_producer(deployment, origin, worker, 0),
        Err(CommandError::Rejected(Rejection::Invalid))
    ) || !matches!(store.claim(&producer.id, worker, 1_000), Ok(None))
        || !matches!(store.claim(&consumer.id, worker, 1_000), Ok(None))
        || !matches!(
            store.claim_local_named_plan(producer, contract, worker, 1_000),
            Ok(None)
        )
        || !matches!(
            store.claim_local_named_consumer(consumer, input, worker, 1_000),
            Ok(None)
        )
    {
        return Err(CLAIM);
    }
    for (task, altered) in [
        (&producer.id.task, None),
        (&consumer.id.task, Some(b"wrong origin pin".as_slice())),
    ] {
        let pin: Vec<u8> = sql
            .query_row(
                "SELECT executable_origin FROM invocation WHERE task = ?1",
                [task],
                |row| row.get(0),
            )
            .map_err(|_| DATABASE)?;
        let update = "UPDATE invocation SET origin_required = (?2 IS NOT NULL), executable_origin = ?2 WHERE task = ?1";
        sql.execute(update, params![task, altered])
            .map_err(|_| DATABASE)?;
        let refused = store.claim_sdk_named_producer(deployment, origin, worker, 1_000);
        sql.execute(update, params![task, pin])
            .map_err(|_| DATABASE)?;
        if !matches!(refused, Err(CommandError::Rejected(Rejection::Conflict))) {
            return Err(CLAIM);
        }
    }
    Ok(())
}

fn check_rollback(
    store: &mut SqliteTaskStore,
    sql: &Connection,
    deployment: &Deployment,
    origin: &SdkNamedOrigin,
    worker: &str,
) -> Result<(), Error> {
    sql.execute_batch(
        "CREATE TRIGGER probe_claim_abort BEFORE UPDATE OF epoch ON invocation
         WHEN NEW.epoch = 1 AND EXISTS (SELECT 1 FROM attempt WHERE task = NEW.task)
         BEGIN SELECT RAISE(ABORT, 'probe claim abort'); END;",
    )
    .map_err(|_| DATABASE)?;
    let refused = store.claim_sdk_named_producer(deployment, origin, worker, 1_000);
    sql.execute_batch("DROP TRIGGER probe_claim_abort")
        .map_err(|_| DATABASE)?;
    if !matches!(
        refused,
        Err(CommandError::Sqlite(rusqlite::Error::SqliteFailure(_, Some(message))))
            if message == "probe claim abort"
    ) || !store
        .verify_sdk_named_origin(deployment, origin)
        .map_err(|_| CLAIM)?
    {
        return Err(Error("NAMED_SDK_PRODUCER_ROLLBACK"));
    }
    Ok(())
}

fn contend<'a>(
    database: &Path,
    deployment: &Deployment,
    origin: &'a SdkNamedOrigin,
    workers: [&str; 2],
) -> Result<SdkNamedProducerAttempt<'a>, Error> {
    let first = SqliteTaskStore::open(database).map_err(|_| DATABASE)?;
    let second = SqliteTaskStore::open(database).map_err(|_| DATABASE)?;
    let start = Barrier::new(2);
    thread::scope(|scope| {
        let [first, second] =
            [(first, workers[0]), (second, workers[1])].map(|(mut store, worker)| {
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    store.claim_sdk_named_producer(deployment, origin, worker, 10_000)
                })
            });
        let first = first.join().map_err(|_| CLAIM)?.map_err(|_| CLAIM)?;
        let second = second.join().map_err(|_| CLAIM)?.map_err(|_| CLAIM)?;
        match (first, second) {
            (Some(winner), None) | (None, Some(winner)) => Ok(winner),
            _ => Err(CLAIM),
        }
    })
}

fn check_stale(
    store: &mut SqliteTaskStore,
    reader: &SqliteTaskStore,
    sql: &Connection,
    attempt: &SdkNamedProducerAttempt<'_>,
    deployment: &Deployment,
    origin: &SdkNamedOrigin,
) -> Result<(), Error> {
    let evidence = reader
        .verify_sdk_named_producer(attempt)
        .map_err(|_| CLAIM)?;
    let fence = evidence.fence();
    let update = "UPDATE invocation SET executable_origin = ?1 WHERE task = 'consumer'";
    sql.execute(update, [b"altered".as_slice()])
        .map_err(|_| DATABASE)?;
    let changed_peer = reader.verify_sdk_named_producer(attempt);
    sql.execute(update, [evidence.origin_pin()])
        .map_err(|_| DATABASE)?;
    let worker_update = "UPDATE attempt SET worker = ?2 WHERE id = ?1";
    let other_worker: String = sql
        .query_row(
            "SELECT incarnation FROM worker WHERE incarnation <> ?1 LIMIT 1",
            [&fence.worker_incarnation],
            |row| row.get(0),
        )
        .map_err(|_| DATABASE)?;
    sql.execute(worker_update, params![fence.attempt, other_worker])
        .map_err(|_| DATABASE)?;
    let changed_worker = reader.verify_sdk_named_producer(attempt);
    sql.execute(
        worker_update,
        params![fence.attempt, fence.worker_incarnation],
    )
    .map_err(|_| DATABASE)?;
    sql.execute(
        "UPDATE attempt SET deadline = 0 WHERE id = ?1",
        [&fence.attempt],
    )
    .map_err(|_| DATABASE)?;
    if !matches!(
        changed_peer,
        Err(CommandError::Rejected(Rejection::Conflict))
    ) || !matches!(
        changed_worker,
        Err(CommandError::Rejected(Rejection::Stale))
    ) || !matches!(
        reader.verify_sdk_named_producer(attempt),
        Err(CommandError::Rejected(Rejection::Stale))
    ) || !matches!(store.recover_expired(&fence.invocation), Ok(Recovery::Held))
        || !matches!(
            store.claim_sdk_named_producer(deployment, origin, &fence.worker_incarnation, 1_000),
            Ok(None)
        )
    {
        return Err(Error("NAMED_SDK_PRODUCER_STALE"));
    }
    Ok(())
}
