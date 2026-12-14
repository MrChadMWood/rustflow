//! Stable request-to-run delivery with a separate, per-request acknowledgement.

use super::*;
use flow_core::schedule::{SCHEDULE_REQUEST_PREFIX, SCHEDULE_TICK_KEY_PREFIX};
use flow_model::native_task::trigger_run_id;

impl PostgresTasks {
    /// Pending ordinary delivery is not a claim. Start each sweep at the first
    /// pending key. Schedule-marked requests and registered triggers are excluded.
    pub fn pending_trigger_requests(
        &self,
        limit: u32,
    ) -> Result<Vec<DiscoveredTriggerRequest>, Error> {
        validate((1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        self.inspect(|tx| {
            tx.query("SELECT trigger_key, request_key, payload FROM flow_native_v1.trigger_request_intent i
                WHERE pending
                  AND NOT starts_with(request_key, $2)
                  AND substring(payload FOR octet_length($3::bytea)) <> $3
                  AND NOT starts_with(trigger_key, $4)
                  AND NOT EXISTS (SELECT 1 FROM flow_native_v1.daily_schedule_registration s
                                  WHERE s.trigger_key = i.trigger_key)
                ORDER BY trigger_key, request_key LIMIT $1",
                &[&i64::from(limit), &SCHEDULE_TICK_KEY_PREFIX, &SCHEDULE_REQUEST_PREFIX,
                    &ordered_consumption::MERGE_SENSOR_TRIGGER_PREFIX])?
                .into_iter().map(|row| {
                    let trigger: String = row.try_get(0)?;
                    let request = TriggerRequest { key: row.try_get(1)?, payload: row.try_get(2)? };
                    if !valid_key(&trigger) || !request.is_valid() { return Err(Error::Invariant); }
                    Ok(DiscoveredTriggerRequest { trigger, request })
                }).collect()
        })
    }

    /// An exact accepted request always finds the same run. No task plan or ACK is written.
    pub fn create_or_get_trigger_run(
        &self,
        trigger: &str,
        request: &TriggerRequest,
    ) -> Result<TriggerRun, Error> {
        validate(request.is_valid())?;
        let id = trigger_run_id(&self.deployment.namespace, trigger, &request.key)
            .ok_or(Rejection::Invalid)?;
        self.command(|tx| {
            catalog_task::require_generic_delivery(tx, trigger, request)?;
            let (payload, _) = lock_request(tx, trigger, &request.key)?;
            if payload != request.payload {
                return Err(Rejection::Conflict.into());
            }
            if let Some(existing) = run_id(tx, trigger, &request.key)? {
                if existing != id {
                    return Err(Error::Invariant);
                }
            } else {
                insert_run(tx, &id, trigger, &request.key)?;
            }
            Ok(TriggerRun {
                id,
                trigger: trigger.into(),
                request: request.clone(),
            })
        })
    }

    pub fn lookup_trigger_run(
        &self,
        trigger: &str,
        request_key: &str,
    ) -> Result<Option<TriggerRun>, Error> {
        let expected = trigger_run_id(&self.deployment.namespace, trigger, request_key)
            .ok_or(Rejection::Invalid)?;
        self.inspect(|tx| {
            let Some(row) = tx.query_opt(
                "SELECT r.run_id, i.payload FROM flow_native_v1.trigger_logical_run r
                JOIN flow_native_v1.trigger_request_intent i USING (trigger_key, request_key)
                WHERE (r.trigger_key, r.request_key) = ($1, $2)",
                &[&trigger, &request_key],
            )?
            else {
                return Ok(None);
            };
            let id: String = row.try_get(0)?;
            let request = TriggerRequest {
                key: request_key.into(),
                payload: row.try_get(1)?,
            };
            if id != expected || !request.is_valid() {
                return Err(Error::Invariant);
            }
            Ok(Some(TriggerRun {
                id,
                trigger: trigger.into(),
                request,
            }))
        })
    }

    pub fn acknowledge_trigger_request(&self, binding: &TriggerRun) -> Result<(), Error> {
        self.command(|tx| {
            self.lock_trigger_binding(tx, binding)?;
            if let Some(digest) = binding.request.catalog_cut()? {
                let task = catalog_task::CatalogInvocation::load(tx, &binding.id, digest)?
                    .ok_or(Rejection::Stale)?;
                if !task.is_persisted(tx)? {
                    return Err(Rejection::Stale.into());
                }
            }
            mark_delivered(tx, &binding.trigger, &binding.request.key)?;
            Ok(())
        })
    }

    pub(super) fn lock_trigger_binding(
        &self,
        tx: &mut Transaction<'_>,
        binding: &TriggerRun,
    ) -> Result<(), Error> {
        validate(valid_key(&binding.id) && binding.request.is_valid())?;
        let trigger = &binding.trigger;
        let key = &binding.request.key;
        let expected =
            trigger_run_id(&self.deployment.namespace, trigger, key).ok_or(Rejection::Invalid)?;
        catalog_task::require_generic_delivery(tx, trigger, &binding.request)?;
        let (payload, _) = lock_request(tx, trigger, key)?;
        let id = run_id(tx, trigger, key)?.ok_or(Rejection::Stale)?;
        if id != expected {
            return Err(Error::Invariant);
        }
        if id != binding.id || payload != binding.request.payload {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
}

pub(super) fn insert_run(
    tx: &mut Transaction<'_>,
    id: &str,
    trigger: &str,
    key: &str,
) -> Result<(), Error> {
    if tx.execute(
        "INSERT INTO flow_native_v1.trigger_logical_run (run_id, trigger_key, request_key)
        SELECT $1, $2, $3 WHERE NOT EXISTS (SELECT 1 FROM flow_native_v1.invocation WHERE run = $1)
        ON CONFLICT (run_id) DO NOTHING",
        &[&id, &trigger, &key],
    )? != 1
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn mark_delivered(
    tx: &mut Transaction<'_>,
    trigger: &str,
    key: &str,
) -> Result<u64, Error> {
    Ok(tx.execute(
        "UPDATE flow_native_v1.trigger_request_intent SET pending = false
        WHERE (trigger_key, request_key) = ($1, $2) AND pending",
        &[&trigger, &key],
    )?)
}

pub(super) fn lock_request(
    tx: &mut Transaction<'_>,
    trigger: &str,
    key: &str,
) -> Result<(Vec<u8>, bool), Error> {
    let row = tx
        .query_opt(
            "SELECT payload, pending FROM flow_native_v1.trigger_request_intent
        WHERE (trigger_key, request_key) = ($1, $2) FOR NO KEY UPDATE",
            &[&trigger, &key],
        )?
        .ok_or(Rejection::Stale)?;
    Ok((row.try_get(0)?, row.try_get(1)?))
}

pub(super) fn run_id(
    tx: &mut Transaction<'_>,
    trigger: &str,
    key: &str,
) -> Result<Option<String>, Error> {
    // READ COMMITTED takes a fresh snapshot after a wait on the intent row.
    tx.query_opt(
        "SELECT run_id FROM flow_native_v1.trigger_logical_run
        WHERE (trigger_key, request_key) = ($1, $2)",
        &[&trigger, &key],
    )?
    .map(|row| row.try_get(0))
    .transpose()
    .map_err(Error::from)
}
