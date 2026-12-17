use super::{
    CommandError, DiscoveredTriggerRequest, MAX_DISCOVERY_PAGE, Rejection, Result, SqliteTaskStore,
    TriggerRequest, read_requests, require, valid_key,
};
use flow_core::schedule::{SCHEDULE_REQUEST_PREFIX, SCHEDULE_TICK_KEY_PREFIX};
use flow_model::native_task::trigger_run_id;
use rusqlite::{Connection, OptionalExtension, params};

pub use flow_model::native_trigger::TriggerRun;

#[cfg(target_os = "linux")]
#[derive(serde::Serialize)]
pub struct CatalogSensorRequestStatus {
    pub key: String,
    pub catalog_cut: String,
    pub pending: bool,
    pub run: Option<String>,
}

#[cfg(target_os = "linux")]
#[derive(serde::Serialize)]
pub struct CatalogSensorRequestPage {
    pub requests: Vec<CatalogSensorRequestStatus>,
    pub next_after: Option<String>,
}

impl SqliteTaskStore {
    /// Read accepted request identities and delivery state for one ordinary
    /// sensor. Key order uses the existing unique index. A page token is a
    /// browse position only; later inserts can sort before it.
    #[cfg(target_os = "linux")]
    pub fn catalog_sensor_requests(
        &self,
        trigger: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<CatalogSensorRequestPage> {
        require(
            super::sensor::is_catalog_sensor(trigger)
                && after.is_none_or(valid_key)
                && (1..=MAX_DISCOVERY_PAGE).contains(&limit),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        super::super::require_active(&tx, &self.deployment)?;
        let mut requests = {
            let mut query = tx.prepare(
                "SELECT i.request_key, i.payload, i.pending, r.run_id
                 FROM trigger_request_intent i LEFT JOIN trigger_logical_run r
                 USING (trigger_key, request_key)
                 WHERE i.trigger_key = ?1 AND i.request_key > ?2
                 ORDER BY i.request_key LIMIT ?3",
            )?;
            let mut rows = query.query(params![trigger, after.unwrap_or(""), limit + 1])?;
            let mut requests = Vec::new();
            while let Some(row) = rows.next()? {
                let request = TriggerRequest {
                    key: row.get(0)?,
                    payload: row.get(1)?,
                };
                let pending: bool = row.get(2)?;
                let run: Option<String> = row.get(3)?;
                let expected = trigger_run_id(&self.deployment.namespace, trigger, &request.key)
                    .ok_or(CommandError::Format)?;
                if !request.is_valid()
                    || (!pending && run.is_none())
                    || run.as_ref().is_some_and(|run| run != &expected)
                {
                    return Err(CommandError::Format);
                }
                let catalog_cut = request.catalog_cut()?.ok_or(CommandError::Format)?;
                super::catalog::require_generic_delivery(&tx, trigger, &request)?;
                let catalog_cut = catalog_cut.to_owned();
                requests.push(CatalogSensorRequestStatus {
                    key: request.key,
                    catalog_cut,
                    pending,
                    run,
                });
            }
            requests
        };
        let next_after = if requests.len() > limit as usize {
            requests.pop();
            requests.last().map(|request| request.key.clone())
        } else {
            None
        };
        tx.commit()?;
        Ok(CatalogSensorRequestPage {
            requests,
            next_after,
        })
    }

    /// Read one accepted ordinary sensor intent, including after delivery.
    /// The result is a selector for native replay, not a new request.
    #[cfg(target_os = "linux")]
    pub fn lookup_catalog_sensor_request(
        &self,
        trigger: &str,
        key: &str,
    ) -> Result<Option<TriggerRequest>> {
        require(super::sensor::is_catalog_sensor(trigger) && valid_key(key))?;
        let tx = self.conn.unchecked_transaction()?;
        super::super::require_active(&tx, &self.deployment)?;
        let request = read_binding(&tx, trigger, key)?.map(|binding| TriggerRequest {
            key: key.to_owned(),
            payload: binding.payload,
        });
        if let Some(request) = &request {
            require(request.is_valid() && request.catalog_cut()?.is_some())?;
            super::catalog::require_generic_delivery(&tx, trigger, request)?;
        }
        tx.commit()?;
        Ok(request)
    }

    /// Read the oldest pending ordinary intents, including any whose run already exists.
    /// Dedicated delivery routes, including scoped sensors, are excluded.
    /// This is not a claim. Poll again after processing; never persist a scan
    /// position as a delivery watermark.
    pub fn pending_trigger_requests(&self, limit: u32) -> Result<Vec<DiscoveredTriggerRequest>> {
        require((1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        let private_prefix: Option<&str> = None;
        #[cfg(all(test, target_os = "linux"))]
        let private_prefix = if matches!(self.schema, super::super::NativeSchema::SensorFixture) {
            Some(super::sensor_fixture::gated_root::PREFIX)
        } else {
            private_prefix
        };
        #[cfg(not(target_os = "linux"))]
        let scoped_prefix: Option<&[u8]> = None;
        #[cfg(target_os = "linux")]
        let scoped_prefix = Some(super::sensor_target_slice::TRIGGER_PREFIX.as_bytes());
        let mut query = self.conn.prepare(
            "SELECT position, trigger_key, request_key, payload FROM trigger_request_intent i
             WHERE pending = 1
               AND substr(CAST(request_key AS BLOB), 1, length(?2)) <> ?2
               AND substr(payload, 1, length(?3)) <> ?3
               AND (?4 IS NULL OR substr(i.request_key, 1, length(?4)) <> ?4)
               AND NOT EXISTS (SELECT 1 FROM daily_schedule_registration s
                               WHERE s.trigger_key = i.trigger_key)
               AND substr(CAST(i.trigger_key AS BLOB), 1, length(?5)) <> ?5
               AND substr(CAST(i.trigger_key AS BLOB), 1, length(?6)) <> ?6
               AND (?7 IS NULL OR substr(CAST(i.trigger_key AS BLOB), 1, length(?7)) <> ?7)
             ORDER BY position LIMIT ?1",
        )?;
        read_requests(
            &mut query,
            params![
                limit,
                SCHEDULE_TICK_KEY_PREFIX.as_bytes(),
                SCHEDULE_REQUEST_PREFIX,
                private_prefix,
                super::super::ordered_consumption::SENSOR_TRIGGER_PREFIX.as_bytes(),
                flow_core::partition::backfill_campaign::TRIGGER_PREFIX.as_bytes(),
                scoped_prefix,
            ],
        )
    }

    /// Create or return the same logical run for an accepted request. The
    /// supplied payload must match exactly, including after acknowledgement.
    /// Unknown requests are stale; mismatched payloads conflict. This command
    /// deliberately accepts no plan and does not acknowledge delivery.
    pub fn create_or_get_trigger_run(
        &mut self,
        trigger: &str,
        request: &TriggerRequest,
    ) -> Result<TriggerRun> {
        self.create_trigger_run(trigger, request, false)
    }

    /// The explicit sensor dispatcher may hand a scoped intent over to its
    /// exact native write declaration, atomically with creating the run.
    #[cfg(target_os = "linux")]
    pub fn prepare_catalog_sensor_dispatch(
        &mut self,
        trigger: &str,
        request: &TriggerRequest,
    ) -> Result<TriggerRun> {
        require(super::sensor::is_catalog_sensor(trigger) && request.catalog_cut()?.is_some())?;
        self.create_trigger_run(trigger, request, true)
    }

    fn create_trigger_run(
        &mut self,
        trigger: &str,
        request: &TriggerRequest,
        _explicit_sensor_dispatch: bool,
    ) -> Result<TriggerRun> {
        #[cfg(target_os = "linux")]
        let scoped = trigger.starts_with(super::sensor_target_slice::TRIGGER_PREFIX);
        #[cfg(target_os = "linux")]
        require(!scoped || _explicit_sensor_dispatch)?;
        require(request.is_valid())?;
        let id = trigger_run_id(&self.deployment.namespace, trigger, &request.key)
            .ok_or(Rejection::Invalid)?;
        self.write(|tx, _deployment| {
            super::catalog::require_generic_delivery(tx, trigger, request)?;
            let Binding {
                payload, run_id, ..
            } = read_binding(tx, trigger, &request.key)?.ok_or(Rejection::Stale)?;
            if payload != request.payload {
                return Err(Rejection::Conflict.into());
            }
            #[cfg(target_os = "linux")]
            let fresh_run = run_id.is_none();
            if let Some(existing) = run_id {
                if existing != id {
                    return Err(CommandError::Format);
                }
            } else {
                insert_run(tx, &id, trigger, &request.key)?;
            }
            let run = TriggerRun {
                id,
                trigger: trigger.to_owned(),
                request: request.clone(),
            };
            #[cfg(target_os = "linux")]
            if scoped {
                super::sensor_target_slice::project(tx, _deployment, &run, fresh_run)?;
            }
            Ok(run)
        })
    }

    /// Look up the immutable run by stable intent key, whether or not delivery
    /// was acknowledged. An accepted but not yet dispatched intent has no run.
    pub fn lookup_trigger_run(
        &self,
        trigger: &str,
        request_key: &str,
    ) -> Result<Option<TriggerRun>> {
        let expected = trigger_run_id(&self.deployment.namespace, trigger, request_key)
            .ok_or(Rejection::Invalid)?;
        let Some(Binding {
            payload,
            run_id: Some(id),
            ..
        }) = read_binding(&self.conn, trigger, request_key)?
        else {
            return Ok(None);
        };
        let request = TriggerRequest {
            key: request_key.to_owned(),
            payload,
        };
        if id != expected || !request.is_valid() {
            return Err(CommandError::Format);
        }
        Ok(Some(TriggerRun {
            id,
            trigger: trigger.to_owned(),
            request,
        }))
    }

    /// Idempotently acknowledge only an already-created run with the exact
    /// binding. An absent run is stale; a different ID or payload conflicts.
    pub fn acknowledge_trigger_request(&mut self, run: &TriggerRun) -> Result<()> {
        require(valid_key(&run.trigger) && valid_key(&run.id) && run.request.is_valid())?;
        self.write(|tx, deployment| {
            super::catalog::require_generic_delivery(tx, &run.trigger, &run.request)?;
            let Binding {
                payload, run_id, ..
            } = read_binding(tx, &run.trigger, &run.request.key)?.ok_or(Rejection::Stale)?;
            let id = run_id.ok_or(Rejection::Stale)?;
            if trigger_run_id(&deployment.namespace, &run.trigger, &run.request.key).as_deref()
                != Some(id.as_str())
            {
                return Err(CommandError::Format);
            }
            if id != run.id || payload != run.request.payload {
                return Err(Rejection::Conflict.into());
            }
            if let Some(pin) = run.request.catalog_cut()? {
                super::catalog::require_planned(tx, run, pin)?;
            }
            mark_delivered(tx, &run.trigger, &run.request.key)?;
            Ok(())
        })
    }
}

pub(in crate::native_task) fn insert_run(
    tx: &Connection,
    id: &str,
    trigger: &str,
    key: &str,
) -> Result<()> {
    // Never adopt unrelated invocations that already use this ID.
    if tx.execute(
        "INSERT INTO trigger_logical_run (run_id, trigger_key, request_key)
         SELECT ?1, ?2, ?3 WHERE NOT EXISTS (SELECT 1 FROM invocation WHERE run = ?1)
         ON CONFLICT (run_id) DO NOTHING",
        params![id, trigger, key],
    )? != 1
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(in crate::native_task) fn mark_delivered(
    tx: &Connection,
    trigger: &str,
    key: &str,
) -> Result<usize> {
    Ok(tx.execute(
        "UPDATE trigger_request_intent SET pending = 0
         WHERE (trigger_key, request_key) = (?1, ?2) AND pending = 1",
        params![trigger, key],
    )?)
}

pub(in crate::native_task) struct Binding {
    pub(in crate::native_task) payload: Vec<u8>,
    pub(in crate::native_task) run_id: Option<String>,
    pub(in crate::native_task) pending: bool,
}

pub(in crate::native_task) fn read_binding(
    conn: &Connection,
    trigger: &str,
    request: &str,
) -> Result<Option<Binding>> {
    Ok(conn
        .query_row(
            "SELECT i.payload, r.run_id, i.pending FROM trigger_request_intent i
         LEFT JOIN trigger_logical_run r USING (trigger_key, request_key)
         WHERE (i.trigger_key, i.request_key) = (?1, ?2)",
            params![trigger, request],
            |row| {
                Ok(Binding {
                    payload: row.get(0)?,
                    run_id: row.get(1)?,
                    pending: row.get(2)?,
                })
            },
        )
        .optional()?)
}

#[cfg(test)]
mod tests;
