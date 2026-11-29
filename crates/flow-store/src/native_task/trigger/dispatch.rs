use super::{
    CommandError, DiscoveredTriggerRequest, MAX_DISCOVERY_PAGE, Rejection, Result, SqliteTaskStore,
    TriggerRequest, read_requests, require, valid_key,
};
use flow_model::native_task::trigger_run_id;
use rusqlite::{Connection, OptionalExtension, params};

/// An immutable logical run bound to an accepted intent. This is neither a
/// plan nor evidence of task submission, execution, or delivery acknowledgement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerRun {
    pub id: String,
    pub trigger: String,
    pub request: TriggerRequest,
}

impl SqliteTaskStore {
    /// Read the oldest pending intents, including any whose run already exists.
    /// This is not a claim. Poll again after processing; never persist a scan
    /// position as a delivery watermark.
    pub fn pending_trigger_requests(&self, limit: u32) -> Result<Vec<DiscoveredTriggerRequest>> {
        require((1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        let mut query = self.conn.prepare(
            "SELECT position, trigger_key, request_key, payload FROM trigger_request_intent
             WHERE pending = 1 ORDER BY position LIMIT ?1",
        )?;
        read_requests(&mut query, [limit])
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
        require(request.is_valid())?;
        let id = trigger_run_id(&self.deployment.namespace, trigger, &request.key)
            .ok_or(Rejection::Invalid)?;
        self.write(|tx, _| {
            let Binding { payload, run_id } =
                read_binding(tx, trigger, &request.key)?.ok_or(Rejection::Stale)?;
            if payload != request.payload {
                return Err(Rejection::Conflict.into());
            }
            if let Some(existing) = run_id {
                if existing != id {
                    return Err(CommandError::Format);
                }
            } else {
                // Never adopt unrelated invocations that already use this ID.
                let inserted = tx.execute(
                    "INSERT INTO trigger_logical_run (run_id, trigger_key, request_key)
                     SELECT ?1, ?2, ?3 WHERE NOT EXISTS (SELECT 1 FROM invocation WHERE run = ?1)
                     ON CONFLICT (run_id) DO NOTHING",
                    params![id, trigger, request.key],
                )?;
                if inserted != 1 {
                    return Err(Rejection::Conflict.into());
                }
            }
            Ok(TriggerRun {
                id,
                trigger: trigger.to_owned(),
                request: request.clone(),
            })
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
            let Binding { payload, run_id } =
                read_binding(tx, &run.trigger, &run.request.key)?.ok_or(Rejection::Stale)?;
            let id = run_id.ok_or(Rejection::Stale)?;
            if trigger_run_id(&deployment.namespace, &run.trigger, &run.request.key).as_deref()
                != Some(id.as_str())
            {
                return Err(CommandError::Format);
            }
            if id != run.id || payload != run.request.payload {
                return Err(Rejection::Conflict.into());
            }
            tx.execute(
                "UPDATE trigger_request_intent SET pending = 0
                 WHERE (trigger_key, request_key) = (?1, ?2) AND pending = 1",
                params![run.trigger, run.request.key],
            )?;
            Ok(())
        })
    }
}

struct Binding {
    payload: Vec<u8>,
    run_id: Option<String>,
}

fn read_binding(conn: &Connection, trigger: &str, request: &str) -> Result<Option<Binding>> {
    Ok(conn
        .query_row(
            "SELECT i.payload, r.run_id FROM trigger_request_intent i
         LEFT JOIN trigger_logical_run r USING (trigger_key, request_key)
         WHERE (i.trigger_key, i.request_key) = (?1, ?2)",
            params![trigger, request],
            |row| {
                Ok(Binding {
                    payload: row.get(0)?,
                    run_id: row.get(1)?,
                })
            },
        )
        .optional()?)
}

#[cfg(test)]
mod tests;
