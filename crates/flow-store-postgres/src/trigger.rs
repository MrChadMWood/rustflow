//! Trigger progress and durable request intent, without catalog or dispatch authority.

use std::collections::HashSet;

use super::{
    Error, MAX_DISCOVERY_PAGE, PostgresTasks, Rejection, Transaction, valid_key, validate,
};

pub const MAX_TRIGGER_CURSOR_BYTES: usize = 4096;
pub const MAX_TRIGGER_REQUEST_BYTES: usize = 4096;
pub const MAX_TRIGGER_REQUESTS: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TriggerCursor {
    pub revision: i64,
    /// Opaque, secret-free bytes. Initially empty at revision zero.
    pub value: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerRequest {
    pub key: String,
    /// Exact, secret-free intent bytes (not an inline credential or signed URL).
    pub payload: Vec<u8>,
}

impl TriggerRequest {
    fn is_valid(&self) -> bool {
        valid_key(&self.key) && (1..=MAX_TRIGGER_REQUEST_BYTES).contains(&self.payload.len())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TriggerEvaluation {
    /// Stable trigger namespace within this deployment database.
    pub trigger: String,
    /// Stable evaluation ID within this trigger namespace.
    pub id: String,
    pub expected_revision: i64,
    pub next_cursor: Vec<u8>,
    /// Ordered proposal. Each request key may appear at most once per evaluation.
    pub requests: Vec<TriggerRequest>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredTriggerRequest {
    pub trigger: String,
    pub request: TriggerRequest,
}

impl PostgresTasks {
    /// Read the cursor before evaluating outside the transaction.
    pub fn trigger_cursor(&self, trigger: &str) -> Result<TriggerCursor, Error> {
        validate(valid_key(trigger))?;
        self.inspect(|tx| {
            let Some(row) = tx.query_opt(
                "SELECT h.revision, e.cursor FROM flow_native_v1.trigger_head h
                 LEFT JOIN flow_native_v1.trigger_evaluation e USING (trigger_key, revision)
                 WHERE h.trigger_key = $1",
                &[&trigger],
            )?
            else {
                return Ok(TriggerCursor::default());
            };
            let revision = row.try_get(0)?;
            let value: Option<Vec<u8>> = row.try_get(1)?;
            match (revision, value) {
                (0, None) => Ok(TriggerCursor::default()),
                (_, Some(value)) => Ok(TriggerCursor { revision, value }),
                _ => Err(Error::Invariant),
            }
        })
    }

    /// Atomically accept an evaluation, cursor advance and request intents.
    /// Exact replay returns the original cursor. A changed envelope for an
    /// accepted evaluation ID conflicts before checking the expected revision.
    pub fn accept_trigger_evaluation(
        &self,
        evaluation: &TriggerEvaluation,
    ) -> Result<TriggerCursor, Error> {
        let revision = evaluation
            .expected_revision
            .checked_add(1)
            .ok_or(Rejection::Invalid)?;
        validate(
            valid_key(&evaluation.trigger)
                && valid_key(&evaluation.id)
                && revision > 0
                && evaluation.next_cursor.len() <= MAX_TRIGGER_CURSOR_BYTES
                && evaluation.requests.len() <= MAX_TRIGGER_REQUESTS,
        )?;
        let mut keys = HashSet::new();
        validate(
            evaluation
                .requests
                .iter()
                .all(|request| request.is_valid() && keys.insert(&request.key)),
        )?;

        let trigger = &evaluation.trigger;
        self.command(|tx| {
            // Materialize the arbitration row on first use. A concurrent
            // first writer may commit during this INSERT's conflict wait.
            tx.execute(
                "INSERT INTO flow_native_v1.trigger_head (trigger_key) VALUES ($1)
                 ON CONFLICT (trigger_key) DO NOTHING",
                &[trigger],
            )?;
            let current: i64 = tx
                .query_one(
                    "SELECT revision FROM flow_native_v1.trigger_head
                     WHERE trigger_key = $1 FOR NO KEY UPDATE",
                    &[trigger],
                )?
                .try_get(0)?;
            // A separate READ COMMITTED statement sees the winner's evaluation
            // and full request list even if it committed during the lock wait.
            if let Some(accepted) = read_evaluation(tx, trigger, &evaluation.id)? {
                if &accepted != evaluation {
                    return Err(Rejection::Conflict.into());
                }
            } else {
                if current != evaluation.expected_revision {
                    return Err(Rejection::Stale.into());
                }
                tx.execute(
                    "INSERT INTO flow_native_v1.trigger_evaluation
                       (trigger_key, evaluation_id, revision, cursor) VALUES ($1, $2, $3, $4)",
                    &[trigger, &evaluation.id, &revision, &evaluation.next_cursor],
                )?;
                record_requests(tx, evaluation)?;
                tx.execute(
                    "UPDATE flow_native_v1.trigger_head SET revision = $2 WHERE trigger_key = $1",
                    &[trigger, &revision],
                )?;
            }
            Ok(TriggerCursor {
                revision,
                value: evaluation.next_cursor.clone(),
            })
        })
    }

    /// Recover the exact accepted envelope, including its ordered request list.
    pub fn lookup_trigger_evaluation(
        &self,
        trigger: &str,
        id: &str,
    ) -> Result<Option<TriggerEvaluation>, Error> {
        validate(valid_key(trigger) && valid_key(id))?;
        self.inspect(|tx| read_evaluation(tx, trigger, id))
    }

    /// Page retained intents in binary `(trigger, request key)` order. Pass
    /// `None` to start a sweep or the previous page's last pair to continue.
    /// Each page sees a fresh snapshot; repeat sweeps from `None` to see late
    /// commits behind the token. This is not a delivery watermark or claim.
    pub fn discover_trigger_requests(
        &self,
        after: Option<(&str, &str)>,
        limit: u32,
    ) -> Result<Vec<DiscoveredTriggerRequest>, Error> {
        validate(
            (1..=MAX_DISCOVERY_PAGE).contains(&limit)
                && after.is_none_or(|(trigger, key)| valid_key(trigger) && valid_key(key)),
        )?;
        // Empty keys are never written; this lower bound also uses the PK index.
        let (trigger, key) = after.unwrap_or(("", ""));
        self.inspect(|tx| {
            tx.query(
                "SELECT trigger_key, request_key, payload FROM flow_native_v1.trigger_request_intent
                 WHERE (trigger_key, request_key) > ($1, $2)
                 ORDER BY trigger_key, request_key LIMIT $3",
                &[&trigger, &key, &i64::from(limit)],
            )?
            .into_iter()
            .map(|row| {
                let intent = DiscoveredTriggerRequest {
                    trigger: row.try_get(0)?,
                    request: TriggerRequest {
                        key: row.try_get(1)?,
                        payload: row.try_get(2)?,
                    },
                };
                if !valid_key(&intent.trigger) || !intent.request.is_valid() {
                    return Err(Error::Invariant);
                }
                Ok(intent)
            })
            .collect()
        })
    }
}

fn read_evaluation(
    tx: &mut Transaction<'_>,
    trigger: &str,
    id: &str,
) -> Result<Option<TriggerEvaluation>, Error> {
    let Some(row) = tx.query_opt(
        "SELECT revision, cursor FROM flow_native_v1.trigger_evaluation
         WHERE (trigger_key, evaluation_id) = ($1, $2)",
        &[&trigger, &id],
    )?
    else {
        return Ok(None);
    };
    let requests = tx
        .query(
            "SELECT r.request_key, r.payload FROM flow_native_v1.trigger_evaluation_request e
             JOIN flow_native_v1.trigger_request_intent r USING (trigger_key, request_key)
             WHERE (e.trigger_key, e.evaluation_id) = ($1, $2) ORDER BY e.ordinal",
            &[&trigger, &id],
        )?
        .into_iter()
        .map(|row| {
            Ok(TriggerRequest {
                key: row.try_get(0)?,
                payload: row.try_get(1)?,
            })
        })
        .collect::<Result<_, Error>>()?;
    Ok(Some(TriggerEvaluation {
        trigger: trigger.to_owned(),
        id: id.to_owned(),
        expected_revision: row.try_get::<_, i64>(0)? - 1,
        next_cursor: row.try_get(1)?,
        requests,
    }))
}

fn record_requests(tx: &mut Transaction<'_>, evaluation: &TriggerEvaluation) -> Result<(), Error> {
    if evaluation.requests.is_empty() {
        return Ok(());
    }
    let (keys, payloads): (Vec<_>, Vec<_>) = evaluation
        .requests
        .iter()
        .map(|request| (request.key.as_str(), request.payload.as_slice()))
        .unzip();
    tx.execute(
        "INSERT INTO flow_native_v1.trigger_request_intent (trigger_key, request_key, payload)
         SELECT $1, request_key, payload FROM unnest($2::text[], $3::bytea[]) AS p(request_key, payload)
         ON CONFLICT (trigger_key, request_key) DO NOTHING",
        &[&evaluation.trigger, &keys, &payloads],
    )?;
    // The trigger head lock excludes competing writers in this namespace. A
    // mismatch leaves a missing link and causes rollback of the entire batch.
    let linked = tx.execute(
        "INSERT INTO flow_native_v1.trigger_evaluation_request
           (trigger_key, evaluation_id, ordinal, request_key)
         SELECT $1, $2, p.ordinal, r.request_key
         FROM unnest($3::text[], $4::bytea[]) WITH ORDINALITY AS p(request_key, payload, ordinal)
         JOIN flow_native_v1.trigger_request_intent r
           ON r.trigger_key = $1 AND r.request_key = p.request_key AND r.payload = p.payload",
        &[&evaluation.trigger, &evaluation.id, &keys, &payloads],
    )?;
    if linked != keys.len() as u64 {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}
