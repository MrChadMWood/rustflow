//! SQLite trigger progress, durable intents, and logical run dispatch.
//! Fenced sensor acceptance retains exact targets; explicit delivery prepares
//! their roots. Native claims remain separate from trigger progress.

use super::{
    CommandError, Deployment, MAX_DISCOVERY_PAGE, Rejection, Result, SqliteTaskStore, require,
    valid_key,
};
pub use flow_model::native_trigger::{
    MAX_TRIGGER_CURSOR_BYTES, MAX_TRIGGER_REQUEST_BYTES, MAX_TRIGGER_REQUESTS, TriggerCursor,
    TriggerEvaluation, TriggerRequest,
};
use rusqlite::{Connection, OptionalExtension, Row, params};

pub(super) mod catalog;
#[cfg(target_os = "linux")]
pub use catalog::scheduled_capture::ScheduledEmptyCapture;
#[cfg(target_os = "linux")]
pub use catalog::scheduled_capture::SealedJsonOccurrenceEvidence;
#[cfg(target_os = "linux")]
pub(super) use catalog::scheduled_capture::{
    has_capture_admission, matches_capture_completion, read_sealed_json_occurrence_evidence,
    read_stock_batch_asset,
};
#[cfg(target_os = "linux")]
pub(super) use catalog::{
    PassiveException, validate_schedule_history, validate_schedule_history_with_passive_exception,
};
pub(super) mod dispatch;
pub use dispatch::TriggerRun;
#[cfg(target_os = "linux")]
pub use dispatch::{CatalogSensorRequestPage, CatalogSensorRequestStatus};
#[cfg(target_os = "linux")]
mod mapped_sensor;
#[cfg(target_os = "linux")]
pub use mapped_sensor::MappedSensorTarget;
#[cfg(target_os = "linux")]
mod sensor;
#[cfg(target_os = "linux")]
pub use sensor::{MAX_CATALOG_SENSOR_TARGETS, SensorEvaluationOrigin, sensor_output_contract};
#[cfg(target_os = "linux")]
pub(super) mod sensor_acceptance;
#[cfg(target_os = "linux")]
mod sensor_target_slice;
#[cfg(all(test, target_os = "linux"))]
pub(super) use sensor_acceptance as sensor_fixture;
#[cfg(target_os = "linux")]
pub use sensor_target_slice::SensorTargetSlice;
#[cfg(all(
    target_os = "linux",
    any(
        test,
        feature = "sqlite-sensor-held-reader-fixture",
        feature = "sqlite-sensor-settled-reader-fixture"
    )
))]
pub(super) mod sensor_request;

#[cfg(test)]
mod journey;
#[cfg(test)]
mod tests;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredTriggerRequest {
    /// Database-local pagination token. The stable identity is `(trigger, request.key)`.
    pub position: i64,
    pub trigger: String,
    pub request: TriggerRequest,
}

impl SqliteTaskStore {
    /// Read a cursor before preparing an evaluation outside the transaction.
    pub fn trigger_cursor(&self, trigger: &str) -> Result<TriggerCursor> {
        require(valid_key(trigger))?;
        read_cursor(&self.conn, trigger)
    }

    /// Accept one bounded evaluation or return its already-accepted cursor on
    /// exact replay, even if the trigger has since progressed. An existing
    /// evaluation ID with different content conflicts before the revision check;
    /// a new evaluation at the wrong revision is stale. A request key reused
    /// with different payload bytes rejects the entire evaluation.
    pub fn accept_trigger_evaluation(
        &mut self,
        evaluation: &TriggerEvaluation,
    ) -> Result<TriggerCursor> {
        self.accept_evaluation(evaluation, None)
            .map(|(cursor, _)| cursor)
    }

    fn accept_evaluation(
        &mut self,
        evaluation: &TriggerEvaluation,
        schedule: Option<(&flow_core::schedule::DailyCivilSchedule<'_>, &TriggerCursor)>,
    ) -> Result<(TriggerCursor, bool)> {
        let revision = evaluation
            .validated_next_revision()
            .ok_or(Rejection::Invalid)?;
        #[cfg(all(test, target_os = "linux"))]
        let sensor_fixture = matches!(self.schema, super::NativeSchema::SensorFixture);
        self.write(|tx, deployment| {
            #[cfg(all(test, target_os = "linux"))]
            if sensor_fixture {
                sensor_fixture::require_unbound(tx, evaluation)?;
            }
            let kind = schedule.map_or(EvaluationKind::Detached, EvaluationKind::Schedule);
            accept_in_transaction(tx, deployment, evaluation, revision, kind)
        })
    }

    /// Recover the exact accepted evaluation by trigger and evaluation ID.
    pub fn lookup_trigger_evaluation(
        &self,
        trigger: &str,
        id: &str,
    ) -> Result<Option<TriggerEvaluation>> {
        require(valid_key(trigger) && valid_key(id))?;
        // Two indexed reads against immutable, atomically committed records.
        read_evaluation(&self.conn, trigger, id)
    }

    /// Discover a bounded page in insertion order, starting after the supplied
    /// position (zero starts a full scan). Reusing a request key does not append
    /// a new record. This does not claim or acknowledge delivery.
    pub fn discover_trigger_requests(
        &self,
        after: i64,
        limit: u32,
    ) -> Result<Vec<DiscoveredTriggerRequest>> {
        require(after >= 0 && (1..=MAX_DISCOVERY_PAGE).contains(&limit))?;
        let mut query = self.conn.prepare(
            "SELECT position, trigger_key, request_key, payload FROM trigger_request_intent
             WHERE position > ?1 ORDER BY position LIMIT ?2",
        )?;
        read_requests(&mut query, params![after, limit])
    }
}

enum EvaluationKind<'a> {
    Detached,
    OrderedCapture,
    #[cfg(target_os = "linux")]
    DailyCampaign(&'a TriggerCursor),
    Schedule(
        (
            &'a flow_core::schedule::DailyCivilSchedule<'a>,
            &'a TriggerCursor,
        ),
    ),
    #[cfg(target_os = "linux")]
    FreshSensor(&'a TriggerCursor),
    #[cfg(target_os = "linux")]
    SensorReset(&'a TriggerCursor),
}

#[cfg(target_os = "linux")]
pub(super) fn accept_campaign_page(
    tx: &Connection,
    deployment: &Deployment,
    original: &TriggerCursor,
    evaluation: &TriggerEvaluation,
) -> Result<TriggerCursor> {
    let revision = evaluation
        .validated_next_revision()
        .ok_or(Rejection::Invalid)?;
    accept_in_transaction(
        tx,
        deployment,
        evaluation,
        revision,
        EvaluationKind::DailyCampaign(original),
    )
    .map(|(cursor, _)| cursor)
}

pub(super) fn accept_ordered_capture(
    tx: &Connection,
    deployment: &Deployment,
    evaluation: &TriggerEvaluation,
) -> Result<TriggerCursor> {
    let revision = evaluation
        .validated_next_revision()
        .ok_or(Rejection::Invalid)?;
    accept_in_transaction(
        tx,
        deployment,
        evaluation,
        revision,
        EvaluationKind::OrderedCapture,
    )
    .map(|(cursor, _)| cursor)
}

/// Run only inside the active native writer. Both the standalone trigger
/// command and the sensor attachment use this cursor and intent transaction.
fn accept_in_transaction(
    tx: &Connection,
    deployment: &Deployment,
    evaluation: &TriggerEvaluation,
    revision: i64,
    kind: EvaluationKind<'_>,
) -> Result<(TriggerCursor, bool)> {
    let trigger = &evaluation.trigger;
    let id = &evaluation.id;
    #[cfg(target_os = "linux")]
    if super::preview_materialization::closed(tx)? {
        return Err(Rejection::Conflict.into());
    }
    #[cfg(target_os = "linux")]
    if !matches!(&kind, EvaluationKind::OrderedCapture)
        && !matches!(&kind, EvaluationKind::Schedule((schedule, _))
        if catalog::stock_capture_cut(schedule.target()))
        && super::materialization::local_text_check::capture::present(tx, &deployment.namespace)?
    {
        return Err(Rejection::Conflict.into());
    }
    if super::predecessors::closed_preview_graph(tx)? {
        return Err(Rejection::Conflict.into());
    }
    require(
        super::ordered_consumption::is_sensor_trigger(trigger)
            == matches!(kind, EvaluationKind::OrderedCapture),
    )?;
    use flow_core::partition::backfill_campaign::{TRIGGER_PREFIX, reserves_stage_request};
    #[cfg(target_os = "linux")]
    let campaign = matches!(kind, EvaluationKind::DailyCampaign(_));
    #[cfg(not(target_os = "linux"))]
    let campaign = false;
    require(trigger.starts_with(TRIGGER_PREFIX) == campaign)?;
    #[cfg(target_os = "linux")]
    require(
        !trigger.starts_with(catalog::scheduled_sealed_json::TRIGGER_PREFIX)
            || matches!(kind, EvaluationKind::Schedule(_)),
    )?;
    #[cfg(target_os = "linux")]
    if sensor::is_catalog_sensor(trigger) {
        require(matches!(
            kind,
            EvaluationKind::FreshSensor(_) | EvaluationKind::SensorReset(_)
        ))?;
        require(sensor::is_reset_id(id) == matches!(kind, EvaluationKind::SensorReset(_)))?;
    }
    require(campaign || !evaluation.requests.iter().any(reserves_stage_request))?;
    let (original, allow_replay) = match kind {
        EvaluationKind::Detached | EvaluationKind::OrderedCapture => (None, true),
        #[cfg(target_os = "linux")]
        EvaluationKind::DailyCampaign(original) => (Some(original), true),
        EvaluationKind::Schedule((schedule, original)) => {
            require(schedule.trigger() == trigger)?;
            catalog::require_schedule_store(tx, deployment)?;
            catalog::require_registration(tx, schedule)?;
            (Some(original), true)
        }
        #[cfg(target_os = "linux")]
        EvaluationKind::FreshSensor(original) => (Some(original), false),
        #[cfg(target_os = "linux")]
        EvaluationKind::SensorReset(original) => (Some(original), true),
    };
    // BEGIN IMMEDIATE serializes the read/compare/write across connections.
    let fresh = if let Some(accepted) = read_evaluation(tx, trigger, id)? {
        if !allow_replay || &accepted != evaluation {
            return Err(Rejection::Conflict.into());
        }
        false
    } else {
        let current = read_cursor(tx, trigger)?;
        if current.revision != evaluation.expected_revision
            || original.is_some_and(|original| original != &current)
        {
            return Err(Rejection::Stale.into());
        }
        tx.execute(
            "INSERT INTO trigger_evaluation (trigger_key, evaluation_id, revision, cursor)
             VALUES (?1, ?2, ?3, ?4)",
            params![trigger, id, revision, evaluation.next_cursor],
        )?;
        record_requests(tx, evaluation)?;
        true
    };
    Ok((
        TriggerCursor {
            revision,
            value: evaluation.next_cursor.clone(),
        },
        fresh,
    ))
}

fn read_requests(
    query: &mut rusqlite::Statement<'_>,
    params: impl rusqlite::Params,
) -> Result<Vec<DiscoveredTriggerRequest>> {
    query
        .query_map(params, |row| {
            Ok(DiscoveredTriggerRequest {
                position: row.get(0)?,
                trigger: row.get(1)?,
                request: request_from_row(row, 2)?,
            })
        })?
        .map(|request| {
            let request = request?;
            if !valid_key(&request.trigger) || !request.request.is_valid() {
                return Err(CommandError::Format);
            }
            Ok(request)
        })
        .collect()
}

fn cursor_from_row(row: &Row<'_>) -> rusqlite::Result<TriggerCursor> {
    Ok(TriggerCursor {
        revision: row.get(0)?,
        value: row.get(1)?,
    })
}

pub(super) fn read_cursor(conn: &Connection, trigger: &str) -> Result<TriggerCursor> {
    Ok(conn
        .query_row(
            "SELECT revision, cursor FROM trigger_evaluation WHERE trigger_key = ?1
         ORDER BY revision DESC LIMIT 1",
            [trigger],
            cursor_from_row,
        )
        .optional()?
        .unwrap_or_default())
}

fn request_from_row(row: &Row<'_>, key_column: usize) -> rusqlite::Result<TriggerRequest> {
    Ok(TriggerRequest {
        key: row.get(key_column)?,
        payload: row.get(key_column + 1)?,
    })
}

pub(super) fn read_evaluation(
    conn: &Connection,
    trigger: &str,
    id: &str,
) -> Result<Option<TriggerEvaluation>> {
    let Some(cursor) = conn.query_row(
        "SELECT revision, cursor FROM trigger_evaluation WHERE (trigger_key, evaluation_id) = (?1, ?2)",
        params![trigger, id], cursor_from_row,
    ).optional()? else { return Ok(None) };

    let mut query = conn.prepare(
        "SELECT r.request_key, r.payload FROM trigger_evaluation_request e
         JOIN trigger_request_intent r USING (trigger_key, request_key)
         WHERE (e.trigger_key, e.evaluation_id) = (?1, ?2) ORDER BY e.ordinal",
    )?;
    let requests = query
        .query_map(params![trigger, id], |row| request_from_row(row, 0))?
        .collect::<rusqlite::Result<_>>()?;
    Ok(Some(TriggerEvaluation {
        trigger: trigger.to_owned(),
        id: id.to_owned(),
        expected_revision: cursor.revision - 1,
        next_cursor: cursor.value,
        requests,
    }))
}

fn record_requests(tx: &Connection, evaluation: &TriggerEvaluation) -> Result<()> {
    let mut compare = tx.prepare(
        "SELECT payload = ?3 FROM trigger_request_intent WHERE (trigger_key, request_key) = (?1, ?2)",
    )?;
    let mut insert = tx.prepare(
        "INSERT INTO trigger_request_intent (trigger_key, request_key, payload) VALUES (?1, ?2, ?3)",
    )?;
    let mut link = tx.prepare(
        "INSERT INTO trigger_evaluation_request (trigger_key, evaluation_id, ordinal, request_key)
         VALUES (?1, ?2, ?3, ?4)",
    )?;
    for (ordinal, request) in (0_i64..).zip(&evaluation.requests) {
        let intent = params![evaluation.trigger, request.key, request.payload];
        match compare
            .query_row(intent, |row| row.get::<_, bool>(0))
            .optional()?
        {
            Some(true) => (),
            Some(false) => return Err(Rejection::Conflict.into()),
            None => {
                insert.execute(intent)?;
            }
        }
        link.execute(params![
            evaluation.trigger,
            evaluation.id,
            ordinal,
            request.key
        ])?;
    }
    Ok(())
}
