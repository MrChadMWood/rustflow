//! Explicit, terminal dispositions of scheduled requests before admission.
use super::*;
#[cfg(target_os = "linux")]
use crate::native_task::checkpoint;
use flow_core::schedule::MAX_SCHEDULE_BACKFILL_MEMBERS;
#[cfg(target_os = "linux")]
use flow_core::schedule::verify_single_day_request;

const MAX_SKIP_REASON_BYTES: usize = 1024;

/// Compose only the stock Linux schema; the base and private fixture formats
/// have no disposition columns.
#[cfg(target_os = "linux")]
pub(in crate::native_task) fn schema(schema: String) -> Result<String> {
    const ORIGINAL: &str = "pending INTEGER NOT NULL DEFAULT 1 CHECK (pending IN (0, 1)),
    UNIQUE (trigger_key, request_key)
) STRICT;";
    if schema.matches(ORIGINAL).count() != 1 {
        return Err(CommandError::Format);
    }
    Ok(schema.replacen(
        ORIGINAL,
        "pending INTEGER NOT NULL DEFAULT 1 CHECK (pending IN (0, 1)),
    skip_evaluation_id TEXT,
    skip_reason TEXT,
    CHECK ((skip_evaluation_id IS NULL AND skip_reason IS NULL)
        OR (pending = 0 AND skip_evaluation_id IS NOT NULL AND skip_reason IS NOT NULL
            AND length(CAST(skip_reason AS BLOB)) BETWEEN 1 AND 1024)),
    UNIQUE (trigger_key, request_key),
    FOREIGN KEY (trigger_key, skip_evaluation_id, request_key)
        REFERENCES trigger_evaluation_request (trigger_key, evaluation_id, request_key)
) STRICT;",
        1,
    ))
}

#[cfg(target_os = "linux")]
pub(super) fn enabled(tx: &Connection) -> Result<bool> {
    let version: i32 = tx.pragma_query_value(None, "user_version", |row| row.get(0))?;
    Ok(version == crate::native_task::ORDINARY_FORMAT_VERSION)
}

#[cfg(not(target_os = "linux"))]
pub(super) fn enabled(_: &Connection) -> Result<bool> {
    Ok(false)
}

fn valid_reason(reason: &str) -> bool {
    reason.len() <= MAX_SKIP_REASON_BYTES
        && !reason.trim().is_empty()
        && !reason.chars().any(char::is_control)
}

#[cfg(target_os = "linux")]
pub(super) fn ordinary_scalar(cut: &CatalogTaskCut) -> bool {
    !reserved_capture_cut(cut)
        && cut.output_contract == crate::native_task::local_preview::output_contract()
}

#[cfg(not(target_os = "linux"))]
pub(super) fn ordinary_scalar(_: &CatalogTaskCut) -> bool {
    false
}

#[cfg(target_os = "linux")]
pub(super) fn stock_capture(cut: &CatalogTaskCut) -> bool {
    cut.definition == checkpoint::scheduled_batch_definition()
        || (checkpoint::scheduled_empty_contract(&cut.output_contract)
            && cut.definition == blob_digest(flow_model::native_task::STOCK_ORDERS_EMPTY_READER))
}

pub(super) struct RetainedSkip {
    evaluation_id: String,
    reason: String,
}

impl RetainedSkip {
    pub(super) fn require_evaluation(&self, evaluation_id: &str) -> Result<()> {
        if self.evaluation_id != evaluation_id {
            return Err(Rejection::Conflict.into());
        }
        if !valid_reason(&self.reason) {
            return Err(CommandError::Format);
        }
        Ok(())
    }
}

pub(super) fn read_skip(tx: &Connection, trigger: &str, key: &str) -> Result<Option<RetainedSkip>> {
    if !enabled(tx)? {
        return Ok(None);
    }
    Ok(tx
        .query_row(
            "SELECT skip_evaluation_id, skip_reason FROM trigger_request_intent
             WHERE (trigger_key, request_key) = (?1, ?2) AND skip_evaluation_id IS NOT NULL",
            params![trigger, key],
            |row| {
                Ok(RetainedSkip {
                    evaluation_id: row.get(0)?,
                    reason: row.get(1)?,
                })
            },
        )
        .optional()?)
}

impl SqliteTaskStore {
    /// Settle one exact queued stock ordinary request without creating a
    /// run. An equal reason on the original evaluation is an exact replay.
    pub fn skip_daily_schedule_occurrence(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
        evaluation_id: &str,
        request_key: &str,
        reason: &str,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<()> {
        require(valid_key(evaluation_id) && valid_key(request_key) && valid_reason(reason))?;
        self.write(|tx, deployment| {
            require_ordinary_disposition(tx, deployment, schedule)?;
            skip_one(
                tx,
                schedule,
                evaluation_id,
                request_key,
                None,
                reason,
                charge,
            )
        })
    }

    /// Settle a bounded selection in civil period order against the same
    /// writer transaction as admission. Matching prior skips are replays;
    /// any refusal rolls back every newly staged skip.
    pub fn cancel_pending_schedule_backfill(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
        members: &[PendingScheduleOccurrence],
        reason: &str,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<()> {
        require(
            (1..=MAX_SCHEDULE_BACKFILL_MEMBERS).contains(&members.len()) && valid_reason(reason),
        )?;
        self.write(|tx, deployment| {
            require_ordinary_disposition(tx, deployment, schedule)?;
            let mut previous = None;
            for member in members {
                let key = &member.request.key;
                let period = schedule
                    .occurrence_period(key)
                    .map_err(CommandError::Schedule)?;
                require(valid_key(&member.evaluation_id) && previous.is_none_or(|p| p < period))?;
                previous = Some(period);
                skip_one(
                    tx,
                    schedule,
                    &member.evaluation_id,
                    key,
                    Some(&member.request.payload),
                    reason,
                    charge,
                )?;
            }
            Ok(())
        })
    }

    #[cfg(target_os = "linux")]
    pub(super) fn cancel_pending_capture(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        root: OccurrenceRoot<'_>,
        reason: &str,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<()> {
        let key = &occurrence.request.key;
        require(
            valid_reason(reason)
                && valid_key(&occurrence.evaluation_id)
                && valid_key(key)
                && schedule.is_single_day()
                && stock_capture(schedule.target()),
        )?;
        self.write(|tx, deployment| {
            require_schedule_store(tx, deployment)?;
            require(enabled(tx)?)?;
            let (registration, cut) = require_registration(tx, schedule)?;
            let trigger = schedule.trigger();
            let run =
                trigger_run_id(&deployment.namespace, trigger, key).ok_or(Rejection::Invalid)?;
            let (task, _) = catalog_root(&cut, &run)?;
            match root {
                OccurrenceRoot::Empty {
                    deployment: expected,
                    request,
                    capture,
                } if request == &occurrence.request => {
                    capture.check(expected, deployment, &task)?;
                }
                OccurrenceRoot::Batch {
                    binding,
                    allow_replay: false,
                } => {
                    require(cut.definition == checkpoint::scheduled_batch_definition())?;
                    binding.check(deployment, &task)?;
                }
                _ => return Err(Rejection::Conflict.into()),
            }
            let evaluation =
                read_evaluation(tx, trigger, &occurrence.evaluation_id)?.ok_or(Rejection::Stale)?;
            require_unadmitted_capture(tx, &deployment.namespace, &registration, &evaluation, key)?;
            skip_one(
                tx,
                schedule,
                &occurrence.evaluation_id,
                key,
                Some(&occurrence.request.payload),
                reason,
                charge,
            )
        })
    }

    /// Read the recorded reason for an exact occurrence, if explicitly skipped.
    pub fn lookup_daily_schedule_skip(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
    ) -> Result<Option<String>> {
        let tx = self.conn.unchecked_transaction()?;
        let (registration, cut) = require_registration(&tx, schedule)?;
        let trigger = schedule.trigger();
        let key = &occurrence.request.key;
        let Some(skip) = read_skip(&tx, trigger, key)? else {
            require_active(&tx, &self.deployment)?;
            return Ok(None);
        };
        skip.require_evaluation(&occurrence.evaluation_id)?;
        let binding = read_binding(&tx, trigger, key)?.ok_or(CommandError::Format)?;
        #[cfg(target_os = "linux")]
        if stock_capture(&cut) {
            require(schedule.is_single_day())?;
            require_attached(&tx, &self.deployment)?;
            let evaluation = read_evaluation(&tx, trigger, &occurrence.evaluation_id)?
                .ok_or(CommandError::Format)?;
            require_unadmitted_capture(
                &tx,
                &self.deployment.namespace,
                &registration,
                &evaluation,
                key,
            )?;
        } else {
            require_active(&tx, &self.deployment)?;
            require(ordinary_scalar(&cut))?;
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = registration;
            require_active(&tx, &self.deployment)?;
            require(ordinary_scalar(&cut))?;
        }
        if binding.pending
            || binding.run_id.is_some()
            || binding.payload != occurrence.request.payload
            || read_admission(&tx, trigger, key)?.is_some()
        {
            return Err(CommandError::Format);
        }
        tx.commit()?;
        Ok(Some(skip.reason))
    }
}

#[cfg(target_os = "linux")]
pub(super) fn require_attached(tx: &Connection, deployment: &Deployment) -> Result<()> {
    require(tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM deployment WHERE singleton = 1 AND namespace = ?1 AND incarnation = ?2)",
        params![deployment.namespace, deployment.incarnation],
        |row| row.get(0),
    )?)
}

/// A one-day capture cannot have other evaluations, requests or admissions.
/// The deterministic run ID also refuses an orphan invocation; attempts and
/// capture receipts require that invocation through native foreign keys.
#[cfg(target_os = "linux")]
pub(super) fn require_unadmitted_capture(
    tx: &Connection,
    namespace: &str,
    registration: &Registration,
    evaluation: &TriggerEvaluation,
    key: &str,
) -> Result<()> {
    let trigger = &evaluation.trigger;
    let run = trigger_run_id(namespace, trigger, key).ok_or(CommandError::Format)?;
    if registration.latest.is_some()
        || verify_single_day_request(&registration.pin, &registration.digest, evaluation, key).is_none()
        || !tx.query_row(
            "SELECT (SELECT max(revision) FROM trigger_evaluation WHERE trigger_key = ?1) IS 1
               AND (SELECT count(*) FROM trigger_request_intent WHERE trigger_key = ?1) = 1
               AND EXISTS (SELECT 1 FROM trigger_evaluation_request
                           WHERE (trigger_key, evaluation_id, request_key, ordinal) = (?1, ?2, ?3, 0))
               AND NOT EXISTS (SELECT 1 FROM daily_schedule_admission WHERE trigger_key = ?1)
               AND NOT EXISTS (SELECT 1 FROM trigger_logical_run WHERE trigger_key = ?1 OR run_id = ?4)
               AND NOT EXISTS (SELECT 1 FROM invocation WHERE run = ?4)",
            params![trigger, evaluation.id, key, run],
            |row| row.get::<_, bool>(0),
        )?
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

fn require_ordinary_disposition(
    tx: &Connection,
    deployment: &Deployment,
    schedule: &DailyCivilSchedule<'_>,
) -> Result<()> {
    require_schedule_store(tx, deployment)?;
    if !enabled(tx)? || !ordinary_scalar(&require_registration(tx, schedule)?.1) {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

fn skip_one(
    tx: &Connection,
    schedule: &DailyCivilSchedule<'_>,
    evaluation_id: &str,
    request_key: &str,
    expected_payload: Option<&[u8]>,
    reason: &str,
    charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
) -> Result<()> {
    let trigger = schedule.trigger();
    let evaluation = read_evaluation(tx, trigger, evaluation_id)?.ok_or(Rejection::Stale)?;
    schedule
        .verify_occurrence_content(&evaluation, request_key, charge)
        .map_err(CommandError::Schedule)?;
    let binding = read_binding(tx, trigger, request_key)?.ok_or(CommandError::Format)?;
    if expected_payload.is_some_and(|expected| binding.payload != expected)
        || binding.run_id.is_some()
        || read_admission(tx, trigger, request_key)?.is_some()
    {
        return Err(Rejection::Conflict.into());
    }
    if let Some(skip) = read_skip(tx, trigger, request_key)? {
        skip.require_evaluation(evaluation_id)?;
        return if !binding.pending && skip.reason == reason {
            Ok(())
        } else {
            Err(Rejection::Conflict.into())
        };
    }
    if !binding.pending
        || tx.execute(
            "UPDATE trigger_request_intent
             SET pending = 0, skip_evaluation_id = ?3, skip_reason = ?4
             WHERE (trigger_key, request_key) = (?1, ?2)
               AND pending = 1 AND skip_evaluation_id IS NULL",
            params![trigger, request_key, evaluation_id, reason],
        )? != 1
    {
        return Err(CommandError::Format);
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(super) fn validate_history(
    tx: &Connection,
    namespace: &str,
    trigger: &str,
    registration: &Registration,
    cut: &CatalogTaskCut,
) -> Result<bool> {
    let mut query = tx.prepare(
        "SELECT request_key, skip_evaluation_id, skip_reason FROM trigger_request_intent
         WHERE trigger_key = ?1 AND skip_evaluation_id IS NOT NULL",
    )?;
    let mut rows = query.query([trigger])?;
    // Restore validates the intent/admission/run shape and the exact
    // evaluation link separately (including SQLite's foreign key check).
    let mut cancelled_capture = false;
    while let Some(row) = rows.next()? {
        let key: String = row.get(0)?;
        let evaluation_id: String = row.get(1)?;
        let reason: String = row.get(2)?;
        if !valid_key(&key) || !valid_key(&evaluation_id) || !valid_reason(&reason) {
            return Err(CommandError::Format);
        }
        if stock_capture(cut) {
            let evaluation =
                read_evaluation(tx, trigger, &evaluation_id)?.ok_or(CommandError::Format)?;
            require_unadmitted_capture(tx, namespace, registration, &evaluation, &key)?;
            cancelled_capture = true;
        } else if !ordinary_scalar(cut) {
            return Err(CommandError::Format);
        }
    }
    Ok(cancelled_capture)
}
