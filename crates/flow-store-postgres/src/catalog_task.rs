//! Catalog-authorized submission for one exact, immutable task cut per intent.

use super::*;
use checkpoint::owned_capture;
use flow_core::schedule::{
    DailyCivilSchedule, MAX_SCHEDULE_DISCOVERY_EVALUATIONS, PendingScheduleOccurrence,
    PendingSchedulePage, ScheduleAdmission, admission_evidence, reserves_schedule_delivery,
};
use flow_model::native_task::{Checkpoint, EmptyCapture, trigger_run_id};
use flow_store::schedule_wake::{DailyWakeStore, PreparedWake};
use trigger_delivery::{insert_run, lock_request, mark_delivered, run_id};

impl PostgresTasks {
    /// Discover pending occurrences in a bounded revision seek on this
    /// registered trigger. Zero starts the sweep; follow `next` even on an
    /// empty page. This snapshot neither admits nor acknowledges delivery.
    pub fn pending_daily_schedule_occurrences(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        after_revision: i64,
        limit: u32,
        charge: &mut impl FnMut(usize) -> Result<(), flow_model::Error>,
    ) -> Result<PendingSchedulePage, Error> {
        validate(after_revision >= 0 && (1..=MAX_SCHEDULE_DISCOVERY_EVALUATIONS).contains(&limit))?;
        let trigger = schedule.trigger();
        let (rows, last) = self.inspect(|tx| {
            require_active_snapshot(tx)?;
            read_registration(tx, trigger, false)?
                .ok_or(Rejection::Stale)?
                .require_match(schedule)?;
            require_schedule_cut(tx, schedule)?;
            let page = tx.query(
                "SELECT revision, evaluation_id FROM flow_native_v1.trigger_evaluation
                WHERE trigger_key = $1 AND revision > $2 ORDER BY revision LIMIT $3",
                &[&trigger, &after_revision, &i64::from(limit)],
            )?;
            let mut rows = Vec::new();
            let mut last = None;
            let full = page.len() == limit as usize;
            for row in page {
                last = Some(row.try_get(0)?);
                let id: &str = row.try_get(1)?;
                let keys = tx
                    .query(
                        "SELECT i.request_key FROM flow_native_v1.trigger_evaluation_request e
                    JOIN flow_native_v1.trigger_request_intent i USING (trigger_key, request_key)
                    WHERE (e.trigger_key, e.evaluation_id) = ($1, $2) AND i.pending",
                        &[&trigger, &id],
                    )?
                    .into_iter()
                    .map(|r| r.try_get::<_, String>(0))
                    .collect::<Result<std::collections::HashSet<_>, _>>()?;
                if !keys.is_empty() {
                    let evaluation =
                        trigger::read_evaluation(tx, trigger, id)?.ok_or(Error::Invariant)?;
                    rows.push((evaluation, keys));
                }
            }
            Ok((rows, last.filter(|_| full)))
        })?;
        let mut occurrences = Vec::new();
        for (evaluation, keys) in rows {
            schedule
                .collect_pending_occurrences(
                    evaluation,
                    |r| keys.contains(&r.key),
                    &mut occurrences,
                    charge,
                )
                .map_err(Error::Schedule)?;
        }
        Ok(PendingSchedulePage {
            occurrences,
            next: last,
        })
    }

    /// Trusted deployment writer only. The published cut and schedule pin are
    /// immutable; this command allows only exact registration replay.
    pub fn register_daily_schedule(&self, schedule: &DailyCivilSchedule<'_>) -> Result<(), Error> {
        validate(!ordered_consumption::is_merge_sensor_trigger(
            schedule.trigger(),
        ))?;
        self.command(|tx| {
            self.require_schedule_store(tx)?;
            let trigger = schedule.trigger();
            tx.execute("INSERT INTO flow_native_v1.trigger_head (trigger_key) VALUES ($1) ON CONFLICT DO NOTHING", &[&trigger])?;
            // Exclusive against generic delivery, even before registration
            // exists. The subsequent statements see the winner's commit.
            tx.query_one("SELECT 1 FROM flow_native_v1.trigger_head WHERE trigger_key = $1 FOR UPDATE", &[&trigger])?;
            require_schedule_cut(tx, schedule)?;
            if let Some(registration) = lock_registration(tx, trigger)? {
                return registration.require_match(schedule);
            }
            if tx.query_one("SELECT EXISTS (SELECT 1 FROM flow_native_v1.trigger_logical_run WHERE trigger_key = $1)", &[&trigger])?.try_get::<_, bool>(0)? {
                return Err(Rejection::Conflict.into());
            }
            tx.execute("INSERT INTO flow_native_v1.daily_schedule_registration (trigger_key, schedule_pin, target_digest) VALUES ($1, $2, $3)",
                &[&trigger, &schedule.pin().as_slice(), &schedule.target_digest()])?;
            Ok(())
        })
    }

    /// Verify the retained registration/occurrence and atomically admit and
    /// acknowledge the single root. A supplied schedule alone grants nothing.
    pub fn admit_daily_schedule_occurrence(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        evaluation_id: &str,
        request_key: &str,
        charge: &mut impl FnMut(usize) -> Result<(), flow_model::Error>,
    ) -> Result<ScheduleAdmission, Error> {
        self.admit_occurrence(schedule, evaluation_id, request_key, None, None, charge)
    }

    /// Admit one retained owner-approved stock window as the canonical trigger root.
    pub fn admit_scheduled_local_orders(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        evaluation_id: &str,
        request_key: &str,
        predecessor: &Checkpoint,
        capture: &EmptyCapture,
        charge: &mut impl FnMut(usize) -> Result<(), flow_model::Error>,
    ) -> Result<ScheduleAdmission, Error> {
        self.admit_occurrence(
            schedule,
            evaluation_id,
            request_key,
            None,
            Some((predecessor, capture)),
            charge,
        )
    }

    fn admit_occurrence(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        evaluation_id: &str,
        request_key: &str,
        expected: Option<&TriggerRequest>,
        capture: Option<(&Checkpoint, &EmptyCapture)>,
        charge: &mut impl FnMut(usize) -> Result<(), flow_model::Error>,
    ) -> Result<ScheduleAdmission, Error> {
        validate(valid_key(evaluation_id) && valid_key(request_key))?;
        self.command(|tx| {
            self.require_schedule_store(tx)?;
            let trigger = schedule.trigger();
            // One admission slot for the trigger, not for a wake or cut.
            let registration = lock_registration(tx, trigger)?.ok_or(Rejection::Stale)?;
            registration.require_match(schedule)?;
            require_schedule_cut(tx, schedule)?;
            let evaluation = trigger::read_evaluation(tx, trigger, evaluation_id)?.ok_or(Rejection::Stale)?;
            schedule.verify_occurrence_content(&evaluation, request_key, charge).map_err(Error::Schedule)?;
            let request = evaluation.requests.iter().find(|r| r.key == request_key).ok_or(Error::Invariant)?;
            if expected.is_some_and(|expected| expected != request) {
                return Err(Rejection::Conflict.into());
            }
            let id = trigger_run_id(&self.deployment.namespace, trigger, request_key).ok_or(Rejection::Invalid)?;
            let task = CatalogInvocation::from_cut(schedule.target(), &id, schedule.target_digest())?;
            validate(owned_capture::is_scheduled(&task.invocation.id) == capture.is_some())?;
            if let Some((predecessor, capture)) = capture {
                owned_capture::check_schedule(&self.deployment.namespace, schedule, predecessor, capture)?;
            }
            let last = tx.query_opt("SELECT ordinal, request_key, evaluation_id, evidence FROM flow_native_v1.daily_schedule_admission
                WHERE trigger_key = $1 ORDER BY ordinal DESC LIMIT 1", &[&trigger])?
                .as_ref().map(RetainedAdmission::from_row).transpose()?;
            if last.as_ref().map(|row| &row.key) != registration.latest.as_ref() {
                return Err(Error::Invariant);
            }
            let (payload, pending) = lock_request(tx, trigger, request_key)?;
            if payload != request.payload {
                return Err(Error::Invariant);
            }
            if let Some(stored_id) = run_id(tx, trigger, request_key)? {
                let persisted = if let Some((predecessor, capture)) = capture {
                    owned_capture::check_scheduled_replay(tx, &self.deployment.namespace, &task.invocation, predecessor, capture)?;
                    true
                } else {
                    task.is_persisted(tx)?
                };
                if stored_id != id || pending || !persisted {
                    return Err(Error::Invariant);
                }
                read_admission(tx, trigger, request_key)?.ok_or(Error::Invariant)?
                    .check_replay(&self.deployment.namespace, &registration, &evaluation)?;
                return Ok(ScheduleAdmission::Admitted(task.invocation.id));
            }
            if !pending {
                return Err(Error::Invariant);
            }
            if let Some(retained) = &last {
                validate(capture.is_none())?;
                let latest = &retained.key;
                let prior_id = trigger_run_id(&self.deployment.namespace, trigger, latest).ok_or(Error::Invariant)?;
                let prior = CatalogInvocation::from_cut(schedule.target(), &prior_id, schedule.target_digest())?;
                let (_, prior_pending) = lock_request(tx, trigger, latest)?;
                retained.check_retained(tx, &self.deployment.namespace, trigger, &registration)?;
                if prior_pending || run_id(tx, trigger, latest)?.as_deref() != Some(&prior_id) || !prior.is_persisted(tx)? {
                    return Err(Error::Invariant);
                }
                if !settled(tx, &prior.invocation.id)? {
                    return Ok(ScheduleAdmission::Waiting);
                }
            }
            insert_run(tx, &id, trigger, request_key)?;
            if let Some((predecessor, capture)) = capture {
                owned_capture::insert_scheduled(tx, &self.deployment.namespace, &task.invocation, predecessor, capture)?;
            } else {
                task.insert(tx)?;
            }
            let ordinal = last.map_or(0, |row| row.ordinal).checked_add(1).ok_or(Error::Invariant)?;
            let evidence = admission_evidence(&self.deployment.namespace, schedule.pin(), schedule.target_digest(), ordinal, &evaluation, request_key).ok_or(Error::Invariant)?;
            tx.execute("INSERT INTO flow_native_v1.daily_schedule_admission (trigger_key, ordinal, request_key, evaluation_id, evidence) VALUES ($1, $2, $3, $4, $5)",
                &[&trigger, &ordinal, &request_key, &evaluation_id, &evidence.as_slice()])?;
            if mark_delivered(tx, trigger, request_key)? != 1 || tx.execute(
                "UPDATE flow_native_v1.daily_schedule_registration SET latest_request = $2 WHERE trigger_key = $1",
                &[&trigger, &request_key],
            )? != 1 {
                return Err(Error::Invariant);
            }
            Ok(ScheduleAdmission::Admitted(task.invocation.id))
        })
    }

    pub(super) fn require_schedule_store(&self, tx: &mut Transaction<'_>) -> Result<(), Error> {
        if self.deployment.namespace == flow_store::native_task::local_preview::NAMESPACE
            || local_preview::has_marker(tx)?
            || ordinary_object::exists(tx)?
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }

    /// Resolve only the exact published cut for a canonical occurrence in a
    /// retained evaluation. The schedule must come from trusted configuration.
    /// `None` means the exact cut is not published. This read neither admits
    /// work nor grants delivery, and must not be used as an overlap check.
    pub fn resolve_schedule_occurrence_target(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        evaluation_id: &str,
        request_key: &str,
        charge: &mut impl FnMut(usize) -> Result<(), flow_model::Error>,
    ) -> Result<Option<CatalogTaskCut>, Error> {
        validate(valid_key(evaluation_id) && valid_key(request_key))?;
        let (evaluation, cut) = self.inspect(|tx| {
            require_active_snapshot(tx)?;
            let evaluation = trigger::read_evaluation(tx, schedule.trigger(), evaluation_id)?
                .ok_or(Rejection::Stale)?;
            let cut = read_cut(tx, schedule.target_digest())?;
            Ok((evaluation, cut))
        })?;

        schedule
            .verify_occurrence_content(&evaluation, request_key, charge)
            .map_err(Error::Schedule)?;
        if cut.as_ref().is_some_and(|cut| cut != schedule.target()) {
            return Err(Rejection::Conflict.into());
        }
        Ok(cut)
    }

    /// Trusted catalog publisher only. Exact replay returns the same digest.
    /// Publication is independent of trigger evaluation and delivery.
    pub fn publish_catalog_task_cut(&self, cut: &CatalogTaskCut) -> Result<String, Error> {
        validate(!materialization::is_late_pin(&cut.output_contract))?;
        let digest = cut.digest().ok_or(Rejection::Invalid)?;
        self.command(|tx| {
            let inserted = tx.execute(
                "INSERT INTO flow_native_v1.catalog_task_cut (digest, task, definition, inputs, output_contract)
                 VALUES ($1, $2, $3, $4, $5) ON CONFLICT (digest) DO NOTHING",
                &[&digest, &cut.task, &cut.definition, &cut.inputs, &cut.output_contract],
            )?;
            // If another publisher committed during the wait, a fresh statement
            // sees its row. Never overwrite or accept different bytes.
            if inserted == 0 && read_cut(tx, &digest)?.as_ref() != Some(cut) {
                return Err(Rejection::Conflict.into());
            }
            Ok(digest)
        })
    }

    /// Persist the single READY task derived from the accepted run and its cut.
    /// `None` means the exact cut has not been published. Replay never resets
    /// task state, and planning does not acknowledge delivery.
    pub fn plan_catalog_trigger_task(
        &self,
        binding: &TriggerRun,
    ) -> Result<Option<Invocation>, Error> {
        let digest = binding.request.catalog_cut()?.ok_or(Rejection::Invalid)?;
        self.command(|tx| {
            self.lock_trigger_binding(tx, binding)?;
            let Some(task) = CatalogInvocation::load(tx, &binding.id, digest)? else {
                return Ok(None);
            };
            if !task.is_persisted(tx)? {
                task.insert(tx)?;
            }
            Ok(Some(task.invocation))
        })
    }
}

impl DailyWakeStore for PostgresTasks {
    type Error = Error;
    fn wake_deployment(&self) -> &Deployment {
        &self.deployment
    }

    fn accept_daily_wake(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
        wake: &PreparedWake,
    ) -> Result<bool, Error> {
        let evaluation = wake
            .evaluation_for(&self.deployment, schedule)
            .ok_or(Rejection::Invalid)?;
        self.accept_evaluation(evaluation, Some((schedule, wake.original_cursor())))
            .map(|(_, fresh)| fresh)
    }

    fn lookup_daily_evaluation(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        id: &str,
    ) -> Result<Option<TriggerEvaluation>, Error> {
        self.inspect(|tx| {
            require_active_snapshot(tx)?;
            require_registration(tx, schedule)?;
            trigger::read_evaluation(tx, schedule.trigger(), id)
        })
    }

    fn discover_daily(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        after: i64,
        limit: u32,
        charge: &mut impl FnMut(usize) -> Result<(), flow_model::Error>,
    ) -> Result<PendingSchedulePage, Error> {
        self.pending_daily_schedule_occurrences(schedule, after, limit, charge)
    }

    fn admit_daily(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        charge: &mut impl FnMut(usize) -> Result<(), flow_model::Error>,
    ) -> Result<ScheduleAdmission, Error> {
        self.admit_occurrence(
            schedule,
            &occurrence.evaluation_id,
            &occurrence.request.key,
            Some(&occurrence.request),
            None,
            charge,
        )
    }

    fn lookup_daily_admission(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
    ) -> Result<Option<InvocationId>, Error> {
        self.inspect(|tx| {
            require_active_snapshot(tx)?;
            let registration = require_registration(tx, schedule)?;
            let trigger = schedule.trigger();
            let key = &occurrence.request.key;
            let Some(row) = read_admission(tx, trigger, key)? else { return Ok(None) };
            let evaluation = trigger::read_evaluation(tx, trigger, &occurrence.evaluation_id)?.ok_or(Rejection::Stale)?;
            row.check_replay(&self.deployment.namespace, &registration, &evaluation)?;
            let accepted = evaluation.requests.iter().find(|r| &r.key == key).ok_or(Error::Invariant)?;
            let run = trigger_run_id(&self.deployment.namespace, trigger, key).ok_or(Error::Invariant)?;
            let pending = tx.query_one("SELECT pending FROM flow_native_v1.trigger_request_intent WHERE (trigger_key, request_key) = ($1, $2)", &[&trigger, &key])?.try_get::<_, bool>(0)?;
            let task = CatalogInvocation::from_cut(schedule.target(), &run, schedule.target_digest())?;
            if pending || run_id(tx, trigger, key)?.as_deref() != Some(&run) || accepted != &occurrence.request || !task.is_persisted(tx)? {
                return Err(Rejection::Conflict.into());
            }
            Ok(Some(task.invocation.id))
        })
    }
}

fn read_admission(
    tx: &mut Transaction<'_>,
    trigger: &str,
    key: &str,
) -> Result<Option<RetainedAdmission>, Error> {
    tx.query_opt("SELECT ordinal, request_key, evaluation_id, evidence FROM flow_native_v1.daily_schedule_admission WHERE (trigger_key, request_key) = ($1, $2)", &[&trigger, &key])?
        .as_ref().map(RetainedAdmission::from_row).transpose()
}

pub(super) struct Registration {
    pin: Vec<u8>,
    digest: String,
    latest: Option<String>,
}

struct RetainedAdmission {
    ordinal: i64,
    key: String,
    evaluation_id: String,
    evidence: Vec<u8>,
}

impl RetainedAdmission {
    fn from_row(row: &Row) -> Result<Self, Error> {
        Ok(Self {
            ordinal: row.try_get(0)?,
            key: row.try_get(1)?,
            evaluation_id: row.try_get(2)?,
            evidence: row.try_get(3)?,
        })
    }

    fn check_replay(
        &self,
        namespace: &str,
        registration: &Registration,
        evaluation: &TriggerEvaluation,
    ) -> Result<(), Error> {
        if self.evaluation_id != evaluation.id {
            return Err(Rejection::Conflict.into());
        }
        self.check_evidence(namespace, registration, evaluation)
    }

    fn check_retained(
        &self,
        tx: &mut Transaction<'_>,
        namespace: &str,
        trigger: &str,
        registration: &Registration,
    ) -> Result<(), Error> {
        let evaluation =
            trigger::read_evaluation(tx, trigger, &self.evaluation_id)?.ok_or(Error::Invariant)?;
        self.check_evidence(namespace, registration, &evaluation)
    }

    fn check_evidence(
        &self,
        namespace: &str,
        registration: &Registration,
        evaluation: &TriggerEvaluation,
    ) -> Result<(), Error> {
        // read_evaluation joins the retained request link to the exact intent.
        if admission_evidence(
            namespace,
            &registration.pin,
            &registration.digest,
            self.ordinal,
            evaluation,
            &self.key,
        )
        .as_ref()
        .map(|v| v.as_slice())
            != Some(self.evidence.as_slice())
        {
            return Err(Error::Invariant);
        }
        Ok(())
    }
}

impl Registration {
    fn require_match(&self, schedule: &DailyCivilSchedule<'_>) -> Result<(), Error> {
        if self.pin != schedule.pin() || self.digest != schedule.target_digest() {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
}

fn lock_registration(
    tx: &mut Transaction<'_>,
    trigger: &str,
) -> Result<Option<Registration>, Error> {
    read_registration(tx, trigger, true)
}

fn read_registration(
    tx: &mut Transaction<'_>,
    trigger: &str,
    lock: bool,
) -> Result<Option<Registration>, Error> {
    let sql = "SELECT schedule_pin, target_digest, latest_request FROM flow_native_v1.daily_schedule_registration WHERE trigger_key = $1";
    let locked;
    let sql = if lock {
        locked = format!("{sql} FOR NO KEY UPDATE");
        &locked
    } else {
        sql
    };
    tx.query_opt(sql, &[&trigger])?
        .map(|row| {
            Ok(Registration {
                pin: row.try_get(0)?,
                digest: row.try_get(1)?,
                latest: row.try_get(2)?,
            })
        })
        .transpose()
}

pub(super) fn require_generic_delivery(
    tx: &mut Transaction<'_>,
    trigger: &str,
    request: &TriggerRequest,
) -> Result<(), Error> {
    if reserves_schedule_delivery(request)
        || ordered_consumption::is_merge_sensor_trigger(trigger)
        || ordered_consumption::is_merge_sensor_request(request)
    {
        return Err(Rejection::Conflict.into());
    }
    // An accepted intent requires a head. KEY SHARE conflicts with first
    // registration but not ordinary evaluator progress or other deliveries.
    tx.query_opt(
        "SELECT 1 FROM flow_native_v1.trigger_head WHERE trigger_key = $1 FOR KEY SHARE",
        &[&trigger],
    )?
    .ok_or(Rejection::Stale)?;
    if tx
        .query_opt(
            "SELECT 1 FROM flow_native_v1.daily_schedule_registration WHERE trigger_key = $1",
            &[&trigger],
        )?
        .is_some()
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn validate_schedule_history(
    tx: &mut Transaction<'_>,
    namespace: &str,
) -> Result<(), Error> {
    use flow_core::schedule::{SCHEDULE_REQUEST_PREFIX, SCHEDULE_TICK_KEY_PREFIX};
    let bad: bool = tx.query_one("SELECT EXISTS (
        SELECT 1 FROM flow_native_v1.trigger_request_intent i
        LEFT JOIN flow_native_v1.daily_schedule_registration s USING (trigger_key)
        LEFT JOIN flow_native_v1.trigger_logical_run r USING (trigger_key, request_key)
        LEFT JOIN flow_native_v1.daily_schedule_admission a USING (trigger_key, request_key)
        WHERE (s.trigger_key IS NOT NULL OR starts_with(i.request_key, $1)
               OR substring(i.payload FOR octet_length($2::bytea)) = $2)
          AND (a.ordinal IS NULL) <> (i.pending AND r.run_id IS NULL)
        UNION ALL SELECT 1 FROM flow_native_v1.invocation i WHERE starts_with(i.run, $3)
          AND NOT EXISTS (SELECT 1 FROM flow_native_v1.trigger_logical_run r WHERE r.run_id = i.run)
        UNION ALL SELECT 1 FROM flow_native_v1.daily_schedule_admission a
          WHERE a.ordinal <= 0 OR NOT EXISTS (
            SELECT 1 FROM flow_native_v1.daily_schedule_registration s WHERE s.trigger_key = a.trigger_key)
    )", &[&SCHEDULE_TICK_KEY_PREFIX, &SCHEDULE_REQUEST_PREFIX, &flow_model::native_task::TRIGGER_RUN_PREFIX])?.try_get(0)?;
    if bad {
        return Err(Error::Invariant);
    }
    tx.batch_execute("DECLARE restored_schedules NO SCROLL CURSOR FOR
        SELECT trigger_key, schedule_pin, target_digest, latest_request FROM flow_native_v1.daily_schedule_registration")?;
    loop {
        let registrations = tx.query("FETCH FORWARD 32 FROM restored_schedules", &[])?;
        if registrations.is_empty() {
            break;
        }
        for r in registrations {
            let trigger: &str = r.try_get(0)?;
            let registration = Registration {
                pin: r.try_get(1)?,
                digest: r.try_get(2)?,
                latest: r.try_get(3)?,
            };
            let digest = registration.digest.as_str();
            let cut = read_cut(tx, digest)?.ok_or(Error::Invariant)?;
            if !valid_key(trigger)
                || registration.pin.len() != 32
                || cut.digest().as_deref() != Some(digest)
                || materialization::is_late_pin(&cut.output_contract)
                || namespace == flow_store::native_task::local_preview::NAMESPACE
            {
                return Err(Error::Invariant);
            }
            let mut ordinal = 0i64;
            let mut last = None;
            let mut prior_settled = true;
            loop {
                let page = tx.query("SELECT ordinal, request_key, evaluation_id, evidence
                    FROM flow_native_v1.daily_schedule_admission WHERE trigger_key = $1 AND ordinal > $2
                    ORDER BY ordinal LIMIT 32", &[&trigger, &ordinal])?;
                if page.is_empty() {
                    break;
                }
                for row in page {
                    ordinal = ordinal.checked_add(1).ok_or(Error::Invariant)?;
                    let retained = RetainedAdmission::from_row(&row)?;
                    if !prior_settled || ordinal != retained.ordinal {
                        return Err(Error::Invariant);
                    }
                    retained.check_retained(tx, namespace, trigger, &registration)?;
                    let key = retained.key.as_str();
                    let pending: bool = tx.query_opt("SELECT pending FROM flow_native_v1.trigger_request_intent WHERE (trigger_key, request_key) = ($1, $2)", &[&trigger, &key])?
                        .ok_or(Error::Invariant)?.try_get(0)?;
                    let run = trigger_run_id(namespace, trigger, key).ok_or(Error::Invariant)?;
                    let task = CatalogInvocation::from_cut(&cut, &run, digest)?;
                    if pending
                        || run_id(tx, trigger, key)?.as_deref() != Some(&run)
                        || !task.is_persisted(tx)?
                    {
                        return Err(Error::Invariant);
                    }
                    let stored =
                        read_invocation(tx, &task.invocation.id, false)?.ok_or(Error::Invariant)?;
                    if !stored.ordinary
                        || stored.retry.is_some()
                        || stored.epoch > 1
                        || stored.state == "retry_waiting"
                    {
                        return Err(Error::Invariant);
                    }
                    prior_settled = settled(tx, &task.invocation.id)?;
                    last = Some(key.to_owned());
                }
            }
            if last != registration.latest {
                return Err(Error::Invariant);
            }
        }
    }
    tx.batch_execute("CLOSE restored_schedules")?;
    Ok(())
}

fn require_schedule_cut(
    tx: &mut Transaction<'_>,
    schedule: &DailyCivilSchedule<'_>,
) -> Result<(), Error> {
    validate(schedule.cadence() == flow_core::schedule::CivilCadence::Daily)?;
    let cut = read_cut(tx, schedule.target_digest())?.ok_or(Rejection::Stale)?;
    if &cut != schedule.target() || materialization::is_late_pin(&cut.output_contract) {
        return Err(Rejection::Conflict.into());
    }
    owned_capture::check_schedule_kind(schedule)?;
    Ok(())
}

/// Reopen the occurrence that owns this exact canonical root. The caller
/// separately checks the stock invocation and coverage pins.
pub(super) fn verify_stock_schedule_root(
    tx: &mut impl TransactionSql,
    namespace: &str,
    trigger: &str,
    invocation: &Invocation,
) -> Result<(), Error> {
    let row = tx
        .query_opt(
            "SELECT r.request_key, s.schedule_pin, s.target_digest, s.latest_request,
                a.ordinal, a.evaluation_id, a.evidence, i.pending
         FROM flow_native_v1.trigger_logical_run r
         JOIN flow_native_v1.daily_schedule_registration s USING (trigger_key)
         JOIN flow_native_v1.daily_schedule_admission a USING (trigger_key, request_key)
         JOIN flow_native_v1.trigger_request_intent i USING (trigger_key, request_key)
         WHERE r.run_id = $1 AND r.trigger_key = $2",
            &[&invocation.id.run, &trigger],
        )?
        .ok_or(Rejection::Conflict)?;
    let key: &str = row.try_get(0)?;
    let pin: &[u8] = row.try_get(1)?;
    let digest: &str = row.try_get(2)?;
    let ordinal: i64 = row.try_get(4)?;
    let evaluation_id: &str = row.try_get(5)?;
    let evaluation =
        trigger::read_evaluation(tx, trigger, evaluation_id)?.ok_or(Error::Invariant)?;
    let target = read_cut(tx, digest)?.ok_or(Error::Invariant)?;
    validate(
        ordinal == 1
            && row.try_get::<_, Option<&str>>(3)? == Some(key)
            && !row.try_get::<_, bool>(7)?
            && trigger_run_id(namespace, trigger, key).as_deref() == Some(&invocation.id.run)
            && target.invocation(&invocation.id.run).as_ref() == Some(invocation)
            && flow_core::schedule::verify_single_day_request(pin, digest, &evaluation, key)
                .is_some()
            && admission_evidence(namespace, pin, digest, ordinal, &evaluation, key)
                .as_ref()
                .map(|v| v.as_slice())
                == Some(row.try_get::<_, &[u8]>(6)?),
    )
}

pub(super) fn require_registration(
    tx: &mut Transaction<'_>,
    schedule: &DailyCivilSchedule<'_>,
) -> Result<Registration, Error> {
    let registration = read_registration(tx, schedule.trigger(), false)?.ok_or(Rejection::Stale)?;
    registration.require_match(schedule)?;
    require_schedule_cut(tx, schedule)?;
    Ok(registration)
}

fn settled(tx: &mut Transaction<'_>, id: &InvocationId) -> Result<bool, Error> {
    // One READ COMMITTED statement sees state and receipt at the same cut.
    // No invocation lock is needed: the two settled states are terminal.
    let row = tx.query_opt(
        "SELECT i.state, i.epoch, EXISTS (
             SELECT 1 FROM flow_native_v1.acceptance a JOIN flow_native_v1.attempt t ON a.attempt = t.id
             WHERE (a.run, a.revision, a.task, t.epoch) = (i.run, i.revision, i.task, i.epoch)
                   AND t.state = 'complete')
         FROM flow_native_v1.invocation i WHERE (i.run, i.revision, i.task) = ($1, $2, $3)",
        &params(id),
    )?.ok_or(Error::Invariant)?;
    match (
        row.try_get::<_, &str>(0)?,
        row.try_get::<_, i64>(1)?,
        row.try_get::<_, bool>(2)?,
    ) {
        ("cancelled", 0, false) => Ok(true),
        ("complete", 1, true) => Ok(true),
        ("ready", 0, false) | ("active" | "held" | "cancel_held", 1, false) => Ok(false),
        _ => Err(Error::Invariant),
    }
}

fn read_cut(tx: &mut impl TransactionSql, digest: &str) -> Result<Option<CatalogTaskCut>, Error> {
    tx.query_opt(
        "SELECT task, definition, inputs, output_contract FROM flow_native_v1.catalog_task_cut
         WHERE digest = $1",
        &[&digest],
    )?
    .map(|row| {
        Ok(CatalogTaskCut {
            task: row.try_get(0)?,
            definition: row.try_get(1)?,
            inputs: row.try_get(2)?,
            output_contract: row.try_get(3)?,
        })
    })
    .transpose()
}

pub(super) struct CatalogInvocation {
    invocation: Invocation,
    placement: Vec<u8>,
}

impl CatalogInvocation {
    pub(super) fn load(
        tx: &mut Transaction<'_>,
        run: &str,
        digest: &str,
    ) -> Result<Option<Self>, Error> {
        let Some(cut) = read_cut(tx, digest)? else {
            return Ok(None);
        };
        Ok(Some(Self::from_cut(&cut, run, digest)?))
    }

    fn from_cut(cut: &CatalogTaskCut, run: &str, digest: &str) -> Result<Self, Error> {
        let invocation = cut.invocation(run).ok_or(Error::Invariant)?;
        if invocation.id.revision != digest
            || !invocation.is_valid()
            || materialization::is_late_pin(&invocation.output_contract)
        {
            return Err(Error::Invariant);
        }
        let placement = TaskPlacement {
            runtime: None,
            task: cut.task.clone(),
            capabilities: Default::default(),
        }
        .encode_for_submit()?;
        Ok(Self {
            invocation,
            placement,
        })
    }

    fn insert(&self, tx: &mut Transaction<'_>) -> Result<(), Error> {
        let invocation = &self.invocation;
        validate(!owned_capture::is_scheduled(&invocation.id))?;
        let [run, rev, key] = params(&invocation.id);
        if tx.execute(
            "INSERT INTO flow_native_v1.invocation
             (run, revision, task, definition, inputs, output_contract, retry_safe, placement)
             VALUES ($1, $2, $3, $4, $5, $6, false, $7)",
            &[
                run,
                rev,
                key,
                &invocation.definition,
                &invocation.inputs,
                &invocation.output_contract,
                &self.placement,
            ],
        )? != 1
        {
            return Err(Error::Invariant);
        }
        Ok(())
    }

    /// The caller holds the intent lock, serializing all submissions to this
    /// run. Workers may change state and epoch, but not these immutable facts.
    pub(super) fn is_persisted(&self, tx: &mut Transaction<'_>) -> Result<bool, Error> {
        let invocation = &self.invocation;
        let rows = tx.query(
            "SELECT run, revision, task, definition, inputs, output_contract,
                    retry_safe, placement, predecessors
             FROM flow_native_v1.invocation WHERE run = $1 LIMIT 2",
            &[&invocation.id.run],
        )?;
        match rows.as_slice() {
            [] => Ok(false),
            [row]
                if invocation_id(row) == invocation.id
                    && row.try_get::<_, &str>(3)? == invocation.definition
                    && row.try_get::<_, &str>(4)? == invocation.inputs
                    && row.try_get::<_, &str>(5)? == invocation.output_contract
                    && !row.try_get::<_, bool>(6)?
                    && row.try_get::<_, Option<&[u8]>>(7)? == Some(self.placement.as_slice())
                    && row.try_get::<_, Vec<String>>(8)?.is_empty() =>
            {
                Ok(true)
            }
            _ => Err(Rejection::Conflict.into()),
        }
    }
}
