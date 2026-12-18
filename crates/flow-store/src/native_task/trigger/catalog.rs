//! Single-root planning against an exact retained, authoritative catalog cut.

use super::super::{Invocation, TaskPlacement, read_invocation, require_active};
use super::{
    dispatch::{insert_run, mark_delivered, read_binding},
    *,
};
use crate::schedule_wake::{DailyWakeStore, PreparedWake, sqlite_schedule_discovery_limit};
use flow_core::schedule::{
    CivilCadence, DailyCivilSchedule, MAX_SCHEDULE_DISCOVERY_EVALUATIONS,
    PendingScheduleOccurrence, PendingSchedulePage, ScheduleAdmission, admission_evidence,
    reserves_schedule_delivery,
};
use flow_model::{
    identity::blob_digest, native_task::trigger_run_id, native_trigger::CatalogTaskCut,
};

// A private fixture cut is not a scalar (or completed-empty) launch grant.
const PRIVATE_BATCH_DEFINITION: &[u8] = b"rustflow/private-scheduled-batch-reader/v1";

fn private_batch_cut(cut: &CatalogTaskCut) -> bool {
    cut.definition == blob_digest(PRIVATE_BATCH_DEFINITION)
}

fn reserved_capture_cut(cut: &CatalogTaskCut) -> bool {
    batch_cut(cut) || super::super::checkpoint::scheduled_empty_contract(&cut.output_contract)
}

#[cfg(target_os = "linux")]
pub(super) fn stock_capture_cut(cut: &CatalogTaskCut) -> bool {
    reserved_capture_cut(cut) && !private_batch_cut(cut) && !sealed_json_cut(cut)
}

fn batch_cut(cut: &CatalogTaskCut) -> bool {
    private_batch_cut(cut)
        || cut.definition == super::super::checkpoint::scheduled_batch_definition()
        || (sealed_json_cut(cut)
            && !super::super::checkpoint::scheduled_empty_contract(&cut.output_contract))
}

fn sealed_json_cut(cut: &CatalogTaskCut) -> bool {
    #[cfg(target_os = "linux")]
    {
        cut.definition == scheduled_sealed_json::definition()
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = cut;
        false
    }
}

#[derive(Clone, Copy)]
enum OccurrenceRoot<'a> {
    Ordinary(Option<&'a TriggerRequest>),
    #[cfg(target_os = "linux")]
    Empty {
        deployment: &'a Deployment,
        request: &'a TriggerRequest,
        capture: &'a scheduled_capture::ScheduledEmptyCapture<'a>,
    },
    #[cfg(target_os = "linux")]
    Batch {
        binding: &'a scheduled_batch::Binding<'a>,
        allow_replay: bool,
    },
}

pub(in crate::native_task) mod disposition;
#[cfg(target_os = "linux")]
mod scheduled_batch;
#[cfg(target_os = "linux")]
pub(super) mod scheduled_capture;
#[cfg(target_os = "linux")]
pub(in crate::native_task) mod scheduled_sealed_json;

impl SqliteTaskStore {
    /// Resolve one exact member by civil epoch day or UTC epoch hour, as
    /// appropriate for this registered cadence. Non-request decisions refuse.
    pub fn inspect_daily_backfill_member(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        evaluation_id: &str,
        period: i64,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<(PendingScheduleOccurrence, i64)> {
        self.inspect_backfill_member(schedule, evaluation_id, period, false, charge)
    }

    /// Reopen an exact stock capture selection, including a validated
    /// cancellation in an inactive copy under its original incarnation.
    #[cfg(target_os = "linux")]
    pub fn inspect_capture_backfill_member(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        evaluation_id: &str,
        period: i64,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<(PendingScheduleOccurrence, i64)> {
        self.inspect_backfill_member(schedule, evaluation_id, period, true, charge)
    }

    fn inspect_backfill_member(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        evaluation_id: &str,
        period: i64,
        allow_inactive_cancelled: bool,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<(PendingScheduleOccurrence, i64)> {
        use flow_core::schedule::TickDecision;

        let selectable = disposition::ordinary_scalar(schedule.target());
        #[cfg(target_os = "linux")]
        let selectable = selectable || stock_capture_cut(schedule.target());
        require(valid_key(evaluation_id) && selectable)?;
        let tx = self.conn.unchecked_transaction()?;
        let (registration, cut) = require_registration(&tx, schedule)?;
        let trigger = schedule.trigger();
        let evaluation = read_evaluation(&tx, trigger, evaluation_id)?.ok_or(Rejection::Stale)?;
        let TickDecision::Request { due_utc } = schedule
            .verify_period(&evaluation, period, charge)
            .map_err(CommandError::Schedule)?
        else {
            return Err(Rejection::Conflict.into());
        };
        let key = schedule
            .period_request_key(period)
            .map_err(CommandError::Schedule)?;
        let request = evaluation
            .requests
            .iter()
            .find(|request| request.key == key)
            .ok_or(CommandError::Format)?;
        let intent = read_binding(&tx, trigger, &key)?.ok_or(CommandError::Format)?;
        if intent.payload != request.payload {
            return Err(CommandError::Format);
        }
        if let Err(error) = require_active(&tx, &self.deployment) {
            #[cfg(target_os = "linux")]
            if allow_inactive_cancelled
                && disposition::stock_capture(&cut)
                && schedule.is_single_day()
                && let Some(skip) = disposition::read_skip(&tx, trigger, &key)?
            {
                disposition::require_attached(&tx, &self.deployment)?;
                skip.require_evaluation(evaluation_id)?;
                disposition::require_unadmitted_capture(
                    &tx,
                    &self.deployment.namespace,
                    &registration,
                    &evaluation,
                    &key,
                )?;
                require(!intent.pending)?;
            } else {
                return Err(error);
            }
            #[cfg(not(target_os = "linux"))]
            {
                let _ = (allow_inactive_cancelled, registration, cut);
                return Err(error);
            }
        }
        tx.commit()?;
        Ok((
            PendingScheduleOccurrence {
                evaluation_id: evaluation_id.into(),
                request: request.clone(),
            },
            due_utc,
        ))
    }

    /// Inspect the stock ordinary queue without selecting or admitting a run.
    pub fn inspect_pending_ordinary_daily_schedule(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        after_revision: i64,
        limit: u32,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<PendingSchedulePage> {
        require(
            disposition::ordinary_scalar(schedule.target())
                && (1..=MAX_SCHEDULE_DISCOVERY_EVALUATIONS).contains(&limit),
        )?;
        self.discover_daily(schedule, after_revision, limit, charge)
    }

    /// Discover pending occurrences in a bounded revision seek on this
    /// registered trigger. Zero starts the sweep; follow `next` even on an
    /// empty page. This snapshot neither admits nor acknowledges delivery.
    pub fn pending_daily_schedule_occurrences(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        after_revision: i64,
        limit: u32,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<PendingSchedulePage> {
        require(
            after_revision >= 0 && (1..=self.max_discovery_evaluations(schedule)).contains(&limit),
        )?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let trigger = schedule.trigger();
        read_registration(&tx, trigger)?
            .ok_or(Rejection::Stale)?
            .require_match(schedule)?;
        require_schedule_cut(&tx, schedule)?;
        let (rows, last) = {
            // LIMIT the evaluation seek, not the qualifying requests. Each
            // retained evaluation has at most 64 indexed request links.
            let mut seek = tx.prepare(
                "SELECT revision, evaluation_id FROM trigger_evaluation
                WHERE trigger_key = ?1 AND revision > ?2 ORDER BY revision LIMIT ?3",
            )?;
            let mut links = tx.prepare(
                "SELECT i.request_key FROM trigger_evaluation_request e
                JOIN trigger_request_intent i USING (trigger_key, request_key)
                WHERE (e.trigger_key, e.evaluation_id) = (?1, ?2) AND i.pending = 1",
            )?;
            let page = seek.query_map(params![trigger, after_revision, limit], |r| {
                Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?))
            })?;
            let mut rows = Vec::new();
            let mut last = None;
            let mut scanned = 0;
            for row in page {
                let (revision, id) = row?;
                scanned += 1;
                last = Some(revision);
                let keys = links
                    .query_map(params![trigger, id], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<std::collections::HashSet<_>>>()?;
                if !keys.is_empty() {
                    let evaluation =
                        read_evaluation(&tx, trigger, &id)?.ok_or(CommandError::Format)?;
                    rows.push((evaluation, keys));
                }
            }
            (rows, last.filter(|_| scanned == limit))
        };
        tx.commit()?;
        let mut occurrences = Vec::new();
        for (evaluation, keys) in rows {
            schedule
                .collect_pending_occurrences(
                    evaluation,
                    |r| keys.contains(&r.key),
                    &mut occurrences,
                    charge,
                )
                .map_err(CommandError::Schedule)?;
        }
        Ok(PendingSchedulePage {
            occurrences,
            next: last,
        })
    }

    /// Trusted deployment writer only. Bind one schedule to an already
    /// published exact cut. Re-registration is exact replay, never an edit.
    pub fn register_daily_schedule(&mut self, schedule: &DailyCivilSchedule<'_>) -> Result<()> {
        self.write_schedule_registration(schedule, None)
    }

    /// Publish the exact ordinary root cut and its immutable schedule together.
    pub fn provision_daily_ordinary_schedule(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
    ) -> Result<()> {
        let target = schedule.target();
        require(!reserved_capture_cut(target))?;
        self.write_schedule_registration(schedule, Some(publication_digest(target)?))
    }

    /// Publish and register a typed empty capture cut in one write. This
    /// provisions metadata only, and an existing registration must be exact.
    #[cfg(target_os = "linux")]
    pub fn provision_daily_empty_capture_schedule(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
        request_key: &str,
        capture: &scheduled_capture::ScheduledEmptyCapture<'_>,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<()> {
        let target = schedule.target();
        require(!sealed_json_cut(target))?;
        let expected = capture.cut(
            &self.deployment,
            schedule.trigger(),
            request_key,
            &target.task,
            &target.definition,
        )?;
        self.provision_capture_schedule(schedule, request_key, &expected, charge)
    }

    #[cfg(target_os = "linux")]
    fn provision_capture_schedule(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
        request_key: &str,
        expected: &CatalogTaskCut,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<()> {
        schedule
            .occurrence_request(request_key, charge)
            .map_err(CommandError::Schedule)?;
        if expected != schedule.target() {
            return Err(Rejection::Conflict.into());
        }
        self.write_schedule_registration(schedule, Some(publication_digest(expected)?))
    }

    fn write_schedule_registration(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
        publish: Option<String>,
    ) -> Result<()> {
        require(
            !super::super::ordered_consumption::is_sensor_trigger(schedule.trigger())
                && !schedule
                    .trigger()
                    .starts_with(flow_core::partition::backfill_campaign::TRIGGER_PREFIX),
        )?;
        #[cfg(target_os = "linux")]
        require(
            !super::sensor::is_catalog_sensor(schedule.trigger())
                && schedule
                    .trigger()
                    .starts_with(scheduled_sealed_json::TRIGGER_PREFIX)
                    == sealed_json_cut(schedule.target())
                && (!sealed_json_cut(schedule.target()) || publish.is_some()),
        )?;
        #[cfg(all(test, target_os = "linux"))]
        let sensor_fixture = matches!(self.schema, super::super::NativeSchema::SensorFixture);
        self.write(|tx, deployment| {
            require_schedule_store(tx, deployment)?;
            #[cfg(target_os = "linux")]
            if super::super::materialization::local_text_check::capture::present(tx, &deployment.namespace)?
                && !stock_capture_cut(schedule.target())
            {
                return Err(Rejection::Conflict.into());
            }
            let provisioning = publish.is_some();
            if let Some(digest) = publish {
                publish_cut(tx, schedule.target(), digest)?;
            }
            require_schedule_cut(tx, schedule)?;
            #[cfg(all(test, target_os = "linux"))]
            if sensor_fixture {
                super::sensor_fixture::require_not_sensor_trigger(tx, schedule.trigger())?;
            }
            let trigger = schedule.trigger();
            if let Some(registration) = read_registration(tx, trigger)? {
                return registration.require_match(schedule);
            }
            if (provisioning && read_cursor(tx, trigger)?.revision != 0)
                || tx.query_row(
                    "SELECT EXISTS (SELECT 1 FROM trigger_logical_run WHERE trigger_key = ?1)",
                    [trigger],
                    |row| row.get::<_, bool>(0),
                )?
            {
                return Err(Rejection::Conflict.into());
            }
            tx.execute(
                "INSERT INTO daily_schedule_registration (trigger_key, schedule_pin, target_digest) VALUES (?1, ?2, ?3)",
                params![trigger, schedule.pin().as_slice(), schedule.target_digest()],
            )?;
            Ok(())
        })
    }

    /// Atomically admit and acknowledge one retained occurrence. The supplied
    /// schedule is a reconstruction input, not authority to register or run.
    pub fn admit_daily_schedule_occurrence(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
        evaluation_id: &str,
        request_key: &str,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<ScheduleAdmission> {
        self.admit_occurrence(
            schedule,
            evaluation_id,
            request_key,
            OccurrenceRoot::Ordinary(None),
            charge,
        )
    }

    fn admit_occurrence(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
        evaluation_id: &str,
        request_key: &str,
        root: OccurrenceRoot<'_>,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<ScheduleAdmission> {
        require(valid_key(evaluation_id) && valid_key(request_key))?;
        self.write(|tx, deployment| {
            require_schedule_store(tx, deployment)?;
            let trigger = schedule.trigger();
            let registration = read_registration(tx, trigger)?.ok_or(Rejection::Stale)?;
            registration.require_match(schedule)?;
            require_schedule_cut(tx, schedule)?;
            let evaluation =
                read_evaluation(tx, trigger, evaluation_id)?.ok_or(Rejection::Stale)?;
            schedule
                .verify_occurrence_content(&evaluation, request_key, charge)
                .map_err(CommandError::Schedule)?;
            let (request_ordinal, request) = evaluation
                .requests
                .iter()
                .enumerate()
                .find(|(_, request)| request.key == request_key)
                .ok_or(CommandError::Format)?;
            let reserved_capture = reserved_capture_cut(schedule.target());
            match root {
                OccurrenceRoot::Ordinary(expected) => {
                    if reserved_capture || expected.is_some_and(|expected| expected != request) {
                        return Err(Rejection::Conflict.into());
                    }
                }
                #[cfg(target_os = "linux")]
                OccurrenceRoot::Empty { request: expected, .. } if expected != request => {
                    return Err(Rejection::Conflict.into());
                }
                #[cfg(target_os = "linux")]
                OccurrenceRoot::Empty { .. } => (),
                #[cfg(target_os = "linux")]
                OccurrenceRoot::Batch { .. } => require(batch_cut(schedule.target()))?,
            }
            let binding = read_binding(tx, trigger, request_key)?.ok_or(CommandError::Format)?;
            let id = trigger_run_id(&deployment.namespace, trigger, request_key)
                .ok_or(Rejection::Invalid)?;
            let (task, placement) = catalog_root(schedule.target(), &id)?;
            #[cfg(target_os = "linux")]
            let batch = match root {
                OccurrenceRoot::Batch { binding, .. } => Some(binding.check(deployment, &task)?),
                _ => None,
            };
            #[cfg(target_os = "linux")]
            if let OccurrenceRoot::Empty { deployment: expected, capture, .. } = root {
                capture.check(expected, deployment, &task)?;
            }
            let last = tx.query_row("SELECT ordinal, request_key, evaluation_id, evidence FROM daily_schedule_admission
                WHERE trigger_key = ?1 ORDER BY ordinal DESC LIMIT 1", [trigger], RetainedAdmission::from_row).optional()?;
            if last.as_ref().map(|row| &row.key) != registration.latest.as_ref() {
                return Err(CommandError::Format);
            }
            if binding.payload != request.payload {
                return Err(CommandError::Format);
            }
            if !binding.pending
                && let Some(skip) = disposition::read_skip(tx, trigger, request_key)?
            {
                if binding.run_id.is_some() {
                    return Err(CommandError::Format);
                }
                skip.require_evaluation(evaluation_id)?;
                #[cfg(target_os = "linux")]
                if reserved_capture && disposition::stock_capture(schedule.target()) {
                    disposition::require_unadmitted_capture(
                        tx, &deployment.namespace, &registration, &evaluation, request_key,
                    )?;
                    return Ok(ScheduleAdmission::Skipped);
                }
                if !disposition::ordinary_scalar(schedule.target()) {
                    return Err(CommandError::Format);
                }
                return Ok(ScheduleAdmission::Skipped);
            }
            if let Some(stored_id) = binding.run_id {
                if id != stored_id || binding.pending {
                    return Err(CommandError::Format);
                }
                let retained = read_admission(tx, trigger, request_key)?.ok_or(CommandError::Format)?;
                retained.check_replay(&deployment.namespace, &registration, &evaluation)?;
                check_planned(tx, &task, &placement)?;
                #[cfg(target_os = "linux")]
                if let Some(batch) = &batch {
                    batch.check_retained(tx, &task)?;
                }
                #[cfg(target_os = "linux")]
                if matches!(root, OccurrenceRoot::Empty { .. }) {
                    scheduled_capture::check_empty_retained(tx, &task, &registration, &retained)?;
                    // An acknowledged replay never grants permission to launch.
                    return Err(Rejection::Conflict.into());
                }
                #[cfg(target_os = "linux")]
                if matches!(root, OccurrenceRoot::Batch { allow_replay: false, .. }) {
                    // Installed provisioning may claim only on a fresh
                    // admission, even if another owner process raced its probe.
                    return Err(Rejection::Conflict.into());
                }
                return Ok(ScheduleAdmission::Admitted(task.id));
            }
            if !binding.pending {
                return Err(CommandError::Format);
            }
            let oldest_first = matches!(root, OccurrenceRoot::Ordinary(_))
                && disposition::ordinary_scalar(schedule.target());
            #[cfg(target_os = "linux")]
            let oldest_first = oldest_first || stock_capture_cut(schedule.target()) || sealed_json_cut(schedule.target());
            if oldest_first {
                let revision = evaluation.validated_next_revision().ok_or(CommandError::Format)?;
                let ordinal = i64::try_from(request_ordinal).map_err(|_| CommandError::Format)?;
                // For stock catch-up the discovery seek is advisory.
                // Even direct admission cannot skip an earlier pending tick.
                let earlier_pending: bool = tx.query_row(
                    "SELECT EXISTS (
                        SELECT 1 FROM trigger_evaluation e
                        JOIN trigger_evaluation_request l USING (trigger_key, evaluation_id)
                        JOIN trigger_request_intent i USING (trigger_key, request_key)
                        WHERE e.trigger_key = ?1 AND e.revision <= ?2 AND i.pending = 1
                          AND (e.revision < ?2 OR l.ordinal < ?3)
                     )",
                    params![trigger, revision, ordinal],
                    |row| row.get(0),
                )?;
                if earlier_pending {
                    return Ok(ScheduleAdmission::Waiting);
                }
            }
            if let Some(retained) = &last {
                // A capture cut commits to one original run, not a reusable
                // template for a subsequent tick.
                if reserved_capture {
                    return Err(Rejection::Conflict.into());
                }
                retained.check_retained(tx, &deployment.namespace, trigger, &registration)?;
                let prior = read_binding(tx, trigger, &retained.key)?.ok_or(CommandError::Format)?;
                let expected = trigger_run_id(&deployment.namespace, trigger, &retained.key)
                    .ok_or(CommandError::Format)?;
                if prior.run_id.as_deref() != Some(&expected) || prior.pending {
                    return Err(CommandError::Format);
                }
                let (prior, placement) = catalog_root(schedule.target(), &expected)?;
                check_planned(tx, &prior, &placement)?;
                if !settled(tx, &prior)? {
                    return Ok(ScheduleAdmission::Waiting);
                }
            }
            #[cfg(target_os = "linux")]
            if let OccurrenceRoot::Empty { capture, .. } = root {
                capture.check_predecessor(tx)?;
            }
            #[cfg(target_os = "linux")]
            if sealed_json_cut(schedule.target()) {
                let capture = match root {
                    OccurrenceRoot::Empty { capture, .. } => capture.capture,
                    OccurrenceRoot::Batch { binding, .. } => binding.capture,
                    OccurrenceRoot::Ordinary(_) => return Err(Rejection::Conflict.into()),
                };
                scheduled_sealed_json::require_position(tx, trigger, capture)?;
            }
            insert_run(tx, &id, trigger, request_key)?;
            match root {
                #[cfg(target_os = "linux")]
                OccurrenceRoot::Batch { .. } => batch.as_ref().ok_or(CommandError::Format)?
                    .insert(tx, &task, &placement)?,
                _ => insert_task(tx, &task, &placement)?,
            }
            check_planned(tx, &task, &placement)?;
            let ordinal = last.map_or(0, |row| row.ordinal).checked_add(1).ok_or(CommandError::Format)?;
            let evidence = admission_evidence(&deployment.namespace, schedule.pin(), schedule.target_digest(), ordinal, &evaluation, request_key).ok_or(CommandError::Format)?;
            tx.execute("INSERT INTO daily_schedule_admission (trigger_key, ordinal, request_key, evaluation_id, evidence) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![trigger, ordinal, request_key, evaluation_id, evidence.as_slice()])?;
            if mark_delivered(tx, trigger, request_key)? != 1 || tx.execute(
                "UPDATE daily_schedule_registration SET latest_request = ?2 WHERE trigger_key = ?1",
                params![trigger, request_key],
            )? != 1 {
                return Err(CommandError::Format);
            }
            Ok(ScheduleAdmission::Admitted(task.id))
        })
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
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<Option<CatalogTaskCut>> {
        require(valid_key(evaluation_id) && valid_key(request_key))?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let evaluation =
            read_evaluation(&tx, schedule.trigger(), evaluation_id)?.ok_or(Rejection::Stale)?;
        let cut = read_cut(&tx, schedule.target_digest())?;
        tx.commit()?;

        schedule
            .verify_occurrence_content(&evaluation, request_key, charge)
            .map_err(CommandError::Schedule)?;
        if cut.as_ref().is_some_and(|cut| cut != schedule.target()) {
            return Err(Rejection::Conflict.into());
        }
        Ok(cut)
    }

    /// Read the published target and the retained evaluation's observed UTC
    /// cut (epoch seconds) for one exact occurrence of an active registration.
    /// This is a point read, independent of pending or admission status.
    pub fn inspect_daily_schedule_occurrence(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        evaluation_id: &str,
        request_key: &str,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<(CatalogTaskCut, i64)> {
        require(valid_key(evaluation_id) && valid_key(request_key))?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let (_, cut) = require_registration(&tx, schedule)?;
        let evaluation =
            read_evaluation(&tx, schedule.trigger(), evaluation_id)?.ok_or(Rejection::Stale)?;
        tx.commit()?;

        let observed_utc = schedule
            .verify_occurrence_observed_utc(&evaluation, request_key, charge)
            .map_err(CommandError::Schedule)?;
        Ok((cut, observed_utc))
    }

    /// Publish an immutable catalog fact as a trusted catalog writer. This is
    /// not authority to run a task or mutate an existing catalog cut.
    pub fn publish_catalog_task_cut(&mut self, cut: &CatalogTaskCut) -> Result<String> {
        let digest = publication_digest(cut)?;
        self.write(|tx, _| publish_cut(tx, cut, digest))
    }

    /// Trusted catalog writer: catch up the projection for one ordinary
    /// request linked to an exact accepted evaluation. The current trigger
    /// cursor is not a substitute for that historical evaluation. This
    /// publishes only metadata; it does not create, plan, or acknowledge a run.
    pub fn project_accepted_trigger_catalog_cut(
        &mut self,
        trigger: &str,
        evaluation_id: &str,
        request_key: &str,
        cut: &CatalogTaskCut,
    ) -> Result<String> {
        require(valid_key(trigger) && valid_key(evaluation_id) && valid_key(request_key))?;
        if reserved_capture_cut(cut) {
            return Err(Rejection::Conflict.into());
        }
        let digest = publication_digest(cut)?;
        self.write(|tx, _| {
            let evaluation =
                read_evaluation(tx, trigger, evaluation_id)?.ok_or(Rejection::Stale)?;
            let request = evaluation
                .requests
                .iter()
                .find(|request| request.key == request_key)
                .ok_or(Rejection::Stale)?;
            require_generic_delivery(tx, trigger, request)?;
            let pin = request.catalog_cut()?.ok_or(Rejection::Invalid)?;
            if pin != digest {
                return Err(Rejection::Conflict.into());
            }
            publish_cut(tx, cut, digest)
        })
    }

    /// Plan one root from the exact accepted catalog cut. A missing cut is
    /// pending, not permission to infer a definition from the latest catalog.
    pub fn plan_catalog_trigger_task(&mut self, run: &TriggerRun) -> Result<Option<Invocation>> {
        let pin = run.request.catalog_cut()?.ok_or(Rejection::Invalid)?;
        require(run.request.is_valid())?;
        self.write(|tx, deployment| {
            require_generic_delivery(tx, &run.trigger, &run.request)?;
            #[cfg(target_os = "linux")]
            if deployment.namespace == super::super::local_preview::NAMESPACE
                && super::super::preview_retry::has_extended_retry(tx)?
            {
                return Err(Rejection::Conflict.into());
            }
            if super::super::predecessors::closed_preview_graph(tx)? {
                return Err(Rejection::Conflict.into());
            }
            let expected = trigger_run_id(&deployment.namespace, &run.trigger, &run.request.key)
                .ok_or(Rejection::Invalid)?;
            let binding =
                read_binding(tx, &run.trigger, &run.request.key)?.ok_or(Rejection::Stale)?;
            let stored = binding.run_id.ok_or(Rejection::Stale)?;
            if expected != stored {
                return Err(CommandError::Format);
            }
            if stored != run.id || run.request.payload != binding.payload {
                return Err(Rejection::Conflict.into());
            }
            let Some((task, placement)) = pinned_task(tx, run, pin)? else {
                return Ok(None);
            };
            insert_task(tx, &task, &placement)?;
            check_planned(tx, &task, &placement)?;
            Ok(Some(task))
        })
    }
}

impl DailyWakeStore for SqliteTaskStore {
    type Error = CommandError;

    fn max_discovery_evaluations(&self, schedule: &DailyCivilSchedule<'_>) -> u32 {
        sqlite_schedule_discovery_limit(schedule.cadence())
    }

    fn wake_deployment(&self) -> &super::super::Deployment {
        &self.deployment
    }

    fn accept_daily_wake(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
        wake: &PreparedWake,
    ) -> Result<bool> {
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
    ) -> Result<Option<TriggerEvaluation>> {
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        require_registration(&tx, schedule)?;
        let result = read_evaluation(&tx, schedule.trigger(), id)?;
        tx.commit()?;
        Ok(result)
    }

    fn discover_daily(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        after: i64,
        limit: u32,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<PendingSchedulePage> {
        self.pending_daily_schedule_occurrences(schedule, after, limit, charge)
    }

    fn admit_daily(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<ScheduleAdmission> {
        self.admit_occurrence(
            schedule,
            &occurrence.evaluation_id,
            &occurrence.request.key,
            OccurrenceRoot::Ordinary(Some(&occurrence.request)),
            charge,
        )
    }

    fn lookup_daily_admission(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
    ) -> Result<Option<super::super::InvocationId>> {
        self.lookup_occurrence_admission(
            schedule,
            occurrence,
            OccurrenceRoot::Ordinary(Some(&occurrence.request)),
        )
    }
}

impl SqliteTaskStore {
    fn lookup_occurrence_admission(
        &self,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        kind: OccurrenceRoot<'_>,
    ) -> Result<Option<super::super::InvocationId>> {
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        let (registration, _) = require_registration(&tx, schedule)?;
        let trigger = schedule.trigger();
        let key = &occurrence.request.key;
        let row = read_admission(&tx, trigger, key)?;
        if matches!(kind, OccurrenceRoot::Ordinary(_)) {
            if row.is_none() {
                return Ok(None);
            }
            if reserved_capture_cut(schedule.target()) {
                return Err(Rejection::Conflict.into());
            }
        }
        let run =
            trigger_run_id(&self.deployment.namespace, trigger, key).ok_or(CommandError::Format)?;
        let (root, placement) = catalog_root(schedule.target(), &run)?;
        #[cfg(target_os = "linux")]
        if let OccurrenceRoot::Empty {
            deployment,
            capture,
            ..
        } = kind
        {
            capture.check(deployment, &self.deployment, &root)?;
            if row.is_none() {
                let evaluation = read_evaluation(&tx, trigger, &occurrence.evaluation_id)?
                    .ok_or(Rejection::Stale)?;
                if !evaluation.requests.contains(&occurrence.request) {
                    return Err(Rejection::Conflict.into());
                }
            }
        }
        #[cfg(target_os = "linux")]
        let batch = match kind {
            OccurrenceRoot::Batch { binding, .. } => {
                require(batch_cut(schedule.target()))?;
                Some(binding.check(&self.deployment, &root)?)
            }
            _ => None,
        };
        let Some(row) = row else {
            return Ok(None);
        };
        let evaluation =
            read_evaluation(&tx, trigger, &occurrence.evaluation_id)?.ok_or(Rejection::Stale)?;
        row.check_replay(&self.deployment.namespace, &registration, &evaluation)?;
        let binding = read_binding(&tx, trigger, key)?.ok_or(CommandError::Format)?;
        if binding.pending
            || binding.run_id.as_deref() != Some(&run)
            || binding.payload != occurrence.request.payload
        {
            return Err(Rejection::Conflict.into());
        }
        check_planned(&tx, &root, &placement)?;
        #[cfg(target_os = "linux")]
        if matches!(kind, OccurrenceRoot::Empty { .. }) {
            scheduled_capture::check_empty_retained(&tx, &root, &registration, &row)?;
        }
        #[cfg(target_os = "linux")]
        if let Some(batch) = &batch {
            if registration.latest.as_deref() != Some(key.as_str()) || row.ordinal != 1 {
                return Err(Rejection::Conflict.into());
            }
            batch.check_retained(&tx, &root)?;
        }
        tx.commit()?;
        Ok(Some(root.id))
    }
}

fn read_admission(tx: &Connection, trigger: &str, key: &str) -> Result<Option<RetainedAdmission>> {
    Ok(tx.query_row("SELECT ordinal, request_key, evaluation_id, evidence FROM daily_schedule_admission WHERE (trigger_key, request_key) = (?1, ?2)", params![trigger, key], RetainedAdmission::from_row).optional()?)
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
    fn from_row(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            ordinal: row.get(0)?,
            key: row.get(1)?,
            evaluation_id: row.get(2)?,
            evidence: row.get(3)?,
        })
    }

    fn check_replay(
        &self,
        namespace: &str,
        registration: &Registration,
        evaluation: &TriggerEvaluation,
    ) -> Result<()> {
        if self.evaluation_id != evaluation.id {
            return Err(Rejection::Conflict.into());
        }
        self.check_evidence(namespace, registration, evaluation)
    }

    fn check_retained(
        &self,
        tx: &Connection,
        namespace: &str,
        trigger: &str,
        registration: &Registration,
    ) -> Result<()> {
        let evaluation =
            read_evaluation(tx, trigger, &self.evaluation_id)?.ok_or(CommandError::Format)?;
        self.check_evidence(namespace, registration, &evaluation)
    }

    fn check_evidence(
        &self,
        namespace: &str,
        registration: &Registration,
        evaluation: &TriggerEvaluation,
    ) -> Result<()> {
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
            return Err(CommandError::Format);
        }
        Ok(())
    }
}

impl Registration {
    fn require_match(&self, schedule: &DailyCivilSchedule<'_>) -> Result<()> {
        if self.pin != schedule.pin() || self.digest != schedule.target_digest() {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
}

fn read_registration(tx: &Connection, trigger: &str) -> Result<Option<Registration>> {
    Ok(tx.query_row("SELECT schedule_pin, target_digest, latest_request FROM daily_schedule_registration WHERE trigger_key = ?1", [trigger], |row| {
        Ok(Registration { pin: row.get(0)?, digest: row.get(1)?, latest: row.get(2)? })
    }).optional()?)
}

pub(super) fn require_generic_delivery(
    tx: &Connection,
    trigger: &str,
    request: &TriggerRequest,
) -> Result<()> {
    #[cfg(target_os = "linux")]
    require(!trigger.starts_with(scheduled_sealed_json::TRIGGER_PREFIX))?;
    #[cfg(all(test, target_os = "linux"))]
    if super::sensor_fixture::gated_root::reserves(request)
        && Some(tx.pragma_query_value(None, "user_version", |row| row.get::<_, i32>(0))?)
            == super::super::NativeSchema::SensorFixture.version().ok()
    {
        return Err(Rejection::Conflict.into());
    }
    if reserves_schedule_delivery(request)
        || trigger.starts_with(flow_core::partition::backfill_campaign::TRIGGER_PREFIX)
        || flow_core::partition::backfill_campaign::reserves_stage_request(request)
        || super::super::ordered_consumption::is_sensor_trigger(trigger)
        || read_registration(tx, trigger)?.is_some()
    {
        return Err(Rejection::Conflict.into());
    }
    if let Some(pin) = request.catalog_cut()?
        && read_cut(tx, pin)?.is_some_and(|cut| reserved_capture_cut(&cut))
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(in crate::native_task) fn validate_schedule_history(
    tx: &Connection,
    namespace: &str,
) -> Result<()> {
    validate_schedule_history_with_passive_exception(tx, namespace, None)
}

#[cfg(target_os = "linux")]
pub(in crate::native_task) enum PassiveException<'a> {
    Check(&'a flow_model::native_task::InvocationId),
    DispatchedHold(&'a flow_model::native_task::InvocationId),
}

#[cfg(target_os = "linux")]
/// Exceptions come from the exact passive preview proofs in the same snapshot.
pub(in crate::native_task) fn validate_schedule_history_with_passive_exception(
    tx: &Connection,
    namespace: &str,
    exception: Option<PassiveException<'_>>,
) -> Result<()> {
    use flow_core::schedule::{SCHEDULE_REQUEST_PREFIX, SCHEDULE_TICK_KEY_PREFIX};
    let (exempt, held) = match exception {
        None => (None, false),
        Some(PassiveException::Check(id)) => (Some(id), false),
        Some(PassiveException::DispatchedHold(id)) => (Some(id), true),
    };
    let supports_skip = disposition::enabled(tx)?;
    let (skip_candidates, intent_shape) = if supports_skip {
        (
            "OR i.skip_evaluation_id IS NOT NULL",
            "NOT (
                (i.pending = 1 AND r.run_id IS NULL AND a.ordinal IS NULL AND i.skip_evaluation_id IS NULL)
                OR (i.pending = 0 AND r.run_id IS NOT NULL AND a.ordinal IS NOT NULL AND i.skip_evaluation_id IS NULL)
                OR (i.pending = 0 AND r.run_id IS NULL AND a.ordinal IS NULL AND i.skip_evaluation_id IS NOT NULL
                    AND s.trigger_key IS NOT NULL)
            )",
        )
    } else {
        (
            "",
            "(a.ordinal IS NULL) != (i.pending = 1 AND r.run_id IS NULL)",
        )
    };
    let bad: bool = tx.query_row(
        &format!(
            "SELECT EXISTS (
        SELECT 1 FROM trigger_request_intent i
        LEFT JOIN daily_schedule_registration s USING (trigger_key)
        LEFT JOIN trigger_logical_run r USING (trigger_key, request_key)
        LEFT JOIN daily_schedule_admission a USING (trigger_key, request_key)
        WHERE (s.trigger_key IS NOT NULL OR substr(CAST(i.request_key AS BLOB), 1, length(?1)) = ?1
               OR substr(i.payload, 1, length(?2)) = ?2 {skip_candidates})
          AND ({intent_shape})
        UNION ALL SELECT 1 FROM trigger_request_intent i
          JOIN daily_schedule_registration s USING (trigger_key)
          WHERE i.pending = 1 AND (i.trigger_key, i.request_key) NOT IN (
              SELECT e.trigger_key, e.request_key FROM trigger_evaluation_request e
              JOIN daily_schedule_registration s USING (trigger_key)
          )
        UNION ALL SELECT 1 FROM invocation i WHERE substr(i.run, 1, length(?3)) = ?3
          AND NOT EXISTS (SELECT 1 FROM trigger_logical_run r WHERE r.run_id = i.run)
    )"
        ),
        params![
            SCHEDULE_TICK_KEY_PREFIX.as_bytes(),
            SCHEDULE_REQUEST_PREFIX,
            flow_model::native_task::TRIGGER_RUN_PREFIX
        ],
        |row| row.get(0),
    )?;
    if bad {
        return Err(CommandError::Format);
    }
    let mut registrations = tx.prepare("SELECT trigger_key, schedule_pin, target_digest, latest_request FROM daily_schedule_registration")?;
    let mut registrations = registrations.query([])?;
    let mut history = tx.prepare("SELECT ordinal, request_key, evaluation_id, evidence FROM daily_schedule_admission WHERE trigger_key = ?1 ORDER BY ordinal")?;
    let mut has_capture = false;
    while let Some(row) = registrations.next()? {
        let trigger: String = row.get(0)?;
        let registration = Registration {
            pin: row.get(1)?,
            digest: row.get(2)?,
            latest: row.get(3)?,
        };
        let cut = read_cut(tx, &registration.digest)?.ok_or(CommandError::Format)?;
        if !valid_key(&trigger)
            || registration.pin.len() != 32
            || super::super::late_report::is_pin(&cut.output_contract)
            || namespace == super::super::local_preview::NAMESPACE
        {
            return Err(CommandError::Format);
        }
        let mut rows = history.query([&trigger])?;
        let mut last = None;
        let mut ordinal = 0i64;
        let mut prior_settled = true;
        let reserved_capture = reserved_capture_cut(&cut);
        let cancelled_capture = supports_skip
            && disposition::validate_history(tx, namespace, &trigger, &registration, &cut)?;
        if reserved_capture {
            // Only explicit, checked pre-admission cancellation can settle a
            // stock registration without a successful capture receipt.
            if private_batch_cut(&cut) || (registration.latest.is_none() && !cancelled_capture) {
                return Err(Rejection::Conflict.into());
            }
            has_capture = true;
        }
        while let Some(row) = rows.next()? {
            ordinal = ordinal.checked_add(1).ok_or(CommandError::Format)?;
            let retained = RetainedAdmission::from_row(row)?;
            if !prior_settled || ordinal != retained.ordinal {
                return Err(CommandError::Format);
            }
            retained.check_retained(tx, namespace, &trigger, &registration)?;
            let key = &retained.key;
            let binding = read_binding(tx, &trigger, key)?.ok_or(CommandError::Format)?;
            let run = trigger_run_id(namespace, &trigger, key).ok_or(CommandError::Format)?;
            if binding.pending || binding.run_id.as_deref() != Some(&run) {
                return Err(CommandError::Format);
            }
            let (root, placement) = catalog_root(&cut, &run)?;
            check_planned(tx, &root, &placement)?;
            if reserved_capture {
                scheduled_capture::validate_settled(
                    tx,
                    namespace,
                    &root,
                    &registration,
                    &retained,
                    &trigger,
                )?;
            } else {
                // A bound once root declares only asset scopes on the
                // ungated route; its guards are validated with once history.
                if !tx.query_row("SELECT (scope_count = 0 OR (once_only = 1 AND gated_dispatch = 0
                        AND NOT EXISTS (SELECT 1 FROM declared_write d
                            WHERE (d.run, d.revision, d.task) = (i.run, i.revision, i.task) AND d.kind <> 'asset')))
                        AND named_only = 0 AND retry_delay_ms IS NULL AND epoch <= 1
                     FROM invocation i WHERE (run, revision, task) = (?1, ?2, ?3)",
                    params![root.id.run, root.id.revision, root.id.task], |r| r.get::<_, bool>(0))? {
                    return Err(CommandError::Format);
                }
                prior_settled = settled(tx, &root)?;
            }
            last = Some(retained.key);
        }
        if last != registration.latest {
            return Err(CommandError::Format);
        }
    }
    if has_capture
        && tx.query_row(
            "SELECT EXISTS (
                 SELECT 1 FROM trigger_request_intent WHERE pending = 1
                 UNION ALL SELECT 1 FROM invocation WHERE state IN ('claimed', 'held', 'cancel_held')
                    AND (?1 IS NULL OR (run, revision, task) <> (?1, ?2, ?3))
                 UNION ALL SELECT 1 FROM write_reservation WHERE released = 0
                    AND (?1 IS NULL OR (run, revision, task) <> (?1, ?2, ?3))
                 UNION ALL
                 SELECT 1 FROM trigger_logical_run r
                 WHERE NOT EXISTS (SELECT 1 FROM invocation i WHERE i.run = r.run_id)
                     OR EXISTS (SELECT 1 FROM invocation i WHERE i.run = r.run_id
                               AND i.state NOT IN ('accepted', 'cancelled')
                               AND NOT (?4 AND (i.run, i.revision, i.task) = (?1, ?2, ?3)))
              )",
            params![exempt.map(|id| &id.run), exempt.map(|id| &id.revision), exempt.map(|id| &id.task), held],
            |row| row.get::<_, bool>(0),
        )?
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(in crate::native_task) fn require_schedule_store(
    tx: &Connection,
    deployment: &super::super::Deployment,
) -> Result<()> {
    #[cfg(target_os = "linux")]
    if deployment.namespace == super::super::local_preview::NAMESPACE
        || super::super::preview_materialization::exists(tx)?
    {
        return Err(Rejection::Conflict.into());
    }
    let _ = deployment;
    if super::super::predecessors::closed_preview_graph(tx)? {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn require_registration(
    tx: &Connection,
    schedule: &DailyCivilSchedule<'_>,
) -> Result<(Registration, CatalogTaskCut)> {
    let registration = read_registration(tx, schedule.trigger())?.ok_or(Rejection::Stale)?;
    registration.require_match(schedule)?;
    let cut = require_schedule_cut(tx, schedule)?;
    Ok((registration, cut))
}

fn require_schedule_cut(
    tx: &Connection,
    schedule: &DailyCivilSchedule<'_>,
) -> Result<CatalogTaskCut> {
    let cut = read_cut(tx, schedule.target_digest())?.ok_or(Rejection::Stale)?;
    if &cut != schedule.target()
        || super::super::late_report::is_pin(&cut.output_contract)
        || (schedule.cadence() != CivilCadence::Daily && !disposition::ordinary_scalar(&cut))
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(cut)
}

fn settled(tx: &Connection, task: &Invocation) -> Result<bool> {
    let id = &task.id;
    let (state, epoch, accepted): (String, i64, bool) = tx.query_row(
        "SELECT i.state, i.epoch, EXISTS (
             SELECT 1 FROM accepted a JOIN attempt t USING (run, revision, task, epoch)
             WHERE (a.run, a.revision, a.task, a.epoch) = (i.run, i.revision, i.task, i.epoch)
                   AND t.state = 'accepted')
         FROM invocation i WHERE (i.run, i.revision, i.task) = (?1, ?2, ?3)",
        params![id.run, id.revision, id.task],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    match (state.as_str(), epoch, accepted) {
        ("cancelled", 0, false) => Ok(true),
        ("accepted", 1, true) => Ok(true),
        // A once root whose exclusion an operator released without a repeat
        // is never automatically repeated; its successor may be admitted.
        #[cfg(target_os = "linux")]
        ("held" | "cancel_held", 1, false)
            if super::super::scheduled_once::released_without_repeat(tx, id)? =>
        {
            Ok(true)
        }
        ("ready", 0, false) | ("claimed" | "held" | "cancel_held", 1, false) => Ok(false),
        _ => Err(CommandError::Format),
    }
}

fn insert_task(tx: &Connection, task: &Invocation, placement: &[u8]) -> Result<()> {
    let id = &task.id;
    tx.execute("INSERT INTO invocation (run, revision, task, definition, inputs, output_contract, retry_safe, placement)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, ?7) ON CONFLICT (run, revision, task) DO NOTHING",
        params![id.run, id.revision, id.task, task.definition, task.inputs, task.output_contract, placement])?;
    Ok(())
}

fn publication_digest(cut: &CatalogTaskCut) -> Result<String> {
    require(!super::super::late_report::is_pin(&cut.output_contract))?;
    cut.digest().ok_or(Rejection::Invalid.into())
}

#[cfg(target_os = "linux")]
pub(super) fn sensor_target_digest(cut: &CatalogTaskCut) -> Result<String> {
    require(disposition::ordinary_scalar(cut))?;
    publication_digest(cut)
}

pub(super) fn publish_cut(tx: &Connection, cut: &CatalogTaskCut, digest: String) -> Result<String> {
    #[cfg(target_os = "linux")]
    if super::super::preview_materialization::closed(tx)? {
        return Err(Rejection::Conflict.into());
    }
    if super::super::predecessors::closed_preview_graph(tx)? {
        return Err(Rejection::Conflict.into());
    }
    tx.execute(
        "INSERT INTO catalog_task_cut VALUES (?1, ?2, ?3, ?4, ?5)
        ON CONFLICT (digest) DO NOTHING",
        params![
            digest,
            cut.task,
            cut.definition,
            cut.inputs,
            cut.output_contract
        ],
    )?;
    if read_cut(tx, &digest)?.as_ref() != Some(cut) {
        return Err(Rejection::Conflict.into());
    }
    Ok(digest)
}

pub(in crate::native_task) fn read_cut(
    tx: &Connection,
    digest: &str,
) -> Result<Option<CatalogTaskCut>> {
    let cut = tx.query_row("SELECT task, definition, inputs, output_contract FROM catalog_task_cut WHERE digest = ?1", [digest], |row| {
        Ok(CatalogTaskCut { task: row.get(0)?, definition: row.get(1)?, inputs: row.get(2)?, output_contract: row.get(3)? })
    }).optional()?;
    if cut
        .as_ref()
        .is_some_and(|cut| cut.digest().as_deref() != Some(digest))
    {
        return Err(CommandError::Format);
    }
    Ok(cut)
}

/// Read an ordinary producer behind a verified schedule occurrence, without
/// interpreting a source capture receipt as a destination confirmation.
pub(in crate::native_task) fn read_daily_task(
    tx: &Connection,
    deployment: &Deployment,
    schedule: &DailyCivilSchedule<'_>,
    evaluation: &TriggerEvaluation,
    key: &str,
) -> Result<Option<flow_model::native_task::InvocationId>> {
    let (registration, cut) = require_registration(tx, schedule)?;
    require(!reserved_capture_cut(&cut))?;
    let request = evaluation
        .requests
        .iter()
        .find(|request| request.key == key)
        .ok_or(CommandError::Format)?;
    let binding = read_binding(tx, schedule.trigger(), key)?.ok_or(CommandError::Format)?;
    if binding.payload != request.payload {
        return Err(Rejection::Conflict.into());
    }
    let Some(run) = binding.run_id else {
        require(binding.pending)?;
        return Ok(None);
    };
    require(
        !binding.pending
            && trigger_run_id(&deployment.namespace, schedule.trigger(), key).as_deref()
                == Some(&run),
    )?;
    read_admission(tx, schedule.trigger(), key)?
        .ok_or(CommandError::Format)?
        .check_replay(&deployment.namespace, &registration, evaluation)?;
    let (task, placement) = catalog_root(&cut, &run)?;
    check_planned(tx, &task, &placement)?;
    Ok(Some(task.id))
}

pub(in crate::native_task) fn check_daily_task_registration(
    tx: &Connection,
    schedule: &DailyCivilSchedule<'_>,
) -> Result<()> {
    let (_, cut) = require_registration(tx, schedule)?;
    require(!reserved_capture_cut(&cut))
}

fn pinned_task(
    tx: &Connection,
    run: &TriggerRun,
    pin: &str,
) -> Result<Option<(Invocation, Vec<u8>)>> {
    let Some(cut) = read_cut(tx, pin)? else {
        return Ok(None);
    };
    if reserved_capture_cut(&cut) {
        return Err(Rejection::Conflict.into());
    }
    Ok(Some(catalog_root(&cut, &run.id)?))
}

pub(super) fn catalog_root(cut: &CatalogTaskCut, run: &str) -> Result<(Invocation, Vec<u8>)> {
    let invocation = cut.invocation(run).ok_or(CommandError::Format)?;
    let placement = TaskPlacement {
        runtime: None,
        task: cut.task.clone(),
        capabilities: Default::default(),
    }
    .encode_for_submit()?;
    Ok((invocation, placement))
}

pub(super) fn check_planned(tx: &Connection, task: &Invocation, placement: &[u8]) -> Result<()> {
    let rows: i64 = tx.query_row(
        "SELECT count(*) FROM (SELECT 1 FROM invocation WHERE run = ?1 LIMIT 2)",
        [&task.id.run],
        |row| row.get(0),
    )?;
    if rows > 1 {
        return Err(Rejection::Conflict.into());
    }
    let stored = read_invocation(tx, &task.id)?.ok_or(Rejection::Stale)?;
    if stored.invocation != *task
        || stored.placement.as_deref() != Some(placement)
        || stored.predecessors != "[]"
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

pub(super) fn require_planned(tx: &Connection, run: &TriggerRun, pin: &str) -> Result<()> {
    let (task, placement) = pinned_task(tx, run, pin)?.ok_or(Rejection::Stale)?;
    check_planned(tx, &task, &placement)
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::test_scratch::Scratch;
    use flow_model::{identity::blob_digest, native_task::TaskCommands};

    #[test]
    fn accepted_request_waits_for_exact_catalog_projection_across_reopen() {
        let scratch = Scratch::new("trigger-cut");
        let path = scratch.path().join("tasks.db");
        let mut writer = SqliteTaskStore::initialize(&path, "deployment").unwrap();
        let cut = CatalogTaskCut {
            task: "orders".into(),
            definition: blob_digest(b"definition-v1"),
            inputs: blob_digest(b"inputs"),
            output_contract: blob_digest(b"output"),
        };
        let request = TriggerRequest::for_catalog_task("orders-request", &cut).unwrap();
        let accepted = TriggerEvaluation {
            trigger: "sensor".into(),
            id: "e1".into(),
            expected_revision: 0,
            next_cursor: b"cursor".to_vec(),
            requests: vec![request.clone()],
        };
        assert!(matches!(
            writer.project_accepted_trigger_catalog_cut("sensor", "e1", &request.key, &cut),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
        writer.accept_trigger_evaluation(&accepted).unwrap();
        let mut dispatcher = SqliteTaskStore::open(&path).unwrap();
        let run = dispatcher
            .create_or_get_trigger_run("sensor", &request)
            .unwrap();
        assert_eq!(dispatcher.plan_catalog_trigger_task(&run).unwrap(), None);
        drop(dispatcher);
        drop(writer);

        let mut writer = SqliteTaskStore::open(&path).unwrap();
        let newer = TriggerEvaluation {
            id: "e2".into(),
            expected_revision: 1,
            next_cursor: b"newer".to_vec(),
            requests: vec![],
            ..accepted.clone()
        };
        let head = writer.accept_trigger_evaluation(&newer).unwrap();
        let mut different = cut.clone();
        different.definition = blob_digest(b"definition-v2");
        assert!(matches!(
            writer.project_accepted_trigger_catalog_cut("sensor", "e1", &request.key, &different),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        assert!(
            read_cut(&writer.conn, &different.digest().unwrap())
                .unwrap()
                .is_none()
        );
        // A newer same-task catalog fact can exist independently, but cannot
        // discharge the original request. Nor can the newer evaluator head
        // authorize catch-up of a request it did not contain.
        writer.publish_catalog_task_cut(&different).unwrap();
        assert!(matches!(
            writer.project_accepted_trigger_catalog_cut("sensor", "e2", &request.key, &cut),
            Err(CommandError::Rejected(Rejection::Stale))
        ));

        let mut dispatcher = SqliteTaskStore::open(&path).unwrap();
        assert_eq!(
            dispatcher
                .lookup_trigger_evaluation("sensor", "e1")
                .unwrap(),
            Some(accepted)
        );
        let pending = dispatcher.pending_trigger_requests(8).unwrap();
        let [intent] = pending.as_slice() else {
            panic!("expected exactly one waiting intent, got {pending:?}");
        };
        assert_eq!((&intent.trigger[..], &intent.request), ("sensor", &request));
        let recovered = dispatcher
            .lookup_trigger_run(&intent.trigger, &intent.request.key)
            .unwrap()
            .unwrap();
        assert_eq!(recovered, run);
        assert_eq!(dispatcher.plan_catalog_trigger_task(&run).unwrap(), None);
        assert!(matches!(
            dispatcher.acknowledge_trigger_request(&run),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
        assert_eq!(dispatcher.ready(None, 1).unwrap().scanned, 0);
        assert_eq!(dispatcher.pending_trigger_requests(8).unwrap(), pending);
        let worker = dispatcher.register_worker("worker").unwrap();
        assert!(
            dispatcher
                .claim(&different.invocation(&run.id).unwrap().id, &worker, 60_000)
                .unwrap()
                .is_none()
        );
        let mut ordinary = cut.invocation("unrelated").unwrap();
        ordinary.id.task = "plain".into();
        writer.submit(&ordinary).unwrap();
        assert!(
            dispatcher
                .claim(&ordinary.id, &worker, 60_000)
                .unwrap()
                .is_some()
        );

        let exact = cut.invocation(&run.id).unwrap();
        assert!(matches!(
            dispatcher.submit(&exact),
            Err(CommandError::Rejected(Rejection::Invalid))
        ));
        let mut forged = run.clone();
        forged.request = TriggerRequest::for_catalog_task(&request.key, &different).unwrap();
        assert!(matches!(
            dispatcher.plan_catalog_trigger_task(&forged),
            Err(CommandError::Rejected(Rejection::Conflict))
        ));
        for _ in 0..2 {
            assert_eq!(
                writer
                    .project_accepted_trigger_catalog_cut("sensor", "e1", &request.key, &cut)
                    .unwrap(),
                exact.id.revision
            );
        }
        assert_eq!(dispatcher.trigger_cursor("sensor").unwrap(), head);
        assert_eq!(dispatcher.ready(None, 1).unwrap().scanned, 0);
        assert_eq!(dispatcher.pending_trigger_requests(8).unwrap(), pending);
        assert!(matches!(
            dispatcher.acknowledge_trigger_request(&recovered),
            Err(CommandError::Rejected(Rejection::Stale))
        ));
        assert_eq!(
            dispatcher
                .plan_catalog_trigger_task(&recovered)
                .unwrap()
                .as_ref(),
            Some(&exact)
        );
        assert_eq!(
            dispatcher.plan_catalog_trigger_task(&run).unwrap().as_ref(),
            Some(&exact)
        );
        assert_eq!(
            dispatcher.ready(None, 1).unwrap().ready,
            std::slice::from_ref(&exact.id)
        );
        assert_eq!(
            dispatcher
                .claim(&exact.id, &worker, 60_000)
                .unwrap()
                .unwrap()
                .invocation,
            exact
        );
        dispatcher.acknowledge_trigger_request(&run).unwrap();
        drop(dispatcher);
        let mut fresh = SqliteTaskStore::open(&path).unwrap();
        assert!(fresh.pending_trigger_requests(1).unwrap().is_empty());
        assert_eq!(fresh.plan_catalog_trigger_task(&run).unwrap(), Some(exact));
        assert!(
            fresh.ready(None, 1).unwrap().scanned == 0,
            "plan replay cannot requeue a claim"
        );
    }

    /// R32-P12 under concurrency: dispatchers on separate connections plan
    /// the original run while a trusted catalog writer catches the lagging
    /// projection up from the accepted evaluation. A newer same-task fact is
    /// already published. Each planner observes only a wait or the exact
    /// accepted cut, and the run has one root.
    #[test]
    fn lagging_projection_catch_up_races_planners_of_the_original_run() {
        use std::sync::Barrier;
        let scratch = Scratch::new("trigger-cut-race");
        let path = scratch.path().join("tasks.db");
        let mut writer = SqliteTaskStore::initialize(&path, "deployment").unwrap();
        let cut = CatalogTaskCut {
            task: "orders".into(),
            definition: blob_digest(b"definition-v1"),
            inputs: blob_digest(b"inputs"),
            output_contract: blob_digest(b"output"),
        };
        let newer = CatalogTaskCut {
            definition: blob_digest(b"definition-v2"),
            ..cut.clone()
        };
        let request = TriggerRequest::for_catalog_task("orders-request", &cut).unwrap();
        writer
            .accept_trigger_evaluation(&TriggerEvaluation {
                trigger: "sensor".into(),
                id: "e1".into(),
                expected_revision: 0,
                next_cursor: b"cursor".to_vec(),
                requests: vec![request.clone()],
            })
            .unwrap();
        writer.publish_catalog_task_cut(&newer).unwrap();
        let run = writer
            .create_or_get_trigger_run("sensor", &request)
            .unwrap();
        assert_eq!(writer.plan_catalog_trigger_task(&run).unwrap(), None);
        let exact = cut.invocation(&run.id).unwrap();

        const PLANNERS: usize = 2;
        let barrier = Barrier::new(PLANNERS + 1);
        let observed = std::thread::scope(|scope| {
            let planners: Vec<_> = (0..PLANNERS)
                .map(|_| {
                    let (path, barrier, run) = (&path, &barrier, &run);
                    scope.spawn(move || {
                        let mut dispatcher = SqliteTaskStore::open(path).unwrap();
                        barrier.wait();
                        // Poll as a dispatcher would; pause between write
                        // transactions so SQLite's busy handler admits the writer.
                        let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
                        let mut seen = Vec::new();
                        while std::time::Instant::now() < until {
                            let planned = dispatcher.plan_catalog_trigger_task(run).unwrap();
                            let done = planned.is_some();
                            seen.push(planned);
                            if done {
                                break;
                            }
                            std::thread::sleep(std::time::Duration::from_millis(1));
                        }
                        seen
                    })
                })
                .collect();
            let mut projector = SqliteTaskStore::open(&path).unwrap();
            barrier.wait();
            std::thread::sleep(std::time::Duration::from_millis(20));
            assert_eq!(
                projector
                    .project_accepted_trigger_catalog_cut("sensor", "e1", &request.key, &cut)
                    .unwrap(),
                exact.id.revision
            );
            planners
                .into_iter()
                .map(|planner| planner.join().unwrap())
                .collect::<Vec<_>>()
        });
        let mut observed_waits = 0;
        for seen in &observed {
            let (last, waits) = seen.split_last().unwrap();
            assert_eq!(
                last.as_ref(),
                Some(&exact),
                "planner never saw the catch-up"
            );
            assert!(waits.iter().all(Option::is_none), "{waits:?}");
            observed_waits += waits.len();
        }
        // The planners started before the 20 ms projection delay.
        assert!(observed_waits > 0);
        let roots: i64 = writer
            .conn
            .query_row(
                "SELECT count(*) FROM invocation WHERE run = ?1",
                [&run.id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(roots, 1);
        assert_eq!(
            writer.ready(None, 4).unwrap().ready,
            std::slice::from_ref(&exact.id)
        );
        writer.acknowledge_trigger_request(&run).unwrap();
        assert!(writer.pending_trigger_requests(4).unwrap().is_empty());
        assert_eq!(writer.plan_catalog_trigger_task(&run).unwrap(), Some(exact));
    }
}
