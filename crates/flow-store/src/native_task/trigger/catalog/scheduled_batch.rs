//! Typed declaration for one sealed local batch on the original root.

use super::scheduled_capture;
use super::*;
use crate::native_task::{Deployment, checkpoint, coverage, materialization, write_scope};
use crate::schedule_wake::BatchOperands;
use flow_model::{
    native_task::{Checkpoint, EmptyCapture},
    protected_admission::WriteSet,
    result_bundle::{MaterializedOutputContract, ResultBundle},
};

pub(super) const MAX_BYTES: u64 = 4096;

impl BatchOperands<'_> {
    /// Build the cut for the stock orders batch reader and one exact occurrence.
    pub fn cut(
        &self,
        deployment: &Deployment,
        trigger: &str,
        request_key: &str,
        task: &str,
    ) -> Result<CatalogTaskCut> {
        let run = trigger_run_id(&deployment.namespace, trigger, request_key)
            .ok_or(Rejection::Invalid)?;
        let cut = CatalogTaskCut {
            task: task.into(),
            definition: checkpoint::scheduled_batch_definition().into(),
            inputs: self.bind(deployment).pin_for(
                &run,
                task,
                checkpoint::scheduled_batch_definition(),
            )?,
            output_contract: self.outputs.digest(),
        };
        let root = cut.invocation(&run).ok_or(Rejection::Invalid)?;
        self.bind(deployment).check(deployment, &root)?;
        Ok(cut)
    }

    pub(super) fn bind<'a>(&'a self, deployment: &'a Deployment) -> Binding<'a> {
        Binding {
            deployment,
            predecessor: self.predecessor,
            capture: self.capture,
            outputs: self.outputs,
            bundle: self.bundle,
        }
    }
}

impl SqliteTaskStore {
    pub fn cancel_scheduled_batch_capture(
        &mut self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        batch: &BatchOperands<'_>,
        reason: &str,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<()> {
        self.cancel_pending_capture(
            schedule,
            occurrence,
            OccurrenceRoot::Batch {
                binding: &batch.bind(deployment),
                allow_replay: false,
            },
            reason,
            charge,
        )
    }

    pub fn provision_daily_batch_capture_schedule(
        &mut self,
        schedule: &DailyCivilSchedule<'_>,
        request_key: &str,
        batch: &BatchOperands<'_>,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<()> {
        let expected = batch.cut(
            &self.deployment,
            schedule.trigger(),
            request_key,
            &schedule.target().task,
        )?;
        self.provision_capture_schedule(schedule, request_key, &expected, charge)
    }

    /// Admit only the original stock batch. A retained admission is never
    /// permission to start another attempt.
    pub fn admit_scheduled_batch_capture(
        &mut self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        batch: &BatchOperands<'_>,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<ScheduleAdmission> {
        require(checkpoint::scheduled_batch_definition() == schedule.target().definition)?;
        if schedule
            .occurrence_request(&occurrence.request.key, charge)
            .map_err(CommandError::Schedule)?
            != occurrence.request
        {
            return Err(Rejection::Conflict.into());
        }
        self.admit_batch_occurrence(deployment, schedule, occurrence, batch, charge)
    }

    /// Resolve the original stock declaration without reading source or
    /// artifact bytes and without granting a launch.
    pub fn lookup_scheduled_batch_capture_admission(
        &self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        batch: &BatchOperands<'_>,
    ) -> Result<Option<flow_model::native_task::InvocationId>> {
        require(checkpoint::scheduled_batch_definition() == schedule.target().definition)?;
        self.lookup_batch_occurrence(deployment, schedule, occurrence, batch)
    }

    #[cfg(feature = "operator-scheduled-batch")]
    pub(crate) fn admit_retained_scheduled_batch(
        &mut self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        batch: &BatchOperands<'_>,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<ScheduleAdmission> {
        require(private_batch_cut(schedule.target()))?;
        self.admit_batch_occurrence(deployment, schedule, occurrence, batch, charge)
    }

    fn admit_batch_occurrence(
        &mut self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        batch: &BatchOperands<'_>,
        charge: &mut impl FnMut(usize) -> std::result::Result<(), flow_model::Error>,
    ) -> Result<ScheduleAdmission> {
        self.admit_occurrence(
            schedule,
            &occurrence.evaluation_id,
            &occurrence.request.key,
            OccurrenceRoot::Batch {
                binding: &batch.bind(deployment),
                allow_replay: false,
            },
            charge,
        )
    }

    #[cfg(feature = "operator-scheduled-batch")]
    pub(crate) fn lookup_retained_scheduled_batch(
        &self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        batch: &BatchOperands<'_>,
    ) -> Result<Option<flow_model::native_task::InvocationId>> {
        require(private_batch_cut(schedule.target()))?;
        self.lookup_batch_occurrence(deployment, schedule, occurrence, batch)
    }

    fn lookup_batch_occurrence(
        &self,
        deployment: &Deployment,
        schedule: &DailyCivilSchedule<'_>,
        occurrence: &PendingScheduleOccurrence,
        batch: &BatchOperands<'_>,
    ) -> Result<Option<flow_model::native_task::InvocationId>> {
        self.lookup_occurrence_admission(
            schedule,
            occurrence,
            OccurrenceRoot::Batch {
                binding: &batch.bind(deployment),
                allow_replay: false,
            },
        )
    }
}

#[derive(Clone, Copy)]
pub(super) struct Binding<'a> {
    pub deployment: &'a Deployment,
    pub predecessor: &'a Checkpoint,
    pub capture: &'a EmptyCapture,
    pub outputs: &'a MaterializedOutputContract,
    pub bundle: &'a ResultBundle,
}

impl Binding<'_> {
    fn outcome(&self) -> Result<String> {
        self.capture
            .batch_outcome_digest(&self.bundle.outcome_digest())
            .ok_or(Rejection::Invalid.into())
    }

    // The sealed window commits to source bytes; the batch outcome commits to
    // that window, source/revision, schema, cursor and exact local CAS proposal.
    #[cfg(test)]
    fn input_pin(&self, run: &str, task: &str) -> Result<String> {
        self.pin_for(run, task, "")
    }

    pub(super) fn pin_for(&self, run: &str, task: &str, definition: &str) -> Result<String> {
        scheduled_capture::input_pin(
            if definition == checkpoint::scheduled_batch_definition() {
                scheduled_capture::BATCH_INPUTS
            } else if definition == super::scheduled_sealed_json::definition() {
                super::scheduled_sealed_json::BATCH_INPUTS
            } else {
                "rustflow/private-scheduled-batch-inputs/v1"
            },
            self.deployment,
            run,
            task,
            self.predecessor,
            &self.outcome()?,
        )
    }

    pub(super) fn check(
        &self,
        deployment: &Deployment,
        task: &Invocation,
    ) -> Result<Declaration<'_>> {
        if self.deployment != deployment
            || !scheduled_capture::matches_predecessor(self.capture, self.predecessor)
            || self.bundle.workspace() != deployment.namespace
            || self.outputs.is_sliced()
            || !self.outputs.matches(self.bundle)
            || task.output_contract != self.outputs.digest()
            || task.inputs != self.pin_for(&task.id.run, &task.id.task, &task.definition)?
        {
            return Err(Rejection::Conflict.into());
        }
        let writes = self
            .outputs
            .writes(&deployment.namespace)
            .map_err(|_| Rejection::Invalid)?;
        let mut artifacts = self.bundle.artifacts();
        require(
            writes.scopes().len() == 1
                && materialization::local_outputs(self.bundle).is_some_and(|o| o.len() == 1)
                && artifacts
                    .next()
                    .is_some_and(|object| (1..=MAX_BYTES).contains(&object.byte_count()))
                && artifacts.next().is_none(),
        )?;
        Ok(Declaration {
            binding: *self,
            writes,
            output_pin: self.outputs.canonical_json(),
            capture_pin: self.capture.contract_digest().ok_or(Rejection::Invalid)?,
        })
    }
}

pub(super) struct Declaration<'a> {
    binding: Binding<'a>,
    writes: WriteSet,
    output_pin: String,
    capture_pin: String,
}

impl Declaration<'_> {
    pub(super) fn insert(
        &self,
        tx: &Connection,
        task: &Invocation,
        placement: &[u8],
    ) -> Result<()> {
        scheduled_capture::check_predecessor(tx, self.binding.capture, self.binding.predecessor)?;
        let id = &task.id;
        // Only the schedule-specific writer may insert this reserved run.
        // Do not upsert: the replay branch checks the original declaration.
        tx.execute(
            "INSERT INTO invocation
             (run, revision, task, definition, inputs, output_contract, retry_safe, placement,
              scope_count, required_outputs, capture_contract)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 0, ?7, ?8, ?9, ?10)",
            params![
                id.run,
                id.revision,
                id.task,
                task.definition,
                task.inputs,
                task.output_contract,
                placement,
                self.writes.scopes().len() as i64,
                self.output_pin,
                self.capture_pin,
            ],
        )?;
        write_scope::declare(tx, id, &self.writes)?;
        self.check_retained(tx, task)
    }

    pub(super) fn check_retained(&self, tx: &Connection, task: &Invocation) -> Result<()> {
        let id = &task.id;
        scheduled_capture::check_root_shape(tx, task, self.writes.scopes().len() as i64)?;
        if coverage::read_contract(tx, id)?.as_deref() != Some(self.output_pin.as_str())
            || checkpoint::read_contract(tx, id)?.as_deref() != Some(self.capture_pin.as_str())
            || !write_scope::matches_declaration(tx, id, Some(&self.writes))?
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
}

#[cfg(test)]
pub(super) mod tests;
