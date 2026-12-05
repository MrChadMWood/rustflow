//! Typed declaration for one sealed local batch on the original root.

use super::*;
use crate::native_task::{Deployment, checkpoint, coverage, materialization, write_scope};
#[cfg(feature = "operator-scheduled-batch")]
use crate::schedule_wake::BatchOperands;
use flow_model::{
    native_task::{Checkpoint, EmptyCapture, valid_digest},
    protected_admission::WriteSet,
    result_bundle::{MaterializedOutputContract, ResultBundle},
};

pub(super) const MAX_BYTES: u64 = 4096;

#[cfg(feature = "operator-scheduled-batch")]
impl BatchOperands<'_> {
    fn bind<'a>(&'a self, deployment: &'a Deployment) -> Binding<'a> {
        Binding {
            deployment,
            predecessor: self.predecessor,
            capture: self.capture,
            outputs: self.outputs,
            bundle: self.bundle,
        }
    }
}

#[cfg(feature = "operator-scheduled-batch")]
impl SqliteTaskStore {
    pub(crate) fn admit_retained_scheduled_batch(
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

    pub(crate) fn lookup_retained_scheduled_batch(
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
    fn input_pin(&self, run: &str, task: &str) -> Result<String> {
        let bytes = serde_json::to_vec(&(
            "rustflow/private-scheduled-batch-inputs/v1",
            &self.deployment.namespace,
            &self.deployment.incarnation,
            run,
            task,
            self.predecessor.revision,
            &self.predecessor.cursor,
            self.outcome()?,
        ))
        .map_err(|_| Rejection::Invalid)?;
        Ok(blob_digest(&bytes))
    }

    pub(super) fn check(
        &self,
        deployment: &Deployment,
        task: &Invocation,
    ) -> Result<Declaration<'_>> {
        if self.deployment != deployment
            || self.capture.expected_revision != self.predecessor.revision
            || match &self.predecessor.cursor {
                None => self.predecessor.revision != 0,
                Some(cursor) => self.predecessor.revision <= 0 || !valid_digest(cursor),
            }
            || self.bundle.workspace() != deployment.namespace
            || self.outputs.is_sliced()
            || !self.outputs.matches(self.bundle)
            || task.output_contract != self.outputs.digest()
            || task.inputs != self.input_pin(&task.id.run, &task.id.task)?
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
        let head = tx
            .query_row(
                "SELECT revision, cursor FROM source_capture WHERE source = ?1 ORDER BY revision DESC LIMIT 1",
                [&self.binding.capture.source],
                |row| Ok(Checkpoint { revision: row.get(0)?, cursor: Some(row.get(1)?) }),
            )
            .optional()?
            .unwrap_or_default();
        if &head != self.binding.predecessor {
            return Err(Rejection::Stale.into());
        }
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
        let exact_shape = tx.query_row(
            "SELECT scope_count = ?4 AND epoch <= 1 AND retry_delay_ms IS NULL
                AND named_only = 0 AND protected_binding IS NULL AND consumption_contract IS NULL
                AND once_only = 0 AND gated_dispatch = 0 AND origin_required = 0
             FROM invocation WHERE (run, revision, task) = (?1, ?2, ?3)",
            params![
                id.run,
                id.revision,
                id.task,
                self.writes.scopes().len() as i64
            ],
            |row| row.get::<_, bool>(0),
        )?;
        if !exact_shape
            || coverage::read_contract(tx, id)?.as_deref() != Some(self.output_pin.as_str())
            || checkpoint::read_contract(tx, id)?.as_deref() != Some(self.capture_pin.as_str())
            || !write_scope::matches_declaration(tx, id, Some(&self.writes))?
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
