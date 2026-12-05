//! Nondefault trusted caller boundary. No new caller-file format or selector.

use super::*;
use crate::native_task::{CommandError, SqliteTaskStore};
use flow_model::{
    native_task::{Checkpoint, EmptyCapture},
    result_bundle::{MaterializedOutputContract, ResultBundle},
};

/// Exact typed operands supplied by the private scheduled-batch owner.
/// Not a grant: retained selection, registration and declaration must match.
pub struct BatchOperands<'a> {
    pub predecessor: &'a Checkpoint,
    pub capture: &'a EmptyCapture,
    pub outputs: &'a MaterializedOutputContract,
    pub bundle: &'a ResultBundle,
}

/// An exact occurrence recovered from both owner-private slots and joined to
/// its retained evaluation. This is identity evidence, not authority to pass
/// arbitrary typed operands or create a registration.
pub struct RetainedBatchOccurrence(OccurrenceCommand);

impl CallerCommandFiles {
    /// Called under the owner's handoff lock. Do not rediscover pending work
    /// or manufacture a selection from the evaluation on a missing slot.
    pub fn retained_batch_occurrence(
        &self,
        store: &SqliteTaskStore,
        schedule: &DailyCivilSchedule<'_>,
        expected_evaluation: &str,
        expected_observed_utc: i64,
        expected_request: &str,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<RetainedBatchOccurrence, WakeError<CommandError>> {
        let deployment = store.wake_deployment();
        let refuse = WakeError::Input(Error("DAILY_BATCH_HANDOFF_MISMATCH"));
        let Some(evaluation) = self.resolve_acceptance(deployment, schedule, store, charge)? else {
            return Err(refuse);
        };
        let Some(command) = self
            .read_occurrence(deployment, schedule, charge)
            .map_err(WakeError::Retention)?
        else {
            return Err(refuse);
        };
        if evaluation.id != expected_evaluation
            || evaluation.observed_utc != expected_observed_utc
            || command.occurrence.evaluation_id != evaluation.id
            || command.occurrence.request.key != expected_request
        {
            return Err(refuse);
        }
        Ok(RetainedBatchOccurrence(command))
    }
}

impl RetainedBatchOccurrence {
    /// Read only. A miss does not grant execution on its own.
    pub fn resolve(
        &self,
        store: &SqliteTaskStore,
        schedule: &DailyCivilSchedule<'_>,
        batch: &BatchOperands<'_>,
    ) -> Result<Option<InvocationId>, WakeError<CommandError>> {
        self.0.binding.check(store, schedule)?;
        store
            .lookup_retained_scheduled_batch(
                &self.0.binding.deployment,
                schedule,
                &self.0.occurrence,
                batch,
            )
            .map_err(WakeError::Lookup)
    }

    /// Trusted native provisioner only. Re-checks the exact selection in the
    /// existing atomic admission transaction. Only a fresh admission is
    /// positive; look up an ambiguous reply. This cannot retrofit a raw root.
    pub fn admit(
        &self,
        store: &mut SqliteTaskStore,
        schedule: &DailyCivilSchedule<'_>,
        batch: &BatchOperands<'_>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<ScheduleAdmission, WakeError<CommandError>> {
        self.0.binding.check(store, schedule)?;
        store
            .admit_retained_scheduled_batch(
                &self.0.binding.deployment,
                schedule,
                &self.0.occurrence,
                batch,
                charge,
            )
            .map_err(WakeError::Admission)
    }
}
