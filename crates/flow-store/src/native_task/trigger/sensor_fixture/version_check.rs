//! Private admission evidence for the selected capture, never a worker grant.

use super::*;
use crate::native_task::{InvocationId, lookup, materialization::version_check_gate};
use flow_model::{native_selection::CaptureSelection, result_bundle::CheckSlot};

pub(in crate::native_task::trigger) struct ExactPass<'a> {
    slot: &'a CheckSlot,
    evaluation_commit: &'a str,
}

impl<'a> ExactPass<'a> {
    pub(in crate::native_task::trigger) fn verify(
        tx: &Connection,
        deployment: &Deployment,
        selection: &CaptureSelection,
        slot: &'a CheckSlot,
        evaluation_commit: &'a str,
    ) -> Result<Self> {
        require(
            version_check_gate::valid_slot(slot)
                && flow_model::native_task::valid_key(evaluation_commit),
        )?;
        let [selected] = selection.batches() else {
            return Err(Rejection::Conflict.into());
        };
        let [materialization] = selected.batch.materializations.as_slice() else {
            return Err(Rejection::Conflict.into());
        };
        if slot.subject_commit != selected.batch.commit
            || slot.subject != materialization.check_subject()
        {
            return Err(Rejection::Conflict.into());
        }
        let receipt =
            lookup(tx, &deployment.namespace, evaluation_commit)?.ok_or(Rejection::Conflict)?;
        if !version_check_gate::passes(tx, &deployment.namespace, slot, &receipt)? {
            return Err(Rejection::Conflict.into());
        }
        Ok(Self {
            slot,
            evaluation_commit,
        })
    }

    pub(super) fn retain(&self, tx: &Connection, root: &InvocationId, fresh: bool) -> Result<()> {
        let pins = params![
            root.run,
            root.revision,
            root.task,
            self.slot.contract,
            self.slot.subject_commit,
            self.slot.subject.materialization_id,
            self.slot.subject.result_id,
            self.evaluation_commit,
        ];
        if fresh {
            tx.execute(
                "INSERT INTO sensor_root_check
                 (run, revision, task, contract, subject_commit, materialization, result_id, evaluation_commit)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                pins,
            )?;
        } else {
            let matches: bool = tx
                .query_row(
                    "SELECT (contract, subject_commit, materialization, result_id, evaluation_commit)
                         = (?4, ?5, ?6, ?7, ?8)
                     FROM sensor_root_check WHERE (run, revision, task) = (?1, ?2, ?3)",
                    pins,
                    |row| row.get(0),
                )
                .optional()?
                .ok_or(CommandError::Format)?;
            if !matches {
                return Err(Rejection::Conflict.into());
            }
        }
        Ok(())
    }
}
