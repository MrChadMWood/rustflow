//! Source-side proof for selecting one stock named consumer.

use super::super::{
    local_named_input::ResolvedInput,
    local_preview::{NAMESPACE, TaskState},
    *,
};
use crate::native_artifacts::LocalArtifacts;
use flow_model::{
    artifact_ref::ArtifactRef,
    ordinary_object::{CodecId, ObjectCodec, ObjectFailure},
    result_bundle::{NamedReturnBundle, NamedReturnContract},
};
use std::{io, time::Instant};

/// Exact parent evidence for one settled stock SQLite named consumer.
/// This read result is neither a linked manifest nor claim authority.
#[doc(hidden)]
pub struct StockNamedRerunSource {
    failed_consumer: Receipt,
    input: LocalNamedInput,
    contract: NamedReturnContract,
    bundle: NamedReturnBundle,
    resolved: ResolvedInput,
}

impl StockNamedRerunSource {
    pub fn failed_consumer(&self) -> &Receipt {
        &self.failed_consumer
    }

    pub fn input(&self) -> &LocalNamedInput {
        &self.input
    }

    /// Keep the complete bundle with the original receipt: the selected
    /// artifact alone cannot reproduce the producer's accepted outcome digest.
    pub fn producer_evidence(&self) -> (&Receipt, &NamedReturnContract, &NamedReturnBundle) {
        (&self.resolved.receipt, &self.contract, &self.bundle)
    }

    pub fn selected_slot(&self) -> (&ObjectCodec, &ArtifactRef) {
        (&self.resolved.codec, &self.resolved.reference)
    }

    /// Verify just the original selected bytes after repair. The other slots
    /// are authenticated metadata, not byte prerequisites of this consumer.
    pub fn verify_selected_bytes(&self, cas: &LocalArtifacts, deadline: Instant) -> Result<()> {
        let (codec, reference) = self.selected_slot();
        cas.copy_verified(reference, io::sink(), codec.max_bytes, deadline)
            .map_err(CommandError::Artifact)
    }
}

impl SqliteTaskStore {
    /// Read the original active deployment in one read-only transaction.
    /// The caller supplies the exact authored producer contract and fanout
    /// pins. Only the trusted stock JSON-input path's accepted `InputRead`
    /// outcome is eligible; it is classified before loading the task body.
    /// Repaired bytes must separately pass `verify_selected_bytes`.
    #[doc(hidden)]
    pub fn prepare_stock_named_rerun_source(
        &self,
        producer: &Invocation,
        contract: &NamedReturnContract,
        dependencies: &[(&Invocation, &LocalNamedInput)],
        selected: &str,
    ) -> Result<StockNamedRerunSource> {
        require(
            self.deployment.namespace == NAMESPACE
                && self.conn.is_readonly(rusqlite::MAIN_DB)?
                && dependencies.len() == 2
                && NamedReturnContract::is_builtin_pair(contract.slots())
                && contract
                    .slots()
                    .values()
                    .all(|codec| codec.id == CodecId::Json),
        )?;
        let &(consumer, input) = dependencies
            .iter()
            .find(|(invocation, _)| invocation.id.task == selected)
            .ok_or(Rejection::Invalid)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        require(preview_retry::unconfigured_route(&tx)?)?;
        let mut snapshot =
            Self::verify_named_dependencies_at(&tx, producer, contract, dependencies, true)?;
        let root_index = snapshot
            .iter()
            .position(|row| row.name == producer.id.task)
            .ok_or(CommandError::Format)?;
        let TaskState::StockNamedSucceeded { bundle, .. } = snapshot.swap_remove(root_index).state
        else {
            return Err(Rejection::Conflict.into());
        };
        for row in snapshot {
            let eligible = if row.name == selected {
                matches!(
                    row.state,
                    TaskState::ObjectFailed {
                        stage: ObjectFailure::InputRead,
                        ..
                    }
                )
            } else {
                matches!(row.state, TaskState::Succeeded { bundle, .. } if bundle.is_inline_ordinary())
            };
            require(eligible)?;
        }
        preview_recovery::validate_settled_stock_named_metadata(&tx, &self.deployment)?;

        let (failed_consumer, resolved) = input
            .read_accepted_input(&tx, &consumer.id)?
            .ok_or(CommandError::Format)?;
        require(
            failed_consumer.completion.status == OutcomeStatus::Failed
                && failed_consumer.completion.outcome == ObjectFailure::InputRead.digest()
                && resolved.receipt.completion.outcome == bundle.outcome_digest(),
        )?;
        tx.commit()?;
        Ok(StockNamedRerunSource {
            failed_consumer,
            input: input.clone(),
            contract: contract.clone(),
            bundle,
            resolved,
        })
    }
}

#[cfg(test)]
mod tests;
