//! Source-side proof for selecting one stock named consumer.

use super::super::{
    local_named_input::ResolvedInput,
    local_preview::{NAMESPACE, TaskState},
    *,
};
use super::{PreviewLinkedInputs, PreviewRerun, PreviewRerunTask, PreviewRetained};
use crate::native_artifacts::LocalArtifacts;
use crate::native_task::local_preview::{NamedRerunBackend, PreviewLinkedNamedInput};
use flow_model::{
    artifact_ref::ArtifactRef,
    ordinary_object::{CodecId, ObjectCodec, ObjectFailure, ObjectPlan},
    result_bundle::{NamedReturnBundle, NamedReturnContract},
};
use std::{collections::BTreeMap, io, time::Instant};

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
    /// Construct a linked scalar target with one retained managed object
    /// argument. Its decoder projection is validated against the full proof.
    pub fn into_link(self) -> Result<PreviewRerun> {
        PreviewRerun::from_stock_named(
            NamedRerunBackend::Sqlite,
            self.failed_consumer.completion,
            self.resolved.receipt.completion,
            &self.input,
            &self.contract,
            &self.bundle,
        )
    }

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

impl PreviewRerun {
    /// Build a linked scalar target from stock evidence checked in one exact
    /// source snapshot. The caller verifies the original graph, selected
    /// failure and sibling success before using this metadata-only builder.
    #[doc(hidden)]
    pub fn from_stock_named(
        backend: NamedRerunBackend,
        failed: Completion,
        producer: Completion,
        input: &LocalNamedInput,
        contract: &NamedReturnContract,
        bundle: &NamedReturnBundle,
    ) -> Result<Self> {
        let task = failed.fence.invocation.task.clone();
        let upstream = producer.fence.invocation.task.clone();
        let parameter = input.parameter().to_owned();
        let slot = input.slot();
        let codec = contract.slots().get(slot).ok_or(Rejection::Invalid)?;
        let reference = bundle
            .proposal()
            .slots()
            .get(slot)
            .ok_or(Rejection::Invalid)?;
        let link = Self {
            parent: producer.fence.deployment.clone(),
            parent_revision: producer.fence.invocation.revision.clone(),
            tasks: vec![PreviewRerunTask {
                name: task.clone(),
                source_inputs: input.digest(),
                predecessors: vec![],
                retry: None,
                retained: BTreeMap::from([(
                    upstream.clone(),
                    PreviewRetained {
                        commit: producer.commit.clone(),
                        outcome: producer.outcome.clone(),
                        value: reference.to_value(),
                    },
                )]),
            }],
            repair: None,
            artifacts: false,
            recomputed: BTreeMap::new(),
            asset_selection: None,
            objects: Some(ObjectPlan {
                outputs: BTreeMap::from([(upstream.clone(), codec.clone())]),
            }),
            supplied_inputs: Some(PreviewLinkedInputs {
                owned_capture: None,
                bindings: BTreeMap::from([(
                    task,
                    BTreeMap::from([(parameter.clone(), upstream.clone())]),
                )]),
                parent_receipts: BTreeMap::from([(upstream, producer)]),
            }),
            named_input: Some(PreviewLinkedNamedInput {
                backend,
                failed_consumer: failed,
                parameter,
                slot: slot.to_owned(),
                contract: contract.canonical_bytes().to_vec(),
                bundle: bundle.canonical_bytes().to_vec(),
            }),
        };
        link.validate()?;
        Ok(link)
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
