//! Exact parent evidence for an ordinary consumer of one stock capture.

use super::*;
use flow_model::{
    native_task::STOCK_ORDERS_SNAPSHOT_LIMIT,
    result_bundle::{MaterializedOutputContract, ResultBundle, stock_capture_landing_slot},
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrdinaryCaptureInput {
    invocation: Invocation,
    receipt: Receipt,
    capture: EmptyCapture,
    materialization: String,
    bundle: Vec<u8>,
}

impl OrdinaryCaptureInput {
    pub fn receipt(&self) -> &Receipt {
        &self.receipt
    }

    pub fn capture(&self) -> &EmptyCapture {
        &self.capture
    }

    /// Verify the retained link again without the producer, source file or CAS.
    /// Byte delivery still requires verification of the exact artifact reference.
    pub fn landing(&self) -> Result<NativeMaterialization> {
        let completion = &self.receipt.completion;
        let fence = &completion.fence;
        let namespace = &fence.deployment.namespace;
        let id = &self.invocation.id;
        let slot = stock_capture_landing_slot(STOCK_ORDERS_STREAM);
        let contract = MaterializedOutputContract::new(vec![slot.clone()])
            .map_err(|_| CommandError::Format)?;
        let bundle = ResultBundle::parse(&self.bundle).map_err(|_| CommandError::Format)?;
        require(
            valid_fence(fence)
                && flow_model::identity::is_event_id("workspace", namespace)
                && self.invocation.is_valid()
                && id == &InvocationId::stock_ordinary_orders(self.capture.expected_revision)
                && self.invocation.loss_policy == LossPolicy::Hold
                && ordinary_orders_inputs(&self.invocation.inputs, &self.capture)
                && self.invocation.output_contract == contract.digest()
                && &fence.invocation == id
                && fence.epoch == 1
                && completion.status == OutcomeStatus::Succeeded
                && completion.commit == format!("{}:accepted", id.run)
                && bundle.workspace() == namespace
                && bundle.canonical_bytes() == self.bundle
                && self
                    .capture
                    .batch_outcome_digest(&bundle.outcome_digest())
                    .as_deref()
                    == Some(&completion.outcome),
        )?;
        let [landing]: [_; 1] =
            NativeMaterialization::from_accepted_bundle(&completion.commit, &bundle)
                .try_into()
                .map_err(|_| CommandError::Format)?;
        require(
            landing.id == self.materialization
                && landing.binding == slot.binding
                && landing.coordinate == slot.coordinate
                && landing.artifact.s3_object().is_none()
                && landing.artifact.workspace_id() == namespace
                && (1..=STOCK_ORDERS_SNAPSHOT_LIMIT).contains(&landing.artifact.byte_count())
                && bundle
                    .materialized_outputs()
                    .is_some_and(|outputs| outputs.len() == 1),
        )?;
        Ok(landing)
    }
}

#[cfg(target_os = "linux")]
impl SqliteTaskStore {
    /// Read only the exact requested nonempty owned capture in one source
    /// snapshot. Empty coverage, unaccepted tasks, and crossed keys refuse.
    pub fn read_ordinary_capture_input(
        &self,
        invocation: &Invocation,
        capture: &EmptyCapture,
        commit: &str,
        materialization: &str,
    ) -> Result<OrdinaryCaptureInput> {
        require(self.conn.is_readonly(rusqlite::MAIN_DB)?)?;
        let tx = self.conn.unchecked_transaction()?;
        let Some((receipt, records)) =
            self.read_ordinary_orders_capture_at(&tx, invocation, capture, commit)?
        else {
            return Err(Rejection::Conflict.into());
        };
        let [record] = records.as_slice() else {
            return Err(Rejection::Conflict.into());
        };
        require(record.id == materialization)?;
        let bundle = self.read_bundle(&tx, commit)?.ok_or(CommandError::Format)?;
        let input = OrdinaryCaptureInput {
            invocation: invocation.clone(),
            receipt,
            capture: capture.clone(),
            materialization: materialization.into(),
            bundle: bundle.canonical_bytes().to_vec(),
        };
        require(&input.landing()? == record)?;
        tx.commit()?;
        Ok(input)
    }
}
