//! Exact scoped confirmation in the native catalog export transaction.
use super::*;
use flow_model::{
    native_consumption::ConsumptionConfirmation,
    native_selection::{CaptureSelection, ExactCaptureRequest},
    native_task::AcceptedCaptureBatch,
    result_bundle::NativeMaterialization,
};

/// Trusted pins for a singleton exact capture selection and consumer operation.
/// The capture cut is a source revision, not a native snapshot identifier.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogConsumptionSelection {
    pub deployment: Deployment,
    pub capture: ExactCaptureRequest,
    pub producer_commit: String,
    pub consumer_invocation: InvocationId,
    pub operation: String,
}

#[derive(Debug, PartialEq, Eq)]
pub struct CatalogConfirmedConsumption {
    pub consumer_receipt: Receipt,
    /// A retained native confirmation, not an independently read destination receipt.
    pub confirmation: ConsumptionConfirmation,
}

#[derive(Debug, PartialEq, Eq)]
pub enum CatalogConsumptionEvidence {
    /// No scoped input link in this snapshot. Does not prove non-consumption.
    Unknown,
    Confirmed(Box<CatalogConfirmedConsumption>),
}

#[derive(Debug, PartialEq, Eq)]
pub struct CatalogConsumptionPoint {
    pub requested: CatalogConsumptionSelection,
    pub input_selection_digest: String,
    pub producer_receipt: Receipt,
    pub materialization: NativeMaterialization,
    pub evidence: CatalogConsumptionEvidence,
}

pub type CatalogExportConsumption = (
    CatalogAcceptedRun,
    Vec<Option<CatalogInvocationEvidence>>,
    CatalogConsumptionPoint,
);

impl SqliteTaskStore {
    /// Read one exact accepted capture with its producing run in the existing
    /// catalog transaction. This does not read or infer consumption.
    #[doc(hidden)]
    pub fn read_catalog_export_with_capture(
        &self,
        run: &str,
        deployment: &Deployment,
        capture: &ExactCaptureRequest,
        commit: &str,
    ) -> Result<(CatalogAcceptedRun, CaptureSelection, Receipt)> {
        require(self.conn.is_readonly(rusqlite::MAIN_DB)?)?;
        let (read, _, (plan, receipt)) =
            self.read_catalog_run_selection(run, &[], &[], &[], |tx, _| {
                self.read_catalog_capture_at(tx, deployment, capture, commit)
            })?;
        if !read.tasks.iter().any(|task| task.receipt == receipt) {
            return Err(Rejection::Conflict.into());
        }
        Ok((read, plan, receipt))
    }

    /// Internal native composition seam, not a catalog route or a stable wire format.
    /// The accepted run and the exact producer/consumer point may span runs,
    /// but all reads use one read-only, deployment-checked SQLite transaction.
    /// Invalid or contradictory pins refuse the entire export.
    #[doc(hidden)]
    pub fn read_catalog_export_with_consumption(
        &self,
        run: &str,
        assets: &[String],
        batches: &[String],
        invocations: &[InvocationId],
        selection: &CatalogConsumptionSelection,
    ) -> Result<CatalogExportConsumption> {
        require(self.conn.is_readonly(rusqlite::MAIN_DB)?)?;
        self.read_catalog_run_selection(run, assets, batches, invocations, |tx, _| {
            self.read_catalog_consumption_at(tx, selection)
        })
    }

    fn read_catalog_consumption_at(
        &self,
        tx: &rusqlite::Transaction<'_>,
        selection: &CatalogConsumptionSelection,
    ) -> Result<CatalogConsumptionPoint> {
        self.read_catalog_consumption_plan_at(tx, selection)
            .map(|(point, _)| point)
    }

    pub(super) fn read_catalog_consumption_plan_at(
        &self,
        tx: &rusqlite::Transaction<'_>,
        selection: &CatalogConsumptionSelection,
    ) -> Result<(CatalogConsumptionPoint, CaptureSelection)> {
        require(selection.consumer_invocation.is_valid() && valid_key(&selection.operation))?;
        let (plan, producer_receipt) = self.read_catalog_capture_at(
            tx,
            &selection.deployment,
            &selection.capture,
            &selection.producer_commit,
        )?;
        let request = selection.capture.as_request();
        let Some(inputs @ [input]) = request.exact_inputs else {
            return Err(CommandError::Format);
        };
        let [source] = plan.batches() else {
            return Err(CommandError::Format);
        };
        let [materialization] = source.batch.materializations.as_slice() else {
            return Err(CommandError::Format);
        };
        let namespace = &self.deployment.namespace;

        let evidence = match consumption::lookup_input(tx, &plan.scope().digest(), input)? {
            None => CatalogConsumptionEvidence::Unknown,
            Some(commit) => {
                let (consumer_receipt, confirmation) =
                    consumption::read_confirmation(tx, namespace, plan.scope(), &commit)?;
                if !confirmation.applied().contains(input) {
                    return Err(CommandError::Format);
                }
                let fence = &consumer_receipt.completion.fence;
                if fence.deployment != self.deployment {
                    return Err(Rejection::Stale.into());
                }
                // The reconstructed selection digest binds source cut, exact inputs,
                // reader and policy. The scope index alone deliberately does not.
                if fence.invocation != selection.consumer_invocation
                    || confirmation.operation() != selection.operation
                    || confirmation.selection_digest() != plan.digest()
                    || confirmation.applied() != inputs
                {
                    return Err(Rejection::Conflict.into());
                }
                CatalogConsumptionEvidence::Confirmed(Box::new(CatalogConfirmedConsumption {
                    consumer_receipt,
                    confirmation,
                }))
            }
        };
        Ok((
            CatalogConsumptionPoint {
                requested: selection.clone(),
                input_selection_digest: plan.digest().into(),
                producer_receipt,
                materialization: materialization.clone(),
                evidence,
            },
            plan,
        ))
    }

    pub(super) fn read_catalog_capture_at(
        &self,
        tx: &rusqlite::Transaction<'_>,
        deployment: &Deployment,
        capture: &ExactCaptureRequest,
        commit: &str,
    ) -> Result<(CaptureSelection, Receipt)> {
        let request = capture.as_request();
        require(valid_key(commit) && matches!(request.exact_inputs, Some([_])))?;
        if deployment != &self.deployment {
            return Err(Rejection::Stale.into());
        }
        let namespace = &deployment.namespace;
        let plan = checkpoint::plan_capture_inputs(tx, namespace, &request)?;
        let [source] = plan.batches() else {
            return Err(CommandError::Format);
        };
        if source.batch.commit != commit {
            return Err(Rejection::Conflict.into());
        }
        let receipt = Self::read_catalog_capture_receipt_at(tx, &self.deployment, &source.batch)?;
        Ok((plan, receipt))
    }

    pub(super) fn read_catalog_capture_receipt_at(
        tx: &Connection,
        deployment: &Deployment,
        batch: &AcceptedCaptureBatch,
    ) -> Result<Receipt> {
        let receipt =
            lookup(tx, &deployment.namespace, &batch.commit)?.ok_or(CommandError::Format)?;
        let producer = &receipt.completion;
        if &producer.fence.deployment != deployment {
            return Err(Rejection::Stale.into());
        }
        if producer.status != OutcomeStatus::Succeeded
            || checkpoint::read_contract(tx, &producer.fence.invocation)?
                != batch.capture.contract_digest()
        {
            return Err(CommandError::Format);
        }
        Ok(receipt)
    }
}

#[cfg(test)]
mod tests;

#[cfg(any(test, feature = "sqlite-sensor-settled-reader-fixture"))]
pub mod settled_sensor_fixture;
