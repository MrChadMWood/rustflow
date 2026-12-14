//! Passive exact evidence for the sealed JSON producer and separately scoped inbox.
use super::*;
use crate::native_task::{
    SealedJsonOccurrenceEvidence,
    capture_order::{
        SealedJsonCaptureState, declared_json::read_state, sealed_json_capture_invocation,
    },
    trigger::{catalog::scheduled_sealed_json, read_sealed_json_occurrence_evidence},
};

/// One stopped native cut. Occurrence evidence is absent only for a verified
/// manual producer. The pending scope is independent of the confirmed scope.
#[doc(hidden)]
pub struct CatalogSealedJsonInbox {
    pub window: CatalogCaptureWindow,
    pub confirmation: CatalogConsumptionPoint,
    pub batch_occurrence: Option<SealedJsonOccurrenceEvidence>,
    pub empty_occurrence: Option<SealedJsonOccurrenceEvidence>,
}

impl SqliteTaskStore {
    #[doc(hidden)]
    pub fn read_catalog_sealed_json_inbox(
        &self,
        pins: &CatalogCaptureWindowSelection<'_>,
        pending: &CaptureSelectionRequest<'_>,
        confirmed: &CatalogConsumptionSelection,
        confirmation_commit: &str,
    ) -> Result<(CatalogAcceptedRun, CatalogSealedJsonInbox)> {
        require(
            self.conn.is_readonly(rusqlite::MAIN_DB)?
                && flow_model::identity::is_event_id("workspace", &self.deployment.namespace)
                && valid_key(confirmation_commit)
                && confirmed.deployment == *pins.deployment
                && confirmed.capture == *pins.original
                && confirmed.producer_commit == pins.producer_commit,
        )?;
        validate_window(pins, pending)?;
        let run = &confirmed.consumer_invocation.run;
        let (read, _, result) =
            self.read_catalog_run_selection(run, &[], &[], &[], |tx, read| {
                let window = self.read_catalog_capture_window_at(tx, pins, pending)?;
                let (confirmation, plan) = self.read_catalog_consumption_plan_at(tx, confirmed)?;
                let CatalogConsumptionEvidence::Confirmed(accepted) = &confirmation.evidence else {
                    return Err(Rejection::Conflict.into());
                };
                require(
                    window.producer_receipt == confirmation.producer_receipt
                        && plan == window.original
                        && plan.scope() != window.pending.selection.scope()
                        && accepted.consumer_receipt.completion.commit == confirmation_commit,
                )?;
                require_run_receipt(read, &accepted.consumer_receipt)?;
                let [batch] = window.original.batches() else {
                    return Err(CommandError::Format);
                };
                let batch_occurrence = origin(tx, &window.producer_receipt, &batch.batch.capture)?;
                let empty_occurrence = origin(tx, &window.empty_receipt, &window.completed_empty)?;
                Ok(CatalogSealedJsonInbox {
                    window,
                    confirmation,
                    batch_occurrence,
                    empty_occurrence,
                })
            })?;
        Ok((read, result))
    }
}

fn origin(
    tx: &Connection,
    receipt: &Receipt,
    capture: &EmptyCapture,
) -> Result<Option<SealedJsonOccurrenceEvidence>> {
    let completion = &receipt.completion;
    let id = &completion.fence.invocation;
    let task = read_invocation(tx, id)?
        .ok_or(CommandError::Format)?
        .invocation;
    require(sealed_json_capture_invocation(&capture.source, capture.expected_revision).is_some())?;
    if task.definition == scheduled_sealed_json::definition() {
        return Ok(Some(read_sealed_json_occurrence_evidence(
            tx, receipt, &task,
        )?));
    }
    require(
        sealed_json_capture_invocation(&capture.source, capture.expected_revision).as_ref()
            == Some(id)
            && task.definition == capture.window
            && capture.outcome_digest().as_deref() == Some(&task.inputs),
    )?;
    let deployment = &completion.fence.deployment;
    let bundle = SqliteTaskStore::read_bundle_at(tx, &deployment.namespace, &completion.commit)?;
    require(matches!(
        read_state(tx, deployment, &task, capture, bundle.as_ref(), None)?,
        SealedJsonCaptureState::Accepted(original, _) if *original == *receipt
    ))?;
    Ok(None)
}
