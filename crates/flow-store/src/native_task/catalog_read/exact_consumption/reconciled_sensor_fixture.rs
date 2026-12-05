//! Test-only composition of passive reads. This is not a publication input.
use super::*;
use flow_model::{
    native_consumption::ConsumptionReconciliationRecord, native_selection::CaptureSelectionRequest,
    result_bundle::CheckSlot,
};

pub(in crate::native_task) struct ReconciledSensorCut {
    pub run: CatalogAcceptedRun,
    pub invocation: CatalogInvocationEvidence,
    pub capture: CatalogConsumptionPoint,
    pub check: CatalogVersionCheckEvidence,
    pub correction: CatalogVersionCheckEvidence,
    pub corrected_capture: CatalogConsumptionPoint,
    pub consumed_pending: PendingCapturePage,
    pub independent_pending: PendingCapturePage,
    pub correction_pending: PendingCapturePage,
    pub audit: ConsumptionReconciliationRecord,
}

impl SqliteTaskStore {
    pub(in crate::native_task) fn read_reconciled_sensor_cut_fixture(
        &self,
        selection: &CatalogConsumptionSelection,
        slot: &CheckSlot,
        evaluation_commit: &str,
        correction: &ExactCaptureRequest,
        correction_commit: &str,
        independent_consumer: &str,
    ) -> Result<ReconciledSensorCut> {
        require(self.conn.is_readonly(rusqlite::MAIN_DB)?)?;
        let id = &selection.consumer_invocation;
        let (run, mut points, extra) =
            self.read_catalog_run_selection(&id.run, &[], &[], std::slice::from_ref(id), |tx| {
                let capture = self.read_catalog_consumption_at(tx, selection)?;
                let CatalogConsumptionEvidence::Confirmed(confirmed) = &capture.evidence else {
                    return Err(Rejection::Conflict.into());
                };
                let commit = &confirmed.consumer_receipt.completion.commit;
                let audit = reconciliation::read_fixture_audit_at(
                    tx,
                    &selection.deployment.namespace,
                    commit,
                )?;
                if audit.authority != selection.deployment
                    || audit.result.receipt != confirmed.consumer_receipt
                    || audit.confirmation != confirmed.confirmation
                    || self.read_bundle(tx, commit)?.is_some()
                {
                    return Err(Rejection::Conflict.into());
                }

                // Use the retained admission attachment, not the evaluator's
                // invocation inputs or the fact that a verdict happens to pass.
                let attached: (String, String, String, String, String) = tx.query_row(
                    "SELECT contract, subject_commit, materialization, result_id, evaluation_commit
                     FROM sensor_root_check WHERE (run, revision, task) = (?1, ?2, ?3)",
                    params![id.run, id.revision, id.task],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )?;
                if attached
                    != (
                        slot.contract.clone(),
                        capture.producer_receipt.completion.commit.clone(),
                        capture.materialization.id.clone(),
                        capture.materialization.check_subject().result_id,
                        evaluation_commit.into(),
                    )
                    || slot.subject_commit != attached.1
                    || slot.subject != capture.materialization.check_subject()
                {
                    return Err(Rejection::Conflict.into());
                }
                let check = |subject_commit: &str, materialization: &str| {
                    let pins = CatalogExactCheckSelection {
                        subject_commit: subject_commit.into(),
                        materialization_id: materialization.into(),
                        evaluation_commit: evaluation_commit.into(),
                    };
                    pins.validate()?;
                    self.read_catalog_version_check_at(tx, &pins)?
                        .ok_or(CommandError::Format)
                };
                let original_check = check(&attached.1, &attached.2)?;
                let corrected_request = correction.as_request();
                let Some([corrected_id]) = corrected_request.exact_inputs else {
                    return Err(CommandError::Format);
                };
                let corrected_check = check(correction_commit, corrected_id)?;
                let corrected_capture = self.read_catalog_consumption_at(
                    tx,
                    &CatalogConsumptionSelection {
                        capture: correction.clone(),
                        producer_commit: correction_commit.into(),
                        ..selection.clone()
                    },
                )?;

                let pending = CaptureSelectionRequest {
                    exact_inputs: None,
                    ..selection.capture.as_request()
                };
                let consumed_pending = self.read_pending_capture_page_at(tx, &pending, true)?;
                let independent_pending = self.read_pending_capture_page_at(
                    tx,
                    &CaptureSelectionRequest {
                        consumer: independent_consumer,
                        ..pending
                    },
                    true,
                )?;
                let correction_pending = self.read_pending_capture_page_at(
                    tx,
                    &CaptureSelectionRequest {
                        exact_inputs: None,
                        ..corrected_request
                    },
                    true,
                )?;
                Ok((
                    capture,
                    original_check,
                    corrected_check,
                    corrected_capture,
                    consumed_pending,
                    independent_pending,
                    correction_pending,
                    audit,
                ))
            })?;
        let invocation = points.pop().flatten().ok_or(CommandError::Format)?;
        let (
            capture,
            check,
            correction,
            corrected_capture,
            consumed_pending,
            independent_pending,
            correction_pending,
            audit,
        ) = extra;
        Ok(ReconciledSensorCut {
            run,
            invocation,
            capture,
            check,
            correction,
            corrected_capture,
            consumed_pending,
            independent_pending,
            correction_pending,
            audit,
        })
    }
}
