//! Canonical local landing proposal shared by manual and scheduled capture.
use flow_model::{
    Error,
    artifact_ref::ArtifactRef,
    native_task::EmptyCapture,
    result_bundle::{
        Coverage, MaterializedOutputContract, OutputEvidence, ProposedOutcome, ResultBundle,
    },
};
use flow_store::native_task::{CommandError, SqliteTaskStore};

pub(crate) use flow_model::result_bundle::stock_capture_landing_slot;

pub(crate) struct CaptureBatch {
    pub artifact: ArtifactRef,
    pub outputs: MaterializedOutputContract,
    pub bundle: ResultBundle,
}

impl CaptureBatch {
    pub(crate) fn output_contract(source: &str) -> Result<MaterializedOutputContract, Error> {
        MaterializedOutputContract::new(vec![stock_capture_landing_slot(source)])
    }

    pub(crate) fn new(namespace: &str, source: &str, artifact: ArtifactRef) -> Result<Self, Error> {
        let slot = stock_capture_landing_slot(source);
        let outputs = Self::output_contract(source)?;
        let bundle = ResultBundle::new(
            namespace,
            ProposedOutcome::Succeeded {
                returned: None,
                checks: vec![],
                outputs: vec![OutputEvidence {
                    coordinate: slot.coordinate,
                    binding: slot.binding,
                    coverage: Coverage::Materialized(artifact.clone()),
                }],
            },
        )?;
        Ok(Self {
            artifact,
            outputs,
            bundle,
        })
    }

    pub(crate) fn matches_retained(
        &self,
        store: &SqliteTaskStore,
        capture: &EmptyCapture,
        commit: &str,
    ) -> Result<bool, CommandError> {
        let revision = capture
            .revision()
            .ok_or(flow_model::native_task::Rejection::Invalid)?;
        let page =
            store.capture_batches(&capture.source, revision, capture.expected_revision, 1)?;
        Ok(
            matches!(page.batches.as_slice(), [batch] if batch.capture == *capture && batch.commit == commit)
                && store.lookup_bundle(commit)?.as_ref() == Some(&self.bundle),
        )
    }
}
