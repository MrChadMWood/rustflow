//! Exact accepted source evidence and a separately scoped pending metadata page.
use super::*;
use flow_core::capture_order::InitialBoundary;
use flow_model::{
    native_selection::{CaptureSelection, CaptureSelectionRequest, ExactCaptureRequest},
    native_task::EmptyCapture,
};

/// Pins for the older accepted input and the completed-empty end of the window.
/// The exact input selection's cut must be the completed-empty source revision.
#[doc(hidden)]
pub struct CatalogCaptureWindowSelection<'a> {
    pub deployment: &'a Deployment,
    pub original: &'a ExactCaptureRequest,
    pub producer_commit: &'a str,
    pub empty: InitialBoundary<'a>,
    pub empty_window: &'a str,
}

/// Native operands only, not a portable snapshot ID or a static wire format.
#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub struct CatalogCaptureWindow {
    pub original: CaptureSelection,
    pub producer_receipt: Receipt,
    pub completed_empty: EmptyCapture,
    pub empty_receipt: Receipt,
    /// Bounds and policy of this page, not independent projector inputs.
    pub pending_after: i64,
    pub pending_limit: u32,
    pub pending_policy: String,
    pub pending: PendingCapturePage,
}

impl SqliteTaskStore {
    /// Read one capture window under the existing deployment-checked catalog
    /// transaction. Scope, reader and policy come from the independent pending
    /// selector; none is inferred from the producer or from empty completion.
    /// No CAS, source adapter or destination operations are performed.
    #[doc(hidden)]
    pub fn read_catalog_export_with_capture_window(
        &self,
        run: &str,
        pins: &CatalogCaptureWindowSelection<'_>,
        pending: &CaptureSelectionRequest<'_>,
    ) -> Result<(CatalogAcceptedRun, CatalogCaptureWindow)> {
        require(self.conn.is_readonly(rusqlite::MAIN_DB)?)?;
        let original = pins.original.as_request();
        require(
            pending.is_valid()
                && pending.exact_inputs.is_none()
                && valid_key(pins.empty.commit)
                && pins.empty.revision > 0
                && valid_digest(pins.empty_window),
        )?;
        if pending.source != original.source
            || pending.cut != original.cut
            || original.cut != pins.empty.revision
        {
            return Err(Rejection::Conflict.into());
        }
        let (read, _, point) = self.read_catalog_run_selection(run, &[], &[], &[], |tx| {
            let (original, producer_receipt) = self.read_catalog_capture_at(
                tx,
                pins.deployment,
                pins.original,
                pins.producer_commit,
            )?;
            let [batch] = original.batches() else {
                return Err(CommandError::Format);
            };
            if batch.batch.capture.revision().ok_or(CommandError::Format)? >= pins.empty.revision {
                return Err(Rejection::Conflict.into());
            }
            let source = &batch.batch.capture.source;
            let namespace = &self.deployment.namespace;
            let empty_receipt = capture_order::completed_empty(
                tx,
                namespace,
                source,
                pins.empty,
                pins.empty_window,
            )?
            .ok_or(Rejection::Conflict)?;
            if empty_receipt.completion.fence.deployment != self.deployment {
                return Err(Rejection::Stale.into());
            }
            // `completed_empty` has already verified this immutable envelope's
            // digest against the successful receipt, with no bundle or batch.
            let completed_empty =
                checkpoint::lookup_capture(tx, pins.empty.commit)?.ok_or(CommandError::Format)?;
            Ok(CatalogCaptureWindow {
                original,
                producer_receipt,
                completed_empty,
                empty_receipt,
                pending_after: pending.after,
                pending_limit: pending.limit,
                pending_policy: pending.policy.into(),
                pending: self.read_pending_capture_page_at(tx, pending, true)?,
            })
        })?;
        if !read
            .tasks
            .iter()
            .any(|task| task.receipt == point.producer_receipt)
        {
            return Err(Rejection::Conflict.into());
        }
        Ok((read, point))
    }
}
