//! Read contract for retained retry-safe ordinary worker state. A worker
//! checkpoint is not a source cursor or evidence of external effects.

use flow_model::{
    artifact_ref::ArtifactRef,
    native_task::{Fence, InvocationId, TaskCommands},
    result_bundle::ResultBundle,
};

/// Maximum payload length, not including any read-side EOF probe.
pub const MAX_CHECKPOINT_BYTES: u64 = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerCheckpointPin {
    pub writer: Fence,
    pub artifact: ArtifactRef,
}

pub trait WorkerCheckpointReads: TaskCommands {
    /// Check the active deployment, supported retry-safe ordinary route and
    /// exact current, unexpired dispatch fence atomically with reading the
    /// retained pin. `Ok(None)` means a live fence without a checkpoint;
    /// stale, inactive and unsupported attempts must be errors, not `None`.
    /// Return only after closing the control transaction.
    fn checkpoint_for_fence(
        &mut self,
        fence: &Fence,
    ) -> Result<Option<WorkerCheckpointPin>, Self::Error>;

    /// Historical lookup, without asserting live authority (including when
    /// inactive). Preserve the original writer fence, never rebind it on restore.
    fn lookup_worker_checkpoint(
        &self,
        id: &InvocationId,
    ) -> Result<Option<WorkerCheckpointPin>, Self::Error>;

    /// Read the exact retained canonical bundle by accepted commit ID. This is
    /// metadata only, not verification of any referenced artifact bytes.
    fn lookup_bundle(&self, commit: &str) -> Result<Option<ResultBundle>, Self::Error>;
}
