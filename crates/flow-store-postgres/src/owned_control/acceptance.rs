//! Dedicated owner for ordinary native acceptance.

use super::*;
use flow_model::result_bundle::ResultBundle;
use flow_store::artifact_verification::S3VersionReader;

/// A distinct owned connection; do not use a renewal or worker slot for acceptance.
pub struct Acceptance(Control);

pub struct CompletionDeadlines {
    pub preflight: Instant,
    pub artifact: Instant,
    pub acceptance: Instant,
}

impl Acceptance {
    pub fn defer_ordinary_preview(
        &mut self,
        fence: &Fence,
        delay_ms: u32,
        bytes: &[u8],
        until: Instant,
    ) -> Result<flow_store::native_task::DeferredOrdinary, Error> {
        ordinary_deferral::validate_end(fence, delay_ms, bytes)?;
        self.0.command(until, |tx, deployment| {
            ordinary_deferral::end(tx, deployment, fence, delay_ms, bytes)
        })
    }

    /// Read back the original cooperative end on an independent owner.
    /// This does not claim a continuation or permit retransmitting the end.
    pub fn lookup_preview_deferral(
        &mut self,
        fence: &Fence,
        delay_ms: u32,
        bytes: &[u8],
        until: Instant,
    ) -> Result<Option<flow_store::native_task::DeferredOrdinary>, Error> {
        ordinary_deferral::validate_end(fence, delay_ms, bytes)?;
        self.0.snapshot(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            ordinary_deferral::lookup_exact(tx, deployment, fence, delay_ms, bytes)
        })
    }

    #[cfg(any(test, feature = "unix-control"))]
    pub fn attach(
        path: &Path,
        config: &Config,
        deployment: Deployment,
        until: Instant,
    ) -> Result<Self, Error> {
        Control::attach(path, config, deployment, until).map(Self)
    }

    #[cfg(feature = "remote-pg-startup")]
    pub fn attach_tls(
        endpoint: &ProvisionedTls<'_>,
        allowance: &mut StartupAllowance,
        deployment: Deployment,
        until: Instant,
    ) -> Result<Self, Error> {
        Control::attach_tls(endpoint, allowance, deployment, until).map(Self)
    }

    /// Accept an exact inline preview success or terminal failure. Completion
    /// is confirmed only after the transaction ACK. An unacknowledged owner
    /// cannot accept again, even with the same envelope.
    pub fn complete_preview_inline(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        until: Instant,
    ) -> Result<Receipt, Error> {
        let prepared = checkpoint::prepare_preview_inline(&self.0.deployment, completion, bundle)?;
        self.0.command(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            prepared.decide(tx, deployment)
        })
    }

    /// Resolve a missing ACK using the exact original envelope on an
    /// independently attached owner. A miss cannot establish rollback.
    pub fn lookup_preview_inline(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        until: Instant,
    ) -> Result<Option<Receipt>, Error> {
        checkpoint::validate_preview_inline(&self.0.deployment, completion, bundle)?;
        self.0.snapshot(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            checkpoint::lookup_preview_result(tx, deployment, completion, bundle)
        })
    }

    #[cfg(all(target_os = "linux", feature = "unix-control"))]
    pub fn complete_preview_json_inline(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        placed: bool,
        until: Instant,
    ) -> Result<Receipt, Error> {
        let prepared = checkpoint::prepare_preview_json(completion, bundle, false)?;
        self.0.command(until, |tx, deployment| {
            ordinary_object::preview_json(tx, deployment, placed)?;
            prepared.decide(tx, deployment)
        })
    }

    /// Verify the exact local bytes outside SQL. A fresh bounded SQL budget
    /// for acceptance is still capped by the caller's confirmed lease window.
    #[cfg(all(target_os = "linux", feature = "unix-control"))]
    pub fn complete_preview_json_object(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        (artifacts, byte_limit): (&flow_store::native_artifacts::LocalArtifacts, u64),
        placed: bool,
        artifact_deadline: Instant,
        sql_deadline: impl Fn() -> Instant,
    ) -> Result<Receipt, Error> {
        let prepared = checkpoint::prepare_preview_json(completion, Some(bundle), true)?;
        let reference = bundle::local_return(bundle).ok_or(Rejection::Invalid)?;
        let limit = self.0.snapshot(sql_deadline(), |tx, deployment| {
            ordinary_object::preview_json(tx, deployment, placed)?
                .return_limit(tx, deployment, completion, bundle, byte_limit)
        })?;
        artifacts
            .verify_durable(reference, limit, artifact_deadline)
            .map_err(Error::Artifact)?;
        self.0.command(sql_deadline(), |tx, deployment| {
            ordinary_object::preview_json(tx, deployment, placed)?;
            prepared.decide(tx, deployment)
        })
    }

    /// Read-only reconciliation of the original receipt and canonical bundle.
    /// It neither needs current object bytes nor can it accept a missing result.
    #[cfg(all(target_os = "linux", feature = "unix-control"))]
    pub fn lookup_preview_json(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        placed: bool,
        until: Instant,
    ) -> Result<Option<Receipt>, Error> {
        let local = bundle.and_then(bundle::local_return).is_some();
        checkpoint::prepare_preview_json(completion, bundle, local)?;
        self.0.snapshot(until, |tx, deployment| {
            ordinary_object::preview_json(tx, deployment, placed)?;
            checkpoint::lookup_preview_result(tx, deployment, completion, bundle)
        })
    }

    /// Spend the native retry budget on a known failure. An error, including
    /// a lost ACK, must never fall through to terminal failure acceptance.
    pub fn record_preview_retry(&mut self, fence: &Fence, until: Instant) -> Result<bool, Error> {
        ordinary_retry::validate_preview_retry(fence)?;
        self.0.command(until, |tx, deployment| {
            ordinary_retry::record_preview_retry(tx, deployment, fence)
        })
    }

    /// The caller retains both parts of the original envelope, including on
    /// unacknowledged return. The trusted reader must bound its own blocking I/O.
    pub fn complete_s3_bundle(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        reader: &impl S3VersionReader,
        byte_limit: u64,
        deadlines: CompletionDeadlines,
    ) -> Result<Receipt, Error> {
        let exact = bundle::S3Return::new(&self.0.deployment, completion, bundle)?;
        let fresh_limit = self.0.snapshot(deadlines.preflight, |tx, deployment| {
            if lookup_receipt(tx, &completion.commit, &deployment.namespace)?.is_some() {
                return Ok(None);
            }
            exact.byte_limit(tx, deployment, byte_limit).map(Some)
        })?;
        let Some(fresh_limit) = fresh_limit else {
            return self.0.command(deadlines.preflight, |tx, deployment| {
                exact.replay(tx, deployment)
            });
        };
        let verified = exact.verify(reader, fresh_limit, deadlines.artifact)?;
        let prepared = checkpoint::prepare_verified_s3_return(verified)?;
        self.0.command(deadlines.acceptance, |tx, deployment| {
            prepared.decide(tx, deployment)
        })
    }

    /// Metadata-only resolution on a separately attached owner. A miss is not
    /// proof of rollback and cannot write or verify a fresh acceptance.
    pub fn replay_s3_bundle(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        until: Instant,
    ) -> Result<Option<Receipt>, Error> {
        let exact = bundle::S3Return::new(&self.0.deployment, completion, bundle)?;
        if !self.0.snapshot(until, |tx, deployment| {
            Ok(lookup_receipt(tx, &completion.commit, &deployment.namespace)?.is_some())
        })? {
            return Ok(None);
        }
        self.0
            .command(until, |tx, deployment| exact.replay(tx, deployment))
            .map(Some)
    }
}
