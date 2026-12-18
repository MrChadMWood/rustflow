//! Dedicated owner for ordinary native acceptance.

use super::*;
use flow_model::result_bundle::ResultBundle;
use flow_store::artifact_verification::S3VersionReader;

/// A distinct owned connection; do not use a renewal or worker slot for acceptance.
pub struct Acceptance(pub(super) Control);

pub struct CompletionDeadlines {
    pub preflight: Instant,
    pub artifact: Instant,
    pub acceptance: Instant,
}

/// Reads one exact accepted reference (with a byte limit, before the
/// deadline) and checks its digest and size outside SQL.
#[cfg(all(target_os = "linux", feature = "unix-control"))]
pub type ManagedObjectVerifier<'a> = dyn Fn(&flow_model::artifact_ref::ArtifactRef, u64, Instant) -> Result<(), flow_model::Error>
    + 'a;

impl Acceptance {
    /// Stage the worker's report for `attempt`. The next command transaction
    /// that finds the attempt ended (its completion, retry or deferral)
    /// records it. Replaces a staged report.
    pub fn stage_attempt_report(
        &mut self,
        attempt: &str,
        report: flow_model::native_lifecycle::AttemptReport,
    ) -> Result<(), Error> {
        self.0.report = super::super::lifecycle::stage(attempt, report)?;
        Ok(())
    }

    /// Drop a staged report that no transition recorded.
    pub fn clear_attempt_report(&mut self) {
        self.0.report = None;
    }

    /// See [`Control::round_trips`].
    #[doc(hidden)]
    pub fn round_trips(&self) -> Option<u64> {
        self.0.round_trips()
    }

    #[cfg(feature = "unix-control")]
    pub fn attach_materialization(
        path: &Path,
        config: &Config,
        deployment: Deployment,
        until: Instant,
    ) -> Result<Self, Error> {
        Control::attach_materialization(path, config, deployment, until).map(Self)
    }

    #[cfg(feature = "unix-control")]
    pub fn complete_preview_materialization(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        artifacts: Option<&flow_store::native_artifacts::LocalArtifacts>,
        artifact_deadline: Instant,
        sql_deadline: impl Fn() -> Instant,
    ) -> Result<Receipt, Error> {
        let prepared = checkpoint::prepare_preview_materialization(completion, bundle)?;
        self.0.snapshot(sql_deadline(), |tx, deployment| {
            let head = placement::read_head_state(tx)?;
            preview_materialization::verify_route(
                tx,
                deployment,
                &completion.fence.invocation,
                &head,
            )?;
            Ok(())
        })?;
        if let Some(bundle) = bundle {
            preview_materialization::verify_local_bytes(bundle, artifacts, artifact_deadline)?;
        }
        self.0.command(sql_deadline(), |tx, deployment| {
            prepared.retain_preview(tx, deployment)
        })?;
        self.0.command(sql_deadline(), |tx, deployment| {
            prepared.decide(tx, deployment)
        })
    }

    #[cfg(feature = "unix-control")]
    pub fn lookup_preview_materialization(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        until: Instant,
    ) -> Result<Option<Receipt>, Error> {
        checkpoint::prepare_preview_materialization(completion, bundle)?;
        self.0.snapshot(until, |tx, deployment| {
            let head = placement::read_head_state(tx)?;
            preview_materialization::verify_route(
                tx,
                deployment,
                &completion.fence.invocation,
                &head,
            )?;
            checkpoint::lookup_preview_result(tx, deployment, completion, bundle)
        })
    }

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

    /// See [`Control::retain_after_stale_refusal`].
    pub fn retain_after_stale_refusal(mut self) -> Self {
        self.0.retain_on_stale = true;
        self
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

    /// Installed inline completion: retain the exact envelope on the live
    /// fence before the final transaction, including when no CAS is configured.
    #[cfg(feature = "unix-control")]
    pub fn complete_installed_inline(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        deadline: impl Fn() -> Instant,
    ) -> Result<Receipt, Error> {
        let prepared = checkpoint::prepare_preview_inline(&self.0.deployment, completion, bundle)?;
        self.0.command(deadline(), |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            prepared.retain_preview(tx, deployment)
        })?;
        self.0.command(deadline(), |tx, deployment| {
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
            prepared.retain_preview(tx, deployment)
        })?;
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
        validate(bundle::local_return(bundle).is_some())?;
        self.complete_preview_managed_object(
            completion,
            bundle,
            (
                &|reference: &flow_model::artifact_ref::ArtifactRef,
                  limit: u64,
                  deadline: Instant| {
                    artifacts.verify_durable(reference, limit, deadline)
                },
                byte_limit,
            ),
            placed,
            artifact_deadline,
            sql_deadline,
        )
    }

    /// Accept one runner-managed object return whose retained plan pins
    /// either the local CAS or a configured versioned bucket. The trusted
    /// runner supplies `verify` for that storage: it must read the exact
    /// reference (for S3, the pinned version) and check its digest and size
    /// within the limit outside SQL. A verification error is returned before
    /// any envelope is retained.
    #[cfg(all(target_os = "linux", feature = "unix-control"))]
    pub fn complete_preview_managed_object(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        (verify, byte_limit): (&ManagedObjectVerifier<'_>, u64),
        placed: bool,
        artifact_deadline: Instant,
        sql_deadline: impl Fn() -> Instant,
    ) -> Result<Receipt, Error> {
        let prepared = checkpoint::prepare_preview_json(completion, Some(bundle), true)?;
        let reference = bundle::managed_return(bundle).ok_or(Rejection::Invalid)?;
        // The retained plan's storage decides which reference kind matches.
        let limit = self.0.snapshot(sql_deadline(), |tx, deployment| {
            ordinary_object::preview_json(tx, deployment, placed)?
                .return_limit(tx, deployment, completion, bundle, byte_limit)
        })?;
        verify(reference, limit, artifact_deadline).map_err(Error::Artifact)?;
        self.0.command(sql_deadline(), |tx, deployment| {
            ordinary_object::preview_json(tx, deployment, placed)?;
            prepared.retain_preview(tx, deployment)
        })?;
        self.0
            .command(sql_deadline(), |tx, deployment| {
                ordinary_object::preview_json(tx, deployment, placed)?;
                prepared.decide(tx, deployment)
            })
            .map_err(after_preparation)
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
        let managed = bundle.and_then(bundle::managed_return).is_some();
        checkpoint::prepare_preview_json(completion, bundle, managed)?;
        self.0.snapshot(until, |tx, deployment| {
            ordinary_object::preview_json(tx, deployment, placed)?;
            checkpoint::lookup_preview_result(tx, deployment, completion, bundle)
        })
    }

    #[cfg(all(target_os = "linux", feature = "unix-control"))]
    pub fn complete_preview_bytes(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        artifacts: &flow_store::native_artifacts::LocalArtifacts,
        artifact_deadline: Instant,
        sql_deadline: impl Fn() -> Instant,
    ) -> Result<Receipt, Error> {
        use flow_store::native_task::local_preview::{MAX_ARTIFACT_BYTES, preview_artifact};
        let prepared = checkpoint::prepare_preview_json(completion, Some(bundle), true)?;
        let reference = preview_artifact(bundle).ok_or(Rejection::Invalid)?;
        self.0.snapshot(sql_deadline(), |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            let pins = read_invocation(tx, &completion.fence.invocation, false)?
                .ok_or(Rejection::Stale)?;
            bundle::validate_artifact_invocation(tx, &pins)
        })?;
        artifacts
            .verify_durable(reference, MAX_ARTIFACT_BYTES, artifact_deadline)
            .map_err(Error::Artifact)?;
        self.0.command(sql_deadline(), |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            prepared.retain_preview(tx, deployment)
        })?;
        self.0
            .command(sql_deadline(), |tx, deployment| {
                prepared.decide(tx, deployment)
            })
            .map_err(after_preparation)
    }

    #[cfg(all(target_os = "linux", feature = "unix-control"))]
    pub fn lookup_preview_bytes(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        until: Instant,
    ) -> Result<Option<Receipt>, Error> {
        self.0.snapshot(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            checkpoint::lookup_preview_result(tx, deployment, completion, bundle)
        })
    }

    /// Accept one ordinary asset task's local materializations and check
    /// verdicts. Every referenced blob is verified durable in the trusted
    /// runner's local CAS (at most 64 KiB in total, before
    /// `verification_deadline`) outside SQL; the exact envelope is then
    /// retained on the live fence and accepted atomically against the
    /// task's retained [`AssetOutputContract`] under `completion.commit`:
    /// exact declared slots and completeness, and verdicts for exactly the
    /// declared checks of this commit's own outputs. Failures use the
    /// graph's existing inline or object failure routes. Object and scalar
    /// tasks cannot propose outputs here.
    ///
    /// [`AssetOutputContract`]: flow_model::result_bundle::AssetOutputContract
    #[cfg(all(target_os = "linux", feature = "unix-control"))]
    pub fn complete_preview_asset_outputs(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        cas: &flow_store::native_artifacts::LocalArtifacts,
        verification_deadline: Instant,
        io_deadline: impl Fn() -> Instant,
    ) -> Result<Receipt, Error> {
        let prepared = checkpoint::prepare_preview_asset(completion, bundle)?;
        let references = ordinary_assets::local_outputs(bundle).ok_or(Rejection::Invalid)?;
        // Refuse a non-asset task, another commit's subjects or an
        // incomplete batch before any blob I/O.
        self.0.snapshot(io_deadline(), |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            let contract = ordinary_assets::read(tx, &completion.fence.invocation)?
                .ok_or(Rejection::Conflict)?;
            if !ordinary_assets::matches_success(&contract, bundle, &completion.commit) {
                return Err(Rejection::Conflict.into());
            }
            Ok(())
        })?;
        let mut remaining = ordinary_assets::MAX_OUTPUT_BYTES;
        for reference in references {
            remaining = remaining
                .checked_sub(reference.byte_count())
                .ok_or(Rejection::Conflict)?;
            cas.verify_durable(reference, reference.byte_count(), verification_deadline)
                .map_err(Error::Artifact)?;
        }
        self.0.command(io_deadline(), |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            prepared.retain_preview(tx, deployment)
        })?;
        self.0
            .command(io_deadline(), |tx, deployment| {
                local_preview::require_preview(tx, deployment)?;
                prepared.decide(tx, deployment)
            })
            .map_err(after_preparation)
    }

    /// Read-only reconciliation of an asset task's original receipt and
    /// canonical bundle on an independently attached owner. It reads no
    /// blob and cannot accept a missing result.
    #[cfg(all(target_os = "linux", feature = "unix-control"))]
    pub fn lookup_preview_asset_outputs(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        deadline: Instant,
    ) -> Result<Option<Receipt>, Error> {
        checkpoint::prepare_preview_asset(completion, bundle)?;
        self.0.snapshot(deadline, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            ordinary_assets::read(tx, &completion.fence.invocation)?.ok_or(Rejection::Conflict)?;
            checkpoint::lookup_preview_result(tx, deployment, completion, Some(bundle))
        })
    }

    #[cfg(all(target_os = "linux", feature = "unix-control"))]
    pub fn complete_preview_named(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        named: Option<(
            &flow_model::result_bundle::NamedReturnBundle,
            &flow_store::native_artifacts::LocalArtifacts,
        )>,
        artifact_deadline: Instant,
        sql_deadline: impl Fn() -> Instant,
    ) -> Result<Receipt, Error> {
        use flow_store::artifact_verification::named_returns::NamedReturnStorage;
        use named_returns::evidence::Evidence;

        let contract = if named.is_some() {
            Some(self.0.snapshot(sql_deadline(), |tx, deployment| {
                local_preview::require_preview(tx, deployment)?;
                named_returns::read_contract(tx, &completion.fence.invocation)?
                    .ok_or_else(|| Rejection::Conflict.into())
            })?)
        } else {
            None
        };
        let named = if let Some(((bundle, cas), contract)) = named.zip(contract.as_ref()) {
            Some(Evidence::Verified(
                NamedReturnStorage::default()
                    .with_local(cas)
                    .verify(
                        &self.0.deployment.namespace,
                        contract,
                        bundle,
                        flow_model::ordinary_object::MAX_OBJECT_BYTES,
                        artifact_deadline,
                    )
                    .map_err(Error::Artifact)?,
            ))
        } else {
            None
        };
        let prepared = checkpoint::prepare_preview_named(completion, bundle, named)?;
        self.0.command(sql_deadline(), |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            prepared.retain_preview(tx, deployment)
        })?;
        self.0
            .command(sql_deadline(), |tx, deployment| {
                local_preview::require_preview(tx, deployment)?;
                prepared.decide(tx, deployment)
            })
            .map_err(after_preparation)
    }

    #[cfg(all(target_os = "linux", feature = "unix-control"))]
    pub fn lookup_preview_named(
        &mut self,
        completion: &Completion,
        bundle: Option<&ResultBundle>,
        named: Option<&flow_model::result_bundle::NamedReturnBundle>,
        until: Instant,
    ) -> Result<Option<Receipt>, Error> {
        self.0.snapshot(until, |tx, deployment| {
            local_preview::require_preview(tx, deployment)?;
            checkpoint::lookup_preview_named(tx, deployment, completion, bundle, named)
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

#[cfg(all(target_os = "linux", feature = "unix-control"))]
fn after_preparation(error: Error) -> Error {
    // Only verification before preparation may become a new output-write
    // failure. At this point the original envelope is already immutable.
    match error {
        Error::Artifact(_) => Rejection::Conflict.into(),
        error => error,
    }
}
