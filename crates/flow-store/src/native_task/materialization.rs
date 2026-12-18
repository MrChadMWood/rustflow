//! Bounded native materializations backed by the canonical accepted bundle.
use super::*;
use flow_model::native_task::EmptyCapture;
use flow_model::protected_admission::ProtectedAdmission;
pub use flow_model::result_bundle::NativeMaterialization;
use flow_model::result_bundle::{
    CheckedOutputContract, Coverage, MaterializedOutputContract, OutputEvidence, ProposedCheck,
    ProposedOutcome, ResultBundle,
};

#[cfg(target_os = "linux")]
pub(super) mod local_text_check;
#[cfg(target_os = "linux")]
pub(super) mod version_check_gate;
#[cfg(target_os = "linux")]
pub use local_text_check::{LocalTextCheck, PreviewLocalTextCheckBinding, PreviewTextCheckState};

pub(super) fn local_outputs(bundle: &ResultBundle) -> Option<&[OutputEvidence]> {
    bundle
        .materialized_outputs()
        .filter(|outputs| all_local(outputs))
}

pub(super) fn checked_local_outputs(bundle: &ResultBundle) -> Option<&[OutputEvidence]> {
    bundle
        .checked_materialized_outputs()
        .filter(|outputs| all_local(outputs))
}

fn all_local(outputs: &[OutputEvidence]) -> bool {
    outputs.iter().all(|o| {
        matches!(&o.coverage, Coverage::Materialized(reference) if reference.s3_object().is_none())
    })
}

impl SqliteTaskStore {
    /// Verify both evidence halves outside SQL, then accept them together.
    /// The verifier is read-only and must confirm the original destination
    /// operation; this command never applies or retries it.
    #[cfg(target_os = "linux")]
    #[allow(clippy::too_many_arguments)]
    pub fn complete_local_combined_consumption(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        confirmation: &flow_model::native_consumption::ConsumptionConfirmation,
        verify: impl FnOnce(
            &flow_model::native_consumption::ConsumptionConfirmation,
        ) -> std::result::Result<(), flow_model::Error>,
        artifacts: &crate::native_artifacts::LocalArtifacts,
        byte_limit: u64,
        deadline: std::time::Instant,
    ) -> Result<Receipt> {
        require(
            valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && completion.status == OutcomeStatus::Succeeded
                && local_outputs(bundle).is_some(),
        )?;
        if lookup(&self.conn, &self.deployment.namespace, &completion.commit)?.is_none() {
            {
                let tx = self.conn.unchecked_transaction()?;
                require_active(&tx, &self.deployment)?;
                let fence = &completion.fence;
                active_deadline(&tx, &self.deployment, fence, now(&tx)?)?;
                if super::dispatch_gate::gate(&tx, &fence.attempt)?
                    != Some(flow_model::native_dispatch_gate::DispatchGate::Authorized)
                {
                    return Err(Rejection::Conflict.into());
                }
                let raw = consumption::read_combined_plan(&tx, &fence.invocation)?
                    .ok_or(Rejection::Conflict)?;
                let contract = consumption::checked_combined_plan(
                    &tx,
                    &self.deployment.namespace,
                    &fence.invocation,
                    &raw,
                )?;
                if contract
                    .outcome_digest(confirmation, bundle)
                    .ok()
                    .as_deref()
                    != Some(&completion.outcome)
                {
                    return Err(Rejection::Conflict.into());
                }
                tx.commit()?;
            }
            verify_local_outputs(bundle, artifacts, byte_limit, deadline)?;
            verify(confirmation).map_err(|_| {
                CommandError::Selection(flow_model::Error("DESTINATION_CONFIRMATION_FAILED"))
            })?;
            if std::time::Instant::now() >= deadline {
                return Err(CommandError::Artifact(flow_model::Error(
                    "DEADLINE_EXCEEDED",
                )));
            }
        }
        self.complete_evidence(completion, Some(bundle), None, Some(confirmation))
    }

    /// Pin required artifact-producing outputs and trusted operational scopes
    /// before dispatch. An opaque slice key participates in write exclusion;
    /// it does not author a partition definition or mapping.
    pub fn submit_materialized_outputs(
        &mut self,
        invocation: &Invocation,
        contract: &MaterializedOutputContract,
    ) -> Result<()> {
        self.submit_materialized(invocation, contract, None)
    }

    /// Pin required whole-asset materializations and checks of exact prior
    /// accepted subjects. Verdicts are evidence, not gates. This is a native
    /// standalone hold-only route, not a capture or installed-preview route.
    pub fn submit_checked_outputs(
        &mut self,
        invocation: &Invocation,
        contract: &CheckedOutputContract,
    ) -> Result<()> {
        #[cfg(target_os = "linux")]
        require(!matches!(
            invocation.id.run.as_str(),
            super::local_preview::RUN | super::preview_materialization::RUN
        ))?;
        require(
            invocation.loss_policy == LossPolicy::Hold
                && invocation.output_contract == contract.digest(),
        )?;
        let writes = contract
            .writes(&self.deployment.namespace)
            .map_err(|_| Rejection::Invalid)?;
        let raw = contract.canonical_json();
        let submit =
            Self::prepare_bound_submission(invocation, None, &[], Some(&writes), Some(&raw), None)?;
        self.write(|tx, deployment| {
            #[cfg(target_os = "linux")]
            if super::preview_materialization::exists(tx)? {
                return Err(Rejection::Conflict.into());
            }
            if !coverage::checked_subjects_match(
                tx,
                &invocation.id,
                &deployment.namespace,
                contract,
            )? {
                return Err(Rejection::Conflict.into());
            }
            submit(tx, deployment)
        })
    }

    /// Pin one indivisible materialization contract and its protected admission.
    /// The trusted planner resolves the full output set and stable repeat keys.
    /// Only an explicit protected claim can take this route; it is not the
    /// separately gated destination-consumption protocol.
    pub fn submit_protected_materialized_outputs(
        &mut self,
        invocation: &Invocation,
        contract: &MaterializedOutputContract,
        admission: &ProtectedAdmission,
    ) -> Result<()> {
        require(!contract.is_sliced())?;
        self.submit_protected_materialized(invocation, contract, admission)
    }

    // Exercise the existing protected submission transaction without exposing
    // sliced protected admission to library or installed callers.
    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn submit_protected_sliced_fixture(
        &mut self,
        invocation: &Invocation,
        contract: &MaterializedOutputContract,
        admission: &ProtectedAdmission,
    ) -> Result<()> {
        use flow_model::protected_admission::WriteScope;

        require(
            contract.is_sliced()
                && coverage::standalone_output_id(&invocation.id)
                && admission.applications().is_empty()
                && matches!(
                    admission.writes().scopes(),
                    [WriteScope::Asset {
                        partition: Some(_),
                        ..
                    }]
                ),
        )?;
        self.submit_protected_materialized(invocation, contract, admission)
    }

    fn submit_protected_materialized(
        &mut self,
        invocation: &Invocation,
        contract: &MaterializedOutputContract,
        admission: &ProtectedAdmission,
    ) -> Result<()> {
        let writes = contract
            .writes(&self.deployment.namespace)
            .map_err(|_| Rejection::Invalid)?;
        require(invocation.output_contract == contract.digest() && admission.writes() == &writes)?;
        self.submit_bound(
            invocation,
            None,
            &[],
            Some(&writes),
            Some(&contract.canonical_json()),
            Some(placement::CompletionPin::Protected(
                &admission.binding_pin(),
            )),
        )
    }

    /// Pin the required outputs and the expected source revision together.
    pub fn submit_capture_batch(
        &mut self,
        invocation: &Invocation,
        contract: &MaterializedOutputContract,
        source: &str,
        expected_revision: i64,
    ) -> Result<()> {
        let pin =
            EmptyCapture::contract_for(source, expected_revision).ok_or(Rejection::Invalid)?;
        self.submit_materialized(invocation, contract, Some(&pin))
    }

    fn submit_materialized(
        &mut self,
        invocation: &Invocation,
        contract: &MaterializedOutputContract,
        capture_pin: Option<&str>,
    ) -> Result<()> {
        require(
            invocation.output_contract == contract.digest()
                && (!contract.is_sliced()
                    || (capture_pin.is_none() && coverage::standalone_output_id(&invocation.id))),
        )?;
        let writes = contract
            .writes(&self.deployment.namespace)
            .map_err(|_| Rejection::Invalid)?;
        self.submit_bound(
            invocation,
            None,
            &[],
            Some(&writes),
            Some(&contract.canonical_json()),
            capture_pin.map(super::placement::CompletionPin::Capture),
        )
    }

    /// Verify and sync every local object before atomically accepting its reference.
    /// The byte limit covers the whole proposal. Use the configured immutable CAS.
    #[cfg(target_os = "linux")]
    pub fn complete_local_materializations(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        artifacts: &crate::native_artifacts::LocalArtifacts,
        byte_limit: u64,
        deadline: std::time::Instant,
    ) -> Result<Receipt> {
        self.complete_local_batch(completion, bundle, artifacts, byte_limit, deadline, None)
    }

    /// Accept the verified nonempty batch and advance its source atomically.
    #[cfg(target_os = "linux")]
    pub fn complete_local_capture_batch(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        capture: &EmptyCapture,
        artifacts: &crate::native_artifacts::LocalArtifacts,
        byte_limit: u64,
        deadline: std::time::Instant,
    ) -> Result<Receipt> {
        self.complete_local_batch(
            completion,
            bundle,
            artifacts,
            byte_limit,
            deadline,
            Some(capture),
        )
    }

    #[cfg(target_os = "linux")]
    fn complete_local_batch(
        &mut self,
        completion: &Completion,
        bundle: &ResultBundle,
        artifacts: &crate::native_artifacts::LocalArtifacts,
        byte_limit: u64,
        deadline: std::time::Instant,
        capture: Option<&EmptyCapture>,
    ) -> Result<Receipt> {
        require(completion.fence.invocation.run != super::preview_materialization::monthly::RUN)?;
        let digest = bundle.outcome_digest();
        let expected = match capture {
            Some(capture) => capture
                .batch_outcome_digest(&digest)
                .ok_or(Rejection::Invalid)?,
            None => digest,
        };
        require(
            valid_fence(&completion.fence)
                && valid_key(&completion.commit)
                && bundle.workspace() == self.deployment.namespace
                && bundle.status() == completion.status
                && expected == completion.outcome
                && (local_outputs(bundle).is_some()
                    || (capture.is_none() && checked_local_outputs(bundle).is_some()))
                && (completion.fence.invocation.run != super::preview_materialization::RUN
                    || (capture.is_none()
                        && super::preview_materialization::preview_outputs(bundle).is_some()
                        && !super::preview_materialization::standalone_coverage_route(
                            &self.conn,
                            &completion.fence.invocation,
                        )?)),
        )?;
        let mapped = capture.is_none()
            && completion.fence.invocation.run == super::local_preview::RUN
            && super::mapped_window_sink::present(&self.conn)?;
        if lookup(&self.conn, &self.deployment.namespace, &completion.commit)?.is_none() {
            let limit = if mapped {
                byte_limit.min(super::mapped_window_sink::MAX_OUTPUT_BYTES)
            } else {
                byte_limit
            };
            verify_local_outputs(bundle, artifacts, limit, deadline)?;
        }
        // Mapped sinks and ordinary asset tasks accept only verified bytes.
        if mapped
            || (capture.is_none() && completion.fence.invocation.run == super::local_preview::RUN)
        {
            return self.complete_with(completion, Some(bundle), None, None, true, None, None);
        }
        self.complete_prepared(completion, Some(bundle), capture)
    }

    /// Read a commit's accepted materializations without storage I/O. Their
    /// identities distinguish publication from byte identity and logical change.
    pub fn materializations(&self, commit: &str) -> Result<Vec<NativeMaterialization>> {
        let Some(bundle) = self.lookup_bundle(commit)? else {
            return Ok(Vec::new());
        };
        Ok(NativeMaterialization::from_accepted_bundle(commit, &bundle))
    }

    /// Read accepted check verdicts by commit without consulting artifact bytes
    /// or any separately mutable projection. Works while the deployment is inactive.
    pub fn checks(&self, commit: &str) -> Result<Vec<ProposedCheck>> {
        let Some(bundle) = self.lookup_bundle(commit)? else {
            return Ok(Vec::new());
        };
        match bundle.proposal() {
            ProposedOutcome::Succeeded { checks, .. } => Ok(checks.clone()),
            ProposedOutcome::Failed => Ok(Vec::new()),
        }
    }
}

#[cfg(target_os = "linux")]
pub(super) fn verify_local_outputs(
    bundle: &ResultBundle,
    artifacts: &crate::native_artifacts::LocalArtifacts,
    byte_limit: u64,
    deadline: std::time::Instant,
) -> Result<()> {
    let mut remaining = byte_limit;
    for reference in bundle.artifacts() {
        remaining = remaining
            .checked_sub(reference.byte_count())
            .ok_or(CommandError::Artifact(flow_model::Error("RESOURCE_LIMIT")))?;
    }
    for reference in bundle.artifacts() {
        artifacts
            .verify_durable(reference, reference.byte_count(), deadline)
            .map_err(CommandError::Artifact)?;
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
