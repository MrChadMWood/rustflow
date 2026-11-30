//! Structural validation for an exact combined reconciliation; no I/O or authority.
use crate::{
    Error,
    identity::blob_digest,
    native_consumption::{CombinedConsumptionContract, ConsumptionConfirmation},
    native_dispatch_gate::DispatchGate,
    native_hold::{HoldDetails, HoldReason},
    native_task::{Deployment, valid_digest, valid_key},
    protected_admission::{StableKey, WriteScope},
    result_bundle::ResultBundle,
};

const INVALID: Error = Error("INVALID_COMBINED_RECONCILIATION");

/// A trusted operator proposes accepting original held work, not running it
/// again. The finality digest identifies independent read-only evidence that
/// the original operation has finished and cannot produce late effects. It
/// is not a receipt, signature, or proof that needs no further verification.
pub struct ReconcileCombinedConsumption {
    pub authority: Deployment,
    pub hold: HoldDetails,
    pub contract_digest: String,
    pub actor: StableKey,
    pub reason: StableKey,
    pub commit: StableKey,
    pub confirmation: ConsumptionConfirmation,
    pub bundle: ResultBundle,
    pub finality_digest: String,
}

/// Structurally matched proposal. Authentication, finality, original output
/// provenance and durable local bytes require independent trusted checks.
pub struct ValidatedCombinedReconciliation<'a> {
    request: &'a ReconcileCombinedConsumption,
    outcome: String,
}

impl ReconcileCombinedConsumption {
    /// Match the exact live pins and refuse to replace an accepted failure.
    /// A writer must repeat this check under native arbitration after I/O.
    pub fn validate(
        &self,
        active: &Deployment,
        hold: &HoldDetails,
        gate: DispatchGate,
        contract: &CombinedConsumptionContract,
    ) -> Result<ValidatedCombinedReconciliation<'_>, Error> {
        let summary = &hold.summary;
        if &self.authority != active
            || !valid_key(&active.incarnation)
            || &self.hold != hold
            || &hold.writes != contract.writes()
            || hold.writes.namespace().as_str() != active.namespace
            || !summary.invocation.is_valid()
            || !valid_key(&summary.attempt)
            || summary.epoch != 1
            || summary.generation <= 0
            || matches!(summary.reason, HoldReason::AcceptedFailure { .. })
            || gate != DispatchGate::Authorized
            || self.contract_digest != contract.digest()
            || !valid_digest(&self.finality_digest)
            || !valid_digest(self.confirmation.receipt_digest())
            || self
                .bundle
                .artifacts()
                .any(|artifact| artifact.s3_object().is_some())
        {
            return Err(INVALID);
        }
        let outcome = contract
            .outcome_digest(&self.confirmation, &self.bundle)
            .map_err(|_| INVALID)?;
        Ok(ValidatedCombinedReconciliation {
            request: self,
            outcome,
        })
    }
}

impl ValidatedCombinedReconciliation<'_> {
    pub fn outcome_digest(&self) -> &str {
        &self.outcome
    }

    /// Bind the decision to its later native resolution generation. A digest
    /// ensures exact replay comparison, not authenticity or commit status.
    pub fn audit_digest(&self, resolution_generation: i64) -> Result<String, Error> {
        let request = self.request;
        let hold = &request.hold.summary;
        if resolution_generation <= hold.generation {
            return Err(INVALID);
        }
        let reason = match hold.reason {
            HoldReason::PriorDispatchUnresolved => "held",
            HoldReason::CancelledAfterAdmission => "cancel_held",
            HoldReason::AcceptedFailure { .. } => return Err(INVALID),
        };
        let scopes: Vec<_> = request
            .hold
            .writes
            .scopes()
            .iter()
            .map(|scope| match scope {
                WriteScope::Asset { asset, partition } => (
                    "asset",
                    asset.as_str(),
                    partition.as_ref().map(StableKey::as_str),
                ),
                WriteScope::Resource(key) => ("resource", key.as_str(), None),
            })
            .collect();
        let bytes = serde_json::to_vec(&(
            "rustflow/reconciled-combined-consumption/v1",
            &request.authority,
            (
                &hold.invocation,
                &hold.attempt,
                hold.epoch,
                hold.generation,
                reason,
                scopes,
            ),
            ("authorized", resolution_generation),
            (
                request.actor.as_str(),
                request.reason.as_str(),
                request.commit.as_str(),
            ),
            (
                &request.contract_digest,
                &self.outcome,
                &request.finality_digest,
            ),
        ))
        .map_err(|_| INVALID)?;
        Ok(blob_digest(&bytes))
    }
}
