//! Read-only combined evidence verification for the dedicated SQLite inbox.
use super::unix_combined::CombinedReconciliationVerifier;
use crate::destination_inbox::InboxRecovery;
use flow_model::{
    Error,
    combined_reconciliation::ReconcileCombinedConsumption,
    identity::blob_digest,
    native_consumption::{ConsumptionConfirmation, ProtectedConsumptionIntent},
    native_hold::HoldDetails,
    native_task::valid_digest,
};
use flow_store::native_task::SqliteTaskStore;

const UNVERIFIED: Error = Error("COMBINED_ORIGINAL_EVIDENCE_UNVERIFIED");

/// Trusted independent source of original output provenance. Read the exact
/// original attempt's recorded bundle digest, not the proposed bundle or CAS
/// contents. The implementation must authenticate the producer attribution
/// and bind the original hold and contract. Missing or ambiguous evidence
/// must not be reconstructed from an operator's proposal.
pub trait OriginalOutputProvenance {
    fn lookup_original_bundle_digest(
        &mut self,
        hold: &HoldDetails,
        contract_digest: &str,
    ) -> Result<Option<String>, Error>;
}

/// Read the native producer record. Provision the store with
/// `SqliteTaskStore::open_read_only`; this adapter has no write methods.
pub struct SqliteOutputProvenance(SqliteTaskStore);

impl SqliteOutputProvenance {
    pub fn new(reader: SqliteTaskStore) -> Self {
        Self(reader)
    }
}

impl OriginalOutputProvenance for SqliteOutputProvenance {
    fn lookup_original_bundle_digest(
        &mut self,
        hold: &HoldDetails,
        contract_digest: &str,
    ) -> Result<Option<String>, Error> {
        self.0
            .lookup_combined_output_provenance(hold, contract_digest)
            .map_err(|_| UNVERIFIED)
    }
}

pub struct InboxCombinedVerifier<P> {
    inbox: InboxRecovery,
    intent: ProtectedConsumptionIntent,
    outputs: P,
}

impl<P: OriginalOutputProvenance> InboxCombinedVerifier<P> {
    /// The inbox, intent and provenance source come from trusted deployment
    /// configuration, not the operator selector or proposed evidence.
    pub fn new(inbox: InboxRecovery, intent: ProtectedConsumptionIntent, outputs: P) -> Self {
        Self {
            inbox,
            intent,
            outputs,
        }
    }
}

/// Identify an exact inbox finality assessment. Computing this digest does
/// not establish finality; verification requires a matching durable receipt.
pub fn inbox_finality_digest(
    intent: &ProtectedConsumptionIntent,
    confirmation: &ConsumptionConfirmation,
) -> String {
    blob_digest(
        format!(
            "rustflow/combined-inbox-finality/v1\0{}\0{}",
            intent.canonical_json(),
            confirmation.outcome_digest()
        )
        .as_bytes(),
    )
}

impl<P: OriginalOutputProvenance> CombinedReconciliationVerifier for InboxCombinedVerifier<P> {
    fn verify_original(&mut self, request: &ReconcileCombinedConsumption) -> Result<(), Error> {
        if !self.intent.matches_confirmation(&request.confirmation)
            || !valid_digest(&request.contract_digest)
            || request.finality_digest != inbox_finality_digest(&self.intent, &request.confirmation)
        {
            return Err(UNVERIFIED);
        }
        // Finality applies only where every destination write follows the
        // dedicated inbox's immutable terminal-operation contract.
        self.inbox
            .verify_exact_delivery(&self.intent, &request.hold.writes, &request.confirmation)
            .map_err(|_| UNVERIFIED)?;
        let original = self
            .outputs
            .lookup_original_bundle_digest(&request.hold, &request.contract_digest)
            .map_err(|_| UNVERIFIED)?;
        if original.as_deref() != Some(blob_digest(request.bundle.canonical_bytes()).as_str()) {
            return Err(UNVERIFIED);
        }
        Ok(())
    }
}
