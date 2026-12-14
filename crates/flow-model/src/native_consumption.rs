//! Exact input-consumption identities and a destination evidence envelope.
//! This model does not authenticate receipts or grant execution authority.

use crate::{
    Error,
    identity::blob_digest,
    native_selection::CaptureSelection,
    native_task::{valid_digest, valid_key},
    protected_admission::{
        ApplicationBinding, ExactInputVersion, InputVersionKind, MAX_APPLICATIONS,
        OperationBinding, ProtectedAdmission, StableKey, WriteSet, binding_pin,
    },
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, num::NonZeroU64};

const INVALID: Error = Error("INVALID_CONSUMPTION_EVIDENCE");
const MISMATCH: Error = Error("CONSUMPTION_SELECTION_MISMATCH");

/// An unresolved protected consumption attempt and the exact original
/// destination intent. This is a read snapshot, not a fence or a permit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldConsumption {
    pub hold: crate::native_hold::HoldDetails,
    pub intent: ProtectedConsumptionIntent,
}

/// Operator request to accept a verified original destination result. This
/// request is not evidence of authenticity or permission to dispatch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconcileConsumption {
    pub authority: crate::native_task::Deployment,
    pub held: HeldConsumption,
    pub actor: StableKey,
    pub reason: StableKey,
    pub commit: StableKey,
    pub confirmation: ConsumptionConfirmation,
}

impl ReconcileConsumption {
    pub fn is_valid(&self) -> bool {
        let hold = &self.held.hold.summary;
        valid_key(&self.authority.incarnation)
            && self.held.hold.writes.namespace().as_str() == self.authority.namespace
            && self.held.intent.scope.namespace == self.authority.namespace
            && !self.held.hold.writes.scopes().is_empty()
            && hold.invocation.is_valid()
            && valid_key(&hold.attempt)
            && hold.epoch == 1
            && hold.generation > 0
            && !matches!(
                hold.reason,
                crate::native_hold::HoldReason::AcceptedFailure { .. }
            )
            && self.held.intent.matches_confirmation(&self.confirmation)
            && ConsumptionConfirmation::parse_retained(
                &self.confirmation.canonical_json(),
                &self.authority.namespace,
            )
            .is_ok()
    }

    /// Integrity binding for the entire audited decision, not a signature.
    pub fn audit_digest(&self, generation: i64) -> String {
        use crate::{native_hold::HoldReason, protected_admission::WriteScope};
        let hold = &self.held.hold.summary;
        let scopes: Vec<_> = self
            .held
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
        let prior = match hold.reason {
            HoldReason::PriorDispatchUnresolved => "held",
            HoldReason::CancelledAfterAdmission => "cancel_held",
            HoldReason::AcceptedFailure { .. } => "accepted_failure",
        };
        let bytes = serde_json::to_vec(&(
            "rustflow/reconciled-consumption/v1",
            &self.authority,
            &hold.invocation,
            &hold.attempt,
            hold.epoch,
            hold.generation,
            generation,
            prior,
            scopes,
            self.actor.as_str(),
            self.reason.as_str(),
            self.commit.as_str(),
            self.held.intent.canonical_json(),
            self.confirmation.outcome_digest(),
        ))
        .expect("serializable reconciliation evidence");
        blob_digest(&bytes)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReconciledConsumption {
    pub receipt: crate::native_task::Receipt,
    pub resolution_generation: i64,
}

/// Immutable historical decision, not current authority or a dispatch permit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumptionReconciliationRecord {
    pub authority: crate::native_task::Deployment,
    pub original: HeldConsumption,
    pub actor: StableKey,
    pub reason: StableKey,
    pub confirmation: ConsumptionConfirmation,
    pub result: ReconciledConsumption,
}

impl ConsumptionReconciliationRecord {
    /// Assemble the history view from an already validated retained audit.
    pub fn from_retained(request: ReconcileConsumption, result: ReconciledConsumption) -> Self {
        Self {
            authority: request.authority,
            original: request.held,
            actor: request.actor,
            reason: request.reason,
            confirmation: request.confirmation,
            result,
        }
    }
}

/// Passive reconciliation history; reads do not replay operator commands.
pub trait ConsumptionReconciliationHistory {
    type Error;

    fn lookup_consumption_reconciliation(
        &self,
        id: &crate::native_task::InvocationId,
    ) -> Result<Option<ConsumptionReconciliationRecord>, Self::Error>;
}

/// Trusted operator mutation. Verification runs outside the write transaction;
/// implementations must recheck the exact held reservation before writing.
pub trait ProtectedConsumptionReconciliation: ProtectedConsumptionHistory {
    /// Refuse inactive or stale deployment handles before destination I/O.
    /// The subsequent mutation must still recheck authority in its transaction.
    fn check_reconciliation_authority(&self) -> Result<(), Self::Error>;

    fn reconcile_consumption(
        &mut self,
        request: &ReconcileConsumption,
        verify: impl FnOnce(&ReconcileConsumption) -> bool,
    ) -> Result<ReconciledConsumption, Self::Error>;
}

/// Read-only recovery port, deliberately independent of worker commands.
/// Only an unreleased held or cancel-held attempt with a protected consumption
/// intent is eligible. An immutable accepted failure is not a candidate.
pub trait ProtectedConsumptionHistory {
    type Error;

    fn inspect_held_consumption(
        &self,
        id: &crate::native_task::InvocationId,
    ) -> Result<Option<HeldConsumption>, Self::Error>;
}

/// Native backend boundary for a trusted protected consumption runner.
/// A successful claim must be committed and bound to the entire supplied
/// intent. Plain protected tasks are not dispatchable through this interface.
pub trait ProtectedConsumptionCommands: crate::native_task::TaskCommands {
    fn plan_protected_inputs(
        &self,
        request: &crate::native_selection::CaptureSelectionRequest<'_>,
    ) -> Result<CaptureSelection, Self::Error>;

    fn claim_consumption(
        &mut self,
        id: &crate::native_task::InvocationId,
        worker: &str,
        lease_ms: u32,
        admission: &ProtectedAdmission,
        intent: &ProtectedConsumptionIntent,
    ) -> Result<Option<crate::native_task::Admission>, Self::Error>;

    fn confirm_consumption(
        &mut self,
        completion: &crate::native_task::Completion,
        request: &crate::native_selection::CaptureSelectionRequest<'_>,
        evidence: &DestinationEvidence<'_>,
        verify: impl FnOnce(&ConsumptionConfirmation) -> Result<(), Error>,
    ) -> Result<crate::native_task::Receipt, Self::Error>;
}

/// A reservation is not a grant. Only a fresh affirmative response from
/// authorization permits dispatch; false or any error must not contact the destination.
pub trait GatedConsumptionCommands: ProtectedConsumptionCommands {
    fn reserve_gated_consumption(
        &mut self,
        id: &crate::native_task::InvocationId,
        worker: &str,
        lease_ms: u32,
        admission: &ProtectedAdmission,
        intent: &ProtectedConsumptionIntent,
    ) -> Result<Option<crate::native_task::Fence>, Self::Error>;

    fn authorize_gated_dispatch(
        &mut self,
        fence: &crate::native_task::Fence,
    ) -> Result<bool, Self::Error>;
}

#[cfg(test)]
mod protected_key_tests {
    use super::*;

    #[test]
    fn reconciliation_binds_original_hold_and_distinguishes_current_authority() {
        use crate::{
            native_hold::{HoldDetails, HoldReason, HoldSummary},
            native_task::{Deployment, InvocationId},
            protected_admission::WriteScope,
        };
        let key = |value| StableKey::new(value).unwrap();
        let scope =
            ConsumptionScope::new("space", "consumer", "target", "original", NonZeroU64::MIN)
                .unwrap();
        let selection = blob_digest(b"selection");
        let inputs = vec![format!("materialization:sha256:{}", "a".repeat(64))];
        let request = ReconcileConsumption {
            authority: Deployment {
                namespace: "space".into(),
                incarnation: "restored".into(),
            },
            held: HeldConsumption {
                hold: HoldDetails {
                    summary: HoldSummary {
                        invocation: InvocationId {
                            run: "run".into(),
                            revision: "rev".into(),
                            task: "load".into(),
                        },
                        attempt: "old".into(),
                        epoch: 1,
                        generation: 4,
                        reason: HoldReason::PriorDispatchUnresolved,
                    },
                    writes: WriteSet::new(key("space"), &[WriteScope::Resource(key("target"))])
                        .unwrap(),
                },
                intent: ProtectedConsumptionIntent {
                    scope: scope.clone(),
                    operation: "load".into(),
                    selection: selection.clone(),
                    inputs: inputs.clone(),
                },
            },
            actor: key("operator"),
            reason: key("verified"),
            commit: key("resolved"),
            confirmation: ConsumptionConfirmation {
                scope,
                operation: "load".into(),
                selection_digest: selection,
                receipt_digest: blob_digest(b"receipt"),
                applied: inputs,
                changed_rows: 0,
            },
        };
        assert!(request.is_valid());
        let digest = request.audit_digest(5);
        assert_ne!(digest, request.audit_digest(6));
        let mut changed = request;
        changed.authority.incarnation = "another".into();
        assert_ne!(digest, changed.audit_digest(5));
        changed.confirmation.operation = "different".into();
        assert!(!changed.is_valid());
    }

    #[test]
    fn retained_intent_detects_changed_progress_scope() {
        let intent = ProtectedConsumptionIntent {
            scope: ConsumptionScope::new(
                "space",
                "consumer",
                "target",
                "incarnation-1",
                NonZeroU64::MIN,
            )
            .unwrap(),
            operation: "op".into(),
            selection: blob_digest(b"selection"),
            inputs: vec![format!("materialization:sha256:{}", "a".repeat(64))],
        };
        let raw = intent.canonical_json();
        let receipt = blob_digest(b"terminal receipt");
        let confirmation = ConsumptionConfirmation::for_intent(&intent, &receipt, 1).unwrap();
        assert!(intent.matches_confirmation(&confirmation));
        assert_eq!(confirmation.receipt_digest(), receipt);
        assert!(ConsumptionConfirmation::for_intent(&intent, "invalid", 1).is_err());
        assert_eq!(
            ProtectedConsumptionIntent::parse_retained(&raw, "space").unwrap(),
            intent
        );
        assert!(
            ProtectedConsumptionIntent::parse_retained(
                &raw.replace("incarnation-1", "incarnation-2"),
                "space"
            )
            .is_err()
        );
    }

    #[test]
    fn protected_keys_ignore_target_replacement_but_not_authorized_generation() {
        let inputs = [
            format!("materialization:sha256:{}", "a".repeat(64)),
            format!("materialization:sha256:{}", "b".repeat(64)),
        ];
        let scope = |target_incarnation, generation| {
            ConsumptionScope::new(
                "space",
                "consumer",
                "target",
                target_incarnation,
                generation,
            )
            .unwrap()
        };
        let original = scope("first", NonZeroU64::MIN);
        let replacement = scope("second", NonZeroU64::MIN);
        let advanced = scope("second", NonZeroU64::new(2).unwrap());
        let (_, applications) = original
            .protected_keys("operation-1", inputs.iter().map(String::as_str))
            .unwrap();
        let (_, regrouped) = replacement
            .protected_keys("operation-2", std::iter::once(inputs[1].as_str()))
            .unwrap();
        let (_, reprocessed) = advanced
            .protected_keys("operation-2", std::iter::once(inputs[1].as_str()))
            .unwrap();
        assert_eq!(applications[1].digest(), regrouped[0].digest());
        assert_ne!(applications[1].digest(), reprocessed[0].digest());
        assert!(
            original
                .protected_keys("operation-1", std::iter::repeat_n(inputs[0].as_str(), 2))
                .is_err()
        );
    }
}

/// Stable progress domain. Policy, schema reader, operation, page and attempt
/// are not part of this key: changing them cannot erase prior progress.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ConsumptionScope {
    namespace: String,
    consumer: String,
    target: String,
    target_incarnation: String,
    generation: NonZeroU64,
}

impl ConsumptionScope {
    pub fn is_valid(&self) -> bool {
        [
            &self.namespace,
            &self.consumer,
            &self.target,
            &self.target_incarnation,
        ]
        .into_iter()
        .all(|key| valid_key(key))
    }

    pub fn is_in_namespace(&self, namespace: &str) -> bool {
        self.namespace == namespace
    }

    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    pub fn target(&self) -> &str {
        &self.target
    }

    pub fn consumer(&self) -> &str {
        &self.consumer
    }

    fn protected_keys<'a>(
        &self,
        operation: &str,
        inputs: impl Iterator<Item = &'a str>,
    ) -> Result<(OperationBinding, Vec<ApplicationBinding>), Error> {
        let namespace = StableKey::new(&self.namespace)?;
        let consumer = StableKey::new(&self.consumer)?;
        let operation = OperationBinding {
            namespace: namespace.clone(),
            operation: StableKey::new(operation)?,
        };
        let mut applications = Vec::new();
        let mut seen = BTreeSet::new();
        for id in inputs {
            if applications.len() == MAX_APPLICATIONS || !seen.insert(id) {
                return Err(INVALID);
            }
            applications.push(ApplicationBinding {
                namespace: namespace.clone(),
                consumer: consumer.clone(),
                processing_generation: self.generation,
                input: ExactInputVersion::new(InputVersionKind::Materialization, id)?,
            });
        }
        if applications.is_empty() {
            return Err(INVALID);
        }
        Ok((operation, applications))
    }
    pub fn new(
        namespace: &str,
        consumer: &str,
        target: &str,
        target_incarnation: &str,
        generation: NonZeroU64,
    ) -> Result<Self, Error> {
        if ![namespace, consumer, target, target_incarnation]
            .into_iter()
            .all(valid_key)
        {
            return Err(INVALID);
        }
        Ok(Self {
            namespace: namespace.into(),
            consumer: consumer.into(),
            target: target.into(),
            target_incarnation: target_incarnation.into(),
            generation,
        })
    }

    pub fn digest(&self) -> String {
        // Only bounded validated keys and canonical integer formatting.
        blob_digest(
            format!(
                "rustflow/consumption-scope/v1\0{}\0{}\0{}\0{}\0{}",
                self.namespace,
                self.consumer,
                self.target,
                self.target_incarnation,
                self.generation
            )
            .as_bytes(),
        )
    }

    /// Identity of one exact input application, independent of regrouping.
    pub fn application_digest(&self, materialization: &str) -> Result<String, Error> {
        crate::asset::content_ref(materialization, "materialization").map_err(|_| INVALID)?;
        Ok(blob_digest(
            format!(
                "rustflow/consumption-application/v1\0{}\0{materialization}",
                self.digest()
            )
            .as_bytes(),
        ))
    }
}

/// Bind a stable destination operation to the exact input plan before dispatch.
pub fn contract_digest(selection: &CaptureSelection, operation: &str) -> Result<String, Error> {
    if !valid_key(operation) || selection.batches().is_empty() {
        return Err(INVALID);
    }
    Ok(binding_digest(selection.digest(), operation))
}

/// Derive protected admission from the exact accepted materializations in a
/// selection. The trusted planner authorizes the stable logical consumer,
/// destination operation and processing generation, and resolves the writes.
/// Target incarnation, selection grouping and policy never reset repeat keys.
pub fn protected_admission(
    selection: &CaptureSelection,
    operation: &str,
    writes: WriteSet,
) -> Result<ProtectedAdmission, Error> {
    let (operation, applications) = selection.scope().protected_keys(
        operation,
        selection
            .batches()
            .iter()
            .flat_map(|batch| &batch.batch.materializations)
            .map(|item| item.id.as_str()),
    )?;
    ProtectedAdmission::new(operation, &applications, writes)
}

fn binding_digest(selection: &str, operation: &str) -> String {
    blob_digest(format!("rustflow/consumption-contract/v1\0{operation}\0{selection}").as_bytes())
}

/// Bounded claim-time evidence for a store-read exact protected selection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtectedConsumptionIntent {
    scope: ConsumptionScope,
    operation: String,
    selection: String,
    inputs: Vec<String>,
}

impl ProtectedConsumptionIntent {
    pub const MAX_BYTES: usize = 24 * 1024;

    pub fn for_selection(selection: &CaptureSelection, operation: &str) -> Result<Self, Error> {
        let inputs: Vec<_> = selection
            .batches()
            .iter()
            .flat_map(|batch| &batch.batch.materializations)
            .take(MAX_APPLICATIONS + 1)
            .map(|item| item.id.clone())
            .collect();
        let intent = Self {
            scope: selection.scope().clone(),
            operation: operation.into(),
            selection: selection.digest().into(),
            inputs,
        };
        intent.binding_pin()?;
        Ok(intent)
    }

    /// Build an exact one-input declaration from an accepted materialization.
    /// The native caller must verify the receipt and authenticate the selection
    /// and operation before submitting it.
    pub fn for_staged_materialization(
        scope: &ConsumptionScope,
        operation: &str,
        selection: &str,
        input: &str,
    ) -> Result<Self, Error> {
        if !valid_digest(selection) {
            return Err(INVALID);
        }
        let intent = Self {
            scope: scope.clone(),
            operation: operation.into(),
            selection: selection.into(),
            inputs: vec![input.into()],
        };
        Self::parse_retained(&intent.canonical_json(), &scope.namespace)
    }

    pub fn admission(&self, writes: WriteSet) -> Result<ProtectedAdmission, Error> {
        let (operation, applications) = self
            .scope
            .protected_keys(&self.operation, self.inputs.iter().map(String::as_str))?;
        ProtectedAdmission::new(operation, &applications, writes)
    }

    pub fn canonical_json(&self) -> String {
        #[derive(Serialize)]
        struct Retained<'a> {
            #[serde(flatten)]
            intent: &'a ProtectedConsumptionIntent,
            digest: String,
        }
        let body = serde_json::to_vec(&("rustflow/protected-consumption-intent/v1", self))
            .expect("bounded protected consumption intent");
        serde_json::to_string(&Retained {
            intent: self,
            digest: blob_digest(&body),
        })
        .expect("bounded retained intent")
    }

    pub fn parse_retained(raw: &str, namespace: &str) -> Result<Self, Error> {
        if raw.len() > Self::MAX_BYTES {
            return Err(INVALID);
        }
        let intent: Self = serde_json::from_str(raw).map_err(|_| INVALID)?;
        if intent.scope.namespace != namespace
            || !valid_digest(&intent.selection)
            || ![&intent.scope.target, &intent.scope.target_incarnation]
                .into_iter()
                .all(|v| valid_key(v))
            || intent.canonical_json() != raw
        {
            return Err(INVALID);
        }
        intent.binding_pin()?;
        Ok(intent)
    }

    pub fn scope_digest(&self) -> String {
        self.scope.digest()
    }
    pub fn scope(&self) -> &ConsumptionScope {
        &self.scope
    }
    pub fn operation(&self) -> &str {
        &self.operation
    }
    pub fn inputs(&self) -> &[String] {
        &self.inputs
    }
    pub fn selection_digest(&self) -> &str {
        &self.selection
    }
    pub fn contract_digest(&self) -> String {
        binding_digest(&self.selection, &self.operation)
    }

    pub fn binding_pin(&self) -> Result<String, Error> {
        let (operation, keys) = self
            .scope
            .protected_keys(&self.operation, self.inputs.iter().map(String::as_str))?;
        Ok(binding_pin(&operation, &keys))
    }

    pub fn matches_confirmation(&self, confirmation: &ConsumptionConfirmation) -> bool {
        self.scope == confirmation.scope
            && self.operation == confirmation.operation
            && self.selection == confirmation.selection_digest
            && self.inputs == confirmation.applied
    }
}

/// Trusted planning pins for consumption and a complete native output set.
/// Constructing this value grants neither dispatch nor acceptance authority.
pub struct CombinedConsumptionContract {
    intent: ProtectedConsumptionIntent,
    outputs: crate::result_bundle::MaterializedOutputContract,
    writes: WriteSet,
}

impl CombinedConsumptionContract {
    pub fn outputs(&self) -> &crate::result_bundle::MaterializedOutputContract {
        &self.outputs
    }

    pub fn for_selection(
        selection: &CaptureSelection,
        operation: &str,
        outputs: &crate::result_bundle::MaterializedOutputContract,
        writes: &WriteSet,
    ) -> Result<Self, Error> {
        let intent = ProtectedConsumptionIntent::for_selection(selection, operation)?;
        if outputs.writes(&intent.scope.namespace)? != *writes {
            return Err(INVALID);
        }
        Ok(Self {
            intent,
            outputs: outputs.clone(),
            writes: writes.clone(),
        })
    }

    pub fn intent(&self) -> &ProtectedConsumptionIntent {
        &self.intent
    }

    pub fn writes(&self) -> &WriteSet {
        &self.writes
    }

    /// Bind the full intent (including destination incarnation) and all slots.
    pub fn digest(&self) -> String {
        blob_digest(
            format!(
                "rustflow/combined-consumption-contract/v1\0{}\0{}",
                self.intent.canonical_json(),
                self.outputs.digest()
            )
            .as_bytes(),
        )
    }

    /// Bind both evidence halves. Neither half alone can represent success.
    /// This does not verify destination durability or artifact bytes.
    pub fn outcome_digest(
        &self,
        confirmation: &ConsumptionConfirmation,
        bundle: &crate::result_bundle::ResultBundle,
    ) -> Result<String, Error> {
        if !self.intent.matches_confirmation(confirmation)
            || bundle.workspace() != self.writes.namespace().as_str()
            || !self.outputs.matches(bundle)
        {
            return Err(INVALID);
        }
        Ok(blob_digest(
            format!(
                "rustflow/combined-consumption-outcome/v1\0{}\0{}\0{}",
                self.digest(),
                confirmation.outcome_digest(),
                bundle.outcome_digest()
            )
            .as_bytes(),
        ))
    }
}

/// Evidence reported by a trusted destination adapter after apply/dedup or
/// original-operation lookup. This is not by itself proof of a destination commit.
/// Keep raw receipts and credentials out of this envelope.
pub struct DestinationEvidence<'a> {
    pub scope: &'a ConsumptionScope,
    pub operation: &'a str,
    pub selection_digest: &'a str,
    pub receipt_digest: &'a str,
    pub applied: &'a [String],
    /// Zero is valid: a confirmed no-op still consumed its exact inputs.
    pub changed_rows: u64,
}

/// Immutable, structurally validated confirmation. Persisting this requires
/// trusted evidence and native arbitration; creating it does neither.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumptionConfirmation {
    scope: ConsumptionScope,
    operation: String,
    selection_digest: String,
    receipt_digest: String,
    applied: Vec<String>,
    changed_rows: u64,
}

impl ConsumptionConfirmation {
    /// Construct the envelope from an exact retained intent, for a trusted
    /// destination that recorded its effects and receipt in one transaction.
    /// This does not authenticate the receipt.
    pub fn for_intent(
        intent: &ProtectedConsumptionIntent,
        receipt_digest: &str,
        changed_rows: u64,
    ) -> Result<Self, Error> {
        if !valid_digest(receipt_digest) {
            return Err(INVALID);
        }
        ProtectedConsumptionIntent::parse_retained(
            &intent.canonical_json(),
            &intent.scope.namespace,
        )?;
        Ok(Self {
            scope: intent.scope.clone(),
            operation: intent.operation.clone(),
            selection_digest: intent.selection.clone(),
            receipt_digest: receipt_digest.into(),
            applied: intent.inputs.clone(),
            changed_rows,
        })
    }
    /// Exact application keys, including for confirmation-only work. Unlike
    /// protected admission, confirmation-only pages need not fit MAX_APPLICATIONS.
    pub fn application_keys(&self) -> Result<Vec<String>, Error> {
        let namespace = StableKey::new(&self.scope.namespace)?;
        let consumer = StableKey::new(&self.scope.consumer)?;
        self.applied
            .iter()
            .map(|id| {
                Ok(ApplicationBinding {
                    namespace: namespace.clone(),
                    consumer: consumer.clone(),
                    processing_generation: self.scope.generation,
                    input: ExactInputVersion::new(InputVersionKind::Materialization, id)?,
                }
                .digest())
            })
            .collect()
    }
    pub fn for_selection(
        selection: &CaptureSelection,
        evidence: &DestinationEvidence<'_>,
    ) -> Result<Self, Error> {
        if !valid_key(evidence.operation)
            || !valid_digest(evidence.selection_digest)
            || !valid_digest(evidence.receipt_digest)
            || evidence.applied.is_empty()
        {
            return Err(INVALID);
        }
        if selection.scope() != evidence.scope
            || selection.digest() != evidence.selection_digest
            || !selection
                .batches()
                .iter()
                .flat_map(|batch| &batch.batch.materializations)
                .map(|m| m.id.as_str())
                .eq(evidence.applied.iter().map(String::as_str))
        {
            return Err(MISMATCH);
        }
        if evidence.applied.iter().collect::<BTreeSet<_>>().len() != evidence.applied.len() {
            return Err(INVALID);
        }
        Ok(Self {
            scope: evidence.scope.clone(),
            operation: evidence.operation.into(),
            selection_digest: evidence.selection_digest.into(),
            receipt_digest: evidence.receipt_digest.into(),
            applied: evidence.applied.to_vec(),
            changed_rows: evidence.changed_rows,
        })
    }

    /// Stable native outcome digest; distinct from the receipt and plan digests.
    pub fn outcome_digest(&self) -> String {
        let encoded = serde_json::to_vec(&(
            "rustflow/consumption-confirmation/v1",
            &self.scope,
            &self.operation,
            &self.selection_digest,
            &self.receipt_digest,
            &self.applied,
            self.changed_rows,
        ))
        .expect("bounded serializable confirmation fields");
        blob_digest(&encoded)
    }

    pub fn contract_digest(&self) -> String {
        binding_digest(&self.selection_digest, &self.operation)
    }

    /// Reconstruct the protected pin for this exact confirmed input set.
    pub fn protected_binding_pin(&self) -> Result<String, Error> {
        let (operation, applications) = self
            .scope
            .protected_keys(&self.operation, self.applied.iter().map(String::as_str))?;
        Ok(binding_pin(&operation, &applications))
    }

    pub fn canonical_json(&self) -> String {
        serde_json::to_string(self).expect("serializable confirmation")
    }

    /// Validate persisted shape only, not authenticity or referential integrity.
    pub fn parse_retained(raw: &str, namespace: &str) -> Result<Self, Error> {
        if raw.len() > 192 * 1024 {
            return Err(INVALID);
        }
        let value: Self = serde_json::from_str(raw).map_err(|_| INVALID)?;
        let scope = &value.scope;
        if scope.namespace != namespace
            || ![
                &scope.namespace,
                &scope.consumer,
                &scope.target,
                &scope.target_incarnation,
                &value.operation,
            ]
            .into_iter()
            .all(|v| valid_key(v))
            || !valid_digest(&value.selection_digest)
            || !valid_digest(&value.receipt_digest)
            || !(1..=2048).contains(&value.applied.len())
            || value
                .applied
                .iter()
                .any(|id| crate::asset::content_ref(id, "materialization").is_err())
            || value.applied.iter().collect::<BTreeSet<_>>().len() != value.applied.len()
            || value.canonical_json() != raw
        {
            return Err(INVALID);
        }
        Ok(value)
    }

    pub fn scope(&self) -> &ConsumptionScope {
        &self.scope
    }
    pub fn operation(&self) -> &str {
        &self.operation
    }
    pub fn selection_digest(&self) -> &str {
        &self.selection_digest
    }
    pub fn receipt_digest(&self) -> &str {
        &self.receipt_digest
    }
    pub fn applied(&self) -> &[String] {
        &self.applied
    }
    pub fn changed_rows(&self) -> u64 {
        self.changed_rows
    }
}
