//! Exact input-consumption identities and a destination evidence envelope.
//! This model does not authenticate receipts or grant execution authority.

use crate::{
    Error,
    identity::blob_digest,
    native_selection::CaptureSelection,
    native_task::{valid_digest, valid_key},
};
use serde::Serialize;
use std::{collections::BTreeSet, num::NonZeroU64};

const INVALID: Error = Error("INVALID_CONSUMPTION_EVIDENCE");
const MISMATCH: Error = Error("CONSUMPTION_SELECTION_MISMATCH");

/// Stable progress domain. Policy, schema reader, operation, page and attempt
/// are not part of this key: changing them cannot erase prior progress.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct ConsumptionScope {
    namespace: String,
    consumer: String,
    target: String,
    target_incarnation: String,
    generation: NonZeroU64,
}

impl ConsumptionScope {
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
    Ok(blob_digest(
        format!(
            "rustflow/consumption-contract/v1\0{operation}\0{}",
            selection.digest()
        )
        .as_bytes(),
    ))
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumptionConfirmation {
    scope: ConsumptionScope,
    operation: String,
    selection_digest: String,
    receipt_digest: String,
    applied: Vec<String>,
    changed_rows: u64,
}

impl ConsumptionConfirmation {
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
