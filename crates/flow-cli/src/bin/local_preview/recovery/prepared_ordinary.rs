//! Recovery evidence for one ordinary shared return. Not acceptance authority.

use flow_model::{
    Error, Limits,
    artifact_ref::ArtifactRef,
    identity, json,
    native_task::{Completion, Deployment, Receipt, valid_key},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
    worker,
};
use flow_store::native_artifacts::LocalArtifacts;
use flow_store_postgres::{Error as PostgresError, owned_control::Acceptance};
use serde::Deserialize;
use serde_json::{Value, json as object};
use std::time::Instant;

#[path = "prepared_ordinary/inventory.rs"]
pub(in crate::runner) mod inventory;

const FORMAT: &str = "ordinary-prepared-completion-v1";
const EPOCH: &str = "/fence/epoch";
const INVALID: Error = Error("INVALID_PREPARED_ORDINARY_COMPLETION");
const WIRE: Limits = Limits {
    bytes: 4096,
    nodes: 64,
    depth: 5,
    integer_digits: 19,
};

#[derive(Debug, PartialEq, Eq)]
pub(in crate::runner) struct PreparedOrdinary {
    completion: Completion,
    bundle: ResultBundle,
}

#[derive(Deserialize)]
struct Wire {
    format: String,
    completion: Value,
    bundle: Value,
}

impl PreparedOrdinary {
    pub(in crate::runner) fn envelope(&self) -> (&Completion, &ResultBundle) {
        (&self.completion, &self.bundle)
    }

    pub(in crate::runner) fn new(
        completion: Completion,
        bundle: ResultBundle,
    ) -> Result<Self, Error> {
        let fence = &completion.fence;
        let ordinary = matches!(bundle.proposal(), ProposedOutcome::Succeeded {
            returned: Some(ReturnValue::Artifact(reference)), outputs, checks,
        } if outputs.is_empty() && checks.is_empty() && reference.s3_object().is_some());
        if !ordinary
            || !valid_key(&completion.commit)
            || !valid_key(&fence.deployment.incarnation)
            || !fence.invocation.is_valid()
            || !valid_key(&fence.worker_incarnation)
            || !valid_key(&fence.attempt)
            || fence.epoch <= 0
            || bundle.workspace() != fence.deployment.namespace
            || bundle.status() != completion.status
            || bundle.outcome_digest() != completion.outcome
        {
            return Err(INVALID);
        }
        Ok(Self { completion, bundle })
    }

    pub(in crate::runner) fn canonical_bytes(&self) -> Result<Vec<u8>, Error> {
        let mut completion = serde_json::to_value(&self.completion).map_err(|_| INVALID)?;
        // The native epoch is i64; canonical structural JSON numbers cannot
        // cover that range, so the record uses a canonical decimal string.
        *completion.pointer_mut(EPOCH).ok_or(INVALID)? =
            Value::String(self.completion.fence.epoch.to_string());
        // Embed the existing canonical bundle, not a second result encoding.
        identity::canonical(
            &object!({
                "format": FORMAT,
                "completion": completion,
                "bundle": json::parse(self.bundle.canonical_bytes(), WIRE)?,
            }),
            WIRE,
        )
    }

    pub(in crate::runner) fn decode(bytes: &[u8]) -> Result<Self, Error> {
        let value = json::parse(bytes, WIRE)?;
        let Wire {
            format,
            mut completion,
            bundle,
        } = serde_json::from_value(value).map_err(|_| INVALID)?;
        if format != FORMAT {
            return Err(INVALID);
        }
        let epoch = completion.pointer_mut(EPOCH).ok_or(INVALID)?;
        let parsed = worker::unsigned(epoch.as_str().ok_or(INVALID)?).map_err(|_| INVALID)?;
        *epoch = Value::from(i64::try_from(parsed).map_err(|_| INVALID)?);
        let completion = serde_json::from_value(completion).map_err(|_| INVALID)?;
        let bundle = ResultBundle::parse(&identity::canonical(&bundle, WIRE)?)?;
        let prepared = Self::new(completion, bundle)?;
        // Reject normalization and ignored fields, including fields inside the
        // reused native serde types. The stored bytes must be the exact encoding.
        if prepared.canonical_bytes()? != bytes {
            return Err(INVALID);
        }
        Ok(prepared)
    }

    /// Durably install only envelope metadata. The caller must separately
    /// retain the returned pin in trusted operation inventory *before* asking
    /// native acceptance to decide; installation alone is not that inventory.
    pub(in crate::runner) fn retain(
        &self,
        cas: &LocalArtifacts,
        until: Instant,
    ) -> Result<ArtifactRef, Error> {
        let bytes = self.canonical_bytes()?;
        let pin = ArtifactRef::local(
            self.bundle.workspace(),
            &identity::blob_digest(&bytes),
            bytes.len() as u64,
        )?;
        cas.restore_exact(&pin, &bytes, WIRE.bytes as u64, until)?;
        Ok(pin)
    }

    /// `pin` must come from trusted inventory for the original deployment and
    /// commit; a digest authenticates bytes only relative to that trusted pin.
    /// `None` means the pinned bytes are unavailable, not that SQL rolled back.
    /// Corruption, identity mismatch and other read failures are errors.
    pub(in crate::runner) fn reopen(
        cas: &LocalArtifacts,
        deployment: &Deployment,
        commit: &str,
        pin: &ArtifactRef,
        until: Instant,
    ) -> Result<Option<Self>, Error> {
        if pin.workspace_id() != deployment.namespace || !valid_key(commit) {
            return Err(INVALID);
        }
        let bytes = match cas.read_verified(pin, WIRE.bytes as u64, until) {
            Err(Error("ARTIFACT_UNAVAILABLE")) => return Ok(None),
            result => result?,
        };
        let prepared = Self::decode(&bytes)?;
        if &prepared.completion.fence.deployment != deployment
            || prepared.completion.commit != commit
        {
            return Err(INVALID);
        }
        Ok(Some(prepared))
    }

    /// Use a separately attached owner of the original deployment. A miss
    /// is unresolved; never fall through to `complete_s3_bundle` on recovery.
    pub(in crate::runner) fn replay(
        &self,
        owner: &mut Acceptance,
        until: Instant,
    ) -> Result<Option<Receipt>, PostgresError> {
        owner.replay_s3_bundle(&self.completion, &self.bundle, until)
    }
}

#[cfg(test)]
#[path = "prepared_ordinary/tests.rs"]
mod tests;
