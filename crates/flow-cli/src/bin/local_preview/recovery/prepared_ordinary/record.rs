//! Canonical prepared ordinary envelope, without an inventory or transport.

use flow_model::{
    Error, Limits, identity, json,
    native_task::{Completion, valid_key},
    result_bundle::{ProposedOutcome, ResultBundle, ReturnValue},
    worker,
};
use serde::Deserialize;
use serde_json::{Value, json as object};

const FORMAT: &str = "ordinary-prepared-completion-v1";
const EPOCH: &str = "/fence/epoch";
pub(super) const INVALID: Error = Error("INVALID_PREPARED_ORDINARY_COMPLETION");
pub(super) const WIRE: Limits = Limits {
    bytes: 4096,
    nodes: 64,
    depth: 5,
    integer_digits: 19,
};

#[derive(Debug, PartialEq, Eq)]
pub(in crate::runner) struct PreparedOrdinary {
    pub(super) completion: Completion,
    pub(super) bundle: ResultBundle,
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
}
