//! The outcome envelope a worker prepares before it completes an attempt.
//!
//! The envelope is retained by the worker, so an uncertain commit is resolved
//! by identity: its [`Completion`] (fence, commit id, status and a digest of
//! everything else) either matches the stored one exactly or conflicts.

use crate::plan::{Limits, SlotContract};
use flow_model::identity::blob_digest;
use flow_model::native_task::{Completion, Fence, OutcomeStatus, valid_digest, valid_key};

/// Whether the task body may have run. Recorded with the outcome; protected
/// work decides on it once that facet exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyStarted {
    Yes,
    No,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Status {
    Succeeded,
    Failed {
        /// Failure class the retry policy classifies.
        class: String,
        body_started: BodyStarted,
    },
}

/// An inline output value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Output {
    pub slot: String,
    pub codec_contract: String,
    pub bytes: Vec<u8>,
}

impl Output {
    pub fn digest(&self) -> String {
        blob_digest(&self.bytes)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope {
    pub fence: Fence,
    /// Client-chosen id of this completion; the replay key.
    pub commit: String,
    pub status: Status,
    pub outputs: Vec<Output>,
    /// Bounded diagnostics. Never decides the outcome.
    pub report: Vec<u8>,
}

impl Envelope {
    pub fn outcome_status(&self) -> OutcomeStatus {
        match self.status {
            Status::Succeeded => OutcomeStatus::Succeeded,
            Status::Failed { .. } => OutcomeStatus::Failed,
        }
    }

    pub fn failure_class(&self) -> Option<&str> {
        match &self.status {
            Status::Succeeded => None,
            Status::Failed { class, .. } => Some(class),
        }
    }

    /// Digest of the exact prepared outcome: status, class, every output's
    /// slot, contract, size and content digest, and the report.
    pub fn outcome_digest(&self) -> String {
        let mut text = String::from("rustflow/outcome-envelope/v2\0");
        match &self.status {
            Status::Succeeded => text.push_str("succeeded\0\0\0"),
            Status::Failed {
                class,
                body_started,
            } => {
                text.push_str(&format!("failed\0{class}\0{body_started:?}\0"));
            }
        }
        let mut outputs: Vec<&Output> = self.outputs.iter().collect();
        outputs.sort_by(|a, b| a.slot.cmp(&b.slot));
        for output in outputs {
            text.push_str(&format!(
                "{}\0{}\0{}\0{}\0",
                output.slot,
                output.codec_contract,
                output.bytes.len(),
                output.digest()
            ));
        }
        text.push_str(&blob_digest(&self.report));
        blob_digest(text.as_bytes())
    }

    /// The identity this envelope is accepted, replayed or refused by.
    pub fn completion(&self) -> Completion {
        Completion {
            fence: self.fence.clone(),
            commit: self.commit.clone(),
            status: self.outcome_status(),
            outcome: self.outcome_digest(),
        }
    }

    /// Shape checks that need no stored state.
    pub fn is_well_formed(&self, limits: &Limits) -> bool {
        let mut slots: Vec<&str> = self
            .outputs
            .iter()
            .map(|output| output.slot.as_str())
            .collect();
        slots.sort_unstable();
        valid_fence(&self.fence)
            && valid_key(&self.commit)
            && self.failure_class().is_none_or(valid_key)
            && self.report.len() <= limits.report_bytes
            && slots.windows(2).all(|pair| pair[0] != pair[1])
            && self.outputs.iter().all(|output| {
                valid_key(&output.slot)
                    && valid_digest(&output.codec_contract)
                    && output.bytes.len() <= limits.inline_bytes
            })
    }

    /// The contract check of the completion transaction: a failure publishes
    /// nothing; a success carries every required slot, no undeclared slot,
    /// and each under its pinned codec contract.
    pub fn satisfies(&self, declared: &[SlotContract]) -> bool {
        if matches!(self.status, Status::Failed { .. }) {
            return self.outputs.is_empty();
        }
        let produced = |slot: &str| self.outputs.iter().find(|output| output.slot == slot);
        declared
            .iter()
            .all(|contract| match produced(&contract.slot) {
                Some(output) => output.codec_contract == contract.codec_contract,
                None => !contract.required,
            })
            && self
                .outputs
                .iter()
                .all(|output| declared.iter().any(|contract| contract.slot == output.slot))
    }
}

pub fn valid_fence(fence: &Fence) -> bool {
    fence.invocation.is_valid()
        && fence.epoch > 0
        && [
            &fence.deployment.namespace,
            &fence.deployment.incarnation,
            &fence.worker_incarnation,
            &fence.attempt,
        ]
        .into_iter()
        .all(|key| valid_key(key))
}
