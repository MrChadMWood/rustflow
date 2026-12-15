//! Private preparation seam: only the trusted fixture supplies selection
//! inputs. A worker supplies its fenced completion and CAS bundle, not policy.

use super::*;
use crate::native_task::{InvocationId, MAX_TRIGGER_REQUESTS, TriggerCursor, TriggerRequest};
use flow_model::native_task::{LossPolicy, valid_digest, valid_key};
use std::collections::BTreeMap;

#[path = "selection/authority.rs"]
pub(in crate::native_task::trigger) mod authority;

const MAX_WINDOWS: usize = 8;

/// Half-open offset window of one ordered observation feed. `evidence` is
/// the exact observed snapshot/segment pin, not a live query or clock hint.
#[derive(Clone, Copy)]
pub(in crate::native_task::trigger) struct ObservationWindow<'a> {
    pub start: u64,
    pub end: u64,
    pub evidence: &'a str,
}

/// An exact definition from the installed ordinary plan authority, not a
/// callback or a task name resolved against whatever happens to be installed.
#[derive(Clone, Copy)]
pub(in crate::native_task::trigger) struct SelectedEvaluator<'a> {
    pub id: &'a InvocationId,
    pub definition: &'a str,
}

#[derive(Clone, Copy)]
pub(in crate::native_task::trigger) struct SelectionInput<'a> {
    pub deployment: &'a Deployment,
    pub trigger: &'a str,
    pub occurrence: &'a str,
    pub cursor: &'a TriggerCursor,
    pub evaluator: SelectedEvaluator<'a>,
    pub feed: &'a str,
    pub windows: &'a [ObservationWindow<'a>],
    pub max_requests: usize,
    pub allowed: &'a [TriggerRequest],
}

pub(in crate::native_task::trigger) struct EvaluatorSelection<'a> {
    deployment: &'a Deployment,
    trigger: &'a str,
    occurrence: &'a str,
    cursor: &'a TriggerCursor,
    source_input: String,
    invocation: Invocation,
    max_requests: usize,
    allowed: BTreeMap<&'a str, &'a str>,
    issued: bool,
}

impl<'a> EvaluatorSelection<'a> {
    pub fn check(input: SelectionInput<'a>) -> Result<Self> {
        Self::check_with_generation(input, None)
    }

    fn check_with_generation(input: SelectionInput<'a>, generation: Option<u64>) -> Result<Self> {
        require(
            valid_digest(input.evaluator.definition)
                && valid_key(input.feed)
                && (1..=MAX_WINDOWS).contains(&input.windows.len())
                && input.allowed.len() <= MAX_TRIGGER_REQUESTS
                && input.max_requests <= input.allowed.len(),
        )?;
        let mut allowed = BTreeMap::new();
        for request in input.allowed {
            let cut = request.catalog_cut()?.ok_or(Rejection::Invalid)?;
            require(
                request.is_valid()
                    && !flow_core::schedule::reserves_schedule_delivery(request)
                    && allowed.insert(request.key.as_str(), cut).is_none(),
            )?;
        }
        // Counts and fixed-width integers frame the variable sections. Request
        // policy is a set; sort it without changing the worker's result order.
        let mut bytes = match generation {
            None => b"rustflow/native/sensor-fixture-selection/v1\0".to_vec(),
            Some(generation) => {
                require(generation != 0)?;
                let mut bytes = b"rustflow/native/sensor-fixture-issued-selection/v1\0".to_vec();
                bytes.extend_from_slice(&generation.to_be_bytes());
                bytes
            }
        };
        bytes.extend_from_slice(input.evaluator.definition.as_bytes());
        bytes.extend_from_slice(input.feed.as_bytes());
        bytes.push(0);
        bytes.push(input.windows.len() as u8);
        let mut previous_end = 0;
        for window in input.windows {
            require(
                previous_end <= window.start
                    && window.start < window.end
                    && valid_digest(window.evidence),
            )?;
            bytes.extend_from_slice(&window.start.to_be_bytes());
            bytes.extend_from_slice(&window.end.to_be_bytes());
            bytes.extend_from_slice(window.evidence.as_bytes());
            previous_end = window.end;
        }
        bytes.push(input.max_requests as u8);
        bytes.push(allowed.len() as u8);
        for (key, cut) in &allowed {
            bytes.extend_from_slice(key.as_bytes());
            bytes.push(0);
            bytes.extend_from_slice(cut.as_bytes());
        }
        let mut selection = Self {
            deployment: input.deployment,
            trigger: input.trigger,
            occurrence: input.occurrence,
            cursor: input.cursor,
            source_input: blob_digest(&bytes),
            invocation: Invocation {
                id: input.evaluator.id.clone(),
                definition: input.evaluator.definition.into(),
                inputs: String::new(),
                output_contract: sensor_output_contract(),
                loss_policy: LossPolicy::Hold,
            },
            max_requests: input.max_requests,
            allowed,
            issued: generation.is_some(),
        };
        selection.invocation.inputs = selection.origin().input_digest(input.evaluator.id)?;
        Ok(selection)
    }

    pub fn invocation(&self) -> &Invocation {
        &self.invocation
    }

    fn origin(&self) -> SensorEvaluationOrigin<'_> {
        SensorEvaluationOrigin {
            deployment: self.deployment,
            trigger: self.trigger,
            occurrence: self.occurrence,
            cursor: self.cursor,
            source_input: &self.source_input,
        }
    }

    pub fn complete(
        &self,
        store: &mut SqliteTaskStore,
        offered: &Invocation,
        completion: &Completion,
        bundle: &ResultBundle,
        cas: &LocalArtifacts,
        deadline: Instant,
    ) -> Result<Receipt> {
        if offered != self.invocation() {
            return Err(Rejection::Conflict.into());
        }
        let origin = self.origin();
        let mut evidence =
            store.prepare_sensor_result(&origin, offered, completion, bundle, cas, deadline)?;
        let proposal = evidence.prepared.as_ref().ok_or(Rejection::Invalid)?;
        if proposal.requests.len() > self.max_requests {
            return Err(Rejection::Conflict.into());
        }
        for request in &proposal.requests {
            let cut = request.catalog_cut()?.ok_or(Rejection::Invalid)?;
            if self.allowed.get(request.key.as_str()).copied() != Some(cut) {
                return Err(Rejection::Conflict.into());
            }
        }
        evidence.issued_selection = self.issued;
        store.complete_with(completion, Some(bundle), None, None, evidence, None, None)
    }

    /// Historical selection only; a new definition/window/bound cannot adopt
    /// an earlier receipt. The existing replay command cannot write afresh.
    pub fn replay(
        &self,
        store: &mut SqliteTaskStore,
        completion: &Completion,
        bundle: &ResultBundle,
    ) -> Result<Receipt> {
        store.replay_sensor_evaluation(&self.origin(), self.invocation(), completion, bundle)
    }
}
