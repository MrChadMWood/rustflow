//! Shared structural validation for atomic local-preview plan submission.

use std::collections::BTreeSet;

use crate::{
    native_task::{Invocation, LossPolicy, Rejection},
    ordinary_retry::RetryPolicy,
};

const MAX_TASKS: usize = 64;

/// One ordinary invocation and its immutable predecessor and retry declarations.
#[derive(Debug, Clone, Copy)]
pub struct PreviewSubmission<'a> {
    pub invocation: &'a Invocation,
    pub predecessors: &'a [String],
    pub retry: Option<RetryPolicy>,
}

/// Validate one complete plan in topological order. Predecessor lists must
/// already be sorted by task key; task order itself need not be alphabetical.
/// The store must verify its preview authority, reserved run and output
/// contract, and absence of existing invocations in the submission transaction.
pub fn validate_preview_plan(tasks: &[PreviewSubmission<'_>]) -> Result<(), Rejection> {
    validate_plan(tasks, false, None)
}

/// The named root has a separate output contract. Callers must authenticate the
/// named contract and each scalar consumer's exact slot separately.
pub fn validate_named_preview_plan(
    tasks: &[PreviewSubmission<'_>],
    producer: &Invocation,
) -> Result<(), Rejection> {
    if tasks.len() < 2 || tasks[0].invocation != producer {
        return Err(Rejection::Invalid);
    }
    validate_plan(tasks, false, Some(producer))
}

/// Structural validation for the unconfigured ordinary scalar route.
/// The caller must check the reserved namespace and scalar output contract.
pub fn validate_scalar_preview_plan(tasks: &[PreviewSubmission<'_>]) -> Result<(), Rejection> {
    validate_plan(tasks, true, None)
}

fn validate_plan(
    tasks: &[PreviewSubmission<'_>],
    allow_loss_recovery: bool,
    named_root: Option<&Invocation>,
) -> Result<(), Rejection> {
    let Some(first) = tasks.first() else {
        return Err(Rejection::Invalid);
    };
    if tasks.len() > MAX_TASKS {
        return Err(Rejection::Invalid);
    }

    let pins = first.invocation;
    let output_contract = if named_root.is_some() {
        &tasks[1].invocation.output_contract
    } else {
        &pins.output_contract
    };
    let mut seen = BTreeSet::new();
    for task in tasks {
        let invocation = task.invocation;
        let id = &invocation.id;
        if !invocation.is_valid()
            || (invocation.loss_policy == LossPolicy::RetrySafe
                && (!allow_loss_recovery || task.retry.is_some()))
            || id.run != pins.id.run
            || id.revision != pins.id.revision
            || invocation.definition != id.revision
            || (named_root != Some(invocation) && &invocation.output_contract != output_contract)
            || task.retry.is_some_and(|retry| !retry.is_valid())
            || task.predecessors.len() > seen.len()
            || !task.predecessors.windows(2).all(|pair| pair[0] < pair[1])
            // Membership proves a valid key for a strictly earlier invocation.
            || !task
                .predecessors
                .iter()
                .all(|predecessor| seen.contains(predecessor.as_str()))
            || !seen.insert(id.task.as_str())
        {
            return Err(Rejection::Invalid);
        }
    }
    Ok(())
}
/// Bounded scalar-preview gate, not a general workflow trigger rule.
#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TerminalRule {
    AllDone = 0,
    OnSuccess = 1,
    OnFailure = 2,
}

impl TerminalRule {
    pub fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::AllDone),
            1 => Some(Self::OnSuccess),
            2 => Some(Self::OnFailure),
            _ => None,
        }
    }

    /// Evaluate a complete set of definitive parent outcomes.
    pub fn applies(self, succeeded: usize, total: usize) -> bool {
        match self {
            Self::AllDone => true,
            Self::OnSuccess => succeeded == total,
            Self::OnFailure => succeeded < total,
        }
    }

    pub fn accepts_failed_parent(self) -> bool {
        self != Self::OnSuccess
    }

    pub fn is_hook(self) -> bool {
        self != Self::AllDone
    }
}

pub type TerminalRules = std::collections::BTreeMap<String, TerminalRule>;
