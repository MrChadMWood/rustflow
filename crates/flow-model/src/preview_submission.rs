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
    validate_plan(tasks, false)
}

/// Structural validation for the unconfigured ordinary scalar SQLite route.
/// The caller must check the reserved namespace and scalar output contract.
pub fn validate_sqlite_scalar_preview_plan(
    tasks: &[PreviewSubmission<'_>],
) -> Result<(), Rejection> {
    validate_plan(tasks, true)
}

fn validate_plan(
    tasks: &[PreviewSubmission<'_>],
    allow_loss_recovery: bool,
) -> Result<(), Rejection> {
    let Some(first) = tasks.first() else {
        return Err(Rejection::Invalid);
    };
    if tasks.len() > MAX_TASKS {
        return Err(Rejection::Invalid);
    }

    let pins = first.invocation;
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
            || invocation.output_contract != pins.output_contract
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
