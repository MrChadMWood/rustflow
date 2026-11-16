//! Pure control predicates over verified logical parent classes.
//!
//! Satisfied is not a launch permit. The authoritative native caller must also
//! enforce invocation cancellation/deadline, relevant non-parent scope barriers,
//! complete available data/sealed mapping inputs and resource eligibility. This
//! module neither classifies raw receipts nor changes persisted task outcomes.
use crate::{
    Error,
    control::{ControlRule, ParentState},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlDecision {
    /// The control predicate holds now; common admission guards still apply.
    Satisfied,
    /// Not satisfied now, but ordinary terminal completion could satisfy it.
    Waiting,
    /// Ordinary terminal completion cannot satisfy this predicate. This is not
    /// a persisted task outcome or permission to propagate a synthetic failure.
    Unsatisfied,
    /// A relevant recorded B-class parent barrier prevents eligibility.
    PrerequisiteBarrier,
    /// Relevant U-class uncertainty prevents eligibility, even after success.
    UncertaintyBarrier,
}

pub fn evaluate(rule: ControlRule, parents: &[ParentState]) -> Result<ControlDecision, Error> {
    evaluate_with_meter(rule, parents, &mut |_| Ok(()))
}

/// Charge every classification before observing it. Even an early success must
/// inspect later relevant barriers; exhaustion returns no partial decision.
pub fn evaluate_with_meter(
    rule: ControlRule,
    parents: &[ParentState],
    charge: &mut impl FnMut(usize) -> Result<(), Error>,
) -> Result<ControlDecision, Error> {
    if parents.is_empty() && !rule.allows_root() {
        return Err(Error("INVALID_ROOT_CONTROL_RULE"));
    }
    let mut succeeded = false;
    let mut failed = false;
    let mut skipped = false;
    let mut canceled = false;
    let mut waiting = false;
    let mut blocked = false;
    let mut uncertain = false;
    for state in parents {
        charge(1)?;
        match state {
            ParentState::Succeeded => succeeded = true,
            ParentState::Failed => failed = true,
            ParentState::Skipped => skipped = true,
            ParentState::Canceled => canceled = true,
            ParentState::Waiting => waiting = true,
            ParentState::Blocked => blocked = true,
            ParentState::Uncertain => uncertain = true,
        }
    }
    if uncertain {
        return Ok(ControlDecision::UncertaintyBarrier);
    }
    if blocked {
        return Ok(ControlDecision::PrerequisiteBarrier);
    }
    let decision = match rule {
        ControlRule::AllSuccess => {
            if failed || skipped || canceled {
                ControlDecision::Unsatisfied
            } else if waiting {
                ControlDecision::Waiting
            } else {
                ControlDecision::Satisfied
            }
        }
        ControlRule::AllFailed => {
            if succeeded || skipped || canceled {
                ControlDecision::Unsatisfied
            } else if waiting {
                ControlDecision::Waiting
            } else {
                ControlDecision::Satisfied
            }
        }
        ControlRule::AllDone => {
            if waiting {
                ControlDecision::Waiting
            } else {
                ControlDecision::Satisfied
            }
        }
        ControlRule::NoneFailedMinOneSuccess => {
            if failed || canceled {
                ControlDecision::Unsatisfied
            } else if waiting {
                ControlDecision::Waiting
            } else if succeeded {
                ControlDecision::Satisfied
            } else {
                ControlDecision::Unsatisfied
            }
        }
        ControlRule::OneSuccess => {
            if succeeded {
                ControlDecision::Satisfied
            } else if waiting {
                ControlDecision::Waiting
            } else {
                ControlDecision::Unsatisfied
            }
        }
        ControlRule::Always => ControlDecision::Satisfied,
        ControlRule::AllDoneMinOneSuccess => {
            if waiting {
                ControlDecision::Waiting
            } else if succeeded {
                ControlDecision::Satisfied
            } else {
                ControlDecision::Unsatisfied
            }
        }
        ControlRule::AllSkipped => {
            if succeeded || failed || canceled {
                ControlDecision::Unsatisfied
            } else if waiting {
                ControlDecision::Waiting
            } else {
                ControlDecision::Satisfied
            }
        }
        ControlRule::OneFailed => {
            if failed {
                ControlDecision::Satisfied
            } else if waiting {
                ControlDecision::Waiting
            } else {
                ControlDecision::Unsatisfied
            }
        }
        ControlRule::OneDone => {
            if succeeded || failed {
                ControlDecision::Satisfied
            } else if waiting {
                ControlDecision::Waiting
            } else {
                ControlDecision::Unsatisfied
            }
        }
        ControlRule::NoneFailed => {
            if failed || canceled {
                ControlDecision::Unsatisfied
            } else if waiting {
                ControlDecision::Waiting
            } else {
                ControlDecision::Satisfied
            }
        }
        ControlRule::NoneSkipped => {
            if skipped || canceled {
                ControlDecision::Unsatisfied
            } else if waiting {
                ControlDecision::Waiting
            } else {
                ControlDecision::Satisfied
            }
        }
    };
    Ok(decision)
}
