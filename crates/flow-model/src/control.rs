//! Portable control classifications. These values are not execution authority.
use crate::Error;

#[path = "control_eval.rs"]
mod evaluation;
pub use evaluation::{ControlDecision, evaluate, evaluate_with_meter};

/// Versioned logical grammar, not an operational resource profile or execution
/// approval. Persisted/native activation requires its own reader/admission join.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlProfile {
    BaselineV1,
    CommonV2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlRule {
    AllSuccess,
    AllFailed,
    AllDone,
    NoneFailedMinOneSuccess,
    OneSuccess,
    Always,
    AllDoneMinOneSuccess,
    AllSkipped,
    OneFailed,
    OneDone,
    NoneFailed,
    NoneSkipped,
}

impl ControlRule {
    pub const BASELINE: [Self; 6] = [
        Self::AllSuccess,
        Self::AllFailed,
        Self::AllDone,
        Self::NoneFailedMinOneSuccess,
        Self::OneSuccess,
        Self::Always,
    ];

    pub const ALL: [Self; 12] = [
        Self::AllSuccess,
        Self::AllFailed,
        Self::AllDone,
        Self::NoneFailedMinOneSuccess,
        Self::OneSuccess,
        Self::Always,
        Self::AllDoneMinOneSuccess,
        Self::AllSkipped,
        Self::OneFailed,
        Self::OneDone,
        Self::NoneFailed,
        Self::NoneSkipped,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AllSuccess => "all_success",
            Self::AllFailed => "all_failed",
            Self::AllDone => "all_done",
            Self::NoneFailedMinOneSuccess => "none_failed_min_one_success",
            Self::OneSuccess => "one_success",
            Self::Always => "always",
            Self::AllDoneMinOneSuccess => "all_done_min_one_success",
            Self::AllSkipped => "all_skipped",
            Self::OneFailed => "one_failed",
            Self::OneDone => "one_done",
            Self::NoneFailed => "none_failed",
            Self::NoneSkipped => "none_skipped",
        }
    }

    pub const fn allows_root(self) -> bool {
        matches!(self, Self::AllSuccess | Self::AllDone | Self::Always)
    }

    pub fn parse_for_profile(value: &str, profile: ControlProfile) -> Result<Self, Error> {
        let rule = match value {
            "all_success" => Self::AllSuccess,
            "all_failed" => Self::AllFailed,
            "all_done" => Self::AllDone,
            "none_failed_min_one_success" => Self::NoneFailedMinOneSuccess,
            "one_success" => Self::OneSuccess,
            "always" => Self::Always,
            "all_done_min_one_success" => Self::AllDoneMinOneSuccess,
            "all_skipped" => Self::AllSkipped,
            "one_failed" => Self::OneFailed,
            "one_done" => Self::OneDone,
            "none_failed" => Self::NoneFailed,
            "none_skipped" => Self::NoneSkipped,
            _ => return Err(Error("INVALID_CONTROL_RULE")),
        };
        if profile == ControlProfile::BaselineV1 && !Self::BASELINE.contains(&rule) {
            return Err(Error("INVALID_CONTROL_RULE"));
        }
        Ok(rule)
    }
}

impl TryFrom<&str> for ControlRule {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::parse_for_profile(value, ControlProfile::BaselineV1)
    }
}

/// Logical direct-parent classes from the native controller's verified state.
/// They are neither serialized task outcomes nor evidence that work may launch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParentState {
    /// Execution or eligible reuse succeeded; required outputs were verified.
    Succeeded,
    /// Definitive exhausted failure/timeout, with no unresolved effect.
    Failed,
    /// Deliberate skip, including empty expansion; never a fabricated value.
    Skipped,
    /// Definitive cancellation with relevant supervised execution stopped.
    Canceled,
    /// Pending/running/retrying/deferred, not a terminal outcome.
    Waiting,
    /// A recorded relevant prerequisite/capability/validity barrier.
    Blocked,
    /// Relevant uncertain effect or unresolved process/log quiescence.
    Uncertain,
}
