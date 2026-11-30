//! Read-only views of durable unresolved write exclusion.

use crate::{native_task::InvocationId, protected_admission::WriteSet};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HoldReason {
    /// Native authority ended without proof that the prior work stopped. A
    /// recovered lease and restore cutover can both produce this state.
    PriorDispatchUnresolved,
    CancelledAfterAdmission,
    AcceptedFailure {
        commit: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HoldSummary {
    pub invocation: InvocationId,
    pub attempt: String,
    pub epoch: i64,
    pub generation: i64,
    pub reason: HoldReason,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HoldDetails {
    pub summary: HoldSummary,
    pub writes: WriteSet,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HoldPage {
    pub holds: Vec<HoldSummary>,
    /// Unreleased reservation candidates scanned, including active attempts.
    pub scanned: u32,
    /// Resume strictly after this reservation generation. A full page can be
    /// empty after filtering. Restart from the beginning for a fresh sweep:
    /// this is not a snapshot across calls or a change watermark.
    pub next: Option<i64>,
}
