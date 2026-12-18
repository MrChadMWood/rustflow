//! Pure, bounded interchange and identity primitives. No execution authority.
#![forbid(unsafe_code)]

pub mod approval;
pub mod archive;
pub mod artifact_ref;
pub mod binding;
pub mod blueprint;
pub mod calendar;
pub mod capture_policy;
pub mod check;
pub mod cleanup;
#[cfg(test)]
mod collection_encoding_controls;
pub mod collection_input;
pub mod command;
pub mod control;
pub mod credential_driver;
pub mod credential_use;
pub mod definition;
pub mod discovery;
pub mod dispatch;
pub mod environment;
pub mod execution_policy;
pub mod expansion;
pub mod expansion_safety;
pub mod expansion_seal;
pub mod expansion_template;
pub mod file_output;
mod frontier_observer;
pub mod identity;
pub mod invocation_budget;
pub mod json;
pub mod keyed_child_plan;
pub mod keyed_expansions;
pub mod native_consumption;
pub mod native_dispatch_gate;
pub mod native_history;
pub mod native_hold;
pub mod native_lifecycle;
pub mod native_non_start;
pub mod native_repeat;
pub mod native_selection;
pub mod native_task;
pub mod native_trigger;
pub mod observation;
pub mod once_admission;
pub mod once_completion;
pub mod once_recovery;
pub mod ordinary_object;
pub mod ordinary_object_reuse;
pub mod ordinary_retry;
pub mod partition;
pub mod plan;
pub mod plan_request;
pub mod preview_submission;
pub mod process_limits;
pub mod profile;
pub mod protected_admission;
pub mod provider_operation;
pub mod publication;
pub mod publication_policy;
pub mod release;
pub mod runtime_admission;
pub mod runtime_context;
pub mod scalar_output;
pub mod sdk_bundle;
pub mod source;
pub mod task_context;
pub mod task_failure;
pub mod task_output;
pub mod value;
pub mod worker;
#[cfg(feature = "frontier-observer")]
#[doc(hidden)]
pub use frontier_observer::observe as observe_frontier_work;

pub mod workflow;
pub mod workflow_branches;
pub mod workflow_selection;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Error(pub &'static str);

impl std::fmt::Display for Error {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.0)
    }
}

impl std::error::Error for Error {}

/// Explicit caller-supplied bounds; no zero or omitted field means unlimited.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    pub bytes: usize,
    pub depth: usize,
    pub nodes: usize,
    pub integer_digits: usize,
}

impl Limits {
    pub fn validate(self) -> Result<Self, Error> {
        if self.bytes == 0 || self.depth == 0 || self.nodes == 0 || self.integer_digits == 0 {
            return Err(Error("INVALID_LIMITS"));
        }
        // A recursive visitor cannot promise arbitrary caller-selected stack use.
        if self.depth > 64 {
            return Err(Error("UNSUPPORTED_DEPTH"));
        }
        Ok(self)
    }
}
pub mod asset;
pub mod asset_graph;
pub mod combined_reconciliation;
pub mod effects;
pub mod external_ref;
pub mod prepared_identity;
pub mod prepared_project;
pub mod result_bundle;
pub mod result_reporting;
