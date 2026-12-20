//! Row types and state vocabularies of the v2 execution schema.
//!
//! One concept set for every backend. The strings returned by `as_str` are the
//! stored spelling; [`crate::schema`] renders its CHECK constraints from them.

use flow_model::native_task::{Fence, InvocationId, LossPolicy, OutcomeStatus};

macro_rules! vocabulary {
    ($(#[$doc:meta])* $name:ident { $($variant:ident => $text:literal),+ $(,)? }) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub enum $name { $($variant),+ }

        impl $name {
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];
            pub const NAMES: &'static [&'static str] = &[$($text),+];

            pub const fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $text),+ }
            }

            pub fn parse(text: &str) -> Option<Self> {
                match text { $($text => Some(Self::$variant),)+ _ => None }
            }
        }
    };
}

vocabulary! {
    /// Invocation lifecycle state. `Held` is the durable "unknown effects"
    /// state and is not terminal: dependants wait on it.
    InvocationState {
        Waiting => "waiting",
        Ready => "ready",
        Running => "running",
        Deferred => "deferred",
        RetryWait => "retry_wait",
        Succeeded => "succeeded",
        Failed => "failed",
        Skipped => "skipped",
        UpstreamFailed => "upstream_failed",
        Cancelled => "cancelled",
        Held => "held",
    }
}

impl InvocationState {
    /// Decided for dependants: a trigger rule may count this state.
    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Skipped | Self::UpstreamFailed | Self::Cancelled
        )
    }

    /// Selected by claim discovery once `not_before_ms` is reached.
    pub const fn is_claimable(self) -> bool {
        matches!(self, Self::Ready | Self::RetryWait)
    }
}

vocabulary! {
    /// `Expired` is a lost attempt whose invocation was allowed to repeat;
    /// `Held` is a lost or cancelled attempt whose effects are unknown.
    AttemptState {
        Running => "running",
        Succeeded => "succeeded",
        Failed => "failed",
        Expired => "expired",
        Held => "held",
    }
}

vocabulary! {
    TriggerRule {
        AllSuccess => "all_success",
        AllDone => "all_done",
        OneSuccess => "one_success",
        NoneFailed => "none_failed",
        NoneFailedMinOneSuccess => "none_failed_min_one_success",
    }
}

vocabulary! {
    EdgeKind {
        Data => "data",
        Control => "control",
    }
}

vocabulary! {
    /// What an `event_outbox` row reports. One row per transition, never per replay.
    EventKind {
        Succeeded => "succeeded",
        Failed => "failed",
        RetryScheduled => "retry_scheduled",
        Skipped => "skipped",
        UpstreamFailed => "upstream_failed",
        Cancelled => "cancelled",
        Held => "held",
        Recovered => "recovered",
    }
}

pub const LOSS_POLICY_NAMES: &[&str] = &["hold", "retry_safe"];
pub const OUTCOME_STATUS_NAMES: &[&str] = &["succeeded", "failed"];

pub const fn loss_policy_str(policy: LossPolicy) -> &'static str {
    match policy {
        LossPolicy::Hold => "hold",
        LossPolicy::RetrySafe => "retry_safe",
    }
}

pub fn parse_loss_policy(text: &str) -> Option<LossPolicy> {
    match text {
        "hold" => Some(LossPolicy::Hold),
        "retry_safe" => Some(LossPolicy::RetrySafe),
        _ => None,
    }
}

pub const fn outcome_status_str(status: OutcomeStatus) -> &'static str {
    match status {
        OutcomeStatus::Succeeded => "succeeded",
        OutcomeStatus::Failed => "failed",
    }
}

pub fn parse_outcome_status(text: &str) -> Option<OutcomeStatus> {
    match text {
        "succeeded" => Some(OutcomeStatus::Succeeded),
        "failed" => Some(OutcomeStatus::Failed),
        _ => None,
    }
}

/// The singleton deployment row. `format` is the on-disk format marker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeploymentRow {
    pub namespace: String,
    pub incarnation: String,
    pub active: bool,
    pub format: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerRow {
    pub incarnation: String,
    pub deployment_incarnation: String,
    pub logical_id: String,
    pub host: String,
    pub registered_at_ms: i64,
    /// Digest of `capability`: equal documents have equal revisions.
    pub capability_revision: String,
    /// The capability document the worker measured at registration:
    /// canonical JSON, bounded by the engine. Never decides admission here;
    /// eligibility (guard 5) reads it.
    pub capability: String,
    /// Backend time at which a drain was requested. A draining worker
    /// admits nothing new; attempts it holds keep their fences.
    pub drain_requested_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunRow {
    /// Generated at admission, or the caller's idempotency key.
    pub run: String,
    pub revision: String,
    pub parameters: String,
    pub created_at_ms: i64,
    pub deadline_at_ms: Option<i64>,
    /// Most invocations of this run that may be `running` at once.
    pub max_running: Option<i64>,
    /// Number of invocations the plan declares; the run seals at this count.
    pub tasks: i64,
    /// Claimable only once every page of the submission has committed.
    pub sealed: bool,
    pub cancel_requested_at_ms: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvocationRow {
    pub id: InvocationId,
    pub state: InvocationState,
    /// Number of dispatches so far; the fence epoch of the latest attempt.
    pub epoch: i64,
    /// Retry budget consumed by accepted failures.
    pub retries_used: i64,
    /// Time the invocation became, or becomes, eligible. Claim order key.
    pub not_before_ms: i64,
    pub deadline_at_ms: Option<i64>,
    pub attempt_timeout_ms: Option<i64>,
    pub definition: String,
    pub inputs: String,
    pub output_contract: String,
    /// Canonical declared output slots; `output_contract` is its digest.
    pub output_slots: String,
    pub loss_policy: LossPolicy,
    pub queue: String,
    pub trigger_rule: TriggerRule,
    /// Canonical retry policy, absent when no retry is configured.
    pub retry: Option<String>,
    /// Why a terminal state without an accepted success was reached.
    pub failure: Option<String>,
    pub cancel_requested: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdgeRow {
    pub run: String,
    pub task: String,
    pub predecessor: String,
    pub kind: EdgeKind,
    /// Producer output slot bound by a data edge.
    pub slot: Option<String>,
    /// Consumer parameter bound by a data edge.
    pub parameter: Option<String>,
    pub optional: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttemptRow {
    pub id: String,
    pub invocation: InvocationId,
    pub epoch: i64,
    pub worker_incarnation: String,
    pub deployment_incarnation: String,
    pub state: AttemptState,
    pub lease_until_ms: i64,
    pub started_at_ms: i64,
    pub ended_at_ms: Option<i64>,
    /// Replay key of the completion that ended this attempt.
    pub commit: Option<String>,
    pub status: Option<OutcomeStatus>,
    pub outcome: Option<String>,
    pub failure_class: Option<String>,
    /// Bounded worker diagnostics. Never decides an outcome.
    pub report: Vec<u8>,
}

impl AttemptRow {
    pub fn fence(&self, namespace: &str) -> Fence {
        Fence {
            deployment: flow_model::native_task::Deployment {
                namespace: namespace.to_owned(),
                incarnation: self.deployment_incarnation.clone(),
            },
            invocation: self.invocation.clone(),
            worker_incarnation: self.worker_incarnation.clone(),
            attempt: self.id.clone(),
            epoch: self.epoch,
        }
    }
}

/// The one outcome of an invocation that dependants and readers bind to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcceptanceRow {
    pub commit: String,
    pub invocation: InvocationId,
    pub epoch: i64,
    pub attempt: String,
    pub status: OutcomeStatus,
    pub outcome: String,
    pub accepted_at_ms: i64,
}

/// An inline output value of an accepted success.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputRow {
    pub commit: String,
    pub slot: String,
    pub codec_contract: String,
    pub bytes: Vec<u8>,
    pub size: i64,
    pub digest: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventRow {
    pub run: String,
    pub task: String,
    pub epoch: i64,
    pub kind: EventKind,
    pub commit: Option<String>,
    pub at_ms: i64,
}

/// Durable "evaluate the dependants of this task" work. `after` is the last
/// dependant already examined.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PropagationRow {
    pub run: String,
    pub task: String,
    pub after: Option<String>,
}
