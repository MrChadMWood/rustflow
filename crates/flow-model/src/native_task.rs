//! Shared identities and command envelope for native task coordination.

use serde::{Deserialize, Serialize};

pub const MAX_DISCOVERY_PAGE: u32 = 256;
pub const MAX_PREDECESSORS: usize = 64;
pub const TRIGGER_RUN_PREFIX: &str = "trigger-run-v1:";
pub const STOCK_INBOX_CAPTURE_RUN: &str = "local-preview-inbox-capture-v1";
pub const STOCK_ORDERS_STREAM: &str = "sample-orders-v1";
pub const STOCK_ORDERS_SNAPSHOT_LIMIT: u64 = 4096;
/// Definition pin for the typed manual reader, distinct from the raw inbox.
pub const STOCK_MANUAL_ORDERS_POLL: &[u8] = b"rustflow/manual-orders-snapshot-poll/v1";
/// Definition for a stock orders poll issued before an ordinary task claim.
pub const STOCK_ORDINARY_ORDERS_POLL: &[u8] = b"rustflow/ordinary-orders-snapshot-poll/v1";
const ORDINARY_ORDERS_RUN_PREFIX: &str = "ordinary-orders-capture-v1:";
pub const STOCK_ORDERS_EMPTY_READER: &[u8] = b"fixture-admitted-order-source-reader-v1";
pub const MAX_LEASE_MS: u32 = 3_600_000;

/// Control-plane key, never an environment value, credential or signed URL.
pub fn valid_key(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-.:".contains(&b))
}

pub fn valid_digest(value: &str) -> bool {
    value.strip_prefix("sha256:").is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

/// Derive a logical trigger run ID, not authorization to create or execute it.
/// Each key is encoded as its one-byte length followed by its exact ASCII bytes.
/// The order is deployment namespace, trigger key, request key; incarnation,
/// evaluation revision, request payload, and dispatch position are not inputs.
pub fn trigger_run_id(namespace: &str, trigger: &str, request: &str) -> Option<String> {
    let mut bytes = b"rustflow/native/trigger-run/v1\0".to_vec();
    for key in [namespace, trigger, request] {
        if !valid_key(key) {
            return None;
        }
        bytes.push(key.len() as u8); // valid_key bounds the length to 128 bytes
        bytes.extend_from_slice(key.as_bytes());
    }
    Some(format!(
        "{TRIGGER_RUN_PREFIX}{}",
        crate::identity::blob_digest(&bytes)
    ))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Deployment {
    pub namespace: String,
    pub incarnation: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct InvocationId {
    pub run: String,
    pub revision: String,
    pub task: String,
}

impl InvocationId {
    /// One stock-reader occurrence per source position, independent of the
    /// submitted definition. A changed declaration cannot create a new task.
    pub fn stock_ordinary_orders(expected_revision: i64) -> Self {
        Self {
            run: format!("{ORDINARY_ORDERS_RUN_PREFIX}{expected_revision}"),
            revision: crate::identity::blob_digest(STOCK_ORDINARY_ORDERS_POLL),
            task: "extract-orders".into(),
        }
    }

    pub fn stock_ordinary_orders_predecessor(&self) -> Option<i64> {
        let revision = self
            .run
            .strip_prefix(ORDINARY_ORDERS_RUN_PREFIX)?
            .parse()
            .ok()?;
        (revision >= 0 && self == &Self::stock_ordinary_orders(revision)).then_some(revision)
    }

    pub fn is_valid(&self) -> bool {
        [&self.run, &self.revision, &self.task]
            .into_iter()
            .all(|key| valid_key(key))
    }
}

/// No automatic repeat unless the caller has established that it is safe.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum LossPolicy {
    Hold,
    RetrySafe,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Invocation {
    pub id: InvocationId,
    pub definition: String,
    pub inputs: String,
    pub output_contract: String,
    pub loss_policy: LossPolicy,
}

impl Invocation {
    pub fn is_valid(&self) -> bool {
        self.id.is_valid()
            && [&self.definition, &self.inputs, &self.output_contract]
                .into_iter()
                .all(|digest| valid_digest(digest))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fence {
    pub deployment: Deployment,
    pub invocation: InvocationId,
    pub worker_incarnation: String,
    pub attempt: String,
    pub epoch: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Admission {
    pub fence: Fence,
    pub invocation: Invocation,
    pub lease_until_ms: i64,
    /// Successful required predecessors in the same run/revision, sorted by task key.
    pub predecessors: Vec<PredecessorEvidence>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PredecessorEvidence {
    pub task: String,
    pub commit: String,
    pub outcome: String,
}

/// A topologically submitted graph uses task keys within the same run/revision.
pub fn canonical_predecessors(id: &InvocationId, tasks: &[String]) -> Option<Vec<String>> {
    if tasks.len() > MAX_PREDECESSORS
        || !tasks.iter().all(|task| valid_key(task) && task != &id.task)
    {
        return None;
    }
    let mut sorted = tasks.to_vec();
    sorted.sort_unstable();
    (!sorted.windows(2).any(|pair| pair[0] == pair[1])).then_some(sorted)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum OutcomeStatus {
    Succeeded,
    Failed,
}

/// A digest of exact prepared outcome bytes, not the result bytes themselves.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Completion {
    pub fence: Fence,
    pub commit: String,
    pub status: OutcomeStatus,
    pub outcome: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub completion: Completion,
}

/// Accepted cursor head. Revision zero and an absent digest mean no capture.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Checkpoint {
    pub revision: i64,
    pub cursor: Option<String>,
}

/// Maximum number of whole nonempty batches returned by one history read.
pub const MAX_CAPTURE_BATCH_PAGE: u32 = 32;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcceptedCaptureBatch {
    pub commit: String,
    pub capture: EmptyCapture,
    pub materializations: Vec<crate::result_bundle::NativeMaterialization>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaptureBatchPage {
    pub cut_revision: i64,
    pub batches: Vec<AcceptedCaptureBatch>,
    /// Exclusive revision for the next page, at the same source and cut.
    pub next_after: Option<i64>,
}

impl CaptureBatchPage {
    pub fn valid_range(cut_revision: i64, after: i64, limit: u32) -> bool {
        (0..=cut_revision).contains(&after) && (1..=MAX_CAPTURE_BATCH_PAGE).contains(&limit)
    }

    /// Stores fetch at most one extra row to establish continuation.
    pub fn from_rows(
        cut_revision: i64,
        limit: u32,
        mut batches: Vec<AcceptedCaptureBatch>,
    ) -> Self {
        let has_more = batches.len() > limit as usize;
        batches.truncate(limit as usize);
        let next_after = batches
            .last()
            .filter(|_| has_more)
            .and_then(|b| b.capture.revision());
        Self {
            cut_revision,
            batches,
            next_after,
        }
    }
}

/// Explicit declaration of a completed-empty capture window. Pins identify
/// exact prepared evidence; this command does not accept artifact references.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmptyCapture {
    pub source: String,
    pub expected_revision: i64,
    pub next_cursor: String,
    pub window: String,
    pub schema: String,
}

impl EmptyCapture {
    /// Bind this cursor/window/schema evidence to the exact nonempty bundle.
    pub fn batch_outcome_digest(&self, bundle_digest: &str) -> Option<String> {
        let evidence = self.outcome_digest()?;
        valid_digest(bundle_digest).then(|| {
            crate::identity::blob_digest(
                format!("rustflow/nonempty-capture/v1\0{evidence}\0{bundle_digest}").as_bytes(),
            )
        })
    }
    pub fn revision(&self) -> Option<i64> {
        if self.expected_revision < 0
            || !valid_key(&self.source)
            || ![&self.next_cursor, &self.window, &self.schema]
                .into_iter()
                .all(|pin| valid_digest(pin))
        {
            return None;
        }
        self.expected_revision.checked_add(1)
    }

    /// Pin the source and expected revision before invocation admission.
    pub fn contract_digest(&self) -> Option<String> {
        self.revision()?;
        Self::contract_for(&self.source, self.expected_revision)
    }

    /// Plan a capture before its resulting cursor and evidence are known.
    pub fn contract_for(source: &str, expected_revision: i64) -> Option<String> {
        if !valid_key(source) || expected_revision < 0 {
            return None;
        }
        expected_revision.checked_add(1)?;
        Some(crate::identity::blob_digest(
            format!(
                "rustflow/empty-capture-contract/v1\0{}\0{}",
                source, expected_revision
            )
            .as_bytes(),
        ))
    }

    pub fn outcome_digest(&self) -> Option<String> {
        let contract = self.contract_digest()?;
        Some(crate::identity::blob_digest(
            format!(
                "rustflow/completed-empty-capture/v1\0{}\0{}\0{}\0{}",
                contract, self.next_cursor, self.window, self.schema
            )
            .as_bytes(),
        ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recovery {
    NotExpired,
    Ready,
    Held,
    /// The historical attempt stays fenced; its assessed exclusion was released.
    ExclusionReleased,
}

/// Outcome of a scoped cancellation intent, not confirmation of physical stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cancellation {
    NotFound,
    AlreadyAccepted,
    CancelledBeforeDispatch,
    HeldForRecovery,
    /// No further authority was granted and no unresolved exclusion remains.
    ExclusionReleased,
}

/// A durable run-wide cancellation intent and each task's native resolution.
/// The intent itself never claims that a dispatched task stopped or that a
/// completion which already won was undone.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunCancellation {
    pub tasks: std::collections::BTreeMap<String, Cancellation>,
}

/// Truthful run-level summary of a run-wide cancellation intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunCancellationOutcome {
    /// Every task was cancelled before its first dispatch.
    Cancelled,
    /// At least one dispatched task is held (or fenced) with no accepted result.
    Unresolved,
    /// Some accepted completions won; every other task never started.
    PartiallyCompleted,
    /// Every task's accepted completion won before the intent.
    AlreadyCompleted,
}

impl RunCancellation {
    /// Only an intent that prevented every task from starting is a completed
    /// cancellation. Any winning completion or unresolved dispatch says so.
    pub fn outcome(&self) -> RunCancellationOutcome {
        let tasks = || self.tasks.values();
        if tasks().any(|task| {
            matches!(
                task,
                Cancellation::HeldForRecovery
                    | Cancellation::ExclusionReleased
                    | Cancellation::NotFound
            )
        }) || self.tasks.is_empty()
        {
            RunCancellationOutcome::Unresolved
        } else if tasks().all(|task| *task == Cancellation::CancelledBeforeDispatch) {
            RunCancellationOutcome::Cancelled
        } else if tasks().all(|task| *task == Cancellation::AlreadyAccepted) {
            RunCancellationOutcome::AlreadyCompleted
        } else {
            RunCancellationOutcome::PartiallyCompleted
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rejection {
    Invalid,
    Conflict,
    Stale,
    Inactive,
}

impl Rejection {
    /// The refusal's word in messages and reports.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Invalid => "invalid",
            Self::Conflict => "conflict",
            Self::Stale => "stale",
            Self::Inactive => "inactive",
        }
    }
}

/// One bounded sweep step. Advance by the last examined candidate, not by the
/// last eligible item. An empty page can have a continuation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadyPage {
    pub ready: Vec<InvocationId>,
    pub scanned: u32,
    /// None ends this sweep; start the next sweep from None to see new work
    /// behind the cursor. This token is not a durable watermark.
    pub next: Option<InvocationId>,
}

/// Backends return domain rejections distinctly from transport or storage failures.
pub trait TaskCommands {
    type Error: From<Rejection>;

    fn deployment(&self) -> &Deployment;
    fn register_worker(&mut self, worker: &str) -> Result<String, Self::Error>;
    fn submit(&mut self, invocation: &Invocation) -> Result<(), Self::Error>;
    /// Examine at most `limit` queued candidates in one database snapshot.
    fn ready(&self, after: Option<&InvocationId>, limit: u32) -> Result<ReadyPage, Self::Error>;
    /// Oldest-first bounded page of potentially expired dispatches. Recovery
    /// must revalidate the lease and state; discovery is not a claim.
    fn expired(&self, limit: u32) -> Result<Vec<InvocationId>, Self::Error>;
    fn claim(
        &mut self,
        id: &InvocationId,
        worker_incarnation: &str,
        lease_ms: u32,
    ) -> Result<Option<Admission>, Self::Error>;
    fn renew(&mut self, fence: &Fence, lease_ms: u32) -> Result<i64, Self::Error>;
    fn recover_expired(&mut self, id: &InvocationId) -> Result<Recovery, Self::Error>;
    fn cancel(&mut self, id: &InvocationId) -> Result<Cancellation, Self::Error>;
    fn complete(&mut self, completion: &Completion) -> Result<Receipt, Self::Error>;
    fn lookup(&self, commit: &str) -> Result<Option<Receipt>, Self::Error>;
}

#[cfg(test)]
mod run_cancellation_tests {
    use super::{Cancellation as C, RunCancellation, RunCancellationOutcome as O};

    fn outcome(tasks: &[C]) -> O {
        RunCancellation {
            tasks: tasks
                .iter()
                .enumerate()
                .map(|(index, task)| (format!("t{index}"), *task))
                .collect(),
        }
        .outcome()
    }

    #[test]
    fn only_a_never_started_run_is_reported_as_cancelled() {
        assert_eq!(outcome(&[C::CancelledBeforeDispatch; 3]), O::Cancelled);
        assert_eq!(
            outcome(&[C::AlreadyAccepted, C::CancelledBeforeDispatch]),
            O::PartiallyCompleted
        );
        assert_eq!(outcome(&[C::AlreadyAccepted; 2]), O::AlreadyCompleted);
        for unresolved in [C::HeldForRecovery, C::ExclusionReleased, C::NotFound] {
            assert_eq!(
                outcome(&[C::AlreadyAccepted, unresolved, C::CancelledBeforeDispatch]),
                O::Unresolved
            );
            assert_eq!(outcome(&[unresolved]), O::Unresolved);
        }
        assert_eq!(outcome(&[]), O::Unresolved);
    }
}
