//! The outcome envelope a worker prepares before it completes an attempt.
//!
//! The envelope is retained by the worker, so an uncertain commit is resolved
//! by identity: its [`Completion`] (fence, commit id, status and a digest of
//! everything else) either matches the stored one exactly or conflicts.

use crate::assets::ReportedCheck;
use crate::observed::Observed;
use crate::plan::{Limits, SlotContract};
use flow_model::identity::blob_digest;
use flow_model::native_task::{Completion, Fence, OutcomeStatus, valid_digest, valid_key};
use flow_store_api::{ArtifactRef, CheckpointRow, OutputRow, Representation};
use std::collections::BTreeMap;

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
        /// The task asks not to run again before this long after the
        /// completion (a service's `Retry-After`): a floor on the wait
        /// this failure schedules, never a reason to schedule one. At
        /// most [`crate::retry::MAX_DELAY_MS`].
        retry_after_ms: Option<u64>,
    },
}

impl Status {
    /// A failure of `class` that asks for no delay.
    pub fn failed(class: &str, body_started: BodyStarted) -> Self {
        Self::Failed {
            class: class.to_owned(),
            body_started,
            retry_after_ms: None,
        }
    }

    /// `retry_after_ms` of a failure that gave one.
    pub fn retry_after_ms(&self) -> Option<u64> {
        match self {
            Self::Failed { retry_after_ms, .. } => *retry_after_ms,
            Self::Succeeded => None,
        }
    }
}

/// What the body of a dispatch that held an exclusive limit (`slots` 1)
/// reports of the units it spent there itself (`rflow.local.limit`,
/// [`crate::limits`]): the transaction that ends the dispatch moves the
/// limit's stored time once, for all of them.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Paced {
    pub limit: String,
    /// How long before the worker built the report the body spent its
    /// last unit, rounded down. 0 when the worker cannot know (the body
    /// was stopped or ended without a reply): the last unit is then taken
    /// as spent at the completion.
    pub age_ms: u64,
}

/// Most limits one dispatch reports pacing of.
pub const PACED_LIMITS: usize = 64;

fn paced_well_formed(paced: &[Paced]) -> bool {
    paced.len() <= PACED_LIMITS
        && paced
            .iter()
            .all(|paced| valid_key(&paced.limit) && paced.age_ms <= crate::retry::MAX_DELAY_MS)
        && paced.windows(2).all(|pair| pair[0].limit < pair[1].limit)
}

fn paced_digest_text(paced: &[Paced], text: &mut String) {
    if !paced.is_empty() {
        text.push_str("\0paced");
        for paced in paced {
            text.push_str(&format!("\0{}\0{}", paced.limit, paced.age_ms));
        }
    }
}

/// The encoded bytes of one output value, or where they durably are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    /// Carried in the envelope and stored in the `output` row.
    Inline(Vec<u8>),
    /// Already durable in an artifact store. The worker writes and verifies
    /// the bytes before it builds the envelope; the engine never sees them.
    External(ArtifactRef),
}

impl Value {
    /// Content digest of the encoded value, whatever its representation.
    pub fn digest(&self) -> String {
        match self {
            Self::Inline(bytes) => blob_digest(bytes),
            Self::External(artifact) => artifact.digest.clone(),
        }
    }

    pub fn size(&self) -> i64 {
        match self {
            Self::Inline(bytes) => bytes.len() as i64,
            Self::External(artifact) => artifact.size,
        }
    }

    pub fn representation(&self) -> Representation {
        match self {
            Self::Inline(_) => Representation::Inline,
            Self::External(_) => Representation::External,
        }
    }

    /// The artifact store of an external value.
    pub fn store(&self) -> Option<&str> {
        match self {
            Self::Inline(_) => None,
            Self::External(artifact) => Some(&artifact.store),
        }
    }

    fn is_well_formed(&self, limits: &Limits) -> bool {
        match self {
            Self::Inline(bytes) => bytes.len() <= limits.inline_bytes,
            Self::External(artifact) => {
                valid_key(&artifact.store)
                    && valid_digest(&artifact.digest)
                    && usize::try_from(artifact.size).is_ok_and(|size| size <= limits.object_bytes)
            }
        }
    }
}

/// One output value: encoded once, then placed inline or external.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Output {
    pub slot: String,
    pub codec_contract: String,
    pub value: Value,
    /// What the encoded value states about itself, when the worker observed
    /// it ([`crate::observed`]). A function of the bytes, so not part of
    /// the outcome digest.
    pub observed: Option<Observed>,
}

impl Output {
    pub fn inline(slot: &str, codec_contract: &str, bytes: impl Into<Vec<u8>>) -> Self {
        Self {
            slot: slot.to_owned(),
            codec_contract: codec_contract.to_owned(),
            value: Value::Inline(bytes.into()),
            observed: None,
        }
    }

    pub fn external(slot: &str, codec_contract: &str, artifact: ArtifactRef) -> Self {
        Self {
            slot: slot.to_owned(),
            codec_contract: codec_contract.to_owned(),
            value: Value::External(artifact),
            observed: None,
        }
    }

    /// This output with the observation of its encoded bytes.
    pub fn with_observed(mut self, observed: Option<Observed>) -> Self {
        self.observed = observed;
        self
    }

    /// Content digest of the encoded value, whatever its representation.
    pub fn digest(&self) -> String {
        self.value.digest()
    }

    pub fn size(&self) -> i64 {
        self.value.size()
    }

    pub fn representation(&self) -> Representation {
        self.value.representation()
    }

    /// The row an accepted success stores for this value.
    pub fn row(&self, commit: &str) -> OutputRow {
        let (store, bytes) = match &self.value {
            Value::Inline(bytes) => (None, bytes.clone()),
            Value::External(artifact) => (Some(artifact.store.clone()), Vec::new()),
        };
        OutputRow {
            commit: commit.to_owned(),
            slot: self.slot.clone(),
            codec_contract: self.codec_contract.clone(),
            representation: self.representation(),
            store,
            bytes,
            size: self.size(),
            digest: self.digest(),
            expired_at_ms: None,
        }
    }

    fn is_well_formed(&self, limits: &Limits) -> bool {
        valid_instance(&self.slot)
            && valid_digest(&self.codec_contract)
            && self.value.is_well_formed(limits)
            && self.observed.as_ref().is_none_or(Observed::is_well_formed)
    }
}

/// A cooperative end of a dispatch: the body asks to be entered again after
/// `delay_ms` with `checkpoint`. Prepared and retained by the worker like an
/// envelope; `commit` is its replay key. The checkpoint is an encoded value
/// placed like an output: inline up to `Limits::inline_bytes`, otherwise
/// durable in an artifact store before the deferral is sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Deferral {
    pub fence: Fence,
    pub commit: String,
    /// Wake time relative to the backend clock at commit.
    pub delay_ms: u32,
    pub codec_contract: String,
    pub checkpoint: Value,
    /// Bounded diagnostics. Never decides anything.
    pub report: Vec<u8>,
    /// The units the body spent itself in the exclusive limits its
    /// dispatch held, ascending by limit; empty when it spent none.
    pub paced: Vec<Paced>,
}

impl Deferral {
    /// Digest of the exact prepared deferral, from retained metadata alone.
    pub fn digest(&self) -> String {
        let mut text = format!(
            "rustflow/deferral/v2\0{}\0{}\0{}\0{}\0{}\0{}\0{}",
            self.delay_ms,
            self.codec_contract,
            self.checkpoint.size(),
            self.checkpoint.digest(),
            self.checkpoint.representation().as_str(),
            self.checkpoint.store().unwrap_or_default(),
            blob_digest(&self.report)
        );
        // A deferral that reports no pacing keeps the digest it had.
        paced_digest_text(&self.paced, &mut text);
        blob_digest(text.as_bytes())
    }

    /// Shape checks that need no stored state.
    pub fn is_well_formed(&self, limits: &Limits) -> bool {
        valid_fence(&self.fence)
            && valid_key(&self.commit)
            && (1..=limits.defer_ms).contains(&self.delay_ms)
            && valid_digest(&self.codec_contract)
            && self.checkpoint.is_well_formed(limits)
            && self.report.len() <= limits.report_bytes
            && paced_well_formed(&self.paced)
    }

    /// The immutable row an accepted deferral stores.
    pub fn row(&self, now_ms: i64) -> CheckpointRow {
        let id = &self.fence.invocation;
        CheckpointRow {
            run: id.run.clone(),
            task: id.task.clone(),
            epoch: self.fence.epoch,
            commit: self.commit.clone(),
            codec_contract: self.codec_contract.clone(),
            representation: self.checkpoint.representation(),
            store: self.checkpoint.store().map(str::to_owned),
            bytes: match &self.checkpoint {
                Value::Inline(bytes) => bytes.clone(),
                Value::External(_) => Vec::new(),
            },
            size: self.checkpoint.size(),
            digest: self.checkpoint.digest(),
            delay_ms: i64::from(self.delay_ms),
            wake_at_ms: now_ms + i64::from(self.delay_ms),
            committed_at_ms: now_ms,
        }
    }
}

/// The acknowledgement of an accepted deferral: the ended fence and the
/// wake time the backend clock made of the delay. An exact replay returns
/// the same acknowledgement and grants nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Deferred {
    pub writer: Fence,
    pub commit: String,
    pub wake_at_ms: i64,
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
    /// The check verdicts a success reports over its declared assets
    /// ([`crate::assets`]); empty for a failure. Recorded, never deciding.
    pub checks: Vec<ReportedCheck>,
    /// The slot instances (`SLOT`, or `SLOT@KEY` of a keyed slot) a success
    /// reports intentionally empty: accepted evidence that the asset slice
    /// the slot holds has no value (`coverage = empty`). Only a slot that
    /// materializes an asset may be reported empty, and never one that also
    /// carries a value. Empty for a failure.
    pub empty: Vec<String>,
    /// What an evaluator task's success decided (a sensor's requests and
    /// cursor); `None` for every other task and for a failure. Part of the
    /// outcome digest, so a replay compares it; the completion transaction
    /// that accepts the outcome applies it to its automation.
    pub evaluation: Option<Evaluation>,
    /// The units the body spent itself in the exclusive limits its
    /// dispatch held, ascending by limit; empty when it spent none. Part
    /// of the outcome digest.
    pub paced: Vec<Paced>,
    /// What a capturing task's success reports of its poll
    /// ([`crate::sources`]); `None` for every other task and for a
    /// failure. Part of the outcome digest when present.
    pub capture: Option<crate::sources::Capture>,
    /// What a success's body confirmed of its consumer ports' versions
    /// and the plain slots it returned unchanged ([`crate::consumers`]);
    /// `None` for every other outcome. Part of the outcome digest when
    /// present.
    pub consumption: Option<flow_model::native_lifecycle::Consumption>,
    /// What the success of an expansion's producer expands: its template
    /// and keys ([`crate::expansion`]); `None` for every other outcome.
    /// Part of the outcome digest when present; the transaction that
    /// accepts the outcome seals the children.
    pub expanded: Option<crate::expansion::Expanded>,
}

/// The separator of a keyed slot instance, `SLOT@KEY`.
pub const INSTANCE_SEPARATOR: char = '@';

/// A slot instance's slot and slice key: `asset.0@2024-11-03` is slot
/// `asset.0`, key `2024-11-03`; a plain slot has no key.
pub fn instance(name: &str) -> (&str, Option<&str>) {
    match name.split_once(INSTANCE_SEPARATOR) {
        Some((slot, key)) => (slot, Some(key)),
        None => (name, None),
    }
}

/// A slot instance's name: the slot, or `SLOT@KEY`.
pub fn instance_name(slot: &str, key: Option<&str>) -> String {
    match key {
        Some(key) => format!("{slot}{INSTANCE_SEPARATOR}{key}"),
        None => slot.to_owned(),
    }
}

/// Whether `name` is a slot, or a slot and a slice key.
pub fn valid_instance(name: &str) -> bool {
    match instance(name) {
        (slot, None) => valid_key(slot),
        (slot, Some(key)) => valid_key(slot) && flow_core::slices::key::valid_slice(key),
    }
}

/// Most requests one evaluation returns.
pub const EVALUATION_REQUESTS: usize = 256;
/// Most partition domains one evaluation discovers or retires keys of.
pub const EVALUATION_DOMAINS: usize = 16;
/// Most keys one evaluation discovers and retires in one domain: one
/// membership change's page ([`crate::partition_domains::MAX_MEMBERSHIP_KEYS`]).
pub const EVALUATION_MEMBERSHIP_KEYS: usize = crate::partition_domains::MAX_MEMBERSHIP_KEYS;
/// Largest cursor document, in bytes: small enough that the cursor and its
/// run context fit the run context bound ([`crate::CONTEXT_BYTES`]).
pub const CURSOR_BYTES: usize = 3072;

/// The result of one evaluation: requests by key, and the cursor the
/// evaluation read becomes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Evaluation {
    pub requests: Vec<EvaluationRequest>,
    /// The new cursor, a canonical JSON document; `None` clears it.
    pub cursor: Option<String>,
    /// More is ready: evaluate again at once instead of after `every`.
    pub more: bool,
    /// Keys of dynamic partition domains the sensor found, by domain
    /// (PT-08): members from the transaction that accepts the evaluation.
    pub discoveries: BTreeMap<String, Vec<String>>,
    /// Members of dynamic domains the sensor retires, by domain, each named
    /// explicitly: a key the sensor no longer lists is not retired.
    pub retirements: BTreeMap<String, Vec<String>>,
    // AU-11 recovery evaluators: begin
    /// A recovery evaluator's decision on its one hold (AU-11); `None` for
    /// a sensor, and for a recovery evaluator that returned nothing (no
    /// action).
    pub recovery: Option<RecoveryDecision>,
    // AU-11 recovery evaluators: end
}

// AU-11 recovery evaluators: begin
/// Longest reason or evidence text a recovery decision carries, in bytes.
pub const RECOVERY_TEXT_BYTES: usize = 2048;

/// What a recovery evaluator decided about its hold: one resolution action
/// or none. The engine checks it exactly as an operator's
/// `rflow recovery resolve` when it accepts the evaluator's result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryDecision {
    /// `None`: no action, the hold stays for the operator.
    pub action: Option<flow_store_api::ResolutionAction>,
    /// The evaluator's reason: the resolution's explanation.
    pub reason: String,
    /// The digest of the evidence text the evaluator relied on.
    pub evidence: Option<String>,
    /// `authorise_repeat`'s acknowledgement, as an operator gives it.
    pub risk: Option<String>,
    /// `reconcile_completion`'s consumption result (CAP-04): the target's
    /// own receipt of the held operation, which the evaluator looked up.
    pub receipt: Option<String>,
    /// The rows the reconciled operation changed, when the target knows.
    pub changed_rows: Option<i64>,
}

impl RecoveryDecision {
    fn is_well_formed(&self) -> bool {
        self.reason.len() <= RECOVERY_TEXT_BYTES
            && self.evidence.as_deref().is_none_or(valid_digest)
            && self
                .risk
                .as_ref()
                .is_none_or(|risk| risk.len() <= RECOVERY_TEXT_BYTES)
            && self.receipt.as_ref().is_none_or(|receipt| {
                !receipt.is_empty()
                    && receipt.len() <= flow_model::native_lifecycle::MAX_RECEIPT_BYTES
            })
            && self.changed_rows.is_none_or(|rows| rows >= 0)
    }

    fn digest_text(&self, text: &mut String) {
        text.push_str(&format!(
            "\0recovery\0{}\0{}\0{}\0{}",
            self.action.map_or("no_action", |action| action.as_str()),
            self.reason,
            self.evidence.as_deref().unwrap_or_default(),
            self.risk.as_deref().unwrap_or_default(),
        ));
        if self.receipt.is_some() || self.changed_rows.is_some() {
            text.push_str(&format!(
                "\0consumed\0{}\0{}",
                self.receipt.as_deref().unwrap_or_default(),
                self.changed_rows
                    .map_or_else(String::new, |rows| rows.to_string()),
            ));
        }
    }
}
// AU-11 recovery evaluators: end

/// One requested run: flow `flow` keyed `key` with `params`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct EvaluationRequest {
    pub flow: String,
    pub key: String,
    /// Canonical JSON object.
    pub params: String,
    /// The run's partition selection (`context.partitions`), canonical
    /// JSON; `None`: none.
    pub partitions: Option<String>,
}

impl Evaluation {
    /// Bounded: at most [`EVALUATION_REQUESTS`] requests and a cursor of at
    /// most [`CURSOR_BYTES`]. The engine checks the rest (keys, flows,
    /// canonical documents) when it applies the evaluation.
    pub fn is_well_formed(&self) -> bool {
        self.requests.len() <= EVALUATION_REQUESTS
            && self
                .cursor
                .as_ref()
                .is_none_or(|cursor| cursor.len() <= CURSOR_BYTES)
            && self.requests.iter().all(|request| {
                request.flow.len() <= 256
                    && request.key.len() <= 256
                    && request.params.len() <= 4096
                    && request.partitions.as_ref().is_none_or(|p| p.len() <= 4096)
            })
            && self.discoveries.len() + self.retirements.len() <= 2 * EVALUATION_DOMAINS
            && self
                .discoveries
                .iter()
                .chain(&self.retirements)
                .all(|(domain, keys)| {
                    domain.len() <= 256
                        && keys.len() <= EVALUATION_MEMBERSHIP_KEYS
                        && keys.iter().all(|key| key.len() <= 256)
                })
            && self
                .recovery
                .as_ref()
                .is_none_or(RecoveryDecision::is_well_formed)
    }

    fn digest_text(&self, text: &mut String) {
        text.push_str("\0evaluation");
        let mut requests: Vec<&EvaluationRequest> = self.requests.iter().collect();
        requests.sort();
        for request in requests {
            text.push_str(&format!(
                "\0{}\0{}\0{}",
                request.flow, request.key, request.params
            ));
            if let Some(partitions) = &request.partitions {
                text.push_str(&format!("\0partitions\0{partitions}"));
            }
        }
        // Membership changes, by domain and key (absent: none, as before).
        for (word, changes) in [
            ("discoveries", &self.discoveries),
            ("retirements", &self.retirements),
        ] {
            for (domain, keys) in changes {
                text.push_str(&format!("\0{word}\0{domain}"));
                for key in keys {
                    text.push_str(&format!("\0{key}"));
                }
            }
        }
        match &self.cursor {
            Some(cursor) => text.push_str(&format!("\0cursor\0{cursor}")),
            None => text.push_str("\0cursor-cleared"),
        }
        if self.more {
            text.push_str("\0more");
        }
        // Likewise an evaluation without a recovery decision.
        if let Some(recovery) = &self.recovery {
            recovery.digest_text(text);
        }
    }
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
    /// slot, contract, size, content digest and placement, and the report.
    /// It is computed from retained metadata alone: a replay never reads,
    /// encodes or writes a value again.
    pub fn outcome_digest(&self) -> String {
        let mut text = String::from("rustflow/outcome-envelope/v2\0");
        match &self.status {
            Status::Succeeded => text.push_str("succeeded\0\0\0"),
            Status::Failed {
                class,
                body_started,
                ..
            } => {
                text.push_str(&format!("failed\0{class}\0{body_started:?}\0"));
            }
        }
        let mut outputs: Vec<&Output> = self.outputs.iter().collect();
        outputs.sort_by(|a, b| a.slot.cmp(&b.slot));
        for output in outputs {
            text.push_str(&format!(
                "{}\0{}\0{}\0{}\0{}\0{}\0",
                output.slot,
                output.codec_contract,
                output.size(),
                output.digest(),
                output.representation().as_str(),
                match &output.value {
                    Value::Inline(_) => "",
                    Value::External(artifact) => &artifact.store,
                }
            ));
        }
        text.push_str(&blob_digest(&self.report));
        // Verdicts are part of the outcome; an envelope without any keeps
        // the digest it had before checks existed.
        if !self.checks.is_empty() {
            let mut checks: Vec<&ReportedCheck> = self.checks.iter().collect();
            checks.sort();
            text.push_str("\0checks");
            for check in checks {
                text.push_str(&format!("\0{}\0{}", check.name, check.verdict.as_str()));
                // A slice verdict names its key; a whole-asset verdict
                // keeps the text it had before partitions.
                if let Some(partition) = &check.partition {
                    text.push_str(&format!("\0@{partition}"));
                }
            }
        }
        // Likewise an envelope that reports no empty slice.
        if !self.empty.is_empty() {
            let mut empty: Vec<&str> = self.empty.iter().map(String::as_str).collect();
            empty.sort_unstable();
            text.push_str("\0empty");
            for name in empty {
                text.push_str(&format!("\0{name}"));
            }
        }
        // Likewise an envelope without an evaluation.
        if let Some(evaluation) = &self.evaluation {
            evaluation.digest_text(&mut text);
        }
        // Likewise a failure that asks for no delay.
        if let Some(retry_after_ms) = self.status.retry_after_ms() {
            text.push_str(&format!("\0retry_after\0{retry_after_ms}"));
        }
        // Likewise an envelope that reports no pacing.
        paced_digest_text(&self.paced, &mut text);
        // Likewise an envelope without a capture.
        if let Some(capture) = &self.capture {
            capture.digest_text(&mut text);
        }

        // Likewise an envelope without a consumption.
        if let Some(consumption) = &self.consumption {
            consumption.digest_text(&mut text);
        }
        // Likewise an envelope that expands nothing.
        if let Some(expanded) = &self.expanded {
            expanded.digest_text(&mut text);
        }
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
            .chain(self.empty.iter().map(String::as_str))
            .chain(self.unchanged())
            .collect();
        slots.sort_unstable();
        valid_fence(&self.fence)
            && valid_key(&self.commit)
            && self.failure_class().is_none_or(valid_key)
            && self
                .status
                .retry_after_ms()
                .is_none_or(|ms| ms <= crate::retry::MAX_DELAY_MS)
            && self.report.len() <= limits.report_bytes
            && paced_well_formed(&self.paced)
            && slots.windows(2).all(|pair| pair[0] != pair[1])
            && self
                .outputs
                .iter()
                .all(|output| output.is_well_formed(limits))
            && crate::assets::reported_well_formed(&self.checks, limits)
            && self.empty.len() <= limits.port_slices.saturating_mul(limits.max_output_slots)
            && self.empty.iter().all(|name| valid_instance(name))
            && self.evaluation.as_ref().is_none_or(|evaluation| {
                self.status == Status::Succeeded
                    && self.outputs.is_empty()
                    && self.empty.is_empty()
                    && evaluation.is_well_formed()
            })
            && self.capture.as_ref().is_none_or(|capture| {
                self.status == Status::Succeeded
                    && self.evaluation.is_none()
                    && capture.is_well_formed()
            })
            && self.consumption.as_ref().is_none_or(|consumption| {
                self.status == Status::Succeeded
                    && self.evaluation.is_none()
                    && consumption.is_valid()
            })
            && self.expanded.as_ref().is_none_or(|expanded| {
                self.status == Status::Succeeded
                    && self.evaluation.is_none()
                    && expanded.is_well_formed(limits)
            })
    }

    /// The plain slots a success returned unchanged.
    pub fn unchanged(&self) -> impl Iterator<Item = &str> {
        self.consumption
            .iter()
            .flat_map(|consumption| consumption.unchanged.iter().map(String::as_str))
    }

    /// The contract check of the completion transaction: a failure publishes
    /// nothing; a success carries every required plain slot (as a value or
    /// reported empty), no undeclared slot, each value under its pinned
    /// codec contract, and instances `SLOT@KEY` of keyed slots only. Which
    /// keys a keyed slot must and may carry is the asset records' check
    /// ([`crate::assets::records`]), which knows the requested slices.
    /// An empty poll ([`crate::sources`]) lands nothing, so it need not
    /// carry a required slot.
    pub fn satisfies(&self, declared: &[SlotContract]) -> bool {
        if matches!(self.status, Status::Failed { .. }) {
            return self.outputs.is_empty() && self.checks.is_empty() && self.empty.is_empty();
        }
        let contract = |name: &str| {
            let (slot, key) = instance(name);
            declared
                .iter()
                .find(|contract| contract.slot == slot && contract.keyed == key.is_some())
        };
        let present = |slot: &str| {
            self.outputs
                .iter()
                .map(|output| output.slot.as_str())
                .chain(self.empty.iter().map(String::as_str))
                .chain(self.unchanged())
                .any(|name| name == slot)
        };
        let empty_poll = self.capture.as_ref().is_some_and(|capture| {
            capture.coverage == flow_store_api::sources::PollCoverage::Empty
        });
        self.outputs.iter().all(|output| {
            contract(&output.slot)
                .is_some_and(|contract| contract.codec_contract == output.codec_contract)
        }) && self.empty.iter().all(|name| contract(name).is_some())
            // Only a plain slot is returned unchanged: a keyed slot's
            // slices are reported one by one.
            && self
                .unchanged()
                .all(|name| contract(name).is_some_and(|contract| !contract.keyed))
            && (empty_poll
                || declared
                    .iter()
                    .filter(|contract| contract.required && !contract.keyed)
                    .all(|contract| present(&contract.slot)))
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
