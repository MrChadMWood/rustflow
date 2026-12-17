//! Compact selection and native request preparation for UTC daily campaigns.
//! A prepared page is neither accepted work nor permission to claim a task.

use crate::capture_order::UnsatisfiedAction;
use flow_model::{
    Error,
    asset::content_ref,
    identity::{blob_digest, is_event_id, sha256_bytes},
    native_consumption::{ConsumptionConfirmation, ProtectedConsumptionIntent},
    native_task::{valid_digest, valid_key},
    native_trigger::{MAX_TRIGGER_REQUESTS, TriggerCursor, TriggerEvaluation, TriggerRequest},
    partition::window::LocalGrain,
};
use serde::{Deserialize, Serialize};
use std::ops::Range;

/// This trigger domain requires a campaign-aware writer and delivery route.
pub const TRIGGER_PREFIX: &str = "daily-backfill-v1:";
const CURSOR: &[u8] = b"rustflow/daily-backfill-cursor/v1\0";
const REQUEST: &[u8] = b"rustflow/daily-backfill-stage/v1\0";
pub const STAGE_REQUEST_PREFIX: &str = "stage-day-v1:";
/// The installed read-only, Merkle-pinned local source and idempotent CAS.
pub const LOCAL_STAGE_DEFINITION: &[u8] = b"rustflow/utc-local-snapshot-fetch/v2";
pub const LOCAL_STAGE_OUTPUT: &[u8] = b"rustflow/utc-key-value-stage/v1";
pub const LOCAL_APPLY_DEFINITION: &[u8] = b"rustflow/utc-key-value-local-apply/v1";
const INVALID: Error = Error("INVALID_DAILY_BACKFILL_CAMPAIGN");
/// Bound the retained declaration by the local registry document byte budget.
/// A span can represent any number of days in the checked UTC domain.
pub const MAX_DECLARATION_BYTES: usize = 1_048_576;

/// Exact receipt framing shared by the local destination and passive history
/// validation. Constructing this envelope is not evidence of a destination write.
pub fn local_apply_confirmation(
    identity: &str,
    day: i64,
    intent: &ProtectedConsumptionIntent,
    changed_rows: u64,
) -> Result<ConsumptionConfirmation, Error> {
    let digest = blob_digest(
        format!(
            "rustflow/key-value-apply-receipt/v1\0{identity}\0{day}\0{}\0{}\0{changed_rows}",
            intent.operation(),
            intent.selection_digest()
        )
        .as_bytes(),
    );
    ConsumptionConfirmation::for_intent(intent, &digest, changed_rows)
}

pub fn reserves_stage_request(request: &TriggerRequest) -> bool {
    request.key.starts_with(STAGE_REQUEST_PREFIX) || request.payload.starts_with(REQUEST)
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DailyCampaignSpec {
    pub version: u8,
    pub campaign: String,
    /// Inclusive endpoints, including every selected UTC day.
    pub first_day: i64,
    pub last_day: i64,
    pub producer: StageProducer,
    /// Digest of the owner-bound, protected destination scope and policy.
    pub apply_scope: String,
    pub reprocessing: Reprocessing,
    pub ordering: ApplyOrdering,
    pub admission: AdmissionPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registered_selection: Option<RegisteredDaySelection>,
    /// Explicit condition on the previous member before a day may apply.
    /// Absent keeps the historical behavior: a confirmed application or
    /// exact completed-empty coverage satisfies it, and a failed stage blocks
    /// every later day until an authorized repair.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub predecessor: Option<PredecessorPolicy>,
}

/// The declared prior-member condition and its definitively unsatisfied
/// response. The first selected member is the scope origin and has none.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PredecessorPolicy {
    pub satisfied_by: PredecessorCondition,
    pub on_unsatisfied: UnsatisfiedAction,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PredecessorCondition {
    /// The previous member's stage task succeeded and its day settled; an
    /// accepted completed-empty stage satisfies it.
    TaskSuccess,
    /// The previous member's stage accepted a materialization of its day
    /// slot that settled through a confirmed application. Completed empty,
    /// a failed stage, a skip or a failure before execution do not.
    Materialization,
}

/// Native registry identity and the canonical selection admitted from it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegisteredDaySelection {
    pub workspace_id: String,
    pub space_revision: String,
    pub membership_revision: String,
    pub spans: Vec<DaySpan>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DaySpan {
    pub first_day: i64,
    pub last_day: i64,
}

impl RegisteredDaySelection {
    /// Registry coordinate order is canonical wire order, not numeric day order.
    pub fn from_days(
        workspace_id: String,
        space_revision: String,
        membership_revision: String,
        mut days: Vec<i64>,
    ) -> Result<Self, Error> {
        if days.is_empty() {
            return Err(INVALID);
        }
        days.sort_unstable();
        let mut spans: Vec<DaySpan> = Vec::new();
        for day in days {
            match spans.last_mut() {
                Some(span) if span.last_day >= day => return Err(INVALID),
                Some(span) if span.last_day.checked_add(1) == Some(day) => span.last_day = day,
                _ => spans.push(DaySpan {
                    first_day: day,
                    last_day: day,
                }),
            }
        }
        Ok(Self {
            workspace_id,
            space_revision,
            membership_revision,
            spans,
        })
    }

    fn span_ends(&self, first_day: i64, last_day: i64) -> Result<Vec<i64>, Error> {
        if !is_event_id("workspace", &self.workspace_id)
            || self.spans.first().map(|span| span.first_day) != Some(first_day)
            || self.spans.last().map(|span| span.last_day) != Some(last_day)
        {
            return Err(INVALID);
        }
        content_ref(&self.space_revision, "partition_space")?;
        content_ref(&self.membership_revision, "partition_membership")?;
        let mut ends = Vec::with_capacity(self.spans.len());
        let mut prior = None::<i64>;
        let mut count = 0_i64;
        for span in &self.spans {
            if span.first_day > span.last_day
                || prior.is_some_and(|day| span.first_day.saturating_sub(1) <= day)
            {
                return Err(INVALID);
            }
            count = count
                .checked_add(day_count(span.first_day, span.last_day)?)
                .ok_or(INVALID)?;
            ends.push(count);
            prior = Some(span.last_day);
        }
        Ok(ends)
    }
}

fn day_count(first: i64, last: i64) -> Result<i64, Error> {
    last.checked_sub(first)
        .and_then(|difference| difference.checked_add(1))
        .filter(|count| *count > 0)
        .ok_or(INVALID)
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StageProducer {
    pub task: String,
    pub definition: String,
    pub output_contract: String,
    /// Immutable source snapshot identity, shared by all members.
    pub source_snapshot: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Reprocessing {
    /// Request every selected member. Never supplies repeat authority to the destination.
    AllSelected,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApplyOrdering {
    /// One day per apply; the pinned scope must prove the selected first day
    /// is its origin. Each day advances the ordered prefix only with a
    /// confirmed application or exact completed-empty coverage. An empty
    /// day cannot advance the prefix past an earlier unresolved apply.
    PreviousDayFromScopeOrigin,
    /// Advance only after every earlier selected day has settled. A calendar
    /// gap is outside the scope and has no settlement or empty evidence.
    PreviousSelectedDayFromScopeOrigin,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionPolicy {
    pub request_page_days: u32,
    pub max_active_fetches: u32,
    pub max_unsettled_stage_days: u32,
    pub max_stage_bytes_per_day: u64,
    pub max_unsettled_stage_bytes: u64,
}

impl AdmissionPolicy {
    /// Each unsettled day reserves one full per-day limit. Settlement of the
    /// fetch alone does not make its reservation available for another day.
    fn stage_capacity(self) -> Option<u32> {
        let byte_capacity = self
            .max_unsettled_stage_bytes
            .checked_div(self.max_stage_bytes_per_day)?;
        Some(u64::from(self.max_unsettled_stage_days).min(byte_capacity) as u32)
    }
}

/// A compact selection of fixed UTC days, with an ordinal index over spans.
#[derive(Debug)]
pub struct DailyCampaign {
    spec: DailyCampaignSpec,
    bytes: Vec<u8>,
    pin: [u8; 32],
    trigger: String,
    count: i64,
    span_ends: Vec<i64>,
    stage_capacity: u32,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Member {
    pub index: i64,
    pub day: i64,
}

impl DailyCampaign {
    pub fn prepare(spec: DailyCampaignSpec) -> Result<Self, Error> {
        let day_seconds = LocalGrain::Day.fixed_seconds().ok_or(INVALID)?;
        let extent = day_count(spec.first_day, spec.last_day)?;
        let stage_capacity = spec.admission.stage_capacity().ok_or(INVALID)?;
        if !valid_key(&spec.campaign)
            || !valid_key(&spec.producer.task)
            || ![
                &spec.producer.definition,
                &spec.producer.output_contract,
                &spec.producer.source_snapshot,
                &spec.apply_scope,
            ]
            .into_iter()
            .all(|pin| valid_digest(pin))
            || spec.first_day.checked_mul(day_seconds).is_none()
            || spec
                .last_day
                .checked_add(1)
                .and_then(|end| end.checked_mul(day_seconds))
                .is_none()
            || !(1..=MAX_TRIGGER_REQUESTS as u32).contains(&spec.admission.request_page_days)
            || !(1..=stage_capacity).contains(&spec.admission.max_active_fetches)
            || spec.admission.max_unsettled_stage_bytes > i64::MAX as u64
        {
            return Err(INVALID);
        }
        let span_ends = match (spec.version, spec.ordering, &spec.registered_selection) {
            (1, ApplyOrdering::PreviousDayFromScopeOrigin, None) => Vec::new(),
            (2, ApplyOrdering::PreviousSelectedDayFromScopeOrigin, Some(selection)) => {
                selection.span_ends(spec.first_day, spec.last_day)?
            }
            _ => return Err(INVALID),
        };
        let count = span_ends.last().copied().unwrap_or(extent);
        let bytes = serde_json::to_vec(&spec).map_err(|_| INVALID)?;
        if bytes.len() > MAX_DECLARATION_BYTES {
            return Err(Error("RESOURCE_LIMIT"));
        }
        let domain = if spec.version == 1 {
            b"rustflow/daily-backfill-campaign/v1\0"
        } else {
            b"rustflow/daily-backfill-campaign/v2\0"
        };
        let mut material = domain.to_vec();
        material.extend_from_slice(&bytes);
        Ok(Self {
            trigger: Self::trigger_for(&spec.campaign)?,
            pin: sha256_bytes(&material),
            spec,
            bytes,
            count,
            span_ends,
            stage_capacity,
        })
    }

    pub fn spec(&self) -> &DailyCampaignSpec {
        &self.spec
    }

    pub fn canonical_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn pin(&self) -> &[u8; 32] {
        &self.pin
    }

    pub fn trigger(&self) -> &str {
        &self.trigger
    }

    pub fn trigger_for(name: &str) -> Result<String, Error> {
        if !valid_key(name) {
            return Err(INVALID);
        }
        Ok(format!("{TRIGGER_PREFIX}{}", blob_digest(name.as_bytes())))
    }

    pub fn requested_days(&self) -> i64 {
        self.count
    }

    pub fn stage_capacity(&self) -> u32 {
        self.stage_capacity
    }

    pub fn member(&self, index: i64) -> Option<Member> {
        if !(0..self.count).contains(&index) {
            return None;
        }
        let day = if let Some(selection) = &self.spec.registered_selection {
            let span_index = self.span_ends.partition_point(|end| *end <= index);
            let start = if span_index == 0 {
                0
            } else {
                self.span_ends[span_index - 1]
            };
            selection.spans[span_index].first_day + (index - start)
        } else {
            self.spec.first_day + index
        };
        Some(Member { index, day })
    }

    /// Rebuild the requested member's exact stage intent without walking prior
    /// pages. A native consumer still has to verify its original acceptance.
    pub fn stage_request(&self, index: i64) -> Option<TriggerRequest> {
        let member = self.member(index)?;
        Some(TriggerRequest {
            key: format!("{STAGE_REQUEST_PREFIX}{}", member.day),
            payload: self.binding(REQUEST, member.index),
        })
    }

    /// Potential staging members in the current bounded window. A native
    /// writer supplies the independently verified ordered settlement prefix
    /// and accepted request cursor. It still checks exact attempt state and
    /// the active-claim limit before admission.
    ///
    /// Counting from the prefix reserves room for its first unsettled member
    /// even when later fetches race. No set of out-of-order stage reservations
    /// can fill all capacity and prevent fetching a required predecessor.
    pub fn stage_window(
        &self,
        confirmed_prefix: i64,
        accepted: &TriggerCursor,
    ) -> Result<Range<i64>, Error> {
        let requested = self.cursor_index(accepted)?;
        if !(0..=requested).contains(&confirmed_prefix) {
            return Err(INVALID);
        }
        let end = (confirmed_prefix + i64::from(self.stage_capacity)).min(requested);
        Ok(confirmed_prefix..end)
    }

    pub fn requested_prefix(&self, accepted: &TriggerCursor) -> Result<i64, Error> {
        self.cursor_index(accepted)
    }

    /// Exactly one fixed-size page (or the tail). The original cursor can
    /// reproduce the same native evaluation even after subsequent acceptance.
    pub fn prepare_page(&self, cursor: &TriggerCursor) -> Result<Option<TriggerEvaluation>, Error> {
        let start = self.cursor_index(cursor)?;
        if start == self.count {
            return Ok(None);
        }
        let end = (start + i64::from(self.spec.admission.request_page_days)).min(self.count);
        let requests = (start..end)
            .map(|index| self.stage_request(index).ok_or(INVALID))
            .collect::<Result<Vec<_>, _>>()?;
        let next_cursor = self.binding(CURSOR, end);
        Ok(Some(TriggerEvaluation {
            trigger: self.trigger.clone(),
            id: format!("backfill-page-v1:{}", blob_digest(&next_cursor)),
            expected_revision: cursor.revision,
            next_cursor,
            requests,
        }))
    }

    fn cursor_index(&self, cursor: &TriggerCursor) -> Result<i64, Error> {
        let page_days = i64::from(self.spec.admission.request_page_days);
        let pages = (self.count - 1) / page_days + 1;
        if !(0..=pages).contains(&cursor.revision) {
            return Err(INVALID);
        }
        let index = (cursor.revision * page_days).min(self.count);
        if (cursor.revision == 0 && !cursor.value.is_empty())
            || (cursor.revision > 0 && cursor.value != self.binding(CURSOR, index))
        {
            return Err(INVALID);
        }
        Ok(index)
    }

    fn binding(&self, prefix: &[u8], index: i64) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(prefix.len() + self.pin.len() + 8);
        bytes.extend_from_slice(prefix);
        bytes.extend_from_slice(&self.pin);
        bytes.extend_from_slice(&index.to_be_bytes());
        bytes
    }
}

#[cfg(test)]
mod tests;
