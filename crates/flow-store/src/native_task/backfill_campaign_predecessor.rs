//! Declared prior-member condition for ordered campaign applies.
//!
//! The previous member is always settled when a day reaches the frontier, so
//! its evidence is definitive: a confirmed application, an accepted
//! completed-empty stage, or a retained disposition. Running, held or
//! unaccepted predecessors keep the frontier where it is. A disposition
//! settles a day without an apply; it is recorded atomically with the prefix
//! advance and recomputed from the immutable predecessor evidence on read.
use super::*;
use flow_core::{
    capture_order::UnsatisfiedAction,
    partition::{
        backfill_campaign::PredecessorCondition,
        predecessor::condition::{Decision, decide},
    },
};
use flow_model::control::ParentState;

const MAX_REASON_BYTES: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DayOutcome {
    /// This day's own stage failed definitively and the policy does not wait
    /// for repair. No apply ran.
    StageFailed,
    /// Skipped because the declared predecessor is unsatisfied. No apply ran.
    Skipped,
    /// Failed before execution because the declared predecessor is
    /// unsatisfied. No apply ran.
    FailedBeforeExecution,
}

impl DayOutcome {
    fn column(self) -> &'static str {
        match self {
            Self::StageFailed => "stage_failed",
            Self::Skipped => "skipped",
            Self::FailedBeforeExecution => "failed_before_execution",
        }
    }
}

/// The exact retained evidence that leaves the predecessor unsatisfied.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "basis", rename_all = "snake_case", deny_unknown_fields)]
pub enum PredecessorBasis {
    StageFailed { stage_commit: String },
    CompletedEmpty { stage_commit: String },
    Skipped,
    FailedBeforeExecution,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnsatisfiedPredecessor {
    pub index: i64,
    pub day: i64,
    pub satisfied_by: PredecessorCondition,
    pub evidence: PredecessorBasis,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CampaignDayDisposition {
    pub outcome: DayOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage_commit: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub predecessor: Option<UnsatisfiedPredecessor>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CampaignDayGate {
    /// No policy decision applies; continue with the ordinary stage/apply
    /// path, which still enforces the ordered frontier.
    Proceed,
    /// Declared wait-for-repair: the predecessor is definitively unsatisfied.
    WaitForRepair(UnsatisfiedPredecessor),
    /// The day settled without an apply.
    Settled(CampaignDayDisposition),
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum DayDecision {
    Proceed,
    Wait(UnsatisfiedPredecessor),
    Settle(CampaignDayDisposition),
}

/// Evaluate the declared policy for `index` against its settled predecessor.
/// The caller ensures `index <= settled`; this read reserves nothing.
pub(super) fn decide_day(
    tx: &Connection,
    namespace: &str,
    registration: &Registration,
    index: i64,
) -> Result<DayDecision> {
    let campaign = &registration.campaign;
    let Some(policy) = campaign.spec().predecessor else {
        return Ok(DayDecision::Proceed);
    };
    require(campaign.member(index).is_some() && index <= registration.settled)?;
    let unsatisfied = if index == 0 {
        // The ordering declares the first selected member as the scope origin.
        None
    } else {
        let prior = index - 1;
        let evidence = match read_disposition(tx, campaign, prior)? {
            Some(disposition) => Some(match disposition.outcome {
                DayOutcome::StageFailed => PredecessorBasis::StageFailed {
                    stage_commit: disposition.stage_commit.ok_or(CommandError::Format)?,
                },
                DayOutcome::Skipped => PredecessorBasis::Skipped,
                DayOutcome::FailedBeforeExecution => PredecessorBasis::FailedBeforeExecution,
            }),
            None => {
                let (receipt, value, _) = apply::stage_result(tx, namespace, registration, prior)?
                    .ok_or(CommandError::Format)?;
                match (value, policy.satisfied_by) {
                    (StagedDay::CompletedEmpty, PredecessorCondition::Materialization) => {
                        Some(PredecessorBasis::CompletedEmpty {
                            stage_commit: receipt.completion.commit,
                        })
                    }
                    _ => None,
                }
            }
        };
        evidence
            .map(|evidence| {
                Ok::<_, CommandError>(UnsatisfiedPredecessor {
                    index: prior,
                    day: campaign.member(prior).ok_or(CommandError::Format)?.day,
                    satisfied_by: policy.satisfied_by,
                    evidence,
                })
            })
            .transpose()?
    };
    let parent = if unsatisfied.is_some() {
        ParentState::Failed
    } else {
        ParentState::Succeeded
    };
    let outcome = match decide(parent, policy.on_unsatisfied).map_err(CommandError::Selection)? {
        Decision::Satisfied => None,
        Decision::Unsatisfied(UnsatisfiedAction::WaitForRepair) => {
            return Ok(DayDecision::Wait(unsatisfied.ok_or(CommandError::Format)?));
        }
        Decision::Unsatisfied(UnsatisfiedAction::Skip) => Some(DayOutcome::Skipped),
        Decision::Unsatisfied(UnsatisfiedAction::FailBeforeExecution) => {
            Some(DayOutcome::FailedBeforeExecution)
        }
        Decision::Wait => return Err(CommandError::Format),
    };
    if let Some(outcome) = outcome {
        return Ok(DayDecision::Settle(CampaignDayDisposition {
            outcome,
            stage_commit: None,
            predecessor: Some(unsatisfied.ok_or(CommandError::Format)?),
        }));
    }
    // Satisfied predecessor. Without waiting for repair, the day's own
    // definitive stage failure settles it; an issued repair keeps it open.
    if policy.on_unsatisfied == UnsatisfiedAction::WaitForRepair
        || repair::member_repair(tx, campaign.trigger(), index)?.is_some()
    {
        return Ok(DayDecision::Proceed);
    }
    match apply::original_stage_receipt(tx, namespace, campaign, index)? {
        Some(failed) if failed.completion.status == OutcomeStatus::Failed => {
            Ok(DayDecision::Settle(CampaignDayDisposition {
                outcome: DayOutcome::StageFailed,
                stage_commit: Some(failed.completion.commit),
                predecessor: None,
            }))
        }
        _ => Ok(DayDecision::Proceed),
    }
}

/// Structural read of one retained disposition. Use `verified_disposition`
/// to compare it with its recomputed decision.
fn read_disposition(
    conn: &Connection,
    campaign: &DailyCampaign,
    index: i64,
) -> Result<Option<CampaignDayDisposition>> {
    let row = conn
        .query_row(
            "SELECT disposition, reason FROM daily_campaign_disposition
             WHERE (trigger_key, member_index) = (?1, ?2)",
            params![campaign.trigger(), index],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?)),
        )
        .optional()?;
    row.map(|(column, bytes)| {
        let disposition: CampaignDayDisposition =
            serde_json::from_slice(&bytes).map_err(|_| CommandError::Format)?;
        if column != disposition.outcome.column()
            || canonical(&disposition)? != bytes
            || !campaign
                .spec()
                .predecessor
                .is_some_and(|policy| policy.on_unsatisfied != UnsatisfiedAction::WaitForRepair)
        {
            return Err(CommandError::Format);
        }
        Ok(disposition)
    })
    .transpose()
}

fn canonical(disposition: &CampaignDayDisposition) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(disposition).map_err(|_| CommandError::Format)?;
    require((1..=MAX_REASON_BYTES).contains(&bytes.len()))?;
    Ok(bytes)
}

/// A retained disposition, checked against the immutable evidence that
/// produced it. Neither a later repair nor a crossed row can change it.
pub(super) fn verified_disposition(
    conn: &Connection,
    namespace: &str,
    registration: &Registration,
    index: i64,
) -> Result<Option<CampaignDayDisposition>> {
    let Some(disposition) = read_disposition(conn, &registration.campaign, index)? else {
        return Ok(None);
    };
    if index >= registration.settled
        || decide_day(conn, namespace, registration, index)?
            != DayDecision::Settle(disposition.clone())
    {
        return Err(CommandError::Format);
    }
    Ok(Some(disposition))
}

/// Gate the first unsettled day: the ordinary path may proceed only when
/// this returns `Proceed`. The apply admission, settlement and claim paths
/// recompute the same decision in their own transactions.
pub(super) fn day_proceeds(
    tx: &Connection,
    namespace: &str,
    registration: &Registration,
    index: i64,
) -> Result<bool> {
    Ok(
        read_disposition(tx, &registration.campaign, index)?.is_none()
            && (index > registration.settled
                || decide_day(tx, namespace, registration, index)? == DayDecision::Proceed),
    )
}

impl SqliteTaskStore {
    /// Decide the first unsettled day under the campaign's declared
    /// predecessor policy. A skip, failure before execution or own stage
    /// failure is recorded with the prefix advance in one write; an exact
    /// replay, from this or another process, returns the retained decision.
    /// No apply is prepared, reserved or dispatched for a settled decision.
    pub fn gate_daily_campaign_day(&mut self, key: &str, index: i64) -> Result<CampaignDayGate> {
        require(matches!(self.schema, NativeSchema::Configured) && valid_key(key) && index >= 0)?;
        self.write(|tx, deployment| {
            let registration = registration(tx, key)?.ok_or(Rejection::Stale)?;
            let namespace = &deployment.namespace;
            require(registration.campaign.member(index).is_some())?;
            if let Some(disposition) = verified_disposition(tx, namespace, &registration, index)? {
                return Ok(CampaignDayGate::Settled(disposition));
            }
            if index != registration.settled || registration.cancellation.is_some() {
                return Ok(CampaignDayGate::Proceed);
            }
            let disposition = match decide_day(tx, namespace, &registration, index)? {
                DayDecision::Proceed => return Ok(CampaignDayGate::Proceed),
                DayDecision::Wait(predecessor) => {
                    return Ok(CampaignDayGate::WaitForRepair(predecessor));
                }
                DayDecision::Settle(disposition) => disposition,
            };
            tx.execute(
                "INSERT INTO daily_campaign_disposition (trigger_key,member_index,disposition,reason)
                 VALUES (?1,?2,?3,?4)",
                params![key, index, disposition.outcome.column(), canonical(&disposition)?],
            )?;
            require(
                tx.execute(
                    "UPDATE daily_campaign SET settled_prefix = ?2
                     WHERE trigger_key = ?1 AND settled_prefix = ?3",
                    params![key, index + 1, index],
                )? == 1,
            )?;
            Ok(CampaignDayGate::Settled(disposition))
        })
    }
}
