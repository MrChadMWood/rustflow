//! Separately authorized prior civil day task success, not sparse destination evidence.
use super::*;
use crate::native_task::trigger::{catalog, read_evaluation};
use flow_core::{
    partition::predecessor::condition::{Decision, decide},
    schedule::{DailyCivilSchedule, DailyCivilSpec, TickDecision},
};
use flow_model::{Limits, calendar::PinnedCalendar, control::ParentState};

const LIMITS: Limits = Limits {
    bytes: 4096,
    depth: 16,
    nodes: 1024,
    integer_digits: 32,
};

/// One exact scheduled civil predecessor and at most one approved repair.
/// Both points use the same calendar, civil day and immutable ordinary cut.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DailyPredecessorPolicy {
    pub consumer_day: i64,
    pub second_of_day: u32,
    pub max_lateness_seconds: u32,
    pub tzif: Vec<u8>,
    pub horizon_start_utc: i64,
    pub horizon_end_utc: i64,
    pub target_digest: String,
    pub on_unsatisfied: UnsatisfiedAction,
    pub original: DailySchedulePoint,
    pub repair: Option<DailySchedulePoint>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DailySchedulePoint {
    pub trigger: String,
    pub evaluation: String,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DailyDisposition {
    Satisfied,
    WaitForRepair,
    Skipped,
    FailedBeforeExecution,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Reason {
    MissedDeadline {
        due_utc: i64,
    },
    CivilGap {
        settled_utc: i64,
    },
    Accepted {
        receipt: String,
        invocation: InvocationId,
        outcome_digest: String,
        succeeded: bool,
    },
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Evidence {
    trigger: String,
    evaluation: String,
    day: i64,
    reason: Reason,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DailyDecision {
    pub disposition: DailyDisposition,
    original: Evidence,
    repair: Option<Evidence>,
}

impl Evidence {
    fn parent(&self) -> ParentState {
        match self.reason {
            Reason::Accepted {
                succeeded: true, ..
            } => ParentState::Succeeded,
            _ => ParentState::Failed,
        }
    }
}

impl DailyPredecessorPolicy {
    fn points(
        &self,
        conn: &Connection,
        mut read: impl FnMut(&DailyCivilSchedule<'_>, &DailySchedulePoint, i64) -> Result<()>,
    ) -> Result<()> {
        require(self.tzif.len() <= LIMITS.bytes && valid_digest(&self.target_digest))?;
        let prior = self.consumer_day.checked_sub(1).ok_or(Rejection::Invalid)?;
        if let Some(repair) = &self.repair {
            require(
                repair.trigger != self.original.trigger
                    && self.on_unsatisfied == UnsatisfiedAction::WaitForRepair,
            )?;
        }
        let cut = catalog::read_cut(conn, &self.target_digest)?.ok_or(Rejection::Conflict)?;
        let mut charge = meter();
        let calendar = PinnedCalendar::from_tzif(
            &self.tzif,
            self.horizon_start_utc,
            self.horizon_end_utc,
            LIMITS,
            &mut charge,
        )
        .map_err(CommandError::Schedule)?;
        for point in std::iter::once(&self.original).chain(&self.repair) {
            require(valid_key(&point.evaluation))?;
            let schedule = DailyCivilSchedule::new(
                &point.trigger,
                DailyCivilSpec {
                    first_day: prior,
                    last_day: prior,
                    second_of_day: self.second_of_day,
                    max_lateness_seconds: self.max_lateness_seconds,
                },
                &calendar,
                &cut,
                LIMITS,
                &mut charge,
            )
            .map_err(CommandError::Schedule)?;
            catalog::check_daily_task_registration(conn, &schedule)?;
            read(&schedule, point, prior)?;
        }
        Ok(())
    }

    pub(super) fn assess(
        &self,
        conn: &Connection,
        deployment: &Deployment,
    ) -> Result<Option<DailyDecision>> {
        let mut original = None;
        let mut repair = None;
        self.points(conn, |schedule, point, day| {
            if point.trigger == self.original.trigger {
                original = evidence(conn, deployment, schedule, point, day)?;
            } else if original
                .as_ref()
                .is_some_and(|original| original.parent() == ParentState::Failed)
            {
                repair = evidence(conn, deployment, schedule, point, day)?
                    .filter(|entry| entry.parent() == ParentState::Succeeded);
            }
            Ok(())
        })?;
        let Some(original) = original else {
            return Ok(None);
        };
        let disposition = match decide(original.parent(), self.on_unsatisfied)
            .map_err(CommandError::Selection)?
        {
            Decision::Satisfied => DailyDisposition::Satisfied,
            Decision::Unsatisfied(UnsatisfiedAction::WaitForRepair) if repair.is_some() => {
                DailyDisposition::Satisfied
            }
            Decision::Unsatisfied(UnsatisfiedAction::WaitForRepair) => {
                DailyDisposition::WaitForRepair
            }
            Decision::Unsatisfied(UnsatisfiedAction::Skip) => DailyDisposition::Skipped,
            Decision::Unsatisfied(UnsatisfiedAction::FailBeforeExecution) => {
                DailyDisposition::FailedBeforeExecution
            }
            Decision::Wait => return Ok(None),
        };
        Ok(Some(DailyDecision {
            disposition,
            original,
            repair,
        }))
    }
}

impl SqliteTaskStore {
    /// Validate the owner policy's registrations before publishing a target.
    /// The later wake independently checks the selected retained outcome.
    pub fn check_daily_predecessor_policy(&self, policy: &DailyPredecessorPolicy) -> Result<()> {
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, &self.deployment)?;
        policy.points(&tx, |_, _, _| Ok(()))?;
        tx.commit()?;
        Ok(())
    }
}

fn meter() -> impl FnMut(usize) -> std::result::Result<(), flow_model::Error> {
    let mut remaining = 50_000usize;
    move |cost| {
        remaining = remaining
            .checked_sub(cost)
            .ok_or(flow_model::Error("RESOURCE_LIMIT"))?;
        Ok(())
    }
}

fn evidence(
    conn: &Connection,
    deployment: &Deployment,
    schedule: &DailyCivilSchedule<'_>,
    point: &DailySchedulePoint,
    day: i64,
) -> Result<Option<Evidence>> {
    let Some(evaluation) = read_evaluation(conn, &point.trigger, &point.evaluation)? else {
        return Ok(None);
    };
    let reason = match schedule
        .verify_day(&evaluation, day, &mut meter())
        .map_err(CommandError::Schedule)?
    {
        TickDecision::MissedDeadline { due_utc } => Reason::MissedDeadline { due_utc },
        TickDecision::CivilGap { settled_utc } => Reason::CivilGap { settled_utc },
        TickDecision::NotScheduled { .. }
        | TickDecision::SkippedLate { .. }
        | TickDecision::Coalesced { .. } => return Err(Rejection::Conflict.into()),
        TickDecision::Request { .. } => {
            let key = schedule
                .day_request_key(day)
                .map_err(CommandError::Schedule)?;
            let Some(id) = catalog::read_daily_task(conn, deployment, schedule, &evaluation, &key)?
            else {
                return Ok(None);
            };
            let point =
                SqliteTaskStore::read_catalog_invocation_on(conn, &deployment.namespace, &id, 0)?
                    .ok_or(CommandError::Format)?;
            if point.recovery_hold.is_some() {
                return Ok(None);
            }
            let Some(receipt) = point.accepted else {
                return Ok(None);
            };
            let completion = receipt.completion;
            require(
                completion.fence.deployment == *deployment && completion.fence.invocation == id,
            )?;
            Reason::Accepted {
                receipt: completion.commit,
                invocation: id,
                outcome_digest: completion.outcome,
                succeeded: completion.status == OutcomeStatus::Succeeded,
            }
        }
    };
    Ok(Some(Evidence {
        trigger: point.trigger.clone(),
        evaluation: point.evaluation.clone(),
        day,
        reason,
    }))
}
