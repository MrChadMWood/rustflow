//! Exact single-day conditions over trusted historical evidence. No read-side
//! decision reserves work, records a task outcome or permits a retry.

use super::{PredecessorPlan, PredecessorRange, derive};
use crate::{capture_order::UnsatisfiedAction, control::evaluate};
use flow_model::{
    Error, Limits, asset,
    calendar::PinnedCalendar,
    control::{ControlDecision, ControlRule, ParentState},
    native_task::{Deployment, InvocationId, OutcomeStatus, Receipt, valid_digest, valid_key},
    partition::{PartitionSelection, PinnedSpace, time::InvocationTimePin, window::LocalGrain},
    result_bundle::NativeMaterialization,
};
use std::ops::Range;

pub struct Daily<'a> {
    space: &'a PinnedSpace,
    time: &'a InvocationTimePin,
    plan: PredecessorPlan,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Day {
    Current,
    Prior,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cut<'a> {
    pub deployment: &'a Deployment,
    /// Identifies an immutable evidence view in the owning reader's domain.
    /// Neither wall time nor a source checkpoint is a native outcome cut.
    pub revision: &'a str,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Point<'a> {
    pub cut: Cut<'a>,
    pub partition: &'a PartitionSelection,
    /// Selected independently of the receipt, including when no receipt exists.
    pub invocation: &'a InvocationId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Requirement<'a> {
    TaskSuccess,
    Materialization(Slot<'a>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Slot<'a> {
    pub binding: &'a str,
    pub coordinate: &'a str,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Query<'a> {
    pub anchor: &'a PartitionSelection,
    pub day: Day,
    pub cut: Cut<'a>,
    pub invocation: &'a InvocationId,
    pub requirement: Requirement<'a>,
    pub on_unsatisfied: UnsatisfiedAction,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Output<'a> {
    Unknown,
    /// Complete retained evidence for this receipt excludes this exact slot.
    Absent(Slot<'a>),
    Accepted(&'a NativeMaterialization),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Observation<'a> {
    /// No sufficient evidence, including pending, active or unresolved held work.
    Unresolved,
    /// The authoritative coverage view explicitly closes this missing point.
    Missing,
    /// A settled receipt within this evidence cut, not a losing retry attempt
    /// or a receipt still subject to an unresolved hold.
    Accepted {
        receipt: &'a Receipt,
        output: Output<'a>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Facts<'a> {
    pub point: Point<'a>,
    pub observation: Observation<'a>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Satisfied,
    Wait,
    Unsatisfied(UnsatisfiedAction),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reason<'a> {
    Unresolved,
    Missing,
    Failed(&'a Receipt),
    TaskSucceeded(&'a Receipt),
    OutputUnknown(&'a Receipt),
    NoMaterialization(&'a Receipt),
    Materialized(&'a Receipt, &'a NativeMaterialization),
}

#[derive(Debug, PartialEq, Eq)]
pub struct Report<'a> {
    pub query: Query<'a>,
    pub required: PartitionSelection,
    pub decision: Decision,
    pub reason: Reason<'a>,
}

impl<'a> Daily<'a> {
    /// The owner authenticates the space and TIME records and their visibility.
    /// Civil lag is exactly one, even when UTC day starts differ by 23/25 hours.
    pub fn new(
        space: &'a PinnedSpace,
        time: &'a InvocationTimePin,
        calendar: &PinnedCalendar,
        local: Range<i64>,
        limits: Limits,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Self, Error> {
        let exact = InvocationTimePin::from_calendar(
            time.binding_id(),
            space,
            time.axis(),
            calendar,
            limits,
            charge,
        )?;
        if *time != exact {
            return Err(Error("DAILY_CONDITION_TIME_MISMATCH"));
        }
        let range = PredecessorRange::new(LocalGrain::Day, local.start, local.end, 1)?;
        let plan = derive(space, time.axis(), calendar, range, limits, charge)?;
        Ok(Self { space, time, plan })
    }

    /// Resolve the required coordinate without treating the initial boundary
    /// as success. A seed needs a separate independently authorized policy.
    pub fn required(
        &self,
        anchor: &PartitionSelection,
        day: Day,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<PartitionSelection, Error> {
        self.time.fields().validate_selection(anchor, self.space)?;
        let target = anchor.member_index();
        // Edges sort by source, not target; meter the bounded scan.
        for &(source, to) in self.plan.relation.pairs() {
            charge(1)?;
            if target == to {
                return PartitionSelection::for_member(
                    self.space,
                    if day == Day::Prior { source } else { target },
                    Some(self.time),
                );
            }
        }
        charge(self.plan.seeds.member_indices().len())?;
        if self
            .plan
            .seeds
            .member_indices()
            .binary_search(&target)
            .is_err()
        {
            return Err(Error("DAILY_CONDITION_OUTSIDE_PLAN"));
        }
        if day == Day::Prior {
            return Err(Error("DAILY_CONDITION_SEED_REQUIRED"));
        }
        Ok(anchor.clone())
    }

    /// Compare one verified fact to the independently supplied cut and producer.
    /// The caller must attest cut membership, absence, and exact partition and
    /// output ownership from retained data; an exact receipt lookup alone
    /// cannot attest any of those. Corrupt or unavailable reads are not misses.
    pub fn explain<'q>(
        &self,
        query: Query<'q>,
        facts: Facts<'q>,
        charge: &mut impl FnMut(usize) -> Result<(), Error>,
    ) -> Result<Report<'q>, Error> {
        let required = self.required(query.anchor, query.day, charge)?;
        if facts.point.cut != query.cut
            || *facts.point.partition != required
            || facts.point.invocation != query.invocation
            || !query.invocation.is_valid()
            || !valid_key(&query.cut.deployment.namespace)
            || !valid_key(&query.cut.deployment.incarnation)
            || !valid_key(query.cut.revision)
        {
            return Err(Error("DAILY_CONDITION_POINT_MISMATCH"));
        }
        if let Requirement::Materialization(Slot {
            binding,
            coordinate,
        }) = query.requirement
        {
            asset::content_ref(binding, "asset_binding")?;
            asset::content_ref(coordinate, "asset_coordinate")?;
        }

        let reason = match facts.observation {
            Observation::Unresolved => Reason::Unresolved,
            Observation::Missing => Reason::Missing,
            Observation::Accepted { receipt, output } => {
                let accepted = &receipt.completion;
                if accepted.fence.deployment != *query.cut.deployment
                    || accepted.fence.invocation != *query.invocation
                    || !valid_key(&accepted.commit)
                    || !valid_digest(&accepted.outcome)
                {
                    return Err(Error("DAILY_CONDITION_RECEIPT_MISMATCH"));
                }
                match (accepted.status, query.requirement, output) {
                    (OutcomeStatus::Failed, _, Output::Accepted(_)) => {
                        return Err(Error("DAILY_CONDITION_OUTPUT_MISMATCH"));
                    }
                    (OutcomeStatus::Failed, _, _) => Reason::Failed(receipt),
                    (OutcomeStatus::Succeeded, Requirement::TaskSuccess, _) => {
                        Reason::TaskSucceeded(receipt)
                    }
                    (OutcomeStatus::Succeeded, _, Output::Unknown) => {
                        Reason::OutputUnknown(receipt)
                    }
                    (
                        OutcomeStatus::Succeeded,
                        Requirement::Materialization(required),
                        Output::Absent(absent),
                    ) => {
                        if required != absent {
                            return Err(Error("DAILY_CONDITION_OUTPUT_MISMATCH"));
                        }
                        Reason::NoMaterialization(receipt)
                    }
                    (
                        OutcomeStatus::Succeeded,
                        Requirement::Materialization(Slot {
                            binding,
                            coordinate,
                        }),
                        Output::Accepted(materialized),
                    ) => {
                        asset::content_ref(&materialized.id, "materialization")?;
                        if materialized.commit != accepted.commit
                            || materialized.binding != binding
                            || materialized.coordinate != coordinate
                            || materialized.artifact.workspace_id()
                                != query.cut.deployment.namespace
                        {
                            return Err(Error("DAILY_CONDITION_OUTPUT_MISMATCH"));
                        }
                        Reason::Materialized(receipt, materialized)
                    }
                }
            }
        };
        let parent = match reason {
            Reason::TaskSucceeded(_) | Reason::Materialized(..) => ParentState::Succeeded,
            Reason::Unresolved | Reason::OutputUnknown(_) => ParentState::Waiting,
            Reason::Missing | Reason::Failed(_) | Reason::NoMaterialization(_) => {
                ParentState::Failed
            }
        };
        let decision = decide(parent, query.on_unsatisfied)?;
        Ok(Report {
            query,
            required,
            decision,
            reason,
        })
    }
}

/// The shared single-day task predicate. The caller must establish the exact
/// civil membership and whether the observed predecessor is definitive.
pub fn decide(parent: ParentState, on_unsatisfied: UnsatisfiedAction) -> Result<Decision, Error> {
    match evaluate(ControlRule::AllSuccess, &[parent])? {
        ControlDecision::Satisfied => Ok(Decision::Satisfied),
        ControlDecision::Unsatisfied => Ok(Decision::Unsatisfied(on_unsatisfied)),
        ControlDecision::Waiting
        | ControlDecision::UncertaintyBarrier
        | ControlDecision::PrerequisiteBarrier => Ok(Decision::Wait),
    }
}
