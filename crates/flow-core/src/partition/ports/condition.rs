//! One read-only condition over a pinned mapped port plan. This does not
//! authenticate evidence, persist requests, or establish dispatch authority.

use super::{Evidence, PortPlan, PortPlanBasis, Requirements, Selection};
use flow_model::{
    Error,
    native_task::InvocationId,
    partition::PartitionSelection,
    workflow::partitions::ports::{AssetSlice, MaterializationPin, PortCut, TaskPort},
};
use std::collections::BTreeMap;

pub const EXPRESSION: &str = "mapped-slice/v1:(missing OR newly_accepted) AND NOT in_flight";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Activity<'a> {
    /// The reader covered the declared activity scope and found no active work.
    Idle,
    /// An exact reservation/attempt covers this port and slice at the cut.
    InFlight {
        reference: &'a str,
    },
    Unknown,
}

/// Supplement the plan's evidence, without doing a second coverage match.
/// A trusted reader supplies these facts in the *same* sequence domain and
/// scope as the plan. A partial lookup is not proof of absence or idleness.
#[derive(Clone, Copy, Debug)]
pub struct SliceFacts<'a> {
    pub cut: PortCut<'a>,
    /// Meaningful for planner misses only; `None` from a point lookup is not enough.
    pub absence_proven: bool,
    /// Order of the exact plan materialization (not its task completion).
    /// `None` means the delta cannot be evaluated when a materialization exists.
    pub materialized_at: Option<u64>,
    pub activity: Activity<'a>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Coverage<'a> {
    Missing,
    Current {
        pin: &'a MaterializationPin,
        at: u64,
    },
    NewlyAccepted {
        pin: &'a MaterializationPin,
        at: u64,
    },
    AcceptanceOrderUnknown {
        pin: &'a MaterializationPin,
    },
    CoverageUnknown,
    PlannedProducer {
        invocation: &'a InvocationId,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Eligible,
    FalseInFlight,
    FalseCurrent,
    UnknownCoverage,
    UnknownAcceptanceOrder,
    UnknownPlannedProducer,
    UnknownActivity,
}

/// Three-valued predicate results: an unproven fact is not false.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Truth {
    False,
    Unknown,
    True,
}

impl Truth {
    pub fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::False, _) | (_, Self::False) => Self::False,
            (Self::True, Self::True) => Self::True,
            _ => Self::Unknown,
        }
    }

    pub fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::True, _) | (_, Self::True) => Self::True,
            (Self::False, Self::False) => Self::False,
            _ => Self::Unknown,
        }
    }
}

impl std::ops::Not for Truth {
    type Output = Self;

    fn not(self) -> Self {
        match self {
            Self::False => Self::True,
            Self::Unknown => Self::Unknown,
            Self::True => Self::False,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Quantifier {
    Any,
    All,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Candidate<'a> {
    pub upstream: &'a TaskPort,
    pub slice: &'a AssetSlice,
    pub coverage: Coverage<'a>,
    pub activity: Activity<'a>,
    pub decision: Decision,
}

impl Candidate<'_> {
    pub fn missing(&self) -> Truth {
        match self.coverage {
            Coverage::Missing => Truth::True,
            Coverage::Current { .. }
            | Coverage::NewlyAccepted { .. }
            | Coverage::AcceptanceOrderUnknown { .. } => Truth::False,
            Coverage::CoverageUnknown | Coverage::PlannedProducer { .. } => Truth::Unknown,
        }
    }

    pub fn newly_accepted(&self) -> Truth {
        match self.coverage {
            Coverage::NewlyAccepted { .. } => Truth::True,
            Coverage::Missing | Coverage::Current { .. } => Truth::False,
            Coverage::AcceptanceOrderUnknown { .. }
            | Coverage::CoverageUnknown
            | Coverage::PlannedProducer { .. } => Truth::Unknown,
        }
    }

    pub fn in_flight(&self) -> Truth {
        match self.activity {
            Activity::InFlight { .. } => Truth::True,
            Activity::Idle => Truth::False,
            Activity::Unknown => Truth::Unknown,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Input<'a> {
    pub invocation: &'a InvocationId,
    pub input: &'a TaskPort,
    pub upstream: &'a TaskPort,
    pub relation_revision: &'a str,
    pub anchors: &'a [PartitionSelection],
    /// Indices into the report's candidate list, in the planner's order.
    /// Empty is the planner's `NoDependencies`, not unknown coverage.
    pub candidates: Vec<usize>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Report<'a> {
    cut: PortCut<'a>,
    since: PortCut<'a>,
    inputs: Vec<Input<'a>>,
    candidates: Vec<Candidate<'a>>,
}

impl<'a> Report<'a> {
    pub fn expression(&self) -> &'static str {
        EXPRESSION
    }
    pub fn cut(&self) -> PortCut<'a> {
        self.cut
    }
    pub fn since(&self) -> PortCut<'a> {
        self.since
    }
    pub fn inputs(&self) -> &[Input<'a>] {
        &self.inputs
    }
    pub fn candidates(&self) -> &[Candidate<'a>] {
        &self.candidates
    }
    pub fn eligible(&self) -> impl Iterator<Item = &Candidate<'a>> {
        self.candidates
            .iter()
            .filter(|candidate| candidate.decision == Decision::Eligible)
    }

    /// Evaluate a predicate over exactly one input's pinned dependencies.
    /// An empty mapping is false for `Any` and true for `All`. `None`
    /// means the input index does not exist.
    pub fn quantify_input(
        &self,
        input: usize,
        quantifier: Quantifier,
        mut predicate: impl FnMut(&Candidate<'a>) -> Truth,
    ) -> Option<Truth> {
        let input = self.inputs.get(input)?;
        let (identity, decisive, combine): (_, _, fn(Truth, Truth) -> Truth) = match quantifier {
            Quantifier::Any => (Truth::False, Truth::True, Truth::or),
            Quantifier::All => (Truth::True, Truth::False, Truth::and),
        };
        let mut result = identity;
        for &index in &input.candidates {
            result = combine(result, predicate(&self.candidates[index]));
            if result == decisive {
                break;
            }
        }
        Some(result)
    }
}

/// Inspect one mapped-only plan without re-expanding it or consulting a live
/// clock. `since` is an exclusive lower bound for materialization acceptance.
/// A row shared by multiple mapped inputs is read and considered only once.
pub fn explain<'a>(
    plan: &'a PortPlan<'a>,
    since: PortCut<'a>,
    mut read: impl FnMut(
        PortCut<'a>,
        &'a TaskPort,
        &'a AssetSlice,
        &'a Evidence<'a>,
    ) -> Result<SliceFacts<'a>, Error>,
) -> Result<Report<'a>, Error> {
    let PortPlanBasis::AtCut(cut) = plan.basis() else {
        return Err(Error("MAPPED_CONDITION_REQUIRES_CUT"));
    };
    if since.namespace != cut.namespace || since.sequence > cut.sequence {
        return Err(Error("MAPPED_CONDITION_BASELINE_MISMATCH"));
    }

    let mut report = Report {
        cut,
        since,
        inputs: Vec::new(),
        candidates: Vec::new(),
    };
    let mut seen = BTreeMap::new();
    for (invocation, inputs) in plan.batch().iter().zip(plan.inputs()) {
        for input in inputs {
            let Selection::Mapped(mapped) = input.binding.selection else {
                return Err(Error("MAPPED_CONDITION_REQUIRES_MAPPING"));
            };
            let binding = mapped.binding();
            let mut indices = Vec::new();
            if let Requirements::Required(required) = &input.requirements {
                for (slice, evidence) in required {
                    let key = (binding.upstream, *slice);
                    let index = match seen.entry(key) {
                        std::collections::btree_map::Entry::Occupied(entry) => {
                            let &(index, original) = entry.get();
                            if original != evidence {
                                return Err(Error("MAPPED_CONDITION_INCONSISTENT_PLAN"));
                            }
                            index
                        }
                        std::collections::btree_map::Entry::Vacant(entry) => {
                            let facts = read(cut, key.0, key.1, evidence)?;
                            let index = report.candidates.len();
                            report
                                .candidates
                                .push(candidate(cut, since, key, evidence, facts)?);
                            entry.insert((index, evidence));
                            index
                        }
                    };
                    indices.push(index);
                }
            }
            report.inputs.push(Input {
                invocation: invocation.invocation,
                input: binding.input,
                upstream: binding.upstream,
                relation_revision: binding.relation_revision,
                anchors: binding.anchors,
                candidates: indices,
            });
        }
    }
    Ok(report)
}

fn candidate<'a>(
    cut: PortCut<'a>,
    since: PortCut<'a>,
    (upstream, slice): (&'a TaskPort, &'a AssetSlice),
    evidence: &'a Evidence<'a>,
    facts: SliceFacts<'a>,
) -> Result<Candidate<'a>, Error> {
    if facts.cut != cut {
        return Err(Error("MAPPED_CONDITION_CUT_MISMATCH"));
    }
    let coverage = match (evidence, facts.materialized_at, facts.absence_proven) {
        (Evidence::Accepted(pin), Some(at), false) if (1..=cut.sequence).contains(&at) => {
            if at > since.sequence {
                Coverage::NewlyAccepted { pin, at }
            } else {
                Coverage::Current { pin, at }
            }
        }
        (Evidence::Accepted(pin), None, false) => Coverage::AcceptanceOrderUnknown { pin },
        (Evidence::Missing, None, true) => Coverage::Missing,
        (Evidence::Missing, None, false) => Coverage::CoverageUnknown,
        (Evidence::Planned { producer }, None, false) => Coverage::PlannedProducer {
            invocation: producer,
        },
        _ => return Err(Error("MAPPED_CONDITION_CONTRADICTORY_EVIDENCE")),
    };
    let decision = match (&coverage, facts.activity) {
        (_, Activity::InFlight { .. }) => Decision::FalseInFlight,
        (Coverage::Current { .. }, _) => Decision::FalseCurrent,
        (Coverage::CoverageUnknown, _) => Decision::UnknownCoverage,
        (Coverage::AcceptanceOrderUnknown { .. }, _) => Decision::UnknownAcceptanceOrder,
        (Coverage::PlannedProducer { .. }, _) => Decision::UnknownPlannedProducer,
        (Coverage::Missing | Coverage::NewlyAccepted { .. }, Activity::Unknown) => {
            Decision::UnknownActivity
        }
        (Coverage::Missing | Coverage::NewlyAccepted { .. }, Activity::Idle) => Decision::Eligible,
    };
    Ok(Candidate {
        upstream,
        slice,
        coverage,
        activity: facts.activity,
        decision,
    })
}
