//! Bounded planning for the previous nonempty accepted capture, in source
//! acceptance order. Civil/calendar order is `partition::predecessor` instead.
//! This module does not authenticate history, reserve scopes or grant dispatch.

use flow_model::{
    Error,
    asset::content_ref,
    control::{ControlDecision, ControlRule, ParentState, evaluate},
    native_consumption::{ConsumptionScope, ProtectedConsumptionIntent},
    native_selection::{CaptureSelection, CaptureSelectionRequest, ExactCaptureRequest},
    native_task::{
        AcceptedCaptureBatch, CaptureBatchPage, MAX_CAPTURE_BATCH_PAGE, valid_digest, valid_key,
    },
};
use std::collections::{BTreeMap, BTreeSet};

pub const MAX_HISTORY_BATCHES: usize = MAX_CAPTURE_BATCH_PAGE as usize;
const MAX_OUTPUTS_PER_BATCH: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcceptancePolicy {
    /// Split into individual acceptance units. Each edge needs retained evidence.
    StrictPerBatch,
    /// One atomic application in source acceptance order. Internal adjacency
    /// means application order, not separate predecessor acceptance.
    AtomicGroupInSourceOrder,
}

/// A definite ordered-declaration refusal. Backends return it only from a
/// read-only check or from inside a write transaction before any write, so
/// the transaction rolls back and nothing was declared, reserved or applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderRefusal {
    /// The request declares the initial boundary, but the bound scope's
    /// initial boundary is another batch.
    ScopeAlreadyInitial,
    /// The named prior is not this batch's immediate nonempty predecessor in
    /// the bound scope (for example, it skips an accepted batch).
    PredecessorMissing,
    /// The named prior does not precede this batch in source order.
    BatchOutOfOrder,
    /// The request's acceptance contract (strict or atomic group) differs
    /// from the scope's immutable contract.
    ContractMismatch,
    /// The named batches are not the adjacent nonempty batches in source
    /// order up to the cut (for example, a group that skips a batch).
    SelectionMismatch,
}

impl OrderRefusal {
    pub const fn code(self) -> &'static str {
        match self {
            Self::ScopeAlreadyInitial => "ORDERED_SCOPE_ALREADY_INITIAL",
            Self::PredecessorMissing => "ORDERED_PREDECESSOR_MISSING",
            Self::BatchOutOfOrder => "ORDERED_BATCH_OUT_OF_ORDER",
            Self::ContractMismatch => "ORDERED_CONTRACT_MISMATCH",
            Self::SelectionMismatch => "ORDERED_SELECTION_MISMATCH",
        }
    }

    /// A declared edge whose prior is not before its first batch.
    pub fn for_edge(prior: InitialBoundary<'_>, first: InitialBoundary<'_>) -> Option<Self> {
        (first.revision <= prior.revision).then_some(Self::BatchOutOfOrder)
    }

    /// Classify a declared edge (`prior` commit, `None` for the initial
    /// boundary) against the planned unit's requirement. `None` matches.
    pub fn for_requirement(requirement: &Requirement<'_>, prior: Option<&str>) -> Option<Self> {
        match (requirement, prior) {
            (Requirement::DeclaredSourceOrigin(_), None) => None,
            (Requirement::PriorBatch { batch, .. }, Some(prior)) if batch.commit == prior => None,
            (Requirement::PriorBatch { .. }, None) => Some(Self::ScopeAlreadyInitial),
            (_, Some(_)) => Some(Self::PredecessorMissing),
        }
    }

    /// Classify a native order-window read or planning error for a declared
    /// edge whose shape the caller already validated (`coverage_after`). The
    /// initial boundary mismatch means another initial batch (no prior) or a
    /// prior outside the scope; a suffix mismatch in the verified read means
    /// another nonempty batch lies between the named prior and this batch.
    /// A group that skips a nonempty batch is not contiguous. Other errors
    /// stay generic.
    pub fn for_plan_error(error: Error, with_prior: bool) -> Option<Self> {
        match (error.0, with_prior) {
            ("CAPTURE_ORDER_INITIAL_BOUNDARY_MISMATCH", false) => Some(Self::ScopeAlreadyInitial),
            ("CAPTURE_ORDER_INITIAL_BOUNDARY_MISMATCH", true)
            | ("CAPTURE_ORDER_SUFFIX_BOUNDARY_MISMATCH", true) => Some(Self::PredecessorMissing),
            ("CAPTURE_ORDER_GROUP_NOT_CONTIGUOUS", _) => Some(Self::SelectionMismatch),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UnsatisfiedAction {
    WaitForRepair,
    Skip,
    FailBeforeExecution,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InitialBoundary<'a> {
    pub revision: i64,
    pub commit: &'a str,
}

/// Independent, trusted binding of the policy to the exact progress domain.
/// Do not derive this from the candidate request. Source origin is a policy
/// choice (not an inference from the first returned row).
pub struct AuthorizedOrder<'a> {
    pub namespace: &'a str,
    pub scope: &'a ConsumptionScope,
    pub source: &'a str,
    pub cut: i64,
    pub policy: &'a str,
    pub initial: Option<InitialBoundary<'a>>,
    pub acceptance: AcceptancePolicy,
    pub on_unsatisfied: UnsatisfiedAction,
}

pub enum HistoryStart<'a> {
    /// The reader proved there are no earlier nonempty acceptances at this cut.
    SourceOrigin,
    /// Exact independently read immediate predecessor of the first `batches`
    /// entry. This batch is context, not eligible for selection in this window.
    After(&'a AcceptedCaptureBatch),
}

/// Trusted reader's coverage statement: all nonempty acceptances from `start`
/// through `cut` (inclusive) are present and in source revision order. Gaps
/// must be proven empty by the reader, not guessed from revision numbers.
/// A cursor, an arbitrary history page or a pending-only page is not a proof.
/// The planner checks binding and shape, not the reader's authority/completeness.
pub struct CompleteHistory<'a> {
    pub namespace: &'a str,
    pub source: &'a str,
    pub cut: i64,
    pub start: HistoryStart<'a>,
    pub batches: &'a [AcceptedCaptureBatch],
}

/// Independently observed state for one exact materialization in this scope.
/// Accepted destination confirmation counts even if it changed no rows. A
/// successful task, capture cursor, empty poll or materialization alone does not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplicationEvidence<'a> {
    Confirmed {
        receipt: &'a str,
    },
    PendingOrRunning,
    Held,
    /// Verified definitive negative evidence, with no unresolved effect.
    DefinitivelyUnsatisfied {
        outcome: &'a str,
    },
}

pub struct EvidenceSnapshot<'a, 'map> {
    pub scope: &'a ConsumptionScope,
    pub source: &'a str,
    /// The history selection cut, not a destination or global evidence clock.
    /// A later independent read can see repairs for the same source cut.
    pub cut: i64,
    /// Keyed by exact accepted materialization ID. Missing entries are unknown.
    pub applications: &'map BTreeMap<&'a str, ApplicationEvidence<'a>>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Requirement<'a> {
    DeclaredSourceOrigin(InitialBoundary<'a>),
    PriorBatch {
        batch: &'a AcceptedCaptureBatch,
        /// Evidence in the predecessor's output order. None means unknown.
        evidence: Vec<Option<ApplicationEvidence<'a>>>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    PredecessorSatisfied,
    Wait,
    /// A proposed disposition only. No invocation has run or been recorded.
    DefinitivelyUnsatisfied(UnsatisfiedAction),
}

#[derive(Debug, PartialEq, Eq)]
pub struct AcceptanceUnit<'a> {
    /// One batch in strict mode; explicit order within an atomic group.
    pub apply_in_order: Vec<&'a AcceptedCaptureBatch>,
    pub requirement: Requirement<'a>,
    pub decision: Decision,
    exact_request: ExactCaptureRequest,
    selection: CaptureSelection,
}

impl AcceptanceUnit<'_> {
    /// Replay pins for this unit alone, not the original load proposal.
    pub fn exact_request(&self) -> &ExactCaptureRequest {
        &self.exact_request
    }

    pub fn selection_digest(&self) -> &str {
        self.selection.digest()
    }

    /// Bind the caller's stable destination operation for this unit. Strict
    /// units need separate operation identities, not the original load key.
    /// This may describe a waiting unit and grants no execution authority.
    pub fn bind_operation(&self, operation: &str) -> Result<ProtectedConsumptionIntent, Error> {
        ProtectedConsumptionIntent::for_selection(&self.selection, operation)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct OrderPlan<'a> {
    pub scope: &'a ConsumptionScope,
    pub source: &'a str,
    pub cut: i64,
    pub policy: &'a str,
    pub acceptance: AcceptancePolicy,
    /// The exact candidate's native selection identity, not a split-unit pin
    /// or grant. Bind each strict unit's own invocation/selection separately.
    pub proposed_selection: String,
    pub units: Vec<AcceptanceUnit<'a>>,
}

/// Plan only whole, nonempty capture batches. An explicit subset of outputs
/// from one batch cannot satisfy or redefine its ordering unit. This checks
/// the predecessor condition only, not current eligibility to apply inputs
/// (duplicate/repeat protections, write holds, reservations, etc.).
pub fn plan<'a>(
    authorized: &AuthorizedOrder<'a>,
    history: Option<&CompleteHistory<'a>>,
    proposal: &ExactCaptureRequest,
    evidence: &EvidenceSnapshot<'a, '_>,
) -> Result<OrderPlan<'a>, Error> {
    let history = history.ok_or(Error("MISSING_CAPTURE_ORDER_HISTORY"))?;
    let request = proposal.as_request();
    let scope = ConsumptionScope::new(
        authorized.namespace,
        request.consumer,
        request.target,
        request.target_incarnation,
        request.generation,
    )?;
    if &scope != authorized.scope
        || evidence.scope != authorized.scope
        || history.namespace != authorized.namespace
        || [request.source, history.source, evidence.source]
            .into_iter()
            .any(|source| source != authorized.source)
        || [request.cut, history.cut, evidence.cut]
            .into_iter()
            .any(|cut| cut != authorized.cut)
        || request.policy != authorized.policy
    {
        return Err(Error("CAPTURE_ORDER_BINDING_MISMATCH"));
    }

    let anchor = match history.start {
        HistoryStart::SourceOrigin => None,
        HistoryStart::After(batch) => Some(batch),
    };
    if history.batches.len() > MAX_HISTORY_BATCHES - usize::from(anchor.is_some())
        || evidence.applications.len() > MAX_HISTORY_BATCHES * MAX_OUTPUTS_PER_BATCH
    {
        return Err(Error("CAPTURE_ORDER_LIMIT"));
    }

    let mut commits = BTreeSet::new();
    let mut inputs = BTreeMap::new();
    let mut previous_revision = 0;
    for (index, batch) in anchor.into_iter().chain(history.batches).enumerate() {
        let revision = batch.capture.revision().ok_or(INVALID_HISTORY)?;
        if batch.capture.source != history.source
            || revision <= previous_revision
            || revision > history.cut
            || !valid_key(&batch.commit)
            || !commits.insert(batch.commit.as_str())
            || !(1..=MAX_OUTPUTS_PER_BATCH).contains(&batch.materializations.len())
        {
            return Err(INVALID_HISTORY);
        }
        if index == 0
            && let Some(initial) = authorized.initial
            && (!valid_key(initial.commit)
                || !(1..=authorized.cut).contains(&initial.revision)
                || revision < initial.revision
                || (anchor.is_none() && revision != initial.revision)
                || (revision == initial.revision && batch.commit != initial.commit))
        {
            return Err(Error("CAPTURE_ORDER_INITIAL_BOUNDARY_MISMATCH"));
        }
        for item in &batch.materializations {
            if item.commit != batch.commit
                || item.artifact.workspace_id() != history.namespace
                || content_ref(&item.id, "materialization").is_err()
                || content_ref(&item.binding, "asset_binding").is_err()
                || content_ref(&item.coordinate, "asset_coordinate").is_err()
                || inputs.insert(item.id.as_str(), index).is_some()
            {
                return Err(INVALID_HISTORY);
            }
        }
        if batch
            .materializations
            .windows(2)
            .any(|pair| pair[0].coordinate >= pair[1].coordinate)
        {
            return Err(INVALID_HISTORY);
        }
        previous_revision = revision;
    }
    for (id, state) in evidence.applications {
        if content_ref(id, "materialization").is_err() || !inputs.contains_key(id) {
            return Err(Error("CAPTURE_ORDER_EVIDENCE_MISMATCH"));
        }
        if let ApplicationEvidence::Confirmed { receipt: digest }
        | ApplicationEvidence::DefinitivelyUnsatisfied { outcome: digest } = state
            && !valid_digest(digest)
        {
            return Err(Error("CAPTURE_ORDER_EVIDENCE_MISMATCH"));
        }
    }

    let ids = request.exact_inputs.expect("validated exact request");
    let mut selected = Vec::new();
    for id in ids {
        let index = inputs
            .get(id.as_str())
            .and_then(|index| index.checked_sub(usize::from(anchor.is_some())))
            .ok_or(Error("CAPTURE_ORDER_INPUT_NOT_COVERED"))?;
        if selected.last() != Some(&index) {
            selected.push(index);
        }
    }
    if !selected.windows(2).all(|pair| pair[0] < pair[1])
        || !selected
            .iter()
            .flat_map(|index| &history.batches[*index].materializations)
            .map(|item| &item.id)
            .eq(ids)
    {
        return Err(Error("CAPTURE_ORDER_REQUIRES_WHOLE_BATCHES_IN_ORDER"));
    }
    if authorized.acceptance == AcceptancePolicy::AtomicGroupInSourceOrder
        && !selected.windows(2).all(|pair| pair[1] == pair[0] + 1)
    {
        return Err(Error("CAPTURE_ORDER_GROUP_NOT_CONTIGUOUS"));
    }

    // Use the same native binding for both the proposal and individual units,
    // including policy, reader, materializations and cut.
    let select = |exact: &ExactCaptureRequest, indices: &[usize]| {
        CaptureSelection::from_page(
            authorized.namespace,
            &exact.as_request(),
            CaptureBatchPage {
                cut_revision: authorized.cut,
                batches: indices
                    .iter()
                    .map(|i| history.batches[*i].clone())
                    .collect(),
                next_after: None,
            },
        )
    };
    let selection = select(proposal, &selected)?;
    let proposed_selection = selection.digest().into();

    let unit = |indices: &[usize], exact_request, selection| -> Result<_, Error> {
        let first = indices[0];
        let predecessor = first
            .checked_sub(1)
            .map(|prior| &history.batches[prior])
            .or(anchor);
        let (requirement, decision) = match predecessor {
            Some(batch) => decide(batch, evidence, authorized.on_unsatisfied)?,
            None => (
                Requirement::DeclaredSourceOrigin(
                    authorized
                        .initial
                        .ok_or(Error("MISSING_CAPTURE_ORDER_INITIAL_BOUNDARY"))?,
                ),
                Decision::PredecessorSatisfied,
            ),
        };
        Ok(AcceptanceUnit {
            apply_in_order: indices.iter().map(|i| &history.batches[*i]).collect(),
            requirement,
            decision,
            exact_request,
            selection,
        })
    };
    let units = match authorized.acceptance {
        AcceptancePolicy::StrictPerBatch if selected.len() > 1 => selected
            .chunks(1)
            .map(|indices| {
                let inputs: Vec<_> = history.batches[indices[0]]
                    .materializations
                    .iter()
                    .map(|item| item.id.clone())
                    .collect();
                let exact = ExactCaptureRequest::from_request(&CaptureSelectionRequest {
                    exact_inputs: Some(&inputs),
                    ..request
                })?;
                let selection = select(&exact, indices)?;
                unit(indices, exact, selection)
            })
            .collect::<Result<_, _>>()?,
        _ => vec![unit(&selected, proposal.clone(), selection)?],
    };
    Ok(OrderPlan {
        scope: authorized.scope,
        source: authorized.source,
        cut: authorized.cut,
        policy: authorized.policy,
        acceptance: authorized.acceptance,
        proposed_selection,
        units,
    })
}

const INVALID_HISTORY: Error = Error("INVALID_CAPTURE_ORDER_HISTORY");

fn decide<'a>(
    batch: &'a AcceptedCaptureBatch,
    snapshot: &EvidenceSnapshot<'a, '_>,
    on_unsatisfied: UnsatisfiedAction,
) -> Result<(Requirement<'a>, Decision), Error> {
    let evidence: Vec<_> = batch
        .materializations
        .iter()
        .map(|item| snapshot.applications.get(item.id.as_str()).copied())
        .collect();
    let states: Vec<_> = evidence
        .iter()
        .map(|entry| match entry {
            Some(ApplicationEvidence::Confirmed { .. }) => ParentState::Succeeded,
            Some(ApplicationEvidence::DefinitivelyUnsatisfied { .. }) => ParentState::Failed,
            Some(ApplicationEvidence::Held) => ParentState::Uncertain,
            // Unknown and pending applications are prerequisite barriers here:
            // don't declare the whole predecessor definitive while any remain open.
            Some(ApplicationEvidence::PendingOrRunning) | None => ParentState::Blocked,
        })
        .collect();
    let decision = match evaluate(ControlRule::AllSuccess, &states)? {
        ControlDecision::Satisfied => Decision::PredecessorSatisfied,
        ControlDecision::Unsatisfied => Decision::DefinitivelyUnsatisfied(on_unsatisfied),
        ControlDecision::Waiting
        | ControlDecision::PrerequisiteBarrier
        | ControlDecision::UncertaintyBarrier => Decision::Wait,
    };
    Ok((Requirement::PriorBatch { batch, evidence }, decision))
}
