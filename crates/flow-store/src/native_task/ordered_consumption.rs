//! SQLite-only, immutable deployment scope and strict gated consumption.
use super::*;
use flow_core::capture_order::{
    AcceptancePolicy, AuthorizedOrder, Decision, InitialBoundary, Requirement, UnsatisfiedAction,
};
use flow_model::{
    native_consumption::{ConsumptionScope, ProtectedConsumptionIntent, protected_admission},
    native_selection::ExactCaptureRequest,
    protected_admission::{ProtectedAdmission, WriteSet},
};
use serde::{Deserialize, Serialize};

/// Only the declared first capture may start without a predecessor. For every
/// other unit supply the exact previous nonempty capture and the exact unit.
pub enum OrderedCaptureBoundary<'a> {
    Initial,
    After(capture_order::CaptureOrderSuffix<'a>),
}

#[derive(Serialize, Deserialize)]
struct Pin(i64, String);

impl Pin {
    fn borrowed(&self) -> InitialBoundary<'_> {
        InitialBoundary {
            revision: self.0,
            commit: &self.1,
        }
    }
}

impl From<InitialBoundary<'_>> for Pin {
    fn from(value: InitialBoundary<'_>) -> Self {
        Self(value.revision, value.commit.into())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Recipe {
    exact: String,
    edge: Option<(Pin, Pin)>,
}

const FORMAT: &str = "rustflow/ordered-gated-capture/v1";

impl Recipe {
    fn new(exact: &ExactCaptureRequest, boundary: OrderedCaptureBoundary<'_>) -> Self {
        Self {
            exact: exact.canonical_json(),
            edge: match boundary {
                OrderedCaptureBoundary::Initial => None,
                OrderedCaptureBoundary::After(edge) => Some((edge.prior.into(), edge.first.into())),
            },
        }
    }

    fn encode(&self) -> Result<String> {
        serde_json::to_string(&(FORMAT, self)).map_err(|_| CommandError::Format)
    }

    fn parse(raw: &str) -> Result<Self> {
        if raw.len() > ExactCaptureRequest::MAX_BYTES {
            return Err(CommandError::Format);
        }
        let (format, recipe): (&str, Self) =
            serde_json::from_str(raw).map_err(|_| CommandError::Format)?;
        if format != FORMAT || recipe.encode()? != raw {
            return Err(CommandError::Format);
        }
        Ok(recipe)
    }
}

fn derive_intent(
    selection: &flow_model::native_selection::CaptureSelection,
    scope: &ConsumptionScope,
    exact: &ExactCaptureRequest,
) -> Result<ProtectedConsumptionIntent> {
    let request = exact.as_request();
    let Some([input]) = request.exact_inputs else {
        return Err(Rejection::Invalid.into());
    };
    require(selection.scope() == scope)?;
    let operation = scope
        .application_digest(input)
        .map_err(CommandError::Selection)?;
    ProtectedConsumptionIntent::for_selection(selection, &operation)
        .map_err(CommandError::Selection)
}

pub(super) fn is_ordered_recipe(raw: &str) -> bool {
    raw.strip_prefix("[\"")
        .and_then(|raw| raw.strip_prefix(FORMAT))
        .is_some_and(|rest| rest.starts_with("\","))
}
struct ScopeBinding {
    source: String,
    policy: String,
    initial: Pin,
}

pub(super) fn present(conn: &Connection) -> Result<bool> {
    Ok(conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM ordered_capture_scope)",
        [],
        |r| r.get(0),
    )?)
}

fn binding(conn: &Connection, scope: &ConsumptionScope) -> Result<Option<ScopeBinding>> {
    Ok(conn.query_row("SELECT source,policy,initial_revision,initial_commit FROM ordered_capture_scope WHERE scope = ?1",
        [scope.digest()], |r| Ok(ScopeBinding { source: r.get(0)?, policy: r.get(1)?, initial: Pin(r.get(2)?,r.get(3)?) }))
        .optional()?)
}

pub(super) fn applies(conn: &Connection, intent: &ProtectedConsumptionIntent) -> Result<bool> {
    Ok(binding(conn, intent.scope())?.is_some())
}

impl SqliteTaskStore {
    /// Reserve through the shared native transaction. No dispatch grant.
    pub fn reserve_ordered_gated_consumption(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        admission: &ProtectedAdmission,
        intent: &ProtectedConsumptionIntent,
    ) -> Result<Option<Fence>> {
        self.claim_inner(
            id,
            worker,
            lease_ms,
            Some(admission),
            Some(&intent.canonical_json()),
            protected::ClaimRoute::OrderedGated,
        )
        .map(|value| value.map(|admission| admission.fence))
    }
    /// Trusted deployment operation, not a worker route. Only provision a
    /// fresh consumption domain before enabling consumption in this file.
    pub fn bind_ordered_capture_scope(
        &mut self,
        authority: &Deployment,
        scope: &ConsumptionScope,
        source: &str,
        policy: &str,
        initial: InitialBoundary<'_>,
    ) -> Result<()> {
        require(
            valid_key(source)
                && valid_digest(policy)
                && valid_key(initial.commit)
                && (1..=capture_order::MAX_ORIGIN_CUT).contains(&initial.revision)
                && scope.is_in_namespace(&authority.namespace),
        )?;
        self.write(|tx, deployment| {
            if deployment != authority { return Err(Rejection::Stale.into()); }
            if let Some(current) = binding(tx, scope)? {
                return if current.source == source && current.policy == policy && current.initial.borrowed() == initial {
                    Ok(())
                } else { Err(Rejection::Conflict.into()) };
            }
            // Older confirmation-only declarations have no scope pin. Refuse
            // any live or historical consumption instead of guessing coverage.
            if tx.query_row("SELECT EXISTS (SELECT 1 FROM invocation WHERE consumption_contract IS NOT NULL OR combined_plan IS NOT NULL)", [], |r| r.get::<_, bool>(0))? {
                return Err(Rejection::Conflict.into());
            }
            let page = checkpoint::capture_batches(tx, &deployment.namespace, source, initial.revision, 0, 1)?;
            if !matches!(page.batches.as_slice(), [first] if first.capture.revision() == Some(initial.revision)
                && first.commit == initial.commit && first.materializations.len() == 1) {
                return Err(Rejection::Conflict.into());
            }
            let order = AuthorizedOrder { namespace: &deployment.namespace, scope, source, policy,
                cut: initial.revision, initial: Some(initial), acceptance: AcceptancePolicy::StrictPerBatch,
                on_unsatisfied: UnsatisfiedAction::WaitForRepair };
            capture_order::read_window(tx, &order, None, 0)?;
            tx.execute("INSERT INTO ordered_capture_scope VALUES (?1,?2,?3,?4,?5)", params![scope.digest(), source, policy, initial.revision, initial.commit])?;
            Ok(())
        })
    }

    /// Register one exact input using the existing gated recipe and reservation
    /// protocol. The trusted caller supplies scope and complete destination writes.
    pub fn submit_ordered_gated_consumption(
        &mut self,
        id: InvocationId,
        definition: String,
        scope: &ConsumptionScope,
        exact: &ExactCaptureRequest,
        boundary: OrderedCaptureBoundary<'_>,
        writes: &WriteSet,
    ) -> Result<()> {
        let request = exact.as_request();
        let selection = self.plan_capture_inputs(&request)?;
        let intent = derive_intent(&selection, scope, exact)?;
        let admission = protected_admission(&selection, intent.operation(), writes.clone())
            .map_err(CommandError::Selection)?;
        let recipe = Recipe::new(exact, boundary);
        let raw = recipe.encode()?;
        require(raw.len() <= ExactCaptureRequest::MAX_BYTES)?;
        let invocation = Invocation {
            id,
            definition,
            inputs: selection.digest().into(),
            output_contract: intent.contract_digest(),
            loss_policy: LossPolicy::Hold,
        };
        let binding = admission.binding_pin();
        let encoded = intent.canonical_json();
        let submit = Self::prepare_bound_submission(
            &invocation,
            None,
            &[],
            Some(writes),
            None,
            Some(placement::CompletionPin::ProtectedConsumption {
                binding: &binding,
                contract: &invocation.output_contract,
                intent: &encoded,
                gated_dispatch: true,
                gated_recipe: Some(&raw),
            }),
        )?;
        self.write(|tx, deployment| {
            let active = self::binding(tx, scope)?.ok_or(Rejection::Conflict)?;
            check(tx, &deployment.namespace, &active, &intent, exact, &recipe)?;
            submit(tx, deployment)
        })
    }

    /// Match the exact trusted declaration without replaying submission. False
    /// means the invocation is absent. No readiness or execution authority.
    #[allow(clippy::too_many_arguments)]
    pub fn matches_ordered_gated_consumption(
        &self,
        deployment: &Deployment,
        id: &InvocationId,
        definition: &str,
        scope: &ConsumptionScope,
        exact: &ExactCaptureRequest,
        boundary: OrderedCaptureBoundary<'_>,
        first: InitialBoundary<'_>,
        writes: &WriteSet,
    ) -> Result<bool> {
        require(
            id.is_valid()
                && valid_digest(definition)
                && valid_key(first.commit)
                && first.revision > 0,
        )?;
        if deployment != &self.deployment
            || !scope.is_in_namespace(&deployment.namespace)
            || writes.namespace().as_str() != deployment.namespace
            || writes.scopes().is_empty()
        {
            return Err(Rejection::Conflict.into());
        }
        let expected = Recipe::new(exact, boundary).encode()?;
        require(expected.len() <= ExactCaptureRequest::MAX_BYTES)?;
        let tx = self.conn.unchecked_transaction()?;
        require_active(&tx, deployment)?;
        let Some(stored) = read_invocation(&tx, id)? else {
            return Ok(false);
        };
        let raw = consumption::read_gated_recipe(&tx, id)?.ok_or(Rejection::Conflict)?;
        if raw != expected
            || stored.invocation.definition != definition
            || stored.invocation.loss_policy != LossPolicy::Hold
            || !protected::gated_route(&tx, id)?
            || once::route(&tx, id)?
            || !write_scope::matches_declaration(&tx, id, Some(writes))?
        {
            return Err(Rejection::Conflict.into());
        }
        let recipe = Recipe::parse(&raw)?;
        let active = binding(&tx, scope)?.ok_or(Rejection::Conflict)?;
        let selection =
            checkpoint::plan_capture_inputs(&tx, &deployment.namespace, &exact.as_request())?;
        if !matches!(selection.batches(), [selected] if selected.batch.capture.revision() == Some(first.revision)
            && selected.batch.commit == first.commit && selected.batch.materializations.len() == 1)
        {
            return Err(Rejection::Conflict.into());
        }
        let expected_intent = derive_intent(&selection, scope, exact)?;
        let (retained, _) = consumption::read_intent_pins(&tx, id, &deployment.namespace)?
            .ok_or(CommandError::Format)?;
        if retained != expected_intent {
            return Err(Rejection::Conflict.into());
        }
        // The immutable edge and coverage must match, even if the predecessor
        // is not confirmed yet. Recovery is not a readiness check.
        check(
            &tx,
            &deployment.namespace,
            &active,
            &retained,
            exact,
            &recipe,
        )?;
        tx.commit()?;
        Ok(true)
    }
}

pub(super) fn allowed(
    conn: &Connection,
    namespace: &str,
    id: &InvocationId,
    intent: &ProtectedConsumptionIntent,
    ordered_route: bool,
) -> Result<bool> {
    let active = binding(conn, intent.scope())?;
    let Some(raw) = consumption::read_gated_recipe(conn, id)? else {
        return Ok(active.is_none() && !ordered_route);
    };
    // Valid unqualified recipes are not corrupt; they are simply ineligible.
    if ExactCaptureRequest::parse_retained(&raw).is_ok() {
        return Ok(active.is_none() && !ordered_route);
    }
    let active = active.ok_or(CommandError::Format)?;
    if !ordered_route {
        return Ok(false);
    }
    let recipe = Recipe::parse(&raw)?;
    let exact =
        ExactCaptureRequest::parse_retained(&recipe.exact).map_err(|_| CommandError::Format)?;
    check(conn, namespace, &active, intent, &exact, &recipe)
}

fn check(
    conn: &Connection,
    namespace: &str,
    active: &ScopeBinding,
    intent: &ProtectedConsumptionIntent,
    exact: &ExactCaptureRequest,
    recipe: &Recipe,
) -> Result<bool> {
    let request = exact.as_request();
    let Some([input]) = request.exact_inputs else {
        return Err(Rejection::Conflict.into());
    };
    if intent.inputs() != [input.clone()]
        || intent.scope().application_digest(input).ok().as_deref() != Some(intent.operation())
        || request.source != active.source
        || request.policy != active.policy
    {
        return Err(Rejection::Conflict.into());
    }
    let order = AuthorizedOrder {
        namespace,
        scope: intent.scope(),
        source: &active.source,
        policy: &active.policy,
        cut: request.cut,
        initial: Some(active.initial.borrowed()),
        acceptance: AcceptancePolicy::StrictPerBatch,
        on_unsatisfied: UnsatisfiedAction::WaitForRepair,
    };
    let suffix = recipe
        .edge
        .as_ref()
        .map(|(prior, first)| capture_order::CaptureOrderSuffix {
            prior: prior.borrowed(),
            first: first.borrowed(),
        });
    let after =
        capture_order::coverage_after(order.cut, suffix).map_err(CommandError::Selection)?;
    let read = capture_order::read_window(conn, &order, suffix, after)?;
    let plan = read.plan(&order, exact).map_err(CommandError::Selection)?;
    let [unit] = plan.units.as_slice() else {
        return Err(Rejection::Conflict.into());
    };
    if plan.proposed_selection != intent.selection_digest()
        || !match (&unit.requirement, suffix) {
            (Requirement::DeclaredSourceOrigin(_), None) => true,
            (Requirement::PriorBatch { batch, .. }, Some(edge)) => {
                batch.commit == edge.prior.commit && batch.materializations.len() == 1
            }
            _ => false,
        }
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(unit.decision == Decision::PredecessorSatisfied)
}
