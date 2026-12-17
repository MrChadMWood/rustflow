//! Strict singleton capture order on the shared native claim transaction.
use super::*;
use flow_core::capture_order::{
    AcceptancePolicy, AuthorizedOrder, Decision, InitialBoundary, Requirement, UnsatisfiedAction,
};
use flow_model::{
    native_consumption::{
        ConsumptionConfirmation, ConsumptionScope, ProtectedConsumptionIntent, protected_admission,
    },
    native_hold::HoldDetails,
    native_selection::{CaptureSelection, ExactCaptureRequest},
    native_task::{AcceptedCaptureBatch, EmptyCapture},
    protected_admission::{ProtectedAdmission, StableKey, WriteScope, WriteSet},
};
use flow_store::native_task::capture_order::{
    CaptureOrderSuffix, CompletedEmptyOrder, EmptyPredecessorCondition, MAX_ORIGIN_CUT,
};
use serde::{Deserialize, Serialize};

mod sensor;
pub(super) use sensor::{
    MERGE_SENSOR_TRIGGER_PREFIX, is_merge_sensor_request, is_merge_sensor_trigger,
};
pub use sensor::{MergeSensorHandoff, MergeSensorResult, MergeSensorWake};

#[derive(PartialEq, Eq, Serialize, Deserialize)]
struct Pin(i64, String);
impl Pin {
    fn get(&self) -> InitialBoundary<'_> {
        InitialBoundary {
            revision: self.0,
            commit: &self.1,
        }
    }
}
impl From<InitialBoundary<'_>> for Pin {
    fn from(pin: InitialBoundary<'_>) -> Self {
        Self(pin.revision, pin.commit.into())
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Recipe {
    exact: String,
    edge: Option<(Pin, Pin)>,
    /// Same retained shape as the SQLite recipe. Absent for `Initial` and
    /// `After`, so those encodings stay byte-identical.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    after_empty: Option<(CompletedEmptyOrder, Pin)>,
}
const FORMAT: &str = "rustflow/ordered-gated-capture/v1";

pub const LOCAL_ORDERS_INBOX: &str = "local-postgres-stock-orders-inbox-v1";
pub const LOCAL_ORDERS_MERGE: &str = "local-postgres-stock-orders-merge-v1";
/// Placement task names and required capability labels of the stock local
/// ordered destinations. A placed declaration binds exactly these.
pub const LOCAL_ORDERS_INBOX_TASK: &str = "orders-inbox";
pub const LOCAL_ORDERS_MERGE_TASK: &str = "orders-merge";
pub const LOCAL_ORDERS_INBOX_CAPABILITY: &str = "destination:orders-inbox";
pub const LOCAL_ORDERS_MERGE_CAPABILITY: &str = "destination:orders-merge";

/// The fixed placement binding for one stock local ordered kind
/// ([`LOCAL_ORDERS_INBOX`] or [`LOCAL_ORDERS_MERGE`]).
pub fn local_orders_placement(kind: &str) -> Option<TaskPlacement> {
    LocalOrdersKind::from_id(kind).map(LocalOrdersKind::placement)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum LocalOrdersKind {
    Inbox,
    Merge,
}

impl LocalOrdersKind {
    /// The fixed placement binding of this stock route: one task name per
    /// destination kind and one exact destination capability label.
    fn placement(self) -> TaskPlacement {
        let (task, capability) = match self {
            Self::Inbox => (LOCAL_ORDERS_INBOX_TASK, LOCAL_ORDERS_INBOX_CAPABILITY),
            Self::Merge => (LOCAL_ORDERS_MERGE_TASK, LOCAL_ORDERS_MERGE_CAPABILITY),
        };
        TaskPlacement {
            runtime: None,
            task: task.into(),
            capabilities: [capability.to_owned()].into(),
        }
    }

    fn from_id(id: &str) -> Option<Self> {
        match id {
            LOCAL_ORDERS_INBOX => Some(Self::Inbox),
            LOCAL_ORDERS_MERGE => Some(Self::Merge),
            _ => None,
        }
    }

    fn check_writes(self, writes: &WriteSet) -> Result<(), Error> {
        let id = match self {
            Self::Inbox => LOCAL_ORDERS_INBOX,
            Self::Merge => LOCAL_ORDERS_MERGE,
        };
        use flow_model::protected_admission::WriteScope;
        validate(
            matches!(writes.scopes(), [WriteScope::Resource(resource)] if resource.as_str() == id),
        )
    }
}

/// A declaration is unplaced or, for a stock local kind only, carries exactly
/// that kind's fixed placement binding.
fn placement_matches(kind: Option<LocalOrdersKind>, stored: Option<&[u8]>) -> Result<bool, Error> {
    Ok(match (kind, stored) {
        (_, None) => true,
        (Some(kind), Some(stored)) => kind.placement().encode_for_submit()? == stored,
        (None, Some(_)) => false,
    })
}

/// Only a closed set of paired stock identities may select local CAS history.
/// Neither a reserved target nor a reserved consumer/run is a fallback.
pub(super) fn local_orders_kind(
    target: &str,
    consumer: &str,
    run: Option<&str>,
) -> Result<Option<LocalOrdersKind>, Error> {
    let kind = LocalOrdersKind::from_id(target);
    validate(
        kind == LocalOrdersKind::from_id(consumer)
            && run.is_none_or(|run| kind == LocalOrdersKind::from_id(run)),
    )?;
    Ok(kind)
}

pub(super) fn local_orders_source(namespace: &str, source: &str) -> bool {
    flow_model::identity::is_event_id("workspace", namespace)
        && source == flow_model::native_task::STOCK_ORDERS_STREAM
}

impl Recipe {
    fn new(
        exact: &ExactCaptureRequest,
        boundary: &OrderedCaptureBoundary<'_>,
    ) -> Result<Self, Error> {
        // The dense-calendar gate is SQLite-only; never retain it as sparse.
        if matches!(boundary, OrderedCaptureBoundary::Dense { .. }) {
            return Err(Rejection::Invalid.into());
        }
        Ok(Self {
            exact: exact.canonical_json(),
            edge: match boundary {
                OrderedCaptureBoundary::After(edge) => Some((edge.prior.into(), edge.first.into())),
                _ => None,
            },
            after_empty: match boundary {
                OrderedCaptureBoundary::AfterCompletedEmpty { order, next } => {
                    order.policy_digest().ok_or(Rejection::Invalid)?;
                    Some(((*order).clone(), (*next).into()))
                }
                _ => None,
            },
        })
    }

    /// Exact retained boundary; a recipe never carries both pins.
    fn boundary(&self) -> Result<OrderedCaptureBoundary<'_>, Error> {
        Ok(match (&self.edge, &self.after_empty) {
            (None, None) => OrderedCaptureBoundary::Initial,
            (Some((prior, first)), None) => OrderedCaptureBoundary::After(CaptureOrderSuffix {
                prior: prior.get(),
                first: first.get(),
            }),
            (None, Some((order, next))) => OrderedCaptureBoundary::AfterCompletedEmpty {
                order,
                next: next.get(),
            },
            (Some(_), Some(_)) => return Err(Error::Invariant),
        })
    }

    fn encode(&self) -> Result<String, Error> {
        serde_json::to_string(&(FORMAT, self)).map_err(|_| Error::Invariant)
    }
}

/// Complete original declaration of one strict ordered selection, not a
/// lookup by current head, inferred writes, or a replacement invocation.
pub struct OrderedConsumptionPins<'a> {
    pub deployment: &'a Deployment,
    pub id: &'a InvocationId,
    pub definition: &'a str,
    pub scope: &'a ConsumptionScope,
    pub exact: &'a ExactCaptureRequest,
    pub boundary: OrderedCaptureBoundary<'a>,
    pub first: InitialBoundary<'a>,
    pub writes: &'a WriteSet,
}

struct Declaration<'a> {
    id: InvocationId,
    definition: String,
    scope: &'a ConsumptionScope,
    exact: &'a ExactCaptureRequest,
    boundary: OrderedCaptureBoundary<'a>,
    writes: &'a WriteSet,
    /// Bind the fixed stock placement for the local kind.
    placed: bool,
}

/// Native status only. A hold says nothing about destination finality.
pub enum OrderedConsumptionStatus {
    Accepted(Receipt),
    Held { hold: HoldDetails, fence: Fence },
}

pub(super) enum OrderedStatusEvidence {
    Accepted(Receipt, ConsumptionConfirmation),
    Held { hold: HoldDetails, fence: Fence },
}

struct Binding {
    source: String,
    policy: String,
    initial: Pin,
}
fn binding(
    tx: &mut impl TransactionSql,
    scope: &ConsumptionScope,
) -> Result<Option<Binding>, Error> {
    tx.query_opt("SELECT source, policy, initial_revision, initial_commit FROM flow_native_v1.ordered_capture_scope WHERE scope = $1", &[&scope.digest()])?
        .map(|row| Ok(Binding { source: row.try_get(0)?, policy: row.try_get(1)?, initial: Pin(row.try_get(2)?, row.try_get(3)?) })).transpose()
}
pub(super) fn present(tx: &mut impl TransactionSql) -> Result<bool, Error> {
    Ok(tx
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM flow_native_v1.ordered_capture_scope)",
            &[],
        )?
        .try_get(0)?)
}
pub(super) fn refuse_transfer(
    tx: &mut impl TransactionSql,
    intent: &ProtectedConsumptionIntent,
) -> Result<(), Error> {
    if local_orders_kind(intent.scope().target(), intent.scope().consumer(), None)?.is_some()
        || binding(tx, intent.scope())?.is_some()
    {
        return Err(Rejection::Conflict.into());
    }
    Ok(())
}

impl PostgresTasks {
    /// Provision an immutable ordered scope before any consumption declarations.
    pub fn bind_ordered_capture_scope(
        &mut self,
        authority: &Deployment,
        scope: &ConsumptionScope,
        source: &str,
        policy: &str,
        initial: InitialBoundary<'_>,
    ) -> Result<(), Error> {
        self.bind_ordered_scope(authority, scope, source, policy, initial, None)
    }

    /// Bind an exact source-window policy to verified completed-empty source
    /// evidence at `prior`, before any nonempty batch of the source. The scope
    /// policy is the order's digest; no earlier nonempty work can be skipped.
    pub fn bind_ordered_scope_after_completed_empty(
        &mut self,
        authority: &Deployment,
        scope: &ConsumptionScope,
        source: &str,
        prior: InitialBoundary<'_>,
        order: &CompletedEmptyOrder,
    ) -> Result<(), Error> {
        let policy = order.policy_digest().ok_or(Rejection::Invalid)?;
        self.bind_ordered_scope(authority, scope, source, &policy, prior, Some(order))
    }

    fn bind_ordered_scope(
        &mut self,
        authority: &Deployment,
        scope: &ConsumptionScope,
        source: &str,
        policy: &str,
        initial: InitialBoundary<'_>,
        empty: Option<&CompletedEmptyOrder>,
    ) -> Result<(), Error> {
        let local = local_orders_kind(scope.target(), scope.consumer(), None)?.is_some();
        validate(
            valid_key(source)
                && valid_digest(policy)
                && valid_key(initial.commit)
                && (1..=MAX_ORIGIN_CUT).contains(&initial.revision)
                && scope.is_in_namespace(&authority.namespace)
                && (!local || local_orders_source(&authority.namespace, source)),
        )?;
        if &self.deployment != authority {
            return Err(Rejection::Stale.into());
        }
        let mut client = self.client.borrow_mut();
        let mut tx = transaction(&mut client)?;
        // Do not upgrade a shared lock. All applicable declarations, claims,
        // completions and transfers take the shared lock in `command` first.
        if !restore::lock_deployment(&mut tx, authority)? {
            return Err(Rejection::Inactive.into());
        }
        if let Some(empty) = empty
            && completed_empty(
                &mut tx,
                &authority.namespace,
                source,
                initial,
                &empty.prior_window,
            )?
            .is_none()
        {
            return Err(Rejection::Conflict.into());
        }
        if let Some(prior) = binding(&mut tx, scope)? {
            return if prior.source == source
                && prior.policy == policy
                && prior.initial.get() == initial
            {
                tx.commit().map_err(Error::from)
            } else {
                Err(Rejection::Conflict.into())
            };
        }
        // Fresh statement after lock acquisition sees any contending submit.
        if tx.query_one("SELECT EXISTS (SELECT 1 FROM flow_native_v1.invocation WHERE consumption_contract IS NOT NULL)", &[])?.try_get::<_, bool>(0)? {
            return Err(Rejection::Conflict.into());
        }
        let page = Self::read_capture_batches_for(
            &mut tx,
            &self.deployment.namespace,
            source,
            initial.revision,
            0,
            1,
            local,
        )?;
        let valid_origin = if empty.is_some() {
            // Completed-empty origin: no nonempty batch exists through it.
            page.batches.is_empty()
        } else {
            matches!(page.batches.as_slice(), [first] if first.capture.revision() == Some(initial.revision)
                && first.commit == initial.commit && first.materializations.len() == 1)
        };
        if !valid_origin {
            return Err(Rejection::Conflict.into());
        }
        let order = AuthorizedOrder {
            namespace: &authority.namespace,
            scope,
            source,
            policy,
            cut: initial.revision,
            initial: Some(initial),
            acceptance: AcceptancePolicy::StrictPerBatch,
            on_unsatisfied: UnsatisfiedAction::WaitForRepair,
        };
        Self::read_order_window(&mut tx, &order, None)?;
        tx.execute(
            "INSERT INTO flow_native_v1.ordered_capture_scope VALUES ($1,$2,$3,$4,$5)",
            &[
                &scope.digest(),
                &source,
                &policy,
                &initial.revision,
                &initial.commit,
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn submit_ordered_gated_consumption(
        &mut self,
        id: InvocationId,
        definition: String,
        scope: &ConsumptionScope,
        exact: &ExactCaptureRequest,
        boundary: OrderedCaptureBoundary<'_>,
        writes: &WriteSet,
    ) -> Result<(), Error> {
        self.submit_ordered_route(id, definition, scope, exact, boundary, writes, false)
    }

    /// Declare a stock local ordered delivery with its fixed placement
    /// binding ([`local_orders_placement`]). Under an active placement policy
    /// its reservation validates the current revision in the claim
    /// transaction; ordering, operation keys and holds are unchanged.
    pub fn submit_placed_ordered_gated_consumption(
        &mut self,
        id: InvocationId,
        definition: String,
        scope: &ConsumptionScope,
        exact: &ExactCaptureRequest,
        boundary: OrderedCaptureBoundary<'_>,
        writes: &WriteSet,
    ) -> Result<(), Error> {
        self.submit_ordered_route(id, definition, scope, exact, boundary, writes, true)
    }

    #[allow(clippy::too_many_arguments)]
    fn submit_ordered_route(
        &mut self,
        id: InvocationId,
        definition: String,
        scope: &ConsumptionScope,
        exact: &ExactCaptureRequest,
        boundary: OrderedCaptureBoundary<'_>,
        writes: &WriteSet,
        placed: bool,
    ) -> Result<(), Error> {
        self.command(|tx| {
            Self::submit_ordered_at(
                tx,
                &self.deployment.namespace,
                Declaration {
                    id,
                    definition,
                    scope,
                    exact,
                    boundary,
                    writes,
                    placed,
                },
            )?;
            Ok(())
        })
    }

    fn submit_ordered_at(
        tx: &mut Transaction<'_>,
        namespace: &str,
        declaration: Declaration<'_>,
    ) -> Result<bool, Error> {
        let Declaration {
            id,
            definition,
            scope,
            exact,
            boundary,
            writes,
            placed,
        } = declaration;
        let request = exact.as_request();
        let Some([input]) = request.exact_inputs else {
            return Err(Rejection::Invalid.into());
        };
        if let OrderedCaptureBoundary::After(edge) = &boundary {
            flow_store::native_task::capture_order::coverage_after(request.cut, Some(*edge))
                .map_err(Error::Selection)?;
        }
        let recipe = Recipe::new(exact, &boundary)?;
        let raw = recipe.encode()?;
        let kind = local_orders_kind(scope.target(), scope.consumer(), Some(&id.run))?;
        validate(kind == local_orders_kind(request.target, request.consumer, Some(&id.run))?)?;
        if let Some(kind) = kind {
            kind.check_writes(writes)?;
        }
        let placement = match (placed, kind) {
            (false, _) => None,
            (true, Some(kind)) => Some(kind.placement().encode_for_submit()?),
            (true, None) => return Err(Rejection::Invalid.into()),
        };
        validate(
            raw.len() <= ExactCaptureRequest::MAX_BYTES
                && writes.namespace().as_str() == namespace
                && !writes.scopes().is_empty()
                && id.run != preview_materialization::RUN
                && !id
                    .run
                    .starts_with(flow_model::native_task::TRIGGER_RUN_PREFIX),
        )?;
        let active = binding(tx, scope)?.ok_or(Rejection::Conflict)?;
        let page = Self::read_capture_batches_for(
            tx,
            namespace,
            request.source,
            request.cut,
            request.after,
            request.limit,
            kind.is_some(),
        )?;
        let selection =
            CaptureSelection::from_page(namespace, &request, page).map_err(Error::Selection)?;
        validate(selection.scope() == scope)?;
        let operation = scope.application_digest(input).map_err(Error::Selection)?;
        let intent = ProtectedConsumptionIntent::for_selection(&selection, &operation)
            .map_err(Error::Selection)?;
        let admission = protected_admission(&selection, &operation, writes.clone())
            .map_err(Error::Selection)?;
        let ready = Self::check_order(tx, namespace, &active, &intent, exact, &recipe)?;
        let invocation = Invocation {
            id,
            definition,
            inputs: selection.digest().into(),
            output_contract: intent.contract_digest(),
            loss_policy: LossPolicy::Hold,
        };
        validate(invocation.is_valid())?;
        let id = &invocation.id;
        let inserted = placement::submit_bound_in(
            tx,
            &invocation,
            placement.as_deref(),
            &[],
            Some(writes),
            None,
            Some(placement::CompletionPin::ProtectedConsumption {
                binding: &admission.binding_pin(),
                consumption: &invocation.output_contract,
                intent: &intent.canonical_json(),
                gated_dispatch: true,
            }),
        )?;
        let [run, rev, task] = params(id);
        if inserted {
            tx.execute(
                "INSERT INTO flow_native_v1.ordered_capture_recipe VALUES ($1,$2,$3,$4,$5)",
                &[run, rev, task, &scope.digest(), &raw],
            )?;
        } else if !read_recipe(tx, id)?
            .is_some_and(|(key, retained)| key == scope.digest() && retained == raw)
        {
            return Err(Rejection::Conflict.into());
        }
        Ok(ready)
    }

    /// Match the exact retained declaration in one active, read-only snapshot.
    /// `false` means the invocation is absent; a different or incomplete
    /// declaration refuses. A match is not readiness or replay authority.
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
    ) -> Result<bool, Error> {
        let pins = OrderedConsumptionPins {
            deployment,
            id,
            definition,
            scope,
            exact,
            boundary,
            first,
            writes,
        };
        if deployment != &self.deployment {
            return Err(Rejection::Conflict.into());
        }
        self.inspect(|tx| {
            require_active_snapshot(tx)?;
            Ok(Self::match_ordered_declaration(tx, &pins)?.is_some())
        })
    }

    /// Authenticate the original ordered S3 declaration and read its native
    /// receipt or unreleased hold in one active, repeatable read-only snapshot.
    /// Does not consult artifacts or a destination or authorize another attempt.
    pub fn resolve_ordered_s3_status(
        client: &mut Client,
        pins: &OrderedConsumptionPins<'_>,
    ) -> Result<Option<OrderedConsumptionStatus>, Error> {
        validate(
            local_orders_kind(
                pins.scope.target(),
                pins.scope.consumer(),
                Some(&pins.id.run),
            )?
            .is_none(),
        )?;
        Self::resolve_ordered_status(client, pins)
    }

    /// Read the exact original local inbox receipt or hold with no artifact
    /// or destination access. An absent result never authorizes dispatch.
    pub fn resolve_local_orders_status(
        client: &mut Client,
        pins: &OrderedConsumptionPins<'_>,
    ) -> Result<Option<OrderedConsumptionStatus>, Error> {
        validate(
            local_orders_kind(
                pins.scope.target(),
                pins.scope.consumer(),
                Some(&pins.id.run),
            )?
            .is_some(),
        )?;
        Self::resolve_ordered_status(client, pins)
    }

    fn resolve_ordered_status(
        client: &mut Client,
        pins: &OrderedConsumptionPins<'_>,
    ) -> Result<Option<OrderedConsumptionStatus>, Error> {
        validate(valid_deployment(pins.deployment))?;
        let mut tx = read_transaction(client)?;
        inspect_deployment(&mut tx, pins.deployment)?;
        verify_attach_format(&mut tx)?;
        require_active_snapshot(&mut tx)?;
        let (_, _, status) = Self::resolve_ordered_status_at(&mut tx, pins)?;
        tx.commit()?;
        Ok(status.map(|status| match status {
            OrderedStatusEvidence::Accepted(receipt, _) => {
                OrderedConsumptionStatus::Accepted(receipt)
            }
            OrderedStatusEvidence::Held { hold, fence } => {
                OrderedConsumptionStatus::Held { hold, fence }
            }
        }))
    }

    fn resolve_ordered_status_at(
        tx: &mut Transaction<'_>,
        pins: &OrderedConsumptionPins<'_>,
    ) -> Result<
        (
            ProtectedConsumptionIntent,
            AcceptedCaptureBatch,
            Option<OrderedStatusEvidence>,
        ),
        Error,
    > {
        let Some((intent, capture)) = Self::match_ordered_declaration(tx, pins)? else {
            return Err(Rejection::Conflict.into());
        };
        let [input] = intent.inputs() else {
            return Err(Error::Invariant);
        };
        let namespace = &pins.deployment.namespace;
        let commit = consumption::consumed_input(tx, pins.scope, input)?;
        let held = consumption::held_attempt(tx, namespace, pins.id)?;
        let status = match (commit, held) {
            (Some(commit), None) => {
                let (receipt, confirmation) =
                    capture_order::confirmed_receipt(tx, namespace, pins.scope, &commit)?;
                if &receipt.completion.fence.invocation != pins.id
                    || &receipt.completion.fence.deployment != pins.deployment
                    || !intent.matches_confirmation(&confirmation)
                {
                    return Err(Rejection::Conflict.into());
                }
                Some(OrderedStatusEvidence::Accepted(receipt, confirmation))
            }
            (None, Some((held, fence))) => {
                if &fence.deployment != pins.deployment
                    || &held.hold.writes != pins.writes
                    || held.intent != intent
                {
                    return Err(Rejection::Conflict.into());
                }
                Some(OrderedStatusEvidence::Held {
                    hold: held.hold,
                    fence,
                })
            }
            (None, None) => None,
            (Some(_), Some(_)) => return Err(Error::Invariant),
        };
        Ok((intent, capture, status))
    }

    /// Recover the exact declaration operands from its native record before
    /// running the same verification used by status. Catalog callers still
    /// pin the expected deployment, scope, invocation, input and attempt.
    #[cfg(target_os = "linux")]
    pub(super) fn read_catalog_local_ordered_at(
        tx: &mut Transaction<'_>,
        deployment: &Deployment,
        id: &InvocationId,
        scope: &ConsumptionScope,
        producer_commit: &str,
        materialization: &str,
    ) -> Result<
        (
            ExactCaptureRequest,
            ProtectedConsumptionIntent,
            AcceptedCaptureBatch,
            OrderedStatusEvidence,
        ),
        Error,
    > {
        validate(
            id.is_valid()
                && valid_key(producer_commit)
                && local_orders_kind(scope.target(), scope.consumer(), Some(&id.run))?.is_some(),
        )?;
        let stored = read_invocation(tx, id, false)?.ok_or(Rejection::Conflict)?;
        let (stored_scope, raw) = read_recipe(tx, id)?.ok_or(Rejection::Conflict)?;
        validate(stored_scope == scope.digest() && raw.len() <= ExactCaptureRequest::MAX_BYTES)?;
        let (format, recipe): (String, Recipe) =
            serde_json::from_str(&raw).map_err(|_| Error::Invariant)?;
        validate(format == FORMAT)?;
        let exact = ExactCaptureRequest::parse_retained(&recipe.exact).map_err(Error::Selection)?;
        let request = exact.as_request();
        validate(matches!(request.exact_inputs, Some([input]) if input == materialization))?;
        let first = InitialBoundary {
            revision: request.after.checked_add(1).ok_or(Error::Invariant)?,
            commit: producer_commit,
        };
        let boundary = recipe.boundary()?;
        let writes = WriteSet::new(
            StableKey::new(&deployment.namespace).map_err(Error::Selection)?,
            &[WriteScope::Resource(
                StableKey::new(scope.target()).map_err(Error::Selection)?,
            )],
        )
        .map_err(Error::Selection)?;
        let (intent, capture, status) = Self::resolve_ordered_status_at(
            tx,
            &OrderedConsumptionPins {
                deployment,
                id,
                definition: &stored.invocation.definition,
                scope,
                exact: &exact,
                boundary,
                first,
                writes: &writes,
            },
        )?;
        Ok((exact, intent, capture, status.ok_or(Rejection::Conflict)?))
    }

    fn match_ordered_declaration(
        tx: &mut Transaction<'_>,
        pins: &OrderedConsumptionPins<'_>,
    ) -> Result<Option<(ProtectedConsumptionIntent, AcceptedCaptureBatch)>, Error> {
        let OrderedConsumptionPins {
            deployment,
            id,
            definition,
            scope,
            exact,
            boundary,
            first,
            writes,
        } = pins;
        let request = exact.as_request();
        let Some([input]) = request.exact_inputs else {
            return Err(Rejection::Invalid.into());
        };
        let kind = local_orders_kind(scope.target(), scope.consumer(), Some(&id.run))?;
        validate(kind == local_orders_kind(request.target, request.consumer, Some(&id.run))?)?;
        if let Some(kind) = kind {
            kind.check_writes(writes)?;
        }
        validate(
            id.is_valid()
                && valid_digest(definition)
                && valid_key(first.commit)
                && first.revision > 0,
        )?;
        if !scope.is_in_namespace(&deployment.namespace)
            || writes.namespace().as_str() != deployment.namespace
            || writes.scopes().is_empty()
        {
            return Err(Rejection::Conflict.into());
        }
        let recipe = Recipe::new(exact, boundary)?;
        let expected = recipe.encode()?;
        validate(expected.len() <= ExactCaptureRequest::MAX_BYTES)?;
        let Some(stored) = read_invocation(tx, id, false)? else {
            return Ok(None);
        };
        let Some((scope_pin, raw)) = read_recipe(tx, id)? else {
            return Err(Rejection::Conflict.into());
        };
        let invocation = &stored.invocation;
        if scope_pin != scope.digest()
            || raw != expected
            || invocation.definition != *definition
            || invocation.loss_policy != LossPolicy::Hold
            || !stored.gated_dispatch
            || stored.once_only
            || !placement_matches(kind, stored.placement.as_deref())?
            || !stored.predecessors.is_empty()
            || !write_scope::matches_declaration(tx, id, Some(writes))?
        {
            return Err(Rejection::Conflict.into());
        }
        let active = binding(tx, scope)?.ok_or(Rejection::Conflict)?;
        let page = Self::read_capture_batches_for(
            tx,
            &deployment.namespace,
            request.source,
            request.cut,
            request.after,
            request.limit,
            kind.is_some(),
        )?;
        let selection = CaptureSelection::from_page(&deployment.namespace, &request, page)
            .map_err(Error::Selection)?;
        let [selected] = selection.batches() else {
            return Err(Rejection::Conflict.into());
        };
        if selection.scope() != *scope
            || selected.batch.capture.revision() != Some(first.revision)
            || selected.batch.commit != first.commit
            || selected.batch.materializations.len() != 1
        {
            return Err(Rejection::Conflict.into());
        }
        let operation = scope.application_digest(input).map_err(Error::Selection)?;
        let expected_intent = ProtectedConsumptionIntent::for_selection(&selection, &operation)
            .map_err(Error::Selection)?;
        let (_, retained) =
            consumption::read_protected_pins(tx, invocation, &deployment.namespace)?;
        if retained.as_ref() != Some(&expected_intent) {
            return Err(Rejection::Conflict.into());
        }
        // This validates the retained edge and capture coverage, not whether
        // the predecessor is confirmed. Even a waiting declaration can match.
        Self::check_order(
            tx,
            &deployment.namespace,
            &active,
            &expected_intent,
            exact,
            &recipe,
        )?;
        Ok(Some((expected_intent, selected.batch.clone())))
    }

    pub fn reserve_ordered_gated_consumption(
        &mut self,
        id: &InvocationId,
        worker: &str,
        lease_ms: u32,
        admission: &ProtectedAdmission,
        intent: &ProtectedConsumptionIntent,
    ) -> Result<Option<Fence>, Error> {
        if let Some(kind) = local_orders_kind(
            intent.scope().target(),
            intent.scope().consumer(),
            Some(&id.run),
        )? {
            kind.check_writes(admission.writes())?;
        }
        self.claim_inner(
            id,
            worker,
            lease_ms,
            protected::ClaimRoute::Protected(protected::ProtectedClaim {
                admission,
                intent: Some(intent),
                gated: true,
                ordered: true,
            }),
        )
        .map(|claim| claim.map(|claim| claim.fence))
    }

    pub(super) fn order_allows(
        tx: &mut impl TransactionSql,
        namespace: &str,
        id: &InvocationId,
        intent: Option<&ProtectedConsumptionIntent>,
        ordered: bool,
    ) -> Result<bool, Error> {
        let recipe = read_recipe(tx, id)?;
        let Some(intent) = intent else {
            return Ok(recipe.is_none() && !ordered && LocalOrdersKind::from_id(&id.run).is_none());
        };
        let kind = local_orders_kind(
            intent.scope().target(),
            intent.scope().consumer(),
            Some(&id.run),
        )?;
        let active = binding(tx, intent.scope())?;
        let Some((scope, raw)) = recipe else {
            return Ok(kind.is_none() && active.is_none() && !ordered);
        };
        let active = active.ok_or(Error::Invariant)?;
        if !ordered {
            return Ok(false);
        }
        if scope != intent.scope_digest() {
            return Err(Error::Invariant);
        }
        let (format, recipe): (&str, Recipe) =
            serde_json::from_str(&raw).map_err(|_| Error::Invariant)?;
        if format != FORMAT
            || (recipe.edge.is_some() && recipe.after_empty.is_some())
            || recipe.encode()? != raw
        {
            return Err(Error::Invariant);
        }
        let exact =
            ExactCaptureRequest::parse_retained(&recipe.exact).map_err(|_| Error::Invariant)?;
        let request = exact.as_request();
        validate(kind == local_orders_kind(request.target, request.consumer, Some(&id.run))?)?;
        Self::check_order(tx, namespace, &active, intent, &exact, &recipe)
    }

    fn check_order(
        tx: &mut impl TransactionSql,
        namespace: &str,
        active: &Binding,
        intent: &ProtectedConsumptionIntent,
        exact: &ExactCaptureRequest,
        recipe: &Recipe,
    ) -> Result<bool, Error> {
        let request = exact.as_request();
        let Some([input]) = request.exact_inputs else {
            return Err(Rejection::Conflict.into());
        };
        if intent.inputs() != std::slice::from_ref(input)
            || intent.scope().application_digest(input).ok().as_deref() != Some(intent.operation())
            || request.source != active.source
            || request.policy != active.policy
        {
            return Err(Rejection::Conflict.into());
        }
        // A completed-empty scope pins the accepted empty source revision.
        // Its first nonempty successor is the planner's declared origin, and
        // the empty evidence is rechecked in this same transaction.
        let initial = if let Some((empty, next)) = &recipe.after_empty {
            if recipe.edge.is_some()
                || empty.policy_digest().as_deref() != Some(request.policy)
                || active.initial.0.checked_add(1) != Some(next.0)
                || completed_empty(
                    tx,
                    namespace,
                    &active.source,
                    active.initial.get(),
                    &empty.prior_window,
                )?
                .is_none()
            {
                return Err(Rejection::Conflict.into());
            }
            next.get()
        } else {
            active.initial.get()
        };
        let order = AuthorizedOrder {
            namespace,
            scope: intent.scope(),
            source: &active.source,
            policy: &active.policy,
            cut: request.cut,
            initial: Some(initial),
            acceptance: AcceptancePolicy::StrictPerBatch,
            on_unsatisfied: UnsatisfiedAction::WaitForRepair,
        };
        let suffix = recipe
            .edge
            .as_ref()
            .map(|(prior, first)| CaptureOrderSuffix {
                prior: prior.get(),
                first: first.get(),
            });
        let read = Self::read_order_window(tx, &order, suffix)?;
        let plan = read.plan(&order, exact).map_err(Error::Selection)?;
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
        if let Some((empty, _)) = &recipe.after_empty {
            let Some(next) = unit.apply_in_order.first() else {
                return Err(Rejection::Conflict.into());
            };
            if next.capture.window != empty.next_window {
                return Err(Rejection::Conflict.into());
            }
            // The exact prior source coordinate succeeded but emitted no
            // materialization, so a required-materialization policy waits.
            if empty.condition == EmptyPredecessorCondition::Materialization {
                return Ok(false);
            }
        }
        Ok(unit.decision == Decision::PredecessorSatisfied)
    }

    /// Verify exact completed-empty source evidence in one passive snapshot.
    /// A generic successful receipt, a missing capture, another window or a
    /// nonempty capture is not this evidence. This grants no claim authority.
    pub fn read_completed_empty_capture(
        &self,
        source: &str,
        pin: InitialBoundary<'_>,
        window: &str,
    ) -> Result<Option<Receipt>, Error> {
        validate(
            valid_key(source) && valid_key(pin.commit) && pin.revision > 0 && valid_digest(window),
        )?;
        let namespace = self.deployment.namespace.clone();
        self.inspect(|tx| completed_empty(tx, &namespace, source, pin, window))
    }
}

/// Exact accepted empty capture of `source` at `pin` in `window`, or `None`.
fn completed_empty(
    tx: &mut impl TransactionSql,
    namespace: &str,
    source: &str,
    pin: InitialBoundary<'_>,
    window: &str,
) -> Result<Option<Receipt>, Error> {
    let Some(row) = tx.query_opt(
        "SELECT c.source, c.revision, c.next_cursor, c.window_digest, c.schema_digest,
                c.batch_digest IS NOT NULL, a.bundled, a.captured, a.succeeded, a.outcome
         FROM flow_native_v1.source_capture c JOIN flow_native_v1.acceptance a USING (commit_id)
         WHERE c.commit_id = $1",
        &[&pin.commit],
    )?
    else {
        return Ok(None);
    };
    let capture = EmptyCapture {
        source: row.try_get(0)?,
        expected_revision: row
            .try_get::<_, i64>(1)?
            .checked_sub(1)
            .ok_or(Error::Invariant)?,
        next_cursor: row.try_get(2)?,
        window: row.try_get(3)?,
        schema: row.try_get(4)?,
    };
    if capture.source != source
        || capture.revision() != Some(pin.revision)
        || capture.window != window
    {
        return Ok(None);
    }
    let (nonempty, bundled, captured): (bool, bool, bool) =
        (row.try_get(5)?, row.try_get(6)?, row.try_get(7)?);
    if !captured || nonempty != bundled {
        return Err(Error::Invariant);
    }
    if nonempty {
        return Ok(None);
    }
    if !row.try_get::<_, bool>(8)?
        || capture.outcome_digest().as_deref() != Some(row.try_get::<_, &str>(9)?)
    {
        return Err(Error::Invariant);
    }
    let receipt = receipt(
        tx.query_opt(LOOKUP, &[&pin.commit])?
            .ok_or(Error::Invariant)?,
        namespace,
    );
    if receipt.completion.status != OutcomeStatus::Succeeded
        || receipt.completion.outcome != row.try_get::<_, &str>(9)?
    {
        return Err(Error::Invariant);
    }
    Ok(Some(receipt))
}

fn read_recipe(
    tx: &mut impl TransactionSql,
    id: &InvocationId,
) -> Result<Option<(String, String)>, Error> {
    tx.query_opt("SELECT scope, recipe FROM flow_native_v1.ordered_capture_recipe WHERE (run,revision,task) = ($1,$2,$3)", &params(id))?
        .map(|row| Ok((row.try_get(0)?, row.try_get(1)?))).transpose()
}

#[cfg(test)]
mod route_tests {
    use super::*;

    #[test]
    fn stock_routes_require_matching_consumer_target_and_invocation_kind() {
        for target in [LOCAL_ORDERS_INBOX, LOCAL_ORDERS_MERGE, "warehouse"] {
            for consumer in [LOCAL_ORDERS_INBOX, LOCAL_ORDERS_MERGE, "warehouse"] {
                for run in [LOCAL_ORDERS_INBOX, LOCAL_ORDERS_MERGE, "orders-job"] {
                    let expected = target == consumer
                        && (target == run || target == "warehouse" && run == "orders-job");
                    assert_eq!(
                        local_orders_kind(target, consumer, Some(run)).is_ok(),
                        expected,
                        "{target}, {consumer}, {run}",
                    );
                }
            }
        }
    }
}
